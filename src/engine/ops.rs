//! Vectorized unary and binary `q` primitives, casts, aggregations, moving windows, and temporal extractors.
use crate::limits::fits;
use crate::bools::Bools;
use crate::error::{KError, KResult};
use crate::sym::{intern, resolve, SymId};
use crate::types::*;
use foldhash::{HashMap, HashMapExt, HashSet};
use rayon::prelude::*;
use rand::Rng;
use regex::Regex;
use std::borrow::Cow;
use std::cell::Cell;
use std::cmp::Ordering;
use std::hash::Hash;
use std::ops::Range;
use crate::engine::typed::{self, Along};
use crate::engine::windows::{self, Moving};
use crate::engine::{builtins, rows};
use crate::engine::rows::Set as SetOp;
use crate::engine::par;
use crate::temporal;
use std::sync::Arc;

// ----- Calendar settings ----------------------------------------------------

/// `\W`, the day that weeks start on (0 is Saturday, 2 Monday), and `\z`, whether `"D"$` reads a day before its month.
#[derive(Clone, Copy, Debug)]
pub struct Calendar {
    pub week_start: u8,
    pub day_first: bool,
}

impl Default for Calendar {
    fn default() -> Self {
        Calendar { week_start: 2, day_first: false }
    }
}

thread_local! {
    static CALENDAR: Cell<Calendar> = Cell::new(Calendar::default());
}

/// Read dates and weeks as `calendar` says, on this thread.
pub fn use_calendar(calendar: Calendar) {
    CALENDAR.set(calendar);
}

// ----- Temporal / Dict / Table `.field` Extraction --------------------------

pub fn eval_field(val: &K, field: SymId) -> KResult<K> {
    let val = &*val.plain();
    let fname = resolve(field);
    // Temporal component extraction (`date.year`, `date.mm`, `date.dd`, `time.hh`, `time.uu`, `time.ss`, `time.minute`, `time.second`, `ts.date`, `ts.time`, `ts.minute`)
    if let Some(extracted) = try_temporal_field(val, fname) {
        return Ok(extracted);
    }
    match val {
        K::Table(t) => t
            .col(field)
            .map(|c| K::Vector(c.clone()))
            .ok_or_else(|| KError::value(fname)),
        K::KeyedTable(kt) => {
            let f = kt.unkey();
            f.col(field)
                .map(|c| K::Vector(c.clone()))
                .ok_or_else(|| KError::value(fname))
        }
        K::Dict(d) => dict_lookup(d, &K::Sym(field)),
        _ => Err(KError::ty(format!("cannot access .{fname} on type {}h", val.type_num()))),
    }
}

fn try_temporal_field(val: &K, field: &str) -> Option<K> {
    // an infinite time of one type is the infinity of any other
    if let Some(kind) = temporal::kind_of(field).filter(|_| temporal::has_infinity(val)) {
        let K::Vector(v) = val else { return Some(temporal::convert(val, kind)) };
        let items = (0..v.len()).map(|i| cast_op(&K::sym(field), &v.get_atom(i))).collect::<KResult<_>>().ok()?;
        return Some(K::Vector(ColVec::from_atoms(items)));
    }
    let ws = i32::from(CALENDAR.get().week_start);
    let date_int = |d: i32, f: &str| -> i32 {
        let Some((y, m, dd)) = ymd_from_date(d) else { return NULL_INT };
        match f {
            "year" => y,
            "mm" => m as i32,
            "dd" => dd as i32,
            "month" => (y - 2000) * 12 + (m as i32 - 1),
            "week" => d - (d - ws).rem_euclid(7),
            _ => NULL_INT,
        }
    };
    match val {
        K::Date(d) => date_part(*d, field),
        K::Month(m) => month_part(*m, field),
        K::Timestamp(ns) => timestamp_part(*ns, field),
        K::Timespan(ns) => timespan_part(*ns, field),
        K::Time(ms) => time_part(*ms, field),
        K::Second(s) => second_part(*s, field),
        K::Minute(m) => minute_part(*m, field),
        K::Vector(ColVec::Date(_, xs)) => Some(K::Vector(match field {
            "year" | "mm" | "dd" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&d| date_int(d, field)))),
            "month" => ColVec::Month(Attr::None, Arc::new(par::map(xs, |&d| date_int(d, "month")))),
            "date" => ColVec::Date(Attr::None, xs.clone()),
            "week" => ColVec::Date(Attr::None, Arc::new(par::map(xs, |&d| date_int(d, "week")))),
            _ => return None,
        })),
        K::Vector(ColVec::Month(_, xs)) => Some(K::Vector(match field {
            "year" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&m| if m == NULL_INT { NULL_INT } else { (2000 * 12 + m).div_euclid(12) }))),
            "mm" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&m| if m == NULL_INT { NULL_INT } else { (2000 * 12 + m).rem_euclid(12) + 1 }))),
            "month" => ColVec::Month(Attr::None, xs.clone()),
            _ => return None,
        })),
        K::Vector(ColVec::Timestamp(_, xs)) => {
            let day_of = |ns: i64| if ns == NULL_LONG { NULL_INT } else { ns.div_euclid(NANOS_PER_DAY) as i32 };
            Some(K::Vector(match field {
                "date" => ColVec::Date(Attr::None, Arc::new(par::map(xs, |&ns| day_of(ns)))),
                "year" | "mm" | "dd" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&ns| date_int(day_of(ns), field)))),
                "month" => ColVec::Month(Attr::None, Arc::new(par::map(xs, |&ns| date_int(day_of(ns), "month")))),
                "week" => ColVec::Date(Attr::None, Arc::new(par::map(xs, |&ns| date_int(day_of(ns), "week")))),
                "timespan" => ColVec::Timespan(Attr::None, Arc::new(par::map(xs, |&ns| if ns == NULL_LONG { NULL_LONG } else { ns.rem_euclid(NANOS_PER_DAY) }))),
                "time" => ColVec::Time(Attr::None, Arc::new(par::map(xs, |&ns| if ns == NULL_LONG { NULL_INT } else { (ns.rem_euclid(NANOS_PER_DAY) / NANOS_PER_MILLI) as i32 }))),
                "second" => ColVec::Second(Attr::None, Arc::new(par::map(xs, |&ns| if ns == NULL_LONG { NULL_INT } else { (ns.rem_euclid(NANOS_PER_DAY) / NANOS_PER_SEC) as i32 }))),
                "minute" => ColVec::Minute(Attr::None, Arc::new(par::map(xs, |&ns| if ns == NULL_LONG { NULL_INT } else { (ns.rem_euclid(NANOS_PER_DAY) / NANOS_PER_MIN) as i32 }))),
                "hh" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&ns| if ns == NULL_LONG { NULL_INT } else { (ns.rem_euclid(NANOS_PER_DAY) / NANOS_PER_HOUR) as i32 }))),
                "uu" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&ns| if ns == NULL_LONG { NULL_INT } else { ((ns.rem_euclid(NANOS_PER_DAY) / NANOS_PER_MIN) % 60) as i32 }))),
                "ss" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&ns| if ns == NULL_LONG { NULL_INT } else { ((ns.rem_euclid(NANOS_PER_DAY) / NANOS_PER_SEC) % 60) as i32 }))),
                _ => return None,
            }))
        }
        K::Vector(ColVec::Timespan(_, xs)) => Some(K::Vector(match field {
            "time" => ColVec::Time(Attr::None, Arc::new(par::map(xs, |&ns| if ns == NULL_LONG { NULL_INT } else { (ns.rem_euclid(NANOS_PER_DAY) / NANOS_PER_MILLI) as i32 }))),
            "second" => ColVec::Second(Attr::None, Arc::new(par::map(xs, |&ns| if ns == NULL_LONG { NULL_INT } else { (ns.rem_euclid(NANOS_PER_DAY) / NANOS_PER_SEC) as i32 }))),
            "minute" => ColVec::Minute(Attr::None, Arc::new(par::map(xs, |&ns| if ns == NULL_LONG { NULL_INT } else { (ns.rem_euclid(NANOS_PER_DAY) / NANOS_PER_MIN) as i32 }))),
            "hh" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&ns| if ns == NULL_LONG { NULL_INT } else { (ns.rem_euclid(NANOS_PER_DAY) / NANOS_PER_HOUR) as i32 }))),
            "uu" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&ns| if ns == NULL_LONG { NULL_INT } else { ((ns.rem_euclid(NANOS_PER_DAY) / NANOS_PER_MIN) % 60) as i32 }))),
            "ss" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&ns| if ns == NULL_LONG { NULL_INT } else { ((ns.rem_euclid(NANOS_PER_DAY) / NANOS_PER_SEC) % 60) as i32 }))),
            _ => return None,
        })),
        K::Vector(ColVec::Time(_, xs)) => Some(K::Vector(match field {
            "hh" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&ms| if ms == NULL_INT { NULL_INT } else { ms.div_euclid(1000) / 3600 }))),
            "uu" | "mm" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&ms| if ms == NULL_INT { NULL_INT } else { (ms.div_euclid(1000) / 60) % 60 }))),
            "ss" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&ms| if ms == NULL_INT { NULL_INT } else { ms.div_euclid(1000) % 60 }))),
            "minute" => ColVec::Minute(Attr::None, Arc::new(par::map(xs, |&ms| if ms == NULL_INT { NULL_INT } else { ms.div_euclid(1000) / 60 }))),
            "second" => ColVec::Second(Attr::None, Arc::new(par::map(xs, |&ms| if ms == NULL_INT { NULL_INT } else { ms.div_euclid(1000) }))),
            "time" => ColVec::Time(Attr::None, xs.clone()),
            _ => return None,
        })),
        K::Vector(ColVec::Second(_, xs)) => Some(K::Vector(match field {
            "hh" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&s| if s == NULL_INT { NULL_INT } else { s / 3600 }))),
            "uu" | "mm" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&s| if s == NULL_INT { NULL_INT } else { (s / 60) % 60 }))),
            "ss" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&s| if s == NULL_INT { NULL_INT } else { s % 60 }))),
            "minute" => ColVec::Minute(Attr::None, Arc::new(par::map(xs, |&s| if s == NULL_INT { NULL_INT } else { s / 60 }))),
            "second" => ColVec::Second(Attr::None, xs.clone()),
            _ => return None,
        })),
        K::Vector(ColVec::Minute(_, xs)) => Some(K::Vector(match field {
            "hh" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&m| if m == NULL_INT { NULL_INT } else { m / 60 }))),
            "uu" | "mm" => ColVec::Int(Attr::None, Arc::new(par::map(xs, |&m| if m == NULL_INT { NULL_INT } else { m % 60 }))),
            "minute" => ColVec::Minute(Attr::None, xs.clone()),
            _ => return None,
        })),
        _ => None,
    }
}

fn date_part(days: i32, field: &str) -> Option<K> {
    if days == NULL_INT {
        return match field {
            "year" | "mm" | "dd" => Some(K::Int(NULL_INT)),
            "month" => Some(K::Month(NULL_INT)),
            "date" => Some(K::Date(NULL_INT)),
            _ => None,
        };
    }
    let (y, m, d) = ymd_from_date(days)?;
    match field {
        "year" => Some(K::Int(y)),
        "mm" => Some(K::Int(m as i32)),
        "dd" => Some(K::Int(d as i32)),
        "month" => Some(K::Month((y - 2000) * 12 + (m as i32 - 1))),
        "date" => Some(K::Date(days)),
        // (day 0, 2000.01.01, was a Saturday)
        "week" => Some(K::Date(days - (days - i32::from(CALENDAR.get().week_start)).rem_euclid(7))),
        _ => None,
    }
}

fn month_part(months: i32, field: &str) -> Option<K> {
    if months == NULL_INT {
        return match field {
            "year" | "mm" => Some(K::Int(NULL_INT)),
            "month" => Some(K::Month(NULL_INT)),
            _ => None,
        };
    }
    let total = 2000 * 12 + months;
    let y = total.div_euclid(12);
    let m = total.rem_euclid(12) + 1;
    match field {
        "year" => Some(K::Int(y)),
        "mm" => Some(K::Int(m)),
        "month" => Some(K::Month(months)),
        _ => None,
    }
}

fn timestamp_part(ns: i64, field: &str) -> Option<K> {
    if ns == NULL_LONG {
        return match field {
            "date" => Some(K::Date(NULL_INT)),
            "month" => Some(K::Month(NULL_INT)),
            "year" | "mm" | "dd" | "hh" | "uu" | "ss" => Some(K::Int(NULL_INT)),
            "time" => Some(K::Time(NULL_INT)),
            "minute" => Some(K::Minute(NULL_INT)),
            "second" => Some(K::Second(NULL_INT)),
            "timespan" => Some(K::Timespan(NULL_LONG)),
            _ => None,
        };
    }
    let days = ns.div_euclid(NANOS_PER_DAY) as i32;
    let rem = ns.rem_euclid(NANOS_PER_DAY);
    match field {
        "date" | "year" | "mm" | "dd" | "month" | "week" => date_part(days, field),
        "timespan" => Some(K::Timespan(rem)),
        "time" => Some(K::Time((rem / NANOS_PER_MILLI) as i32)),
        "second" => Some(K::Second((rem / NANOS_PER_SEC) as i32)),
        "minute" => Some(K::Minute((rem / NANOS_PER_MIN) as i32)),
        "hh" => Some(K::Int((rem / NANOS_PER_HOUR) as i32)),
        "uu" => Some(K::Int(((rem / NANOS_PER_MIN) % 60) as i32)),
        "ss" => Some(K::Int(((rem / NANOS_PER_SEC) % 60) as i32)),
        _ => None,
    }
}

fn timespan_part(ns: i64, field: &str) -> Option<K> {
    if ns == NULL_LONG {
        return timestamp_part(NULL_LONG, field);
    }
    let rem = ns.rem_euclid(NANOS_PER_DAY);
    match field {
        "time" => Some(K::Time((rem / NANOS_PER_MILLI) as i32)),
        "second" => Some(K::Second((rem / NANOS_PER_SEC) as i32)),
        "minute" => Some(K::Minute((rem / NANOS_PER_MIN) as i32)),
        "hh" => Some(K::Int((rem / NANOS_PER_HOUR) as i32)),
        "uu" => Some(K::Int(((rem / NANOS_PER_MIN) % 60) as i32)),
        "ss" => Some(K::Int(((rem / NANOS_PER_SEC) % 60) as i32)),
        _ => None,
    }
}

fn time_part(ms: i32, field: &str) -> Option<K> {
    if ms == NULL_INT {
        return match field {
            "hh" | "uu" | "ss" => Some(K::Int(NULL_INT)),
            "minute" => Some(K::Minute(NULL_INT)),
            "second" => Some(K::Second(NULL_INT)),
            "time" => Some(K::Time(NULL_INT)),
            _ => None,
        };
    }
    let secs = ms.div_euclid(1000);
    match field {
        "hh" => Some(K::Int(secs / 3600)),
        "uu" | "mm" => Some(K::Int((secs / 60) % 60)),
        "ss" => Some(K::Int(secs % 60)),
        "minute" => Some(K::Minute(secs / 60)),
        "second" => Some(K::Second(secs)),
        "time" => Some(K::Time(ms)),
        _ => None,
    }
}

fn second_part(secs: i32, field: &str) -> Option<K> {
    if secs == NULL_INT {
        return time_part(NULL_INT, field);
    }
    match field {
        "hh" => Some(K::Int(secs / 3600)),
        "uu" | "mm" => Some(K::Int((secs / 60) % 60)),
        "ss" => Some(K::Int(secs % 60)),
        "minute" => Some(K::Minute(secs / 60)),
        "second" => Some(K::Second(secs)),
        _ => None,
    }
}

fn minute_part(mins: i32, field: &str) -> Option<K> {
    if mins == NULL_INT {
        return match field {
            "hh" | "uu" => Some(K::Int(NULL_INT)),
            "minute" => Some(K::Minute(NULL_INT)),
            _ => None,
        };
    }
    match field {
        "hh" => Some(K::Int(mins / 60)),
        "uu" | "mm" => Some(K::Int(mins % 60)),
        "minute" => Some(K::Minute(mins)),
        _ => None,
    }
}

/// `md5 "text"`: the 16-byte digest of a string.
fn md5_op(x: &K) -> KResult<K> {
    use md5::{Digest, Md5};
    let text = match x {
        K::Char(c) => std::slice::from_ref(c),
        K::Vector(ColVec::Char(_, bytes)) => bytes.as_slice(),
        _ => return Err(KError::ty("md5 expects a string")),
    };
    Ok(K::Vector(ColVec::Byte(Attr::None, Arc::new(Md5::digest(text).to_vec()))))
}

// ----- Unary Primitives -----------------------------------------------------

/// The verbs that keep the domain of an enumeration: those that only move values about, or look at the domain.
const UNARY_KEEPING_TAGS: [&str; 18] =
    ["type", "@", "count", "#", "reverse", "|", "first", "*", "last", "distinct", "?", "enlist", ",", "flip", "meta", "asc", "desc", "raze"];

/// The verbs of one argument that read packed strings as they are (see `strings.rs`).
const UNARY_ON_PACKED: [&str; 24] = [
    "type", "count", "first", "*", "last", "reverse", "|", "enlist", ",", "flip", "meta", "distinct", "?", "group", "iasc", "<", "idesc", ">", "upper",
    "lower", "trim", "ltrim", "rtrim", "show",
];

/// `x` as the verb `op` of one argument is given it.
pub(crate) fn unary_given<'a>(op: &str, x: &'a K) -> Cow<'a, K> {
    match UNARY_ON_PACKED.contains(&op) {
        true => Cow::Borrowed(x),
        false => x.unpacked(),
    }
}

/// The arguments as the verb `op` of two is given them: it may read packed strings on both sides, on the left, or on
/// the right, and is given lists elsewhere.
pub(crate) fn binary_given<'a>(op: &str, x: &'a K, y: &'a K) -> (Cow<'a, K>, Cow<'a, K>) {
    let (left, right) = match op {
        "," | "~" | "in" | "lj" | "ljf" | "ij" | "ijf" | "uj" | "ujf" | "pj" | "ej" | "aj" | "aj0" | "insert" | "upsert" | "set" | "xasc" | "xdesc" | "xkey"
        | "xcol" | "xcols" | "each" | "peach" | "over" | "scan" | "prior" => (true, true),
        "like" | "?" | "@" => (true, false),
        "#" | "_" | "sublist" | "$" => (false, true),
        // (`-8!x` and the other functions that a number names write the value as it is; `n!t` keys a table)
        "!" if matches!(x, K::Int(_) | K::Long(_)) => (false, true),
        _ => (false, false),
    };
    let given = |keeps: bool, x: &'a K| if keeps { Cow::Borrowed(x) } else { x.unpacked() };
    (given(left, x), given(right, y))
}

pub fn eval_unary_prim(op: &str, x: &K) -> KResult<K> {
    if let Cow::Owned(listed) = unary_given(op, x) {
        return eval_unary_prim(op, &listed);
    }
    if let Some(tag) = x.tag() {
        match op {
            "key" | "!" => return Ok(K::Sym(tag.domain)),
            "value" => return Ok(x.plain().into_owned()),
            _ => {}
        }
    }
    if !UNARY_KEEPING_TAGS.contains(&op) {
        if let Cow::Owned(plain) = x.plain() {
            return eval_unary_prim(op, &plain);
        }
    }
    if let Some(result) = builtins::unary(op, x) {
        return result;
    }
    match op {
        "-" | "neg" => unary_num(x, &|i| if i == NULL_LONG { NULL_LONG } else { i.wrapping_neg() }, &|f| -f),
        "~" | "not" => unary_not(x),
        "null" => unary_null(x),
        "abs" => unary_num(x, &|i| if i == NULL_LONG { NULL_LONG } else { i.abs() }, &f64::abs),
        "signum" => signum_op(x),
        "floor" | "_" => floor_op(x, true),
        "ceiling" => floor_op(x, false),
        "reciprocal" => unary_float(x, |f| 1.0 / f),
        "sqrt" => unary_float(x, |f| if f < 0.0 { f64::NAN } else { f.sqrt() }),
        "exp" => unary_float(x, f64::exp),
        "log" => unary_float(x, |f| if f <= 0.0 { f64::NAN } else { f.ln() }),
        "sin" => unary_float(x, f64::sin),
        "cos" => unary_float(x, f64::cos),
        "tan" => unary_float(x, f64::tan),
        "asin" => unary_float(x, f64::asin),
        "acos" => unary_float(x, f64::acos),
        "atan" => unary_float(x, f64::atan),
        "," | "enlist" => Ok(enlist_op(x)),
        "#" | "count" => Ok(K::Long(x.count() as i64)),
        "*" | "first" => Ok(first_op(x)),
        "last" => Ok(last_op(x)),
        "!" => match x {
            K::Long(n) => til_op(*n),
            K::Int(n) => til_op(*n as i64),
            K::Short(n) => til_op(*n as i64),
            _ => key_op(x),
        },
        "til" => til_op(x.as_i64()?),
        "key" => key_op(x),
        "keys" => keys_op(x),
        "cols" => cols_op(x),
        "value" => value_op(x),
        "@" | "type" => Ok(K::Short(x.type_num())),
        "+" | "flip" => flip_op(x),
        "|" | "reverse" => reverse_op(x),
        "?" | "distinct" => distinct_op(x),
        "&" | "where" => where_op(x),
        "=" | "group" => group_op(x),
        "<" | "iasc" => iasc_op(x, false),
        ">" | "idesc" => iasc_op(x, true),
        "asc" | "sorts" => sort_op(x, false),
        "desc" => sort_op(x, true),
        "raze" => raze_op(x),
        "$" | "string" => string_op(x),
        "upper" => str_transform(x, &|s| s.to_ascii_uppercase()),
        "lower" => str_transform(x, &|s| s.to_ascii_lowercase()),
        "trim" => str_transform(x, &|s| s.trim().to_string()),
        "ltrim" => str_transform(x, &|s| s.trim_start().to_string()),
        "rtrim" => str_transform(x, &|s| s.trim_end().to_string()),
        "sum" => Ok(sum_op(x)?),
        "prd" => Ok(prd_op(x)?),
        "min" => Ok(minmax_op(x, true)?),
        "max" => Ok(minmax_op(x, false)?),
        "avg" => Ok(avg_op(x)?),
        "med" => Ok(med_op(x)?),
        "var" => Ok(var_op(x, false, false)?),
        "svar" => Ok(var_op(x, true, false)?),
        "dev" => Ok(var_op(x, false, true)?),
        "sdev" => Ok(var_op(x, true, true)?),
        "sums" => running_sum(x),
        "prds" => running_prd(x),
        "mins" => running_minmax(x, true),
        "maxs" => running_minmax(x, false),
        "avgs" => running_avg(x),
        "deltas" => deltas_op(x),
        "ratios" => ratios_op(x),
        "differ" => differ_op(x),
        "prev" => shift_op(x, -1),
        "next" => shift_op(x, 1),
        "fills" => fills_op(x),
        "meta" => meta_op(x),
        "fkeys" => fkeys_op(x),
        "ungroup" => ungroup_op(x),
        "md5" => md5_op(x),
        _ => Err(KError::nyi(format!("unknown unary verb '{op}'"))),
    }
}

fn unary_num(x: &K, fi: &dyn Fn(i64) -> i64, ff: &dyn Fn(f64) -> f64) -> KResult<K> {
    match x {
        K::Bool(b) => Ok(K::Long(fi(i64::from(*b)))),
        K::Byte(v) => Ok(K::Long(fi(*v as i64))),
        K::Short(v) => Ok(K::Short(if *v == NULL_SHORT { NULL_SHORT } else { fi(*v as i64) as i16 })),
        K::Int(v) => Ok(K::Int(if *v == NULL_INT { NULL_INT } else { fi(*v as i64) as i32 })),
        K::Long(v) => Ok(K::Long(fi(*v))),
        K::Timespan(v) => Ok(K::Timespan(fi(*v))),
        K::Time(v) => Ok(K::Time(if *v == NULL_INT { NULL_INT } else { fi(*v as i64) as i32 })),
        K::Second(v) => Ok(K::Second(if *v == NULL_INT { NULL_INT } else { fi(*v as i64) as i32 })),
        K::Minute(v) => Ok(K::Minute(if *v == NULL_INT { NULL_INT } else { fi(*v as i64) as i32 })),
        K::Real(v) => Ok(K::Real(if v.is_nan() { f32::NAN } else { ff(*v as f64) as f32 })),
        K::Float(v) => Ok(K::Float(if v.is_nan() { f64::NAN } else { ff(*v) })),
        K::Vector(v) => match v {
            ColVec::Bool(_, xs) => Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(xs.iter().map(|b| fi(i64::from(b))).collect())))),
            ColVec::Short(_, xs) => Ok(K::Vector(ColVec::Short(Attr::None, Arc::new(xs.iter().map(|&n| if n == NULL_SHORT { NULL_SHORT } else { fi(n as i64) as i16 }).collect())))),
            ColVec::Int(_, xs) => Ok(K::Vector(ColVec::Int(Attr::None, Arc::new(xs.iter().map(|&n| if n == NULL_INT { NULL_INT } else { fi(n as i64) as i32 }).collect())))),
            ColVec::Long(_, xs) => Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(xs.iter().map(|&n| fi(n)).collect())))),
            ColVec::Real(_, xs) => Ok(K::Vector(ColVec::Real(Attr::None, Arc::new(xs.iter().map(|&n| if n.is_nan() { f32::NAN } else { ff(n as f64) as f32 }).collect())))),
            ColVec::Float(_, xs) => Ok(K::Vector(ColVec::Float(Attr::None, Arc::new(xs.iter().map(|&n| if n.is_nan() { f64::NAN } else { ff(n) }).collect())))),
            ColVec::General(_, xs) => {
                let items: KResult<Vec<K>> = xs.iter().map(|e| unary_num(e, fi, ff)).collect();
                Ok(K::Vector(ColVec::from_atoms(items?)))
            }
            _ => Err(KError::ty("numeric unary operation requires numbers")),
        },
        K::Dict(d) => Ok(K::Dict(Arc::new(Dict { keys: d.keys.clone(), vals: Box::new(unary_num(&d.vals, fi, ff)?) }))),
        _ => Err(KError::ty("numeric unary operation requires numbers")),
    }
}

fn unary_float(x: &K, ff: impl Fn(f64) -> f64) -> KResult<K> {
    if x.is_atom() {
        let v = x.as_f64()?;
        Ok(K::Float(if v.is_nan() { f64::NAN } else { ff(v) }))
    } else if let K::Vector(cv) = x {
        let fs = cv.as_f64_vec().ok_or_else(|| KError::ty("expected numeric vector"))?;
        Ok(K::Vector(ColVec::Float(Attr::None, Arc::new(fs.into_iter().map(|v| if v.is_nan() { f64::NAN } else { ff(v) }).collect()))))
    } else {
        Err(KError::ty("expected numeric argument"))
    }
}

fn unary_not(x: &K) -> KResult<K> {
    if x.is_atom() {
        let z = match x {
            K::Bool(b) => !*b,
            K::Byte(b) => *b == 0,
            K::Short(n) => *n == 0,
            K::Int(n) => *n == 0,
            K::Long(n) => *n == 0,
            K::Real(f) => *f == 0.0,
            K::Float(f) | K::Datetime(f) => *f == 0.0,
            K::Char(c) => *c == 0,
            other => other.as_i64().map_err(|_| KError::ty("not requires numeric or boolean"))? == 0,
        };
        Ok(K::Bool(z))
    } else if let K::Vector(cv) = x {
        match cv.plain() {
            ColVec::Bool(_, xs) => Ok(bool_vec(xs.not())),
            ColVec::Byte(_, xs) | ColVec::Char(_, xs) => Ok(bool_vec(par::map_bools(xs, |&c| c == 0))),
            ColVec::Short(_, xs) => Ok(bool_vec(par::map_bools(xs, |&v| v == 0))),
            ColVec::Int(_, xs)
            | ColVec::Month(_, xs)
            | ColVec::Date(_, xs)
            | ColVec::Minute(_, xs)
            | ColVec::Second(_, xs)
            | ColVec::Time(_, xs) => Ok(bool_vec(par::map_bools(xs, |&v| v == 0))),
            ColVec::Long(_, xs) | ColVec::Timestamp(_, xs) | ColVec::Timespan(_, xs) => Ok(bool_vec(par::map_bools(xs, |&v| v == 0))),
            ColVec::Real(_, xs) => Ok(bool_vec(par::map_bools(xs, |&v| v == 0.0))),
            ColVec::Float(_, xs) | ColVec::Datetime(_, xs) => Ok(bool_vec(par::map_bools(xs, |&v| v == 0.0))),
            ColVec::General(_, items) => Ok(K::Vector(ColVec::from_atoms(items.iter().map(unary_not).collect::<KResult<_>>()?))),
            _ => Err(KError::ty("not requires numeric or boolean")),
        }
    } else {
        Err(KError::ty("not requires numeric or boolean"))
    }
}

/// `f` of every column of a table, or of the values of a dictionary.
fn over_parts(x: &K, f: &dyn Fn(&K) -> KResult<K>) -> Option<KResult<K>> {
    let columns = |t: &Flip| -> KResult<Flip> {
        let column = |c: &ColVec| match f(&K::Vector(c.clone()))? {
            K::Vector(v) => Ok(v),
            _ => Err(KError::ty("each column must stay a column")),
        };
        Flip::new(t.cols.clone(), t.vals.iter().map(column).collect::<KResult<_>>()?)
    };
    Some(match x {
        K::Dict(d) => f(&d.vals).map(|v| K::Dict(Arc::new(Dict { keys: d.keys.clone(), vals: Box::new(v) }))),
        K::Table(t) => columns(t).map(|t| K::Table(Arc::new(t))),
        K::KeyedTable(t) => columns(&t.vals).map(|vals| {
            K::KeyedTable(Arc::new(KeyedTable {
                keys: t.keys.clone(),
                vals,
                key_index: t.key_index.clone(),
            }))
        }),
        _ => return None,
    })
}

fn unary_null(x: &K) -> KResult<K> {
    if let Some(parts) = over_parts(x, &unary_null) {
        return parts;
    }
    if let K::Vector(cv) = x {
        let flags = match cv.plain() {
            ColVec::Bool(_, _) | ColVec::Byte(_, _) | ColVec::Strings(_, _) => Bools::repeat(false, cv.len()),
            ColVec::Guid(_, xs) => par::map_bools(xs, |g| *g == NULL_GUID),
            ColVec::Short(_, xs) => par::map_bools(xs, |&v| v == NULL_SHORT),
            ColVec::Int(_, xs)
            | ColVec::Month(_, xs)
            | ColVec::Date(_, xs)
            | ColVec::Minute(_, xs)
            | ColVec::Second(_, xs)
            | ColVec::Time(_, xs) => par::map_bools(xs, |&v| v == NULL_INT),
            ColVec::Long(_, xs) | ColVec::Timestamp(_, xs) | ColVec::Timespan(_, xs) => par::map_bools(xs, |&v| v == NULL_LONG),
            ColVec::Real(_, xs) => par::map_bools(xs, |v| v.is_nan()),
            ColVec::Float(_, xs) | ColVec::Datetime(_, xs) => par::map_bools(xs, |v| v.is_nan()),
            ColVec::Char(_, xs) => par::map_bools(xs, |&c| c == NULL_CHAR),
            ColVec::Sym(_, xs) => par::map_bools(xs, |s| s.is_null()),
            ColVec::General(_, xs) => par::map_bools(xs, K::is_null),
            ColVec::Enum(..) => unreachable!(),
        };
        Ok(bool_vec(flags))
    } else {
        Ok(K::Bool(x.is_null()))
    }
}

fn signum_op(x: &K) -> KResult<K> {
    let sgn = |v: f64| -> i32 {
        if v.is_nan() { NULL_INT } else if v > 0.0 { 1 } else if v < 0.0 { -1 } else { 0 }
    };
    if x.is_atom() {
        Ok(K::Int(sgn(x.as_f64()?)))
    } else if let K::Vector(cv) = x {
        let fs = cv.as_f64_vec().ok_or_else(|| KError::ty("signum requires numbers"))?;
        Ok(K::Vector(ColVec::Int(Attr::None, Arc::new(fs.into_iter().map(sgn).collect()))))
    } else {
        Err(KError::ty("signum requires numbers"))
    }
}

fn floor_op(x: &K, is_floor: bool) -> KResult<K> {
    // In kdb+, `_ "ABC"` lowercases chars/strings!
    if is_floor {
        match x {
            K::Char(c) => return Ok(K::Char(c.to_ascii_lowercase())),
            K::Vector(ColVec::Char(_, bs)) => {
                return Ok(K::Vector(ColVec::Char(Attr::None, Arc::new(bs.iter().map(|b| b.to_ascii_lowercase()).collect()))));
            }
            _ => {}
        }
    }
    let conv = |v: f64| -> i64 {
        if v.is_nan() {
            NULL_LONG
        } else if v == f64::INFINITY {
            INF_LONG
        } else if v == f64::NEG_INFINITY {
            NINF_LONG
        } else if is_floor {
            v.floor() as i64
        } else {
            v.ceil() as i64
        }
    };
    if x.is_atom() {
        if matches!(x, K::Long(_) | K::Int(_) | K::Short(_) | K::Date(_)) {
            return Ok(x.clone());
        }
        Ok(K::Long(conv(x.as_f64()?)))
    } else if let K::Vector(cv) = x {
        if matches!(cv, ColVec::Long(_, _) | ColVec::Int(_, _) | ColVec::Short(_, _) | ColVec::Date(_, _)) {
            return Ok(x.clone());
        }
        let fs = cv.as_f64_vec().ok_or_else(|| KError::ty("floor/ceiling requires numbers"))?;
        Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(fs.into_iter().map(conv).collect()))))
    } else {
        Err(KError::ty("floor/ceiling requires numbers"))
    }
}

pub fn enlist_op(x: &K) -> K {
    if x.is_atom() {
        K::Vector(ColVec::from_atoms(vec![x.clone()]))
    } else if let K::Dict(d) = x {
        // `enlist `a`b!1 2` creates a 1-row Table!
        if let K::Vector(ColVec::Sym(_, cols)) = &*d.keys {
            let mut vals = Vec::with_capacity(cols.len());
            for i in 0..cols.len() {
                let cell = index_k(&d.vals, &[Some(K::Long(i as i64))]).unwrap_or(K::Null);
                vals.push(ColVec::from_atoms(vec![cell]));
            }
            if let Ok(f) = Flip::new((**cols).clone(), vals) {
                return K::Table(Arc::new(f));
            }
        }
        K::Vector(ColVec::General(Attr::None, Arc::new(vec![x.clone()])))
    } else {
        K::Vector(ColVec::General(Attr::None, Arc::new(vec![x.clone()])))
    }
}

pub fn first_op(x: &K) -> K {
    match x {
        K::Vector(v) => v.get_atom(0),
        K::Table(t) => {
            if t.nrows() == 0 {
                let keys = K::Vector(ColVec::Sym(Attr::None, Arc::new(t.cols.clone())));
                let vals = K::Vector(ColVec::from_atoms(t.vals.iter().map(|c| c.null_atom()).collect()));
                K::Dict(Arc::new(Dict { keys: Box::new(keys), vals: Box::new(vals) }))
            } else {
                K::Dict(Arc::new(t.row_dict(0)))
            }
        }
        K::KeyedTable(kt) => first_op(&K::Table(Arc::new(kt.vals.clone()))),
        K::Dict(d) => first_op(&d.vals),
        other => other.clone(),
    }
}

pub fn last_op(x: &K) -> K {
    match x {
        K::Vector(v) => {
            if v.is_empty() {
                v.null_atom()
            } else {
                v.get_atom(v.len() - 1)
            }
        }
        K::Table(t) => {
            if t.nrows() == 0 {
                first_op(x)
            } else {
                K::Dict(Arc::new(t.row_dict(t.nrows() - 1)))
            }
        }
        K::Dict(d) => last_op(&d.vals),
        other => other.clone(),
    }
}

pub fn til_op(n: i64) -> KResult<K> {
    if n < 0 {
        return Err(KError::domain("til requires non-negative integer"));
    }
    fits(n as usize, 8)?;
    let v: Vec<i64> = (0..n).collect();
    Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(v))))
}

fn key_op(x: &K) -> KResult<K> {
    match x {
        K::Long(n) => return til_op(*n),
        K::Int(n) => return til_op(i64::from(*n)),
        // the type of a simple list
        K::Vector(v) if !matches!(v, ColVec::General(..)) => return Ok(K::Sym(intern(v.type_name()))),
        _ => {}
    }
    match x {
        K::Dict(d) => Ok((*d.keys).clone()),
        K::KeyedTable(kt) => Ok(K::Table(Arc::new(kt.keys.clone()))),
        K::Table(_) => Ok(K::Vector(ColVec::General(Attr::None, Arc::new(vec![])))),
        _ => Err(KError::ty("key expects dictionary or keyed table")),
    }
}

fn keys_op(x: &K) -> KResult<K> {
    match x {
        K::KeyedTable(kt) => Ok(K::Vector(ColVec::Sym(Attr::None, Arc::new(kt.keys.cols.clone())))),
        K::Table(_) => Ok(K::Vector(ColVec::Sym(Attr::None, Arc::new(vec![])))),
        K::Dict(d) => Ok((*d.keys).clone()),
        _ => Err(KError::ty("keys expects table")),
    }
}

pub fn cols_op(x: &K) -> KResult<K> {
    match x {
        K::Table(t) => Ok(K::Vector(ColVec::Sym(Attr::None, Arc::new(t.cols.clone())))),
        K::KeyedTable(kt) => {
            let mut all = kt.keys.cols.clone();
            all.extend_from_slice(&kt.vals.cols);
            Ok(K::Vector(ColVec::Sym(Attr::None, Arc::new(all))))
        }
        K::Dict(d) => Ok((*d.keys).clone()),
        _ => Err(KError::ty("cols expects table")),
    }
}

fn value_op(x: &K) -> KResult<K> {
    match x {
        K::Dict(d) => Ok((*d.vals).clone()),
        K::KeyedTable(kt) => Ok(K::Table(Arc::new(kt.vals.clone()))),
        other => Ok(other.clone()),
    }
}

pub fn flip_op(x: &K) -> KResult<K> {
    match x {
        K::Dict(d) => {
            // `flip sym_vec ! list_of_cols` -> `Table`!
            let K::Vector(ColVec::Sym(_, cols)) = &*d.keys else {
                return Err(KError::ty("flip of dict requires symbol keys"));
            };
            let K::Vector(vals_vec) = &*d.vals else {
                return Err(KError::ty("flip of dict requires column list"));
            };
            if cols.len() != vals_vec.len() {
                return Err(KError::length("flip column count mismatch"));
            }
            // Determine row count (scalar columns broadcast to max vector length, as in kdb+!)
            let mut max_len = 0usize;
            let mut any_vec = false;
            for i in 0..vals_vec.len() {
                let item = vals_vec.get_atom(i);
                if let K::Vector(cv) = &item {
                    any_vec = true;
                    max_len = max_len.max(cv.len());
                }
            }
            let target_len = if any_vec { max_len } else { 1 };
            let mut col_vecs = Vec::with_capacity(cols.len());
            for i in 0..vals_vec.len() {
                let item = vals_vec.get_atom(i);
                match item {
                    K::Vector(cv) => {
                        if cv.len() != target_len {
                            return Err(KError::length("table columns must have equal length"));
                        }
                        col_vecs.push(cv);
                    }
                    atom => {
                        col_vecs.push(ColVec::repeat(atom, target_len));
                    }
                }
            }
            Ok(K::Table(Arc::new(Flip::new((**cols).clone(), col_vecs)?)))
        }
        K::Table(t) => {
            // `flip table` -> `Dict` of `cols ! column_vectors`!
            let keys = K::Vector(ColVec::Sym(Attr::None, Arc::new(t.cols.clone())));
            let vals = K::Vector(ColVec::General(
                Attr::None,
                Arc::new(t.vals.iter().cloned().map(K::Vector).collect()),
            ));
            Ok(K::Dict(Arc::new(Dict { keys: Box::new(keys), vals: Box::new(vals) })))
        }
        K::Vector(ColVec::General(_, rows)) if !rows.is_empty() => {
            let nrows = rows.len();
            let ncols = rows[0].count();
            let mut out = Vec::with_capacity(ncols);
            for c in 0..ncols {
                let mut col = Vec::with_capacity(nrows);
                for r in rows.iter() {
                    if let K::Vector(rv) = r {
                        if rv.len() != ncols {
                            return Err(KError::length("matrix rows differ in length"));
                        }
                        col.push(rv.get_atom(c));
                    } else {
                        return Err(KError::ty("flip requires list of lists"));
                    }
                }
                out.push(K::Vector(ColVec::from_atoms(col)));
            }
            Ok(K::Vector(ColVec::General(Attr::None, Arc::new(out))))
        }
        _ => Err(KError::ty("flip expects dictionary, table, or matrix")),
    }
}

fn reverse_op(x: &K) -> KResult<K> {
    match x {
        K::Vector(v) => Ok(K::Vector(v.reverse())),
        K::Table(t) => {
            let idx: Vec<usize> = (0..t.nrows()).rev().collect();
            Ok(K::Table(Arc::new(t.gather(&idx))))
        }
        K::KeyedTable(kt) => {
            let idx: Vec<usize> = (0..kt.nrows()).rev().collect();
            Ok(K::KeyedTable(Arc::new(KeyedTable::from_flips(kt.keys.gather(&idx), kt.vals.gather(&idx)))))
        }
        K::Dict(d) => Ok(K::Dict(Arc::new(Dict { keys: Box::new(reverse_op(&d.keys)?), vals: Box::new(reverse_op(&d.vals)?) }))),
        other => Ok(other.clone()),
    }
}

/// The most slots a table that finds keys for `rows` rows may have: beyond that, filling it costs more than hashing.
/// (The minimum is small because `distinct` and `in` may be called once per group, on a few rows each time.)
fn table_room(rows: usize) -> usize {
    rows.saturating_mul(4).saturating_add(256)
}

/// The lowest of `keys` (read as signed) and how many values reach from it to the highest, when a table with a slot for
/// each of those has at most `room` slots.
fn narrow(keys: &[u64], room: usize) -> Option<(u64, usize)> {
    let (lo, hi) = keys.iter().fold((i64::MAX, i64::MIN), |(lo, hi), &k| (lo.min(k as i64), hi.max(k as i64)));
    let span = usize::try_from(hi.checked_sub(lo)?).ok()?.checked_add(1)?;
    (span <= room).then_some((lo as u64, span))
}

/// A group number for every row: rows alike in all of `cols` share one, numbered in order of first appearance.
pub(crate) fn group_ids(cols: &[ColVec], nrows: usize) -> Vec<usize> {
    fn number_one<T: Hash + Eq>(ids: &mut [usize], keys: impl Iterator<Item = T>) {
        let mut seen = HashMap::with_capacity(ids.len().min(1024));
        for (id, key) in ids.iter_mut().zip(keys) {
            let next = seen.len();
            *id = *seen.entry(key).or_insert(next);
        }
    }
    // split the groups made so far by one more column, and count the groups there are then
    fn refine<T: Hash + Eq + Clone>(ids: &mut [usize], keys: impl Iterator<Item = T>) -> usize {
        // (a row like the one before it, as in a column that is sorted or parted, is not looked up again)
        let (mut seen, mut last) = (HashMap::new(), None);
        for (id, key) in ids.iter_mut().zip(keys) {
            let (row, next) = ((*id, key), seen.len());
            *id = match &last {
                Some((before, number)) if *before == row => *number,
                _ => {
                    let number = *seen.entry(row.clone()).or_insert(next);
                    last = Some((row, number));
                    number
                }
            };
        }
        seen.len()
    }
    // number the rows by a slot for each of `len` values of `at`; a slot holds the group's number plus one
    fn number_slots<T>(ids: &mut [usize], keys: impl Iterator<Item = T>, len: usize, at: impl Fn(usize, T) -> usize) -> usize {
        let (mut slots, mut count) = (vec![0usize; len], 0);
        for (id, key) in ids.iter_mut().zip(keys) {
            let slot = &mut slots[at(*id, key)];
            if *slot == 0 {
                count += 1;
                *slot = count;
            }
            *id = *slot - 1;
        }
        count
    }
    // the rows `of` alone, by the columns' keys
    let number = |keys: &[Cow<'_, [u64]>], of: Range<usize>, ids: &mut [usize]| {
        let room = table_room(of.len());
        let keys: Vec<&[u64]> = keys.iter().map(|k| &k[of.clone()]).collect();
        let spans: Vec<_> = match keys.len() {
            2 | 3 => keys.iter().map(|k| narrow(k, room)).collect(),
            _ => vec![],
        };
        let at = |key: u64, (lo, _): (u64, usize)| key.wrapping_sub(lo) as usize;
        // two or three columns are numbered in one pass: by a slot for each combination of their values where those are
        // few enough, and else by hashing the values together (but three of which only some span few go one at a time)
        match (keys.as_slice(), spans.as_slice()) {
            (&[a, b], &[Some(x), Some(y)]) if y.1 <= room / x.1 => {
                number_slots(ids, a.iter().zip(b), x.1 * y.1, |_, (&a, &b)| at(a, x) * y.1 + at(b, y));
            }
            (&[a, b, c], &[Some(x), Some(y), Some(z)]) if y.1 <= room / x.1 && z.1 <= room / (x.1 * y.1) => {
                let rows = a.iter().zip(b).zip(c);
                number_slots(ids, rows, x.1 * y.1 * z.1, |_, ((&a, &b), &c)| (at(a, x) * y.1 + at(b, y)) * z.1 + at(c, z));
            }
            (&[a, b], _) => number_one(ids, a.iter().copied().zip(b.iter().copied())),
            (&[a, b, c], s) if s.iter().all(Option::is_some) || s.iter().all(Option::is_none) => {
                number_one(ids, (0..a.len()).map(|i| (a[i], b[i], c[i])))
            }
            _ => {
                // split the groups made so far by one column after another
                let mut groups = 1;
                ids.fill(0);
                for k in keys {
                    groups = match narrow(k, room / groups.max(1)) {
                        Some(x) => number_slots(ids, k.iter(), groups * x.1, |id, &key| id * x.1 + at(key, x)),
                        None => refine(ids, k.iter().copied()),
                    };
                }
            }
        }
    };
    // numbers, temporals and symbols give keys; a large input is numbered a piece at a time
    if let Some(keys) = cols.iter().map(|c| c.key_bits()).collect::<Option<Vec<_>>>() {
        let mut ids = vec![0; nrows];
        if !(par::split(nrows) && par::group(&keys, &mut ids, |of, ids| number(&keys, of, ids))) {
            number(&keys, 0..nrows, &mut ids);
        }
        return ids;
    }
    let mut ids = vec![0; nrows];
    for c in cols {
        match (c.key_bits(), c) {
            (Some(keys), _) => refine(&mut ids, keys.iter().copied()),
            (None, ColVec::Strings(_, s)) => refine(&mut ids, s.iter()),
            (None, _) => refine(&mut ids, (0..nrows).map(|r| c.get_atom(r).hash_key())),
        };
    }
    ids
}

/// The first row of every group that `group_ids` numbered.
pub(crate) fn first_rows(ids: &[usize]) -> Vec<usize> {
    let mut found = Vec::new();
    for (r, &id) in ids.iter().enumerate() {
        if id == found.len() {
            found.push(r);
        }
    }
    found
}

/// Build per-group row lists from per-row group numbers `gids` (`0..ngroups`; values `>= ngroups` are ignored).
pub(crate) fn groups_from_ids(gids: &[u32], ngroups: usize) -> Vec<Vec<usize>> {
    let mut sizes = vec![0usize; ngroups + 1];
    gids.iter().for_each(|&g| sizes[(g as usize).min(ngroups)] += 1);
    sizes.truncate(ngroups);
    let mut groups: Vec<Vec<usize>> = sizes.into_iter().map(Vec::with_capacity).collect();
    for (r, &g) in gids.iter().enumerate() {
        if let Some(slot) = groups.get_mut(g as usize) {
            slot.push(r);
        }
    }
    groups
}

/// Group rows by `cols`: the first row of each group and all of its rows, groups in order of first appearance.
pub fn group_rows(cols: &[ColVec], nrows: usize) -> (Vec<usize>, Vec<Vec<usize>>) {
    let ids = group_ids(cols, nrows);
    let first = first_rows(&ids);
    let mut sizes = vec![0; first.len()];
    ids.iter().for_each(|&id| sizes[id] += 1);
    let mut groups: Vec<Vec<usize>> = sizes.into_iter().map(Vec::with_capacity).collect();
    ids.into_iter().enumerate().for_each(|(r, id)| groups[id].push(r));
    (first, groups)
}

fn fold_by_ids<A: Clone + Send + Sync>(
    gids: &[u32],
    ngroups: usize,
    buckets: usize,
    init: A,
    step: impl Fn(&mut A, usize) + Sync,
    merge: impl Fn(&mut A, A),
) -> Vec<A> {
    // (each piece has a total for every group, so pieces grow with the number of groups; not with that of threads, so
    // that sums of floating point numbers do not depend on it)
    let piece = buckets.saturating_mul(16).max(32_768);
    let mut out = if par::split(gids.len()) && gids.len() / 2 >= piece {
        let parts: Vec<Vec<A>> = gids
            .par_chunks(piece)
            .enumerate()
            .map(|(c, chunk)| {
                let base = c * piece;
                let mut acc = vec![init.clone(); buckets];
                for (i, &g) in chunk.iter().enumerate() {
                    step(&mut acc[g as usize], base + i);
                }
                acc
            })
            .collect();
        let mut merged = vec![init; buckets];
        for part in parts {
            for (a, b) in merged.iter_mut().zip(part) {
                merge(a, b);
            }
        }
        merged
    } else {
        let mut acc = vec![init; buckets];
        for (r, &g) in gids.iter().enumerate() {
            step(&mut acc[g as usize], r);
        }
        acc
    };
    out.truncate(ngroups);
    out
}

/// Group sizes for `0..ngroups` from per-row group numbers `gids` (`buckets >= ngroups`).
pub(crate) fn count_by_ids(gids: &[u32], ngroups: usize, buckets: usize) -> ColVec {
    let counts = fold_by_ids(gids, ngroups, buckets, 0i64, |a, _| *a += 1, |a, b| *a += b);
    ColVec::Long(Attr::None, Arc::new(counts))
}

/// Single-pass streaming grouped aggregate over `values` using per-row `u32` group numbers `gids`
/// (`0..ngroups` active, `ngroups` optional filtered-out bucket when `buckets == ngroups + 1`).
pub(crate) fn aggregate_by_ids(
    verb: &str,
    values: &ColVec,
    gids: &[u32],
    ngroups: usize,
    buckets: usize,
    first_rows: &[usize],
) -> Option<ColVec> {
    match verb {
        "count" => return Some(count_by_ids(gids, ngroups, buckets)),
        "first" => {
            if matches!(values, ColVec::General(..)) {
                return None;
            }
            return Some(values.gather(first_rows));
        }
        "last" => {
            if matches!(values, ColVec::General(..)) {
                return None;
            }
            let mut last = vec![0usize; buckets];
            for (r, &g) in gids.iter().enumerate() {
                last[g as usize] = r;
            }
            last.truncate(ngroups);
            return Some(values.gather(&last));
        }
        _ => {}
    }
    let plain = values.plain();
    match verb {
        "sum" => {
            let sum_i64 = |step: &(dyn Fn(&mut i64, usize) + Sync)| {
                fold_by_ids(gids, ngroups, buckets, 0i64, step, |a, b| *a = a.wrapping_add(b))
            };
            // Initialize float sum to `-0.0` (IEEE-754 additive identity, matching Rust `Iterator::sum::<f64>()`).
            let sum_f64 = |step: &(dyn Fn(&mut f64, usize) + Sync)| {
                fold_by_ids(gids, ngroups, buckets, -0.0f64, step, |a, b| *a += b)
            };
            Some(match plain {
                ColVec::Bool(_, xs) => ColVec::Long(Attr::None, Arc::new(sum_i64(&|a, r| *a += i64::from(xs.get(r))))),
                ColVec::Byte(_, xs) => ColVec::Long(Attr::None, Arc::new(sum_i64(&|a, r| *a += xs[r] as i64))),
                ColVec::Short(_, xs) => ColVec::Long(Attr::None, Arc::new(sum_i64(&|a, r| if xs[r] != NULL_SHORT { *a = a.wrapping_add(xs[r] as i64); }))),
                ColVec::Int(_, xs) => ColVec::Long(Attr::None, Arc::new(sum_i64(&|a, r| if xs[r] != NULL_INT { *a = a.wrapping_add(xs[r] as i64); }))),
                ColVec::Long(_, xs) => ColVec::Long(Attr::None, Arc::new(sum_i64(&|a, r| if xs[r] != NULL_LONG { *a = a.wrapping_add(xs[r]); }))),
                ColVec::Timespan(_, xs) => ColVec::Timespan(Attr::None, Arc::new(sum_i64(&|a, r| if xs[r] != NULL_LONG { *a = a.wrapping_add(xs[r]); }))),
                ColVec::Real(_, xs) => ColVec::Float(Attr::None, Arc::new(sum_f64(&|a, r| if !xs[r].is_nan() { *a += xs[r] as f64; }))),
                ColVec::Float(_, xs) => ColVec::Float(Attr::None, Arc::new(sum_f64(&|a, r| if !xs[r].is_nan() { *a += xs[r]; }))),
                _ => return None,
            })
        }
        "avg" => {
            let avg_with = |step: &(dyn Fn(&mut (f64, usize), usize) + Sync)| {
                let pairs = fold_by_ids(gids, ngroups, buckets, (0.0f64, 0usize), step, |a, b| {
                    a.0 += b.0;
                    a.1 += b.1;
                });
                let out: Vec<f64> = pairs.into_iter().map(|(s, n)| if n == 0 { f64::NAN } else { s / n as f64 }).collect();
                ColVec::Float(Attr::None, Arc::new(out))
            };
            Some(match plain {
                ColVec::Float(_, xs) | ColVec::Datetime(_, xs) => avg_with(&|a, r| { let v = xs[r]; if !v.is_nan() { a.0 += v; a.1 += 1; } }),
                ColVec::Real(_, xs) => avg_with(&|a, r| { let v = xs[r]; if !v.is_nan() { a.0 += v as f64; a.1 += 1; } }),
                ColVec::Long(_, xs) | ColVec::Timestamp(_, xs) | ColVec::Timespan(_, xs) => avg_with(&|a, r| { let v = xs[r]; if v != NULL_LONG { a.0 += v as f64; a.1 += 1; } }),
                ColVec::Int(_, xs) | ColVec::Month(_, xs) | ColVec::Date(_, xs) | ColVec::Minute(_, xs) | ColVec::Second(_, xs) | ColVec::Time(_, xs) => {
                    avg_with(&|a, r| { let v = xs[r]; if v != NULL_INT { a.0 += v as f64; a.1 += 1; } })
                }
                ColVec::Short(_, xs) => avg_with(&|a, r| { let v = xs[r]; if v != NULL_SHORT { a.0 += v as f64; a.1 += 1; } }),
                ColVec::Bool(_, xs) => avg_with(&|a, r| { a.0 += if xs.get(r) { 1.0 } else { 0.0 }; a.1 += 1; }),
                ColVec::Byte(_, xs) => avg_with(&|a, r| { a.0 += xs[r] as f64; a.1 += 1; }),
                _ => return None,
            })
        }
        "min" | "max" => {
            let is_min = verb == "min";
            macro_rules! ext {
                ($variant:ident, $xs:expr, $null_pred:expr, $empty_val:expr) => {{
                    let empty = $empty_val;
                    let better = |cur, v| (is_min && v < cur) || (!is_min && v > cur);
                    let pairs = fold_by_ids(
                        gids,
                        ngroups,
                        buckets,
                        (false, empty),
                        |(seen, cur), r| {
                            let v = $xs[r];
                            if !$null_pred(v) && (!*seen || better(*cur, v)) {
                                *cur = v;
                                *seen = true;
                            }
                        },
                        |(sa, va), (sb, vb)| {
                            if sb && (!*sa || better(*va, vb)) {
                                *va = vb;
                                *sa = true;
                            }
                        },
                    );
                    let out = pairs.into_iter().map(|(seen, v)| if seen { v } else { empty }).collect();
                    ColVec::$variant(Attr::None, Arc::new(out))
                }};
            }
            Some(match plain {
                ColVec::Bool(_, xs) => {
                    let out: Bools = fold_by_ids(
                        gids,
                        ngroups,
                        buckets,
                        is_min,
                        |cur, r| if is_min { *cur &= xs.get(r) } else { *cur |= xs.get(r) },
                        |a, b| if is_min { *a &= b } else { *a |= b },
                    )
                    .into_iter()
                    .collect();
                    ColVec::Bool(Attr::None, Arc::new(out))
                }
                ColVec::Byte(_, xs) => ext!(Byte, xs, |_: u8| false, 0u8),
                ColVec::Char(_, xs) => ext!(Char, xs, |v: u8| v == NULL_CHAR, NULL_CHAR),
                ColVec::Short(_, xs) => ext!(Short, xs, |v: i16| v == NULL_SHORT, NULL_SHORT),
                ColVec::Int(_, xs) => ext!(Int, xs, |v: i32| v == NULL_INT, if is_min { INF_INT } else { NINF_INT }),
                ColVec::Long(_, xs) => ext!(Long, xs, |v: i64| v == NULL_LONG, if is_min { INF_LONG } else { NINF_LONG }),
                ColVec::Real(_, xs) => ext!(Real, xs, |v: f32| v.is_nan(), f32::NAN),
                ColVec::Float(_, xs) => ext!(Float, xs, |v: f64| v.is_nan(), if is_min { f64::INFINITY } else { f64::NEG_INFINITY }),
                ColVec::Datetime(_, xs) => ext!(Datetime, xs, |v: f64| v.is_nan(), f64::NAN),
                ColVec::Date(_, xs) => ext!(Date, xs, |v: i32| v == NULL_INT, NULL_INT),
                ColVec::Month(_, xs) => ext!(Month, xs, |v: i32| v == NULL_INT, NULL_INT),
                ColVec::Minute(_, xs) => ext!(Minute, xs, |v: i32| v == NULL_INT, NULL_INT),
                ColVec::Second(_, xs) => ext!(Second, xs, |v: i32| v == NULL_INT, NULL_INT),
                ColVec::Time(_, xs) => ext!(Time, xs, |v: i32| v == NULL_INT, NULL_INT),
                ColVec::Timestamp(_, xs) => ext!(Timestamp, xs, |v: i64| v == NULL_LONG, NULL_LONG),
                ColVec::Timespan(_, xs) => ext!(Timespan, xs, |v: i64| v == NULL_LONG, NULL_LONG),
                ColVec::Sym(_, xs) => ext!(Sym, xs, |v: SymId| v.is_null(), SymId::EMPTY),
                _ => return None,
            })
        }
        "prd" => {
            if is_float(plain) {
                let fs = floats(plain)?;
                let out = fold_by_ids(
                    gids,
                    ngroups,
                    buckets,
                    1.0f64,
                    |a, r| if !fs[r].is_nan() { *a *= fs[r]; },
                    |a, b| *a *= b,
                );
                Some(ColVec::Float(Attr::None, Arc::new(out)))
            } else {
                let is = plain.as_i64_vec()?;
                let out = fold_by_ids(
                    gids,
                    ngroups,
                    buckets,
                    1i64,
                    |a, r| if is[r] != NULL_LONG { *a = a.wrapping_mul(is[r]); },
                    |a, b| *a = a.wrapping_mul(b),
                );
                Some(ColVec::Long(Attr::None, Arc::new(out)))
            }
        }
        _ => None,
    }
}

/// Single-pass streaming grouped `wsum` (`divide = false`) / `wavg` (`divide = true`).
pub(crate) fn weighted_by_ids(
    divide: bool,
    w: &ColVec,
    x: &ColVec,
    gids: &[u32],
    ngroups: usize,
    buckets: usize,
) -> Option<ColVec> {
    if matches!(w.plain(), ColVec::General(..)) || matches!(x.plain(), ColVec::General(..)) {
        return None;
    }
    let (ws, xs) = (floats(w.plain())?, floats(x.plain())?);
    let pairs = fold_by_ids(
        gids,
        ngroups,
        buckets,
        (0.0f64, 0.0f64),
        |a, r| {
            let (wv, xv) = (ws[r], xs[r]);
            if !wv.is_nan() && !xv.is_nan() {
                a.0 += wv * xv;
                a.1 += wv;
            }
        },
        |a, b| {
            a.0 += b.0;
            a.1 += b.1;
        },
    );
    let out = pairs
        .into_iter()
        .map(|(num, den)| if divide { if den == 0.0 { f64::NAN } else { num / den } } else { num })
        .collect();
    Some(ColVec::Float(Attr::None, Arc::new(out)))
}

/// The row numbers of `cols` in ascending order of their values, the first column deciding first; ties keep their order.
pub fn sort_order(cols: &[ColVec], nrows: usize) -> Vec<usize> {
    let specs: Vec<(&ColVec, bool)> = cols.iter().map(|c| (c, false)).collect();
    order_rows(&specs, nrows, None)
}

/// An aggregate of the values in one group's `rows`; the commonest read them where they are, without a copy.
pub fn aggregate_rows(verb: &str, values: &ColVec, rows: &[usize]) -> KResult<K> {
    Ok(match (verb, values) {
        ("count", _) => K::Long(rows.len() as i64),
        ("first", _) => values.get_atom(rows[0]),
        ("last", _) if !rows.is_empty() => values.get_atom(*rows.last().unwrap()),
        ("sum", ColVec::Float(_, xs)) => K::Float(rows.iter().map(|&r| xs[r]).filter(|v| !v.is_nan()).sum()),
        ("sum", ColVec::Long(_, xs)) => K::Long(rows.iter().map(|&r| xs[r]).filter(|&v| v != NULL_LONG).fold(0, i64::wrapping_add)),
        ("sum", ColVec::Int(_, xs)) => K::Long(rows.iter().map(|&r| xs[r]).filter(|&v| v != NULL_INT).fold(0i64, |a, v| a.wrapping_add(v as i64))),
        ("sum", ColVec::Bool(_, xs)) => K::Long(rows.iter().map(|&r| i64::from(xs.get(r))).sum()),
        ("avg", ColVec::Float(_, xs)) => {
            let add = |piece: &[usize]| piece.iter().map(|&r| xs[r]).filter(|v| !v.is_nan()).fold((0.0, 0usize), |a, v| (a.0 + v, a.1 + 1));
            let (sum, n) = par::pieces(rows, add).into_iter().fold((0.0, 0), |a, p| (a.0 + p.0, a.1 + p.1));
            K::Float(if n == 0 { f64::NAN } else { sum / n as f64 })
        }
        _ => eval_unary_prim(verb, &K::Vector(values.gather(rows)))?,
    })
}

pub fn distinct_op(x: &K) -> KResult<K> {
    match x {
        K::Vector(v) => Ok(K::Vector(v.gather(&first_rows(&group_ids(std::slice::from_ref(v), v.len()))))),
        K::Table(t) => Ok(K::Table(Arc::new(t.gather(&first_rows(&group_ids(&t.vals, t.nrows())))))),
        _ => Err(KError::ty("distinct requires list or table")),
    }
}

pub fn where_op(x: &K) -> KResult<K> {
    match x {
        K::Bool(b) => Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(if *b { vec![0] } else { vec![] })))),
        K::Vector(ColVec::Bool(_, bs)) => {
            let idx: Vec<i64> = par::true_rows(bs).into_iter().map(|i| i as i64).collect();
            Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(idx))))
        }
        K::Vector(cv) => {
            let counts = cv.as_i64_vec().ok_or_else(|| KError::ty("where requires boolean or integer vector"))?;
            fits(counts.iter().fold(0, |sum: usize, &c| sum.saturating_add(c.max(0) as usize)), 8)?;
            let mut idx = Vec::new();
            for (i, c) in counts.into_iter().enumerate() {
                for _ in 0..c.max(0) {
                    idx.push(i as i64);
                }
            }
            Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(idx))))
        }
        K::Dict(d) => {
            let idx_k = where_op(&d.vals)?;
            index_k(&d.keys, &[Some(idx_k)])
        }
        _ => Err(KError::ty("where requires boolean or integer vector")),
    }
}

pub fn group_op(x: &K) -> KResult<K> {
    let K::Vector(cv) = x else {
        return Err(KError::ty("group requires a vector"));
    };
    let (ukeys, groups) = group_rows(std::slice::from_ref(cv), cv.len());
    let key_vec = cv.gather(&ukeys);
    let val_vecs: Vec<K> = groups
        .into_iter()
        .map(|g| K::Vector(ColVec::Long(Attr::None, Arc::new(g.into_iter().map(|r| r as i64).collect()))))
        .collect();
    Ok(K::Dict(Arc::new(Dict {
        keys: Box::new(K::Vector(key_vec)),
        vals: Box::new(K::Vector(ColVec::General(Attr::None, Arc::new(val_vecs)))),
    })))
}

#[inline]
fn cmp_f64(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    }
}

#[inline]
fn cmp_f32(a: f32, b: f32) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    }
}

enum SortCol<'a> {
    I64(&'a [i64]),
    I32(&'a [i32]),
    I16(&'a [i16]),
    U8(&'a [u8]),
    Bool(&'a Bools),
    F64(&'a [f64]),
    F32(&'a [f32]),
    Strings(&'a crate::strings::Strings),
    SymRanked(Vec<u32>),
    SymRaw(&'a [SymId]),
    Other(&'a ColVec),
}

impl<'a> SortCol<'a> {
    fn new(cv: &'a ColVec) -> Self {
        match cv.plain() {
            ColVec::Long(_, xs) | ColVec::Timestamp(_, xs) | ColVec::Timespan(_, xs) => Self::I64(xs),
            ColVec::Int(_, xs)
            | ColVec::Date(_, xs)
            | ColVec::Month(_, xs)
            | ColVec::Time(_, xs)
            | ColVec::Second(_, xs)
            | ColVec::Minute(_, xs) => Self::I32(xs),
            ColVec::Short(_, xs) => Self::I16(xs),
            ColVec::Byte(_, xs) | ColVec::Char(_, xs) => Self::U8(xs),
            ColVec::Bool(_, xs) => Self::Bool(xs),
            ColVec::Float(_, xs) | ColVec::Datetime(_, xs) => Self::F64(xs),
            ColVec::Real(_, xs) => Self::F32(xs),
            ColVec::Strings(_, s) => Self::Strings(s),
            ColVec::Sym(_, xs) => {
                if xs.len() < 64 {
                    return Self::SymRaw(xs);
                }
                let (mut lo, mut hi) = (u32::MAX, 0u32);
                for &s in xs.iter() {
                    lo = lo.min(s.0);
                    hi = hi.max(s.0);
                }
                let span = (hi - lo) as usize + 1;
                if span <= xs.len().saturating_mul(4).saturating_add(4096) {
                    let mut rank = vec![0u32; span];
                    for &s in xs.iter() {
                        rank[(s.0 - lo) as usize] = 1;
                    }
                    let mut distinct: Vec<SymId> =
                        (0..span).filter(|&i| rank[i] != 0).map(|i| SymId(lo + i as u32)).collect();
                    distinct.sort_unstable();
                    for (pos, s) in distinct.into_iter().enumerate() {
                        rank[(s.0 - lo) as usize] = pos as u32;
                    }
                    Self::SymRanked(xs.iter().map(|s| rank[(s.0 - lo) as usize]).collect())
                } else {
                    let mut map: HashMap<SymId, u32> = HashMap::new();
                    for &s in xs.iter() {
                        map.entry(s).or_insert(0);
                    }
                    let mut distinct: Vec<SymId> = map.keys().copied().collect();
                    distinct.sort_unstable();
                    for (pos, s) in distinct.into_iter().enumerate() {
                        map.insert(s, pos as u32);
                    }
                    Self::SymRanked(xs.iter().map(|s| map[s]).collect())
                }
            }
            other => Self::Other(other),
        }
    }

    fn new_unranked(cv: &'a ColVec) -> Self {
        match cv.plain() {
            ColVec::Sym(_, xs) => Self::SymRaw(xs),
            _ => Self::new(cv),
        }
    }

    #[inline]
    fn cmp(&self, a: usize, b: usize) -> Ordering {
        match self {
            Self::I64(xs) => xs[a].cmp(&xs[b]),
            Self::I32(xs) => xs[a].cmp(&xs[b]),
            Self::I16(xs) => xs[a].cmp(&xs[b]),
            Self::U8(xs) => xs[a].cmp(&xs[b]),
            Self::Bool(xs) => xs.get(a).cmp(&xs.get(b)),
            Self::F64(xs) => cmp_f64(xs[a], xs[b]),
            Self::F32(xs) => cmp_f32(xs[a], xs[b]),
            Self::Strings(s) => s.get(a).cmp(s.get(b)),
            Self::SymRanked(r) => r[a].cmp(&r[b]),
            Self::SymRaw(xs) => xs[a].cmp(&xs[b]),
            Self::Other(cv) => cv.get_atom(a).k_cmp(&cv.get_atom(b)),
        }
    }

    #[inline]
    fn cmp_between(&self, a: usize, raw_a: &ColVec, other: &Self, b: usize, raw_b: &ColVec) -> Ordering {
        match (self, other) {
            (Self::I64(x), Self::I64(y)) => x[a].cmp(&y[b]),
            (Self::I32(x), Self::I32(y)) => x[a].cmp(&y[b]),
            (Self::I16(x), Self::I16(y)) => x[a].cmp(&y[b]),
            (Self::U8(x), Self::U8(y)) => x[a].cmp(&y[b]),
            (Self::Bool(x), Self::Bool(y)) => x.get(a).cmp(&y.get(b)),
            (Self::F64(x), Self::F64(y)) => cmp_f64(x[a], y[b]),
            (Self::F32(x), Self::F32(y)) => cmp_f32(x[a], y[b]),
            (Self::Strings(x), Self::Strings(y)) => x.get(a).cmp(y.get(b)),
            (Self::SymRaw(x), Self::SymRaw(y)) => x[a].cmp(&y[b]),
            _ => raw_a.get_atom(a).k_cmp(&raw_b.get_atom(b)),
        }
    }
}

fn gather_spans_col(parts: &[Flip], ci: usize, spans: &[(u32, u32, u32)], target: usize) -> ColVec {
    let c0 = &parts[0].vals[ci];
    if let ColVec::Enum(tag, _) = c0 {
        if parts.iter().all(|p| matches!(&p.vals[ci], ColVec::Enum(t, _) if t == tag)) {
            let stripped: Vec<Flip> = parts
                .iter()
                .map(|p| Flip { cols: vec![p.cols[ci]], vals: vec![p.vals[ci].plain().clone()] })
                .collect();
            return ColVec::Enum(*tag, Box::new(gather_spans_col(&stripped, 0, spans, target)));
        }
    }
    macro_rules! copy_vec {
        ($variant:ident) => {{
            let slices: Option<Vec<_>> = parts
                .iter()
                .map(|p| if let ColVec::$variant(_, xs) = p.vals[ci].plain() { Some(xs.as_slice()) } else { None })
                .collect();
            if let Some(slices) = slices {
                let mut out = Vec::with_capacity(target);
                for &(p, s, e) in spans {
                    out.extend_from_slice(&slices[p as usize][s as usize..e as usize]);
                }
                return ColVec::$variant(Attr::None, Arc::new(out));
            }
        }};
    }
    match c0.plain() {
        ColVec::Bool(..) => {
            let bs: Option<Vec<&Bools>> = parts
                .iter()
                .map(|p| if let ColVec::Bool(_, xs) = p.vals[ci].plain() { Some(&**xs) } else { None })
                .collect();
            if let Some(bs) = bs {
                let mut out = Bools::with_capacity(target);
                for &(p, s, e) in spans {
                    let b = bs[p as usize];
                    let len = (e - s) as usize;
                    if len >= 64 {
                        out.extend_from(&b.slice(s as usize, len));
                    } else {
                        for i in s as usize..e as usize {
                            out.push(b.get(i));
                        }
                    }
                }
                return ColVec::Bool(Attr::None, Arc::new(out));
            }
        }
        ColVec::Guid(..) => copy_vec!(Guid),
        ColVec::Byte(..) => copy_vec!(Byte),
        ColVec::Short(..) => copy_vec!(Short),
        ColVec::Int(..) => copy_vec!(Int),
        ColVec::Long(..) => copy_vec!(Long),
        ColVec::Real(..) => copy_vec!(Real),
        ColVec::Float(..) => copy_vec!(Float),
        ColVec::Char(..) => copy_vec!(Char),
        ColVec::Sym(..) => copy_vec!(Sym),
        ColVec::Timestamp(..) => copy_vec!(Timestamp),
        ColVec::Month(..) => copy_vec!(Month),
        ColVec::Date(..) => copy_vec!(Date),
        ColVec::Datetime(..) => copy_vec!(Datetime),
        ColVec::Timespan(..) => copy_vec!(Timespan),
        ColVec::Minute(..) => copy_vec!(Minute),
        ColVec::Second(..) => copy_vec!(Second),
        ColVec::Time(..) => copy_vec!(Time),
        ColVec::Strings(..) | ColVec::General(..) if parts.iter().all(|p| p.vals[ci].plain().packed().is_some()) => {
            let packed: Vec<_> = parts.iter().map(|p| p.vals[ci].plain().packed().unwrap()).collect();
            let mut out = crate::strings::Strings::with_capacity(target, target * 8);
            for &(p, s, e) in spans {
                let ColVec::Strings(_, st) = &*packed[p as usize] else { unreachable!() };
                for i in s as usize..e as usize {
                    out.push(st.get(i));
                }
            }
            return ColVec::of_strings(Attr::None, out);
        }
        _ => {}
    }
    let mut atoms = Vec::with_capacity(target);
    for &(p, s, e) in spans {
        let cv = &parts[p as usize].vals[ci];
        for i in s as usize..e as usize {
            atoms.push(cv.get_atom(i));
        }
    }
    // a general list in any part stays one, even if the rows taken are all of one type
    if parts.iter().any(|p| matches!(p.vals[ci], ColVec::General(..))) {
        return ColVec::General(Attr::None, Arc::new(atoms));
    }
    ColVec::from_atoms(atoms)
}

/// Merge `k` sorted `Flip`s in `O(N log k)` by `specs` (`(col_idx, desc)`), stopping early at `limit` rows if given.
/// Empty `Flip`s contribute nothing (not even untyped empty columns); any unsorted input part is sorted locally first.
pub fn merge_sorted_flips(parts: Vec<Flip>, specs: &[(usize, bool)], limit: Option<usize>) -> KResult<Flip> {
    use std::cmp::Reverse;
    use std::collections::BinaryHeap;

    if parts.is_empty() {
        return Err(KError::new("cluster", "no shard answered"));
    }
    let mut first_empty: Option<Flip> = None;
    let mut non_empty: Vec<Flip> = Vec::with_capacity(parts.len());
    for p in parts {
        if p.nrows() == 0 {
            if first_empty.is_none() {
                first_empty = Some(p);
            }
        } else {
            if let Some(first) = non_empty.first() {
                if p.cols != first.cols {
                    return Err(KError::new("mismatch", "the shards returned different columns"));
                }
            }
            non_empty.push(p);
        }
    }
    let Some(first) = non_empty.first() else {
        return Ok(first_empty.unwrap());
    };
    if limit == Some(0) {
        return Ok(first.take(0));
    }

    for part in &mut non_empty {
        let n = part.nrows();
        if n > 1 && !specs.is_empty() {
            let scols: Vec<(SortCol<'_>, bool)> = specs
                .iter()
                .map(|&(ci, desc)| (SortCol::new_unranked(&part.vals[ci]), desc))
                .collect();
            let is_sorted = (1..n).all(|r| {
                for (sc, desc) in &scols {
                    let ord = sc.cmp(r - 1, r);
                    if ord != Ordering::Equal {
                        return if *desc { ord == Ordering::Greater } else { ord == Ordering::Less };
                    }
                }
                true
            });
            if !is_sorted {
                let local_specs: Vec<(&ColVec, bool)> = specs.iter().map(|&(ci, d)| (&part.vals[ci], d)).collect();
                let idx = order_rows(&local_specs, n, limit);
                *part = part.gather(&idx);
            }
        }
    }

    if non_empty.len() == 1 {
        let mut only = non_empty.pop().unwrap();
        if let Some(k) = limit.filter(|&k| k < only.nrows()) {
            only = only.take(k as i64);
        }
        return Ok(only);
    }

    let total_avail: usize = non_empty.iter().map(Flip::nrows).sum();
    let target = limit.map_or(total_avail, |k| k.min(total_avail));
    let mut spans: Vec<(u32, u32, u32)> = Vec::new();

    if specs.is_empty() {
        let mut rem = target;
        for (p, part) in non_empty.iter().enumerate() {
            let take = rem.min(part.nrows());
            if take > 0 {
                spans.push((p as u32, 0, take as u32));
                rem -= take;
            }
            if rem == 0 {
                break;
            }
        }
    } else if specs.len() == 1 && !specs[0].1 && non_empty.iter().all(|p| matches!(p.vals[specs[0].0].plain(), ColVec::Long(..) | ColVec::Timestamp(..) | ColVec::Timespan(..))) {
        let ci = specs[0].0;
        let slices: Vec<&[i64]> = non_empty
            .iter()
            .map(|p| match p.vals[ci].plain() {
                ColVec::Long(_, xs) | ColVec::Timestamp(_, xs) | ColVec::Timespan(_, xs) => xs.as_slice(),
                _ => unreachable!(),
            })
            .collect();
        let mut heap: BinaryHeap<Reverse<(i64, u32, u32)>> = slices
            .iter()
            .enumerate()
            .map(|(p, xs)| Reverse((xs[0], p as u32, 0u32)))
            .collect();
        let mut emitted = 0usize;
        while emitted < target {
            let Some(Reverse((_, p, start))) = heap.pop() else { break };
            let xs = slices[p as usize];
            let max_end = (start as usize + (target - emitted)).min(xs.len());
            let mut end = start as usize + 1;
            if let Some(&Reverse((next_val, next_p, _))) = heap.peek() {
                while end < max_end && (xs[end] < next_val || (xs[end] == next_val && p < next_p)) {
                    end += 1;
                }
            } else {
                end = max_end;
            }
            spans.push((p, start, end as u32));
            emitted += end - start as usize;
            if end < xs.len() && emitted < target {
                heap.push(Reverse((xs[end], p, end as u32)));
            }
        }
    } else {
        struct MergeEntry<'a> {
            part: u32,
            row: u32,
            cols: &'a [Vec<(SortCol<'a>, &'a ColVec, bool)>],
        }
        impl PartialEq for MergeEntry<'_> {
            fn eq(&self, other: &Self) -> bool {
                self.part == other.part && self.row == other.row
            }
        }
        impl Eq for MergeEntry<'_> {}
        impl Ord for MergeEntry<'_> {
            #[inline]
            fn cmp(&self, other: &Self) -> Ordering {
                if self.part == other.part && self.row == other.row {
                    return Ordering::Equal;
                }
                let ca = &self.cols[self.part as usize];
                let cb = &self.cols[other.part as usize];
                let (ra, rb) = (self.row as usize, other.row as usize);
                for ((sa, raw_a, desc), (sb, raw_b, _)) in ca.iter().zip(cb) {
                    let ord = sa.cmp_between(ra, raw_a, sb, rb, raw_b);
                    if ord != Ordering::Equal {
                        return if *desc { ord } else { ord.reverse() };
                    }
                }
                other.part.cmp(&self.part).then_with(|| other.row.cmp(&self.row))
            }
        }
        impl PartialOrd for MergeEntry<'_> {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }

        let cols: Vec<Vec<(SortCol<'_>, &ColVec, bool)>> = non_empty
            .iter()
            .map(|p| {
                specs
                    .iter()
                    .map(|&(ci, desc)| (SortCol::new_unranked(&p.vals[ci]), &p.vals[ci], desc))
                    .collect()
            })
            .collect();
        let mut heap: BinaryHeap<MergeEntry<'_>> = (0..non_empty.len() as u32)
            .map(|part| MergeEntry { part, row: 0, cols: &cols })
            .collect();
        let mut emitted = 0usize;
        while emitted < target {
            let Some(top) = heap.pop() else { break };
            let (p, r) = (top.part, top.row);
            if let Some(last) = spans.last_mut().filter(|l| l.0 == p && l.2 == r) {
                last.2 = r + 1;
            } else {
                spans.push((p, r, r + 1));
            }
            emitted += 1;
            if (r as usize + 1) < non_empty[p as usize].nrows() && emitted < target {
                heap.push(MergeEntry { part: p, row: r + 1, cols: &cols });
            }
        }
    }

    let ncols = non_empty[0].ncols();
    let out_cols = non_empty[0].cols.clone();
    let out_vals: Vec<ColVec> = (0..ncols).map(|ci| gather_spans_col(&non_empty, ci, &spans, target)).collect();
    Flip::new(out_cols, out_vals)
}

/// Stable row order for `specs` (`(col, desc)` from most significant to least), optionally truncated to `top_k`.
pub(crate) fn order_rows(specs: &[(&ColVec, bool)], nrows: usize, top_k: Option<usize>) -> Vec<usize> {
    if nrows == 0 || top_k == Some(0) {
        return Vec::new();
    }
    if specs.is_empty() {
        return (0..top_k.map_or(nrows, |k| k.min(nrows))).collect();
    }
    let cols: Vec<(SortCol<'_>, bool)> = specs.iter().map(|&(c, d)| (SortCol::new(c), d)).collect();
    let multi_cmp = |a: usize, b: usize| -> Ordering {
        for (col, desc) in &cols {
            let ord = col.cmp(a, b);
            if ord != Ordering::Equal {
                return if *desc { ord.reverse() } else { ord };
            }
        }
        Ordering::Equal
    };
    let mut idx: Vec<usize> = (0..nrows).collect();
    if let Some(k) = top_k.filter(|&k| k < nrows) {
        let total_cmp = |&a: &usize, &b: &usize| multi_cmp(a, b).then_with(|| a.cmp(&b));
        idx.select_nth_unstable_by(k - 1, total_cmp);
        idx[..k].sort_unstable_by(total_cmp);
        idx.truncate(k);
        return idx;
    }
    let use_par = par::split(nrows);
    macro_rules! sort1 {
        ($cmp:expr) => {
            if use_par { idx.par_sort_by($cmp) } else { idx.sort_by($cmp) }
        };
    }
    if let [(col, desc)] = cols.as_slice() {
        let desc = *desc;
        match col {
            SortCol::I64(xs) => sort1!(|&a, &b| if desc { xs[b].cmp(&xs[a]) } else { xs[a].cmp(&xs[b]) }),
            SortCol::I32(xs) => sort1!(|&a, &b| if desc { xs[b].cmp(&xs[a]) } else { xs[a].cmp(&xs[b]) }),
            SortCol::I16(xs) => sort1!(|&a, &b| if desc { xs[b].cmp(&xs[a]) } else { xs[a].cmp(&xs[b]) }),
            SortCol::U8(xs) => sort1!(|&a, &b| if desc { xs[b].cmp(&xs[a]) } else { xs[a].cmp(&xs[b]) }),
            SortCol::Bool(xs) => sort1!(|&a, &b| if desc { xs.get(b).cmp(&xs.get(a)) } else { xs.get(a).cmp(&xs.get(b)) }),
            SortCol::SymRanked(r) => sort1!(|&a, &b| if desc { r[b].cmp(&r[a]) } else { r[a].cmp(&r[b]) }),
            SortCol::SymRaw(xs) => sort1!(|&a, &b| if desc { xs[b].cmp(&xs[a]) } else { xs[a].cmp(&xs[b]) }),
            _ => sort1!(|&a, &b| multi_cmp(a, b)),
        }
    } else {
        sort1!(|&a, &b| multi_cmp(a, b));
    }
    idx
}

pub fn iasc_indices(cv: &ColVec, desc: bool) -> Vec<usize> {
    order_rows(&[(cv, desc)], cv.len(), None)
}

fn iasc_op(x: &K, desc: bool) -> KResult<K> {
    match x {
        K::Vector(cv) => {
            let idx: Vec<i64> = iasc_indices(cv, desc).into_iter().map(|i| i as i64).collect();
            Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(idx))))
        }
        K::Dict(d) => {
            let K::Vector(v) = &*d.vals else {
                return Err(KError::ty("iasc/idesc on dict requires vector values"));
            };
            let idx = iasc_indices(v, desc);
            let K::Vector(kv) = &*d.keys else {
                return Err(KError::ty("iasc/idesc on dict requires vector keys"));
            };
            Ok(K::Vector(kv.gather(&idx)))
        }
        _ => Err(KError::ty("iasc/idesc requires vector or dictionary")),
    }
}

fn sort_op(x: &K, desc: bool) -> KResult<K> {
    match x {
        K::Vector(cv) => {
            let idx = iasc_indices(cv, desc);
            let mut sorted = cv.gather(&idx);
            if !desc {
                sorted.set_attr_unchecked(Attr::Sorted);
            }
            Ok(K::Vector(sorted))
        }
        K::Dict(d) => {
            let K::Vector(v) = &*d.vals else {
                return Err(KError::ty("asc/desc on dict requires vector values"));
            };
            let idx = iasc_indices(v, desc);
            let K::Vector(kv) = &*d.keys else {
                return Err(KError::ty("asc/desc on dict requires vector keys"));
            };
            let mut sv = v.gather(&idx);
            if !desc {
                sv.set_attr_unchecked(Attr::Sorted);
            }
            Ok(K::Dict(Arc::new(Dict {
                keys: Box::new(K::Vector(kv.gather(&idx))),
                vals: Box::new(K::Vector(sv)),
            })))
        }
        _ => Err(KError::ty("asc/desc requires vector or dictionary")),
    }
}

pub fn raze_op(x: &K) -> KResult<K> {
    let K::Vector(ColVec::General(_, items)) = x else {
        return Ok(x.clone());
    };
    if items.is_empty() {
        return Ok(x.clone());
    }
    let mut acc: Option<K> = None;
    for item in items.iter() {
        acc = Some(match acc {
            None => {
                if item.is_atom() {
                    enlist_op(item)
                } else {
                    item.clone()
                }
            }
            Some(prev) => concat_k(&prev, item)?,
        });
    }
    Ok(acc.unwrap_or_else(|| K::Vector(ColVec::General(Attr::None, Arc::new(vec![])))))
}

fn string_op(x: &K) -> KResult<K> {
    if let Some(parts) = over_parts(x, &string_op) {
        parts
    } else if x.is_atom() {
        let s = x.cell_text();
        Ok(K::string(&s))
    } else if let K::Vector(ColVec::Char(_, _)) = x {
        // In kdb+, `string "abc"` applies per character -> `("a";"b";"c")` (or general list of 1-char strings)
        if let K::Vector(ColVec::Char(_, bs)) = x {
            let items: Vec<K> = bs
                .iter()
                .map(|&b| K::Vector(ColVec::Char(Attr::None, Arc::new(vec![b]))))
                .collect();
            Ok(K::Vector(ColVec::General(Attr::None, Arc::new(items))))
        } else {
            unreachable!()
        }
    } else if let K::Vector(cv) = x {
        let items: Vec<K> = (0..cv.len()).map(|i| K::string(&cv.get_atom(i).cell_text())).collect();
        Ok(K::Vector(ColVec::General(Attr::None, Arc::new(items))))
    } else {
        Ok(K::string(&x.q_repr()))
    }
}

fn str_transform(x: &K, f: &dyn Fn(&str) -> String) -> KResult<K> {
    match x {
        K::Char(c) => {
            let s = f(&(*c as char).to_string());
            Ok(K::Char(s.as_bytes().first().copied().unwrap_or(b' ')))
        }
        K::Sym(s) => Ok(K::Sym(intern(&f(resolve(*s))))),
        K::Vector(ColVec::Char(_, bs)) => {
            let s = f(&String::from_utf8_lossy(bs));
            Ok(K::string(&s))
        }
        K::Vector(ColVec::Sym(_, xs)) => {
            let out: Vec<SymId> = xs.iter().map(|&s| intern(&f(resolve(s)))).collect();
            Ok(K::Vector(ColVec::Sym(Attr::None, Arc::new(out))))
        }
        K::Vector(ColVec::Strings(_, s)) => {
            let made: Vec<String> = s.iter().map(|b| f(&String::from_utf8_lossy(b))).collect();
            Ok(K::Vector(ColVec::of_strings(Attr::None, made.iter().map(String::as_bytes).collect())))
        }
        K::Vector(ColVec::General(_, xs)) => {
            let items: KResult<Vec<K>> = xs.iter().map(|e| str_transform(e, f)).collect();
            Ok(K::Vector(ColVec::General(Attr::None, Arc::new(items?))))
        }
        _ => Err(KError::ty("string case/trim operation requires char, string, or symbol")),
    }
}

// ----- Vector Aggregations & Running / Moving Windows -----------------------

/// The sum of the non-null values; integer overflow wraps, as in q.
fn wrapping_total(xs: &[i64]) -> i64 {
    let total = |xs: &[i64]| xs.iter().filter(|&&v| v != NULL_LONG).fold(0i64, |a, &v| a.wrapping_add(v));
    par::pieces(xs, total).into_iter().fold(0, i64::wrapping_add)
}

fn float_total(xs: &[f64]) -> f64 {
    par::pieces(xs, float_part).into_iter().sum()
}

/// The sum of the non-null values of one piece of a list that `float_total` adds up.
pub(crate) fn float_part(piece: &[f64]) -> f64 {
    piece.iter().filter(|v| !v.is_nan()).copied().sum()
}

pub fn sum_op(x: &K) -> KResult<K> {
    if x.is_atom() {
        return Ok(x.clone());
    }
    let K::Vector(cv) = x else {
        return Err(KError::ty("sum requires vector"));
    };
    match cv {
        ColVec::Bool(_, xs) => Ok(K::Long(xs.count_ones() as i64)),
        ColVec::Byte(_, xs) => Ok(K::Long(xs.iter().map(|&v| v as i64).sum())),
        ColVec::Short(_, xs) => Ok(K::Long(xs.iter().filter(|&&v| v != NULL_SHORT).map(|&v| v as i64).sum())),
        ColVec::Int(_, xs) => Ok(K::Long(xs.iter().filter(|&&v| v != NULL_INT).map(|&v| v as i64).sum())),
        ColVec::Long(_, xs) => Ok(K::Long(wrapping_total(xs))),
        ColVec::Timespan(_, xs) => Ok(K::Timespan(wrapping_total(xs))),
        ColVec::Real(_, xs) => Ok(K::Float(xs.iter().filter(|v| !v.is_nan()).map(|&v| v as f64).sum())),
        ColVec::Float(_, xs) => Ok(K::Float(float_total(xs))),
        ColVec::General(_, xs) if xs.is_empty() => Ok(K::Long(0)),
        ColVec::General(_, xs) => {
            let mut acc = xs[0].clone();
            for e in &xs[1..] {
                acc = eval_binary_prim("+", &acc, e)?;
            }
            Ok(acc)
        }
        _ => Err(KError::ty(format!("sum not supported on {}", cv.type_name()))),
    }
}

fn prd_op(x: &K) -> KResult<K> {
    if let K::Vector(ColVec::General(_, items)) = x {
        return items.iter().try_fold(K::Long(1), |a, b| arith_op(&a, b, ArithOp::Mul));
    }
    if x.is_atom() {
        return Ok(x.clone());
    }
    let K::Vector(cv) = x else {
        return Err(KError::ty("prd requires vector"));
    };
    if let Some(is) = cv.as_i64_vec() {
        Ok(K::Long(is.into_iter().filter(|&v| v != NULL_LONG).fold(1, i64::wrapping_mul)))
    } else if let Some(fs) = cv.as_f64_vec() {
        Ok(K::Float(fs.into_iter().filter(|v| !v.is_nan()).product()))
    } else {
        Err(KError::ty("prd requires numeric vector"))
    }
}

pub fn minmax_op(x: &K, is_min: bool) -> KResult<K> {
    match x {
        K::Dict(d) => return minmax_op(&d.vals, is_min),
        K::Table(t) => {
            let best: KResult<Vec<K>> = t.vals.iter().map(|c| minmax_op(&K::Vector(c.clone()), is_min)).collect();
            let keys = Box::new(K::Vector(ColVec::Sym(Attr::None, Arc::new(t.cols.clone()))));
            return Ok(K::Dict(Arc::new(Dict { keys, vals: Box::new(K::Vector(ColVec::from_atoms(best?))) })));
        }
        _ => {}
    }
    if x.is_atom() {
        return Ok(x.clone());
    }
    let K::Vector(cv) = x else {
        return Err(KError::ty("min/max requires vector"));
    };
    // the first of the values that none beats, in a typed loop for numbers and times
    macro_rules! extreme {
        ($variant:ident, $xs:expr, $is_null:expr) => {{
            let better = |a, b| if (is_min && b < a) || (!is_min && b > a) { b } else { a };
            let of = |p: &[_]| p.iter().copied().filter(|v| !$is_null(v)).reduce(better);
            par::pieces($xs, of).into_iter().flatten().reduce(better).map(K::$variant)
        }};
    }
    let best: Option<K> = match cv {
        ColVec::Short(_, xs) => extreme!(Short, xs, |v: &i16| *v == NULL_SHORT),
        ColVec::Int(_, xs) => extreme!(Int, xs, |v: &i32| *v == NULL_INT),
        ColVec::Long(_, xs) => extreme!(Long, xs, |v: &i64| *v == NULL_LONG),
        ColVec::Float(_, xs) => extreme!(Float, xs, |v: &f64| v.is_nan()),
        ColVec::Date(_, xs) => extreme!(Date, xs, |v: &i32| *v == NULL_INT),
        ColVec::Time(_, xs) => extreme!(Time, xs, |v: &i32| *v == NULL_INT),
        ColVec::Timestamp(_, xs) => extreme!(Timestamp, xs, |v: &i64| *v == NULL_LONG),
        ColVec::Timespan(_, xs) => extreme!(Timespan, xs, |v: &i64| *v == NULL_LONG),
        _ => (0..cv.len()).map(|i| cv.get_atom(i)).filter(|a| !a.is_null()).reduce(|cur, a| {
            let cmp = a.k_cmp(&cur);
            if (is_min && cmp == Ordering::Less) || (!is_min && cmp == Ordering::Greater) {
                a
            } else {
                cur
            }
        }),
    };
    Ok(best.unwrap_or_else(|| match cv {
        ColVec::Bool(_, _) => K::Bool(is_min),
        ColVec::Long(_, _) => K::Long(if is_min { INF_LONG } else { NINF_LONG }),
        ColVec::Int(_, _) => K::Int(if is_min { INF_INT } else { NINF_INT }),
        ColVec::Float(_, _) => K::Float(if is_min { f64::INFINITY } else { f64::NEG_INFINITY }),
        _ => cv.null_atom(),
    }))
}

pub fn avg_op(x: &K) -> KResult<K> {
    if matches!(x, K::Vector(ColVec::General(..))) {
        return float_arith_op(&sum_op(x)?, &K::Long(x.count() as i64), |a, b| a / b);
    }
    if x.is_atom() {
        return Ok(K::Float(x.as_f64()?));
    }
    let K::Vector(cv) = x else {
        return Err(KError::ty("avg requires vector"));
    };
    if cv.is_empty() && matches!(cv, ColVec::General(_, _)) {
        return Ok(K::Float(f64::NAN));
    }
    let fs = cv.as_f64_vec().ok_or_else(|| KError::ty("avg requires numeric vector"))?;
    let n: usize = par::pieces(&fs, |p| p.iter().filter(|v| !v.is_nan()).count()).into_iter().sum();
    let s = float_total(&fs);
    Ok(K::Float(if n == 0 { f64::NAN } else { s / (n as f64) }))
}

fn med_op(x: &K) -> KResult<K> {
    if x.is_atom() {
        return Ok(K::Float(x.as_f64()?));
    }
    let K::Vector(cv) = x else {
        return Err(KError::ty("med requires vector"));
    };
    let mut fs: Vec<f64> = cv
        .as_f64_vec()
        .ok_or_else(|| KError::ty("med requires numeric vector"))?
        .into_iter()
        .filter(|v| !v.is_nan())
        .collect();
    if fs.is_empty() {
        return Ok(K::Float(f64::NAN));
    }
    fs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
    let m = fs.len() / 2;
    let med = if fs.len() % 2 == 1 { fs[m] } else { 0.5 * (fs[m - 1] + fs[m]) };
    Ok(K::Float(med))
}

fn var_op(x: &K, sample: bool, sqrt_out: bool) -> KResult<K> {
    if x.is_atom() {
        return Ok(K::Float(if sample { f64::NAN } else { 0.0 }));
    }
    let K::Vector(cv) = x else {
        return Err(KError::ty("var/dev requires vector"));
    };
    let vals: Vec<f64> = cv
        .as_f64_vec()
        .ok_or_else(|| KError::ty("var/dev requires numeric vector"))?
        .into_iter()
        .filter(|v| !v.is_nan())
        .collect();
    let n = vals.len();
    if n == 0 || (sample && n < 2) {
        return Ok(K::Float(f64::NAN));
    }
    let mean = vals.iter().sum::<f64>() / (n as f64);
    let ss: f64 = vals.iter().map(|v| (v - mean) * (v - mean)).sum();
    let denom = if sample { (n - 1) as f64 } else { n as f64 };
    let v = ss / denom;
    Ok(K::Float(if sqrt_out { v.sqrt() } else { v }))
}

fn running_sum(x: &K) -> KResult<K> {
    let K::Vector(cv) = x else { return Ok(x.clone()) };
    if matches!(cv, ColVec::Float(_, _) | ColVec::Real(_, _)) {
        let fs = floats(cv).unwrap();
        let mut s = 0.0;
        let out: Vec<f64> = fs.iter().map(|&v| { if !v.is_nan() { s += v; } s }).collect();
        Ok(K::Vector(ColVec::Float(Attr::None, Arc::new(out))))
    } else if let Some(is) = longs(cv) {
        let mut s = 0i64;
        let out: Vec<i64> = is.iter().map(|&v| { if v != NULL_LONG { s = s.wrapping_add(v); } s }).collect();
        Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(out))))
    } else {
        Err(KError::ty("sums requires numeric vector"))
    }
}

fn running_prd(x: &K) -> KResult<K> {
    let K::Vector(cv) = x else { return Ok(x.clone()) };
    if matches!(cv, ColVec::Float(_, _) | ColVec::Real(_, _)) {
        let fs = cv.as_f64_vec().unwrap();
        let mut p = 1.0;
        let out: Vec<f64> = fs.into_iter().map(|v| { if !v.is_nan() { p *= v; } p }).collect();
        Ok(K::Vector(ColVec::Float(Attr::None, Arc::new(out))))
    } else if let Some(is) = cv.as_i64_vec() {
        let mut p = 1i64;
        let out: Vec<i64> = is.into_iter().map(|v| { if v != NULL_LONG { p = p.wrapping_mul(v); } p }).collect();
        Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(out))))
    } else {
        Err(KError::ty("prds requires numeric vector"))
    }
}

fn running_minmax(x: &K, is_min: bool) -> KResult<K> {
    let K::Vector(cv) = x else { return Ok(x.clone()) };
    if let Some(done) = typed::along(cv, if is_min { Along::Mins } else { Along::Maxs }) {
        return Ok(K::Vector(done));
    }
    let mut out = Vec::with_capacity(cv.len());
    let mut cur: Option<K> = None;
    for i in 0..cv.len() {
        let a = cv.get_atom(i);
        if !a.is_null() {
            cur = Some(match cur {
                None => a,
                Some(prev) => {
                    let cmp = a.k_cmp(&prev);
                    if (is_min && cmp == Ordering::Less) || (!is_min && cmp == Ordering::Greater) { a } else { prev }
                }
            });
        }
        out.push(cur.clone().unwrap_or_else(|| cv.null_atom()));
    }
    Ok(K::Vector(ColVec::from_atoms(out)))
}

fn running_avg(x: &K) -> KResult<K> {
    let K::Vector(cv) = x else { return avg_op(x) };
    let fs = cv.as_f64_vec().ok_or_else(|| KError::ty("avgs requires numeric vector"))?;
    let mut s = 0.0;
    let mut n = 0usize;
    let out: Vec<f64> = fs
        .into_iter()
        .map(|v| {
            if !v.is_nan() {
                s += v;
                n += 1;
            }
            if n == 0 { f64::NAN } else { s / (n as f64) }
        })
        .collect();
    Ok(K::Vector(ColVec::Float(Attr::None, Arc::new(out))))
}

fn deltas_op(x: &K) -> KResult<K> {
    if let K::Vector(ColVec::General(_, items)) = x {
        let apart = |i: usize| if i == 0 { Ok(items[0].clone()) } else { arith_op(&items[i], &items[i - 1], ArithOp::Sub) };
        return Ok(K::Vector(ColVec::from_atoms((0..items.len()).map(apart).collect::<KResult<_>>()?)));
    }
    let K::Vector(cv) = x else { return Ok(x.clone()) };
    if matches!(cv, ColVec::Float(_, _) | ColVec::Real(_, _)) {
        let fs = floats(cv).unwrap();
        Ok(float_vec(par::tabulate(fs.len(), |i| if i == 0 { fs[0] } else { fs[i] - fs[i - 1] })))
    } else if let Some(is) = longs(cv) {
        let apart = |i: usize| match i {
            0 => is[0],
            _ if is[i] == NULL_LONG || is[i - 1] == NULL_LONG => NULL_LONG,
            _ => is[i].wrapping_sub(is[i - 1]),
        };
        Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(par::tabulate(is.len(), apart)))))
    } else {
        Err(KError::ty("deltas requires numeric vector"))
    }
}

fn ratios_op(x: &K) -> KResult<K> {
    let K::Vector(cv) = x else { return Ok(x.clone()) };
    let fs = cv.as_f64_vec().ok_or_else(|| KError::ty("ratios requires numeric vector"))?;
    let mut out = Vec::with_capacity(fs.len());
    for i in 0..fs.len() {
        out.push(if i == 0 { fs[0] } else { fs[i] / fs[i - 1] });
    }
    Ok(K::Vector(ColVec::Float(Attr::None, Arc::new(out))))
}

fn differ_op(x: &K) -> KResult<K> {
    let K::Vector(cv) = x else { return Ok(K::Bool(true)) };
    // (items other than floating point ones are alike when their bits are)
    Ok(bool_vec(match cv.key_bits().filter(|_| !is_float(cv)) {
        Some(bits) => Bools::from_fn(cv.len(), |i| i == 0 || bits[i] != bits[i - 1]),
        None => Bools::from_fn(cv.len(), |i| i == 0 || cv.get_atom(i) != cv.get_atom(i - 1)),
    }))
}

fn shift_op(x: &K, delta: isize) -> KResult<K> {
    let K::Vector(cv) = x else { return Ok(K::Null) };
    if let Some(done) = typed::along(cv, if delta < 0 { Along::Prev } else { Along::Next }) {
        return Ok(K::Vector(done));
    }
    let len = cv.len() as isize;
    let idx: Vec<i64> = (0..len)
        .map(|i| {
            let j = i + delta;
            if j < 0 || j >= len { -1 } else { j as i64 }
        })
        .collect();
    Ok(K::Vector(cv.gather_signed(&idx)))
}

fn fills_op(x: &K) -> KResult<K> {
    let K::Vector(cv) = x else { return Ok(x.clone()) };
    if let Some(done) = typed::along(cv, Along::Fills) {
        return Ok(K::Vector(done));
    }
    let mut out = Vec::with_capacity(cv.len());
    let mut last = cv.null_atom();
    for i in 0..cv.len() {
        let a = cv.get_atom(i);
        if !a.is_null() {
            last = a.clone();
            out.push(a);
        } else {
            out.push(last.clone());
        }
    }
    Ok(K::Vector(ColVec::from_atoms(out)))
}

/// The type letter of a column: upper case for a column of lists of one type.
pub fn column_letter(column: &ColVec) -> char {
    if let ColVec::General(_, items) = column {
        if let Some(K::Vector(v)) = items.first() {
            if !matches!(v, ColVec::General(..)) && items.iter().all(|i| i.type_num() == v.type_num()) {
                return v.meta_type_char().to_ascii_uppercase();
            }
        }
    }
    column.meta_type_char()
}

pub fn meta_op(x: &K) -> KResult<K> {
    let (all_cols, all_vals, key_count) = match x {
        K::Table(t) => (t.cols.clone(), t.vals.clone(), 0usize),
        K::KeyedTable(kt) => {
            let f = kt.unkey();
            (f.cols, f.vals, kt.keys.ncols())
        }
        _ => return Err(KError::ty("meta requires a table")),
    };
    let mut t_chars = Vec::with_capacity(all_cols.len());
    let mut f_syms = Vec::with_capacity(all_cols.len());
    let mut a_syms = Vec::with_capacity(all_cols.len());
    for cv in &all_vals {
        t_chars.push(column_letter(cv) as u8);
        f_syms.push(match cv {
            ColVec::Enum(tag, _) if tag.source != Source::List => tag.domain,
            _ => SymId::EMPTY,
        });
        a_syms.push(cv.attr().char().map(|c| intern(&c.to_string())).unwrap_or(SymId::EMPTY));
    }
    let _ = key_count;
    let keys = Flip {
        cols: vec![intern("c")],
        vals: vec![ColVec::Sym(Attr::None, Arc::new(all_cols))],
    };
    let vals = Flip {
        cols: vec![intern("t"), intern("f"), intern("a")],
        vals: vec![
            ColVec::Char(Attr::None, Arc::new(t_chars)),
            ColVec::Sym(Attr::None, Arc::new(f_syms)),
            ColVec::Sym(Attr::None, Arc::new(a_syms)),
        ],
    };
    Ok(K::KeyedTable(Arc::new(KeyedTable::from_flips(keys, vals))))
}

/// The foreign keys of a table: a dictionary from each such column to its keyed table.
fn fkeys_op(x: &K) -> KResult<K> {
    let table = match x {
        K::Table(t) => (**t).clone(),
        K::KeyedTable(t) => t.unkey(),
        _ => return Err(KError::ty("fkeys requires a table")),
    };
    let keys = table.cols.iter().zip(&table.vals).filter_map(|(&name, column)| match column {
        ColVec::Enum(tag, _) if tag.source == Source::Keys => Some((name, tag.domain)),
        _ => None,
    });
    let (names, domains): (Vec<SymId>, Vec<SymId>) = keys.unzip();
    let list = |s| Box::new(K::Vector(ColVec::Sym(Attr::None, Arc::new(s))));
    Ok(K::Dict(Arc::new(Dict { keys: list(names), vals: list(domains) })))
}

fn ungroup_op(x: &K) -> KResult<K> {
    let f = match x {
        K::Table(t) => (**t).clone(),
        K::KeyedTable(kt) => kt.unkey(),
        _ => return Err(KError::ty("ungroup expects table")),
    };
    let mut total_rows = 0usize;
    let mut row_counts = Vec::with_capacity(f.nrows());
    for r in 0..f.nrows() {
        let mut rlen = 1usize;
        for c in &f.vals {
            if let K::Vector(v) = c.get_atom(r) {
                if !matches!(v, ColVec::Char(_, _)) {
                    rlen = v.len();
                    break;
                }
            }
        }
        row_counts.push(rlen);
        total_rows += rlen;
    }
    let mut new_vals = Vec::with_capacity(f.ncols());
    for c in &f.vals {
        let mut atoms = Vec::with_capacity(total_rows);
        for (r, &cnt) in row_counts.iter().enumerate() {
            let cell = c.get_atom(r);
            match cell {
                K::Vector(v) if !matches!(v, ColVec::Char(_, _)) => {
                    for j in 0..cnt {
                        atoms.push(v.get_atom(j));
                    }
                }
                scalar => {
                    for _ in 0..cnt {
                        atoms.push(scalar.clone());
                    }
                }
            }
        }
        new_vals.push(ColVec::from_atoms(atoms));
    }
    Ok(K::Table(Arc::new(Flip::new(f.cols, new_vals)?)))
}

// ----- Binary Primitives ----------------------------------------------------

pub fn eval_binary_prim(op: &str, lhs: &K, rhs: &K) -> KResult<K> {
    let given = binary_given(op, lhs, rhs);
    if matches!(given.0, Cow::Owned(_)) || matches!(given.1, Cow::Owned(_)) {
        return eval_binary_prim(op, &given.0, &given.1);
    }
    // (joining keeps the domain that both sides have)
    let keeps = matches!(op, "#" | "_" | "~" | "sublist" | "rotate" | "!" | "@") || op == "," && lhs.tag() == rhs.tag();
    if !keeps {
        let (a, b) = (lhs.plain(), rhs.plain());
        if matches!(a, Cow::Owned(_)) || matches!(b, Cow::Owned(_)) {
            return eval_binary_prim(op, &a, &b);
        }
    }
    if let Some(result) = builtins::binary(op, lhs, rhs) {
        return result;
    }
    let special = match op {
        "#" => rows::take_or_drop(lhs, rhs, true),
        "_" => rows::take_or_drop(lhs, rhs, false).or_else(|| rows::delete(lhs, rhs)),
        "?" => rows::find(lhs, rhs),
        _ => None,
    };
    if let Some(result) = special {
        return result;
    }
    if let (K::Dict(a), K::Dict(b)) = (lhs, rhs) {
        if a.keys != b.keys && ITEMWISE.contains(&op) {
            return dict_op(op, a, b);
        }
    }
    match op {
        "+" => arith_op(lhs, rhs, ArithOp::Add),
        "-" => arith_op(lhs, rhs, ArithOp::Sub),
        "*" => arith_op(lhs, rhs, ArithOp::Mul),
        "%" => float_arith_op(lhs, rhs, |a, b| a / b),
        "div" => div_mod_op(lhs, rhs, true),
        "mod" => div_mod_op(lhs, rhs, false),
        "xexp" => float_arith_op(lhs, rhs, f64::powf),
        "xlog" => float_arith_op(lhs, rhs, |base, v| v.ln() / base.ln()),
        "&" | "and" => minmax_bin_op(lhs, rhs, true),
        "|" | "or" => minmax_bin_op(lhs, rhs, false),
        "^" => fill_op(lhs, rhs),
        "=" => cmp_op(lhs, rhs, CmpKind::Eq),
        "<>" => cmp_op(lhs, rhs, CmpKind::Ne),
        "<" => cmp_op(lhs, rhs, CmpKind::Lt),
        "<=" => cmp_op(lhs, rhs, CmpKind::Le),
        ">" => cmp_op(lhs, rhs, CmpKind::Gt),
        ">=" => cmp_op(lhs, rhs, CmpKind::Ge),
        "~" => Ok(K::Bool(lhs == rhs)),
        ":" => Ok(rhs.clone()),
        "," => concat_k(lhs, rhs),
        "!" => bang_op(lhs, rhs),
        "#" => take_or_attr_op(lhs, rhs),
        "_" => drop_or_cut_op(lhs, rhs),
        "sublist" => sublist_op(lhs, rhs),
        "cut" => cut_op(lhs, rhs),
        "$" => cast_op(lhs, rhs),
        "?" => find_or_roll_op(lhs, rhs),
        "in" => in_op(lhs, rhs),
        "within" => within_op(lhs, rhs),
        "like" => like_op(lhs, rhs),
        "ss" => ss_op(lhs, rhs),
        "vs" => vs_op(lhs, rhs),
        "sv" => sv_op(lhs, rhs),
        "xbar" => xbar_op(lhs, rhs),
        "xasc" => table_sort_op(lhs, rhs, false),
        "xdesc" => table_sort_op(lhs, rhs, true),
        "xkey" => xkey_op(lhs, rhs),
        "xcol" => xcol_op(lhs, rhs),
        "xcols" => xcols_op(lhs, rhs),
        "xgroup" => xgroup_op(lhs, rhs),
        "mavg" => moving_op(lhs, rhs, Moving::Avg),
        "msum" => moving_op(lhs, rhs, Moving::Sum),
        "mcount" => moving_op(lhs, rhs, Moving::Count),
        "mmin" => moving_op(lhs, rhs, Moving::Min),
        "mmax" => moving_op(lhs, rhs, Moving::Max),
        "mdev" => moving_op(lhs, rhs, Moving::Dev),
        "ema" => ema_op(lhs, rhs),
        "wavg" => weighted_op(lhs, rhs, true),
        "wsum" => weighted_op(lhs, rhs, false),
        "cov" => cov_cor_op(lhs, rhs, false),
        "cor" => cov_cor_op(lhs, rhs, true),
        "bin" => bin_search_op(lhs, rhs, false),
        "binr" => bin_search_op(lhs, rhs, true),
        "inter" => set_op(lhs, rhs, SetOp::Inter),
        "union" => set_op(lhs, rhs, SetOp::Union),
        "except" => set_op(lhs, rhs, SetOp::Except),
        "cross" => cross_op(lhs, rhs),
        "ij" => crate::engine::joins::inner_join(lhs, rhs),
        "lj" => crate::engine::joins::left_join(lhs, rhs),
        "uj" => crate::engine::joins::union_join(lhs, rhs),
        "pj" => crate::engine::joins::plus_join(lhs, rhs),
        "asof" => crate::engine::joins::asof_op(lhs, rhs),
        _ => Err(KError::nyi(format!("unknown binary verb '{op}'"))),
    }
}

/// The verbs that join two dictionaries key by key.
const ITEMWISE: [&str; 17] = ["+", "-", "*", "%", "div", "mod", "xexp", "&", "|", "^", "=", "<>", "<", "<=", ">", ">=", "and"];

/// `a op b` for dictionaries with different keys: the keys of both, in order. A value only one of them has is kept as it
/// is, except by comparisons, which compare it with a null.
fn dict_op(op: &str, a: &Dict, b: &Dict) -> KResult<K> {
    let compares = matches!(op, "=" | "<>" | "<" | "<=" | ">" | ">=");
    let (mut keys, mut at) = (vec![], HashMap::new());
    for (side, d) in [a, b].into_iter().enumerate() {
        for i in 0..d.keys.count() {
            let key = index_k(&d.keys, &[Some(K::Long(i as i64))])?;
            let n = *at.entry(key.hash_key()).or_insert_with(|| {
                keys.push((key, [None, None]));
                keys.len() - 1
            });
            keys[n].1[side].get_or_insert(index_k(&d.vals, &[Some(K::Long(i as i64))])?);
        }
    }
    let null = |v: &K| ColVec::from_atoms(vec![v.clone()]).null_atom();
    let (mut names, mut vals) = (vec![], vec![]);
    for (key, found) in keys {
        names.push(key);
        vals.push(match found {
            [Some(x), Some(y)] => eval_binary_prim(op, &x, &y)?,
            [Some(x), None] if compares => eval_binary_prim(op, &x, &null(&x))?,
            [None, Some(y)] if compares => eval_binary_prim(op, &null(&y), &y)?,
            [x, y] => x.or(y).unwrap_or(K::Null),
        });
    }
    let list = |items| Box::new(K::Vector(ColVec::from_atoms(items)));
    Ok(K::Dict(Arc::new(Dict { keys: list(names), vals: list(vals) })))
}

/// `?[c; a; b]`: item by item, `a`'s where `c` holds and `b`'s elsewhere.
pub fn choose(c: &K, a: &K, b: &K) -> KResult<K> {
    let K::Vector(ColVec::Bool(_, flags)) = c else { return Err(KError::ty("?[c;a;b] needs booleans to choose by")) };
    let item = |x: &K, i: usize| match x {
        K::Vector(v) if v.len() == flags.len() => Ok(v.get_atom(i)),
        K::Vector(_) => Err(KError::length("?[c;a;b] needs lists as long as the booleans")),
        atom => Ok(atom.clone()),
    };
    // two lists, or items, of one simple type are chosen from by a loop of their own
    let list = |x: &K| match x {
        K::Vector(v) => (v.len() == flags.len()).then(|| v.clone()),
        atom => atom.is_atom().then(|| ColVec::from_atoms(vec![atom.clone()])),
    };
    if let Some(done) = list(a).zip(list(b)).filter(|_| !flags.is_empty()).and_then(|(a, b)| typed::select(flags, &a, &b)) {
        return Ok(K::Vector(done));
    }
    let chosen = flags.iter().enumerate().map(|(i, f)| item(if f { a } else { b }, i)).collect::<KResult<_>>()?;
    Ok(K::Vector(ColVec::from_atoms(chosen)))
}

/// Where each of `keys` is among the keys of `d`.
fn key_positions(d: &Dict, keys: &K) -> KResult<Vec<Option<usize>>> {
    let at = |k: &K, i: usize| index_k(k, &[Some(K::Long(i as i64))]);
    let mut held = HashMap::new();
    for i in (0..d.keys.count()).rev() {
        held.insert(at(&d.keys, i)?.hash_key(), i);
    }
    (0..keys.count()).map(|i| Ok(held.get(&at(keys, i)?.hash_key()).copied())).collect()
}

/// `d` without the entries of `keys`.
fn drop_keys(d: &Dict, keys: &K) -> KResult<K> {
    let dropped: HashSet<usize> = key_positions(d, keys)?.into_iter().flatten().collect();
    let kept: Vec<i64> = (0..d.keys.count()).filter(|i| !dropped.contains(i)).map(|i| i as i64).collect();
    let kept = K::Vector(ColVec::Long(Attr::None, Arc::new(kept)));
    let pick = |k: &K| index_k(k, &[Some(kept.clone())]).map(Box::new);
    Ok(K::Dict(Arc::new(Dict { keys: pick(&d.keys)?, vals: pick(&d.vals)? })))
}

#[derive(Clone, Copy)]
enum ArithOp {
    Add,
    Sub,
    Mul,
}

fn arith_atom(a: &K, b: &K, op: ArithOp) -> KResult<K> {
    // Temporal arithmetic (e.g. `date + 5`, `date1 - date2`, `timestamp + timespan`, `time + 1000`)
    match (op, a, b) {
        (ArithOp::Add, K::Date(d), K::Long(n)) | (ArithOp::Add, K::Long(n), K::Date(d)) => {
            return Ok(K::Date(if *d == NULL_INT || *n == NULL_LONG { NULL_INT } else { d.saturating_add(*n as i32) }));
        }
        (ArithOp::Add, K::Date(d), K::Int(n)) | (ArithOp::Add, K::Int(n), K::Date(d)) => {
            return Ok(K::Date(if *d == NULL_INT || *n == NULL_INT { NULL_INT } else { d.saturating_add(*n) }));
        }
        (ArithOp::Sub, K::Date(d), K::Long(n)) => {
            return Ok(K::Date(if *d == NULL_INT || *n == NULL_LONG { NULL_INT } else { d.saturating_sub(*n as i32) }));
        }
        (ArithOp::Sub, K::Date(d), K::Int(n)) => {
            return Ok(K::Date(if *d == NULL_INT || *n == NULL_INT { NULL_INT } else { d.saturating_sub(*n) }));
        }
        (ArithOp::Sub, K::Date(d1), K::Date(d2)) => {
            return Ok(K::Int(if *d1 == NULL_INT || *d2 == NULL_INT { NULL_INT } else { d1.wrapping_sub(*d2) }));
        }
        (ArithOp::Add, K::Timestamp(p), K::Timespan(n)) | (ArithOp::Add, K::Timespan(n), K::Timestamp(p))
        | (ArithOp::Add, K::Timestamp(p), K::Long(n)) | (ArithOp::Add, K::Long(n), K::Timestamp(p)) => {
            return Ok(K::Timestamp(if *p == NULL_LONG || *n == NULL_LONG { NULL_LONG } else { p.saturating_add(*n) }));
        }
        (ArithOp::Sub, K::Timestamp(p1), K::Timestamp(p2)) => {
            return Ok(K::Timespan(if *p1 == NULL_LONG || *p2 == NULL_LONG { NULL_LONG } else { p1.wrapping_sub(*p2) }));
        }
        (ArithOp::Sub, K::Timestamp(p), K::Timespan(n)) | (ArithOp::Sub, K::Timestamp(p), K::Long(n)) => {
            return Ok(K::Timestamp(if *p == NULL_LONG || *n == NULL_LONG { NULL_LONG } else { p.saturating_sub(*n) }));
        }
        // a date with a time of day is a point in time
        (ArithOp::Add, K::Date(_), K::Timespan(_) | K::Time(_)) | (ArithOp::Add, K::Timespan(_) | K::Time(_), K::Date(_)) => {
            let sum = temporal::nanos(a).zip(temporal::nanos(b)).map_or(NULL_LONG, |(x, y)| x.saturating_add(y));
            return Ok(match (a, b) {
                (K::Time(_), _) | (_, K::Time(_)) => temporal::convert(&K::Timestamp(sum), 15),
                _ => K::Timestamp(sum),
            });
        }
        (ArithOp::Add, K::Timespan(x), K::Timespan(y)) => return Ok(K::Timespan(x.saturating_add(*y))),
        (ArithOp::Sub, K::Timespan(x), K::Timespan(y)) => return Ok(K::Timespan(x.saturating_sub(*y))),
        _ => {}
    }
    // a month or a time of day moved by a number keeps its type, and two of one type differ by a number
    let counted = |k: &K| matches!(k, K::Month(_) | K::Minute(_) | K::Second(_) | K::Time(_));
    let integer = |k: &K| matches!(k, K::Bool(_) | K::Byte(_) | K::Short(_) | K::Int(_) | K::Long(_));
    let of = match (op, a, b) {
        (ArithOp::Add | ArithOp::Sub, t, n) if counted(t) && (integer(n) || (matches!(op, ArithOp::Add) && n.type_num() == t.type_num())) => Some(t),
        (ArithOp::Add, n, t) if counted(t) && integer(n) => Some(t),
        (ArithOp::Sub, x, y) if counted(x) && x.type_num() == y.type_num() => Some(&K::Int(0)),
        _ => None,
    };
    if let Some(of) = of {
        let (x, y) = (a.as_i64()?, b.as_i64()?);
        let r = if x == NULL_LONG || y == NULL_LONG { NULL_INT } else if matches!(op, ArithOp::Add) { x.wrapping_add(y) as i32 } else { x.wrapping_sub(y) as i32 };
        return Ok(match of {
            K::Month(_) => K::Month(r),
            K::Minute(_) => K::Minute(r),
            K::Second(_) => K::Second(r),
            K::Time(_) => K::Time(r),
            _ => K::Int(r),
        });
    }

    if matches!(a, K::Float(_) | K::Real(_) | K::Datetime(_)) || matches!(b, K::Float(_) | K::Real(_) | K::Datetime(_)) {
        let fa = a.as_f64()?;
        let fb = b.as_f64()?;
        let r = match op {
            ArithOp::Add => fa + fb,
            ArithOp::Sub => fa - fb,
            ArithOp::Mul => fa * fb,
        };
        Ok(K::Float(r))
    } else {
        let ia = a.as_i64()?;
        let ib = b.as_i64()?;
        let r = match op {
            _ if ia == NULL_LONG || ib == NULL_LONG => NULL_LONG,
            ArithOp::Add => ia.wrapping_add(ib),
            ArithOp::Sub => ia.wrapping_sub(ib),
            ArithOp::Mul => ia.wrapping_mul(ib),
        };
        Ok(whole(r, a, b))
    }
}

fn is_whole(c: &ColVec) -> bool {
    matches!(c, ColVec::Bool(..) | ColVec::Byte(..) | ColVec::Short(..) | ColVec::Int(..) | ColVec::Long(..))
}

fn ints(c: &ColVec) -> Option<Cow<'_, [i64]>> {
    match c {
        ColVec::Long(_, v) => Some(Cow::Borrowed(v.as_slice())),
        other => other.as_i64_vec().map(Cow::Owned),
    }
}

fn arith_op(lhs: &K, rhs: &K, op: ArithOp) -> KResult<K> {
    // Typed loops: floats, whole numbers (bool/byte/short/int/long), and date arithmetic
    match operands(lhs, rhs) {
        Some((ColVec::Float(_, xs), ColVec::Bool(_, bs))) | Some((ColVec::Bool(_, bs), ColVec::Float(_, xs)))
            if matches!(op, ArithOp::Mul) && xs.len() == bs.len() =>
        {
            let out: Vec<f64> = match par::split(xs.len()) {
                false => xs.iter().enumerate().map(|(i, &x)| x * f64::from(u8::from(bs.get(i)))).collect(),
                true => xs.par_iter().enumerate().with_min_len(32_768).map(|(i, &x)| x * f64::from(u8::from(bs.get(i)))).collect(),
            };
            return Ok(float_vec(out));
        }
        Some((a, b)) if is_float(&a) || is_float(&b) => {
            if let (Some(x), Some(y)) = (floats(&a), floats(&b)) {
                return Ok(float_vec(zip(&x, &y, |&x, &y| match op {
                    ArithOp::Add => x + y,
                    ArithOp::Sub => x - y,
                    ArithOp::Mul => x * y,
                })));
            }
        }
        Some((ColVec::Int(_, a), ColVec::Int(_, b))) => {
            let out = zip(&a, &b, |&x, &y| {
                if x == NULL_INT || y == NULL_INT {
                    NULL_INT
                } else {
                    let (xa, xb) = (x as i64, y as i64);
                    (match op {
                        ArithOp::Add => xa.wrapping_add(xb),
                        ArithOp::Sub => xa.wrapping_sub(xb),
                        ArithOp::Mul => xa.wrapping_mul(xb),
                    }) as i32
                }
            });
            return Ok(K::Vector(ColVec::Int(Attr::None, Arc::new(out))));
        }
        Some((a, b)) if is_whole(&a) && is_whole(&b) => {
            if let (Some(x), Some(y)) = (ints(&a), ints(&b)) {
                let step = |&xa: &i64, &xb: &i64| {
                    if xa == NULL_LONG || xb == NULL_LONG {
                        NULL_LONG
                    } else {
                        match op {
                            ArithOp::Add => xa.wrapping_add(xb),
                            ArithOp::Sub => xa.wrapping_sub(xb),
                            ArithOp::Mul => xa.wrapping_mul(xb),
                        }
                    }
                };
                if matches!(a, ColVec::Long(..)) || matches!(b, ColVec::Long(..)) {
                    return Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(zip(&x, &y, step)))));
                }
                let out = zip(&x, &y, |xa, xb| {
                    let r = step(xa, xb);
                    if r == NULL_LONG { NULL_INT } else { r as i32 }
                });
                return Ok(K::Vector(ColVec::Int(Attr::None, Arc::new(out))));
            }
        }
        Some((ColVec::Date(_, d), ColVec::Int(_, n))) | Some((ColVec::Int(_, n), ColVec::Date(_, d)))
            if matches!(op, ArithOp::Add) =>
        {
            let out = zip(&d, &n, |&d, &n| if d == NULL_INT || n == NULL_INT { NULL_INT } else { d.saturating_add(n) });
            return Ok(K::Vector(ColVec::Date(Attr::None, Arc::new(out))));
        }
        Some((ColVec::Date(_, d), ColVec::Long(_, n))) | Some((ColVec::Long(_, n), ColVec::Date(_, d)))
            if matches!(op, ArithOp::Add) =>
        {
            let out = zip(&d, &n, |&d, &n| if d == NULL_INT || n == NULL_LONG { NULL_INT } else { d.saturating_add(n as i32) });
            return Ok(K::Vector(ColVec::Date(Attr::None, Arc::new(out))));
        }
        Some((ColVec::Date(_, d), ColVec::Int(_, n))) if matches!(op, ArithOp::Sub) => {
            let out = zip(&d, &n, |&d, &n| if d == NULL_INT || n == NULL_INT { NULL_INT } else { d.saturating_sub(n) });
            return Ok(K::Vector(ColVec::Date(Attr::None, Arc::new(out))));
        }
        Some((ColVec::Date(_, d), ColVec::Long(_, n))) if matches!(op, ArithOp::Sub) => {
            let out = zip(&d, &n, |&d, &n| if d == NULL_INT || n == NULL_LONG { NULL_INT } else { d.saturating_sub(n as i32) });
            return Ok(K::Vector(ColVec::Date(Attr::None, Arc::new(out))));
        }
        Some((ColVec::Date(_, d1), ColVec::Date(_, d2))) if matches!(op, ArithOp::Sub) => {
            let out = zip(&d1, &d2, |&a, &b| if a == NULL_INT || b == NULL_INT { NULL_INT } else { a.wrapping_sub(b) });
            return Ok(K::Vector(ColVec::Int(Attr::None, Arc::new(out))));
        }
        _ => {}
    }
    if !matches!(op, ArithOp::Mul) {
        if let Some(done) = lists(lhs, rhs).and_then(|(a, b)| typed::time_arithmetic(&a, &b, matches!(op, ArithOp::Add))) {
            return Ok(done);
        }
    }
    broadcast_atoms(lhs, rhs, |a, b| arith_atom(a, b, op))
}

fn float_arith_op(lhs: &K, rhs: &K, f: impl Fn(f64, f64) -> f64 + Copy + Sync) -> KResult<K> {
    if let Some((a, b)) = operands(lhs, rhs) {
        if let (Some(x), Some(y)) = (floats(&a), floats(&b)) {
            return Ok(float_vec(zip(&x, &y, |&x, &y| f(x, y))));
        }
    }
    broadcast_atoms(lhs, rhs, |a, b| Ok(K::Float(f(a.as_f64()?, b.as_f64()?))))
}

/// A whole number from `a` and `b`: an int unless one of them is a long.
fn whole(r: i64, a: &K, b: &K) -> K {
    let small = |k: &K| matches!(k, K::Bool(_) | K::Byte(_) | K::Short(_) | K::Int(_));
    match small(a) && small(b) {
        true => K::Int(if r == NULL_LONG { NULL_INT } else { r as i32 }),
        false => K::Long(r),
    }
}

/// The operands of a verb as two lists (an atom as a list of one) that a loop of their types can take.
fn lists(lhs: &K, rhs: &K) -> Option<(ColVec, ColVec)> {
    operands(lhs, rhs).filter(|(a, b)| !a.is_empty() && !b.is_empty())
}

/// `div` or `mod`, item by item.
fn div_mod_op(lhs: &K, rhs: &K, div: bool) -> KResult<K> {
    match lists(lhs, rhs).and_then(|(a, b)| typed::div_mod(&a, &b, div)) {
        Some(done) => Ok(done),
        None => broadcast_atoms(lhs, rhs, |a, b| div_mod(a, b, div)),
    }
}

/// `x div y` or (`!div`) `x mod y` of longs: null for a null, and for a divisor of 0.
#[inline]
pub(crate) fn divided(x: i64, y: i64, div: bool) -> i64 {
    if x == NULL_LONG || y == NULL_LONG || y == 0 {
        return NULL_LONG;
    }
    let q = x.wrapping_div(y) - i64::from(x.wrapping_rem(y) != 0 && (x < 0) != (y < 0));
    if div { q } else { x.wrapping_sub(y.wrapping_mul(q)) }
}

/// `a div b` (the quotient rounded down) or `a mod b` (what is left, with the sign of `b`).
pub(crate) fn div_mod(a: &K, b: &K, div: bool) -> KResult<K> {
    if matches!(a, K::Float(_) | K::Real(_)) || matches!(b, K::Float(_) | K::Real(_)) {
        let (x, y) = (a.as_f64()?, b.as_f64()?);
        let q = (x / y).floor();
        return Ok(match div {
            true if q.is_finite() => K::Long(q as i64),
            true => K::Long(NULL_LONG),
            false => K::Float(x - y * q),
        });
    }
    let (x, y) = (a.as_i64()?, b.as_i64()?);
    let r = divided(x, y, div);
    if r == NULL_LONG {
        return Ok(whole(NULL_LONG, a, b));
    }
    // (a time of day divided or reduced stays one)
    Ok(match (div, a) {
        (false, K::Date(_) | K::Month(_)) => K::Int(r as i32),
        _ => whole(r, a, b),
    })
}

fn minmax_bin_op(lhs: &K, rhs: &K, is_min: bool) -> KResult<K> {
    match operands(lhs, rhs) {
        Some((ColVec::Bool(_, a), ColVec::Bool(_, b))) => {
            let out = if a.len() == b.len() {
                if is_min { a.bit_and(&b) } else { a.bit_or(&b) }
            } else if b.len() == 1 {
                match (is_min, b.get(0)) {
                    (true, true) | (false, false) => (*a).clone(),
                    (true, false) => Bools::repeat(false, a.len()),
                    (false, true) => Bools::repeat(true, a.len()),
                }
            } else {
                match (is_min, a.get(0)) {
                    (true, true) | (false, false) => (*b).clone(),
                    (true, false) => Bools::repeat(false, b.len()),
                    (false, true) => Bools::repeat(true, b.len()),
                }
            };
            return Ok(bool_vec(out));
        }
        Some((ColVec::Long(_, a), ColVec::Long(_, b))) => {
            let out = zip(&a, &b, |&x, &y| if is_min { x.min(y) } else { x.max(y) });
            return Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(out))));
        }
        Some((ColVec::Int(_, a), ColVec::Int(_, b))) => {
            let out = zip(&a, &b, |&x, &y| if is_min { x.min(y) } else { x.max(y) });
            return Ok(K::Vector(ColVec::Int(Attr::None, Arc::new(out))));
        }
        Some((ColVec::Date(_, a), ColVec::Date(_, b))) => {
            let out = zip(&a, &b, |&x, &y| if is_min { x.min(y) } else { x.max(y) });
            return Ok(K::Vector(ColVec::Date(Attr::None, Arc::new(out))));
        }
        Some((ColVec::Float(_, a), ColVec::Float(_, b))) => {
            let out = zip(&a, &b, |&x, &y| {
                let cmp = cmp_f64(x, y);
                if (is_min && cmp != Ordering::Greater) || (!is_min && cmp != Ordering::Less) { x } else { y }
            });
            return Ok(float_vec(out));
        }
        _ => {}
    }
    broadcast_atoms(lhs, rhs, |a, b| {
        if let (K::Bool(x), K::Bool(y)) = (a, b) {
            return Ok(K::Bool(if is_min { *x && *y } else { *x || *y }));
        }
        let (a, b) = widen(a, b)?;
        let cmp = a.k_cmp(&b);
        Ok(if (is_min && cmp != Ordering::Greater) || (!is_min && cmp != Ordering::Less) { a } else { b })
    })
}

/// Two atoms as the wider of their types, if both are numbers or times of one family.
fn widen(a: &K, b: &K) -> KResult<(K, K)> {
    let numbers = |k: &K| NUMBERS.iter().position(|&n| n.0 == k.type_num().abs());
    Ok(match (numbers(a), numbers(b)) {
        (Some(x), Some(y)) if x < y => (cast_by_name(NUMBERS[y].1, a)?, b.clone()),
        (Some(x), Some(y)) if y < x => (a.clone(), cast_by_name(NUMBERS[x].1, b)?),
        _ => temporal::align(a, b).unwrap_or_else(|| (a.clone(), b.clone())),
    })
}

/// The numeric types, narrowest first.
const NUMBERS: [(i16, &str); 7] = [(1, "boolean"), (4, "byte"), (5, "short"), (6, "int"), (7, "long"), (8, "real"), (9, "float")];

/// Whether two floats are the same within the tolerance comparisons allow.
fn close(x: f64, y: f64) -> bool {
    x == y || (x - y).abs() <= x.abs().max(y.abs()) * (2f64).powi(-43)
}

fn fill_op(lhs: &K, rhs: &K) -> KResult<K> {
    // `lhs ^ rhs`: replace nulls in `rhs` with `lhs`!
    let filled = |t: &Flip| -> KResult<Flip> {
        let column = |c: &ColVec| match fill_op(lhs, &K::Vector(c.clone()))? {
            K::Vector(v) => Ok(v),
            _ => Err(KError::ty("cannot fill a table with this")),
        };
        Flip::new(t.cols.clone(), t.vals.iter().map(column).collect::<KResult<_>>()?)
    };
    match (lhs, rhs) {
        (fill, K::Table(t)) if fill.is_atom() => return Ok(K::Table(Arc::new(filled(t)?))),
        (fill, K::KeyedTable(t)) if fill.is_atom() => {
            return Ok(K::KeyedTable(Arc::new(KeyedTable {
                keys: t.keys.clone(),
                vals: filled(&t.vals)?,
                key_index: t.key_index.clone(),
            })));
        }
        // (an upsert, in which nulls leave values as they are)
        (K::KeyedTable(_), K::KeyedTable(_)) => return crate::engine::joins::union_join(lhs, rhs),
        _ => {}
    }
    if let Some(done) = lists(lhs, rhs).filter(|_| matches!(rhs, K::Vector(_))).and_then(|(fill, v)| fill_lists(fill, v)) {
        return Ok(K::Vector(done));
    }
    broadcast_atoms(lhs, rhs, |fill_val, v| {
        let (fill_val, v) = widen(fill_val, v)?;
        Ok(if v.is_null() { fill_val } else { v })
    })
}

/// `fill ^ v` by a loop, for lists of one simple type, or of numbers (the narrower of which is widened first).
fn fill_lists(fill: ColVec, v: ColVec) -> Option<ColVec> {
    let rank = |c: &ColVec| NUMBERS.iter().position(|n| n.0 == c.type_num());
    let (fill, v) = match (rank(&fill), rank(&v)) {
        (Some(x), Some(y)) if x < y => (typed::cast(NUMBERS[y].1, &fill)?, v),
        (Some(x), Some(y)) if y < x => (fill, typed::cast(NUMBERS[x].1, &v)?),
        _ => (fill, v),
    };
    let Ok(K::Vector(ColVec::Bool(_, nulls))) = unary_null(&K::Vector(v.clone())) else { return None };
    typed::select(&nulls, &fill, &v)
}

#[derive(Clone, Copy)]
enum CmpKind {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

fn cmp_atom(a: &K, b: &K, kind: CmpKind) -> KResult<bool> {
    if matches!(a, K::Sym(_)) != matches!(b, K::Sym(_)) && !matches!(a, K::Null) && !matches!(b, K::Null) {
        return Err(KError::ty("a symbol compares only with a symbol"));
    }
    let floating = |k: &K| matches!(k, K::Float(_) | K::Real(_));
    if (floating(a) || floating(b)) && close(a.as_f64()?, b.as_f64()?) {
        return Ok(matches!(kind, CmpKind::Eq | CmpKind::Le | CmpKind::Ge));
    }
    let res = match kind {
        CmpKind::Eq => match (a, b) {
            (K::Sym(x), K::Sym(y)) => x == y,
            (K::Char(x), K::Char(y)) => x == y,
            (K::Bool(x), K::Bool(y)) => x == y,
            (K::Guid(x), K::Guid(y)) => x == y,
            (K::Date(x), K::Date(y))
            | (K::Month(x), K::Month(y))
            | (K::Time(x), K::Time(y))
            | (K::Second(x), K::Second(y))
            | (K::Minute(x), K::Minute(y)) => x == y,
            (K::Timestamp(x), K::Timestamp(y)) | (K::Timespan(x), K::Timespan(y)) => x == y,
            _ if floating(a) || floating(b) => {
                let fa = a.as_f64()?;
                let fb = b.as_f64()?;
                fa.is_nan() && fb.is_nan()
            }
            _ => {
                if let (Ok(ia), Ok(ib)) = (a.as_i64(), b.as_i64()) {
                    ia == ib
                } else {
                    a == b
                }
            }
        },
        CmpKind::Ne => !cmp_atom(a, b, CmpKind::Eq)?,
        CmpKind::Lt => a.k_cmp(b) == Ordering::Less,
        CmpKind::Le => a.k_cmp(b) != Ordering::Greater,
        CmpKind::Gt => a.k_cmp(b) == Ordering::Greater,
        CmpKind::Ge => a.k_cmp(b) != Ordering::Less,
    };
    Ok(res)
}

/// Compare vectors of one type, or numbers of any, in a typed loop; `None` leaves the operands to the general path.
fn cmp_typed(lhs: &K, rhs: &K, kind: CmpKind) -> Option<Bools> {
    let (a, b) = operands(lhs, rhs)?;
    if let (ColVec::Bool(_, x), ColVec::Bool(_, y)) = (&a, &b) {
        let (xb, yb);
        let (x, y): (&Bools, &Bools) = if x.len() == y.len() {
            (x, y)
        } else if y.len() == 1 {
            yb = Bools::repeat(y.get(0), x.len());
            (x, &yb)
        } else {
            xb = Bools::repeat(x.get(0), y.len());
            (&xb, y)
        };
        return Some(match kind {
            CmpKind::Eq => x.bit_eq(y),
            CmpKind::Ne => x.bit_xor(y),
            CmpKind::Lt => x.not().bit_and(y),
            CmpKind::Le => x.not().bit_or(y),
            CmpKind::Gt => x.bit_and(&y.not()),
            CmpKind::Ge => x.bit_or(&y.not()),
        });
    }
    // whether the comparison holds when the left side is less than, equal to, or greater than the right
    let accept = match kind {
        CmpKind::Eq => [false, true, false],
        CmpKind::Ne => [true, false, true],
        CmpKind::Lt => [true, false, false],
        CmpKind::Le => [true, true, false],
        CmpKind::Gt => [false, false, true],
        CmpKind::Ge => [false, true, true],
    };
    let holds = |o: Ordering| accept[(o as i8 + 1) as usize];
    macro_rules! same_type {
        ($($t:ident)*) => {
            match (&a, &b) {
                $((ColVec::$t(_, x), ColVec::$t(_, y)) => return Some(zip_bools(x, y, |x, y| holds(x.cmp(y)))),)*
                _ => {}
            }
        };
    }
    same_type!(Byte Short Int Long Char Timestamp Month Date Timespan Minute Second Time);
    if let (ColVec::Sym(_, x), ColVec::Sym(_, y)) = (&a, &b) {
        // symbols are ordered by their names, but equality needs no look at them
        return Some(match kind {
            CmpKind::Eq => zip_bools(x, y, |x, y| x == y),
            CmpKind::Ne => zip_bools(x, y, |x, y| x != y),
            _ => zip_bools(x, y, |x, y| holds(x.cmp(y))),
        });
    }
    Some(if is_float(&a) || is_float(&b) {
        // a null sorts before every number; computed without branches, which random data would mispredict
        zip_bools(&floats(&a)?, &floats(&b)?, |&x, &y| {
            let apart = i8::from(x > y) - i8::from(x < y) + i8::from(y.is_nan()) - i8::from(x.is_nan());
            let order = apart * i8::from(!close(x, y));
            accept[(order + 1) as usize]
        })
    } else {
        zip_bools(&a.as_i64_vec()?, &b.as_i64_vec()?, |x, y| holds(x.cmp(y)))
    })
}

fn cmp_op(lhs: &K, rhs: &K, kind: CmpKind) -> KResult<K> {
    if let Some((a, b)) = temporal::align(lhs, rhs) {
        return cmp_op(&a, &b, kind);
    }
    if let Some(out) = cmp_typed(lhs, rhs, kind) {
        return Ok(bool_vec(out));
    }
    // Notice in kdb+: `"abc" = "abd"` compares elementwise (`110b`), NOT string atom equality!
    broadcast_atoms(lhs, rhs, |a, b| Ok(K::Bool(cmp_atom(a, b, kind)?)))
}

// ----- Typed loops over whole vectors ---------------------------------------

/// Both operands as vectors, an atom as one of length 1; `None` for two atoms, other shapes or different lengths.
fn operands(lhs: &K, rhs: &K) -> Option<(ColVec, ColVec)> {
    let one = |k: &K| k.is_atom().then(|| ColVec::from_atoms(vec![k.clone()]));
    match (lhs, rhs) {
        (K::Vector(a), K::Vector(b)) => (a.len() == b.len()).then(|| (a.clone(), b.clone())),
        (K::Vector(a), b) => Some((a.clone(), one(b)?)),
        (a, K::Vector(b)) => Some((one(a)?, b.clone())),
        _ => None,
    }
}

/// `f` of two operands element by element, one of length 1 serving every element of the other.
pub(crate) fn zip<A: Sync, B: Sync, T: Send>(x: &[A], y: &[B], f: impl Fn(&A, &B) -> T + Sync) -> Vec<T> {
    if x.len() == y.len() {
        par::map2(x, y, f)
    } else if y.len() == 1 {
        par::map(x, |x| f(x, &y[0]))
    } else {
        par::map(y, |y| f(&x[0], y))
    }
}

/// `f` of two operands element by element into packed `Bools`, one of length 1 serving every element of the other.
fn zip_bools<A: Sync, B: Sync>(x: &[A], y: &[B], f: impl Fn(&A, &B) -> bool + Sync) -> Bools {
    if x.len() == y.len() {
        par::map2_bools(x, y, f)
    } else if y.len() == 1 {
        par::map_bools(x, |x| f(x, &y[0]))
    } else {
        par::map_bools(y, |y| f(&x[0], y))
    }
}

fn is_float(c: &ColVec) -> bool {
    matches!(c, ColVec::Real(..) | ColVec::Float(..) | ColVec::Datetime(..))
}

/// A numeric or temporal vector as floats, nulls as NaN.
fn floats(c: &ColVec) -> Option<Cow<'_, [f64]>> {
    match c {
        ColVec::Float(_, v) => Some(Cow::Borrowed(v.as_slice())),
        other => other.as_f64_vec().map(Cow::Owned),
    }
}

/// A numeric or temporal vector other than a floating point one as longs, nulls as the long's.
fn longs(c: &ColVec) -> Option<Cow<'_, [i64]>> {
    match c {
        ColVec::Long(_, v) | ColVec::Timestamp(_, v) | ColVec::Timespan(_, v) => Some(Cow::Borrowed(v.as_slice())),
        other => other.as_i64_vec().map(Cow::Owned),
    }
}

fn float_vec(v: Vec<f64>) -> K {
    K::Vector(ColVec::Float(Attr::None, Arc::new(v)))
}

fn bool_vec(v: Bools) -> K {
    K::Vector(ColVec::Bool(Attr::None, Arc::new(v)))
}

/// The vector of elementwise results. An empty one keeps the type the verb would give (probed with nulls), so that
/// aggregates of no rows are typed like aggregates of some.
fn results(out: Vec<K>, probe: impl FnOnce() -> KResult<K>) -> K {
    match out.is_empty().then(probe) {
        Some(Ok(sample)) if sample.is_atom() => K::Vector(ColVec::from_atoms(vec![sample]).take(0)),
        _ => K::Vector(ColVec::from_atoms(out)),
    }
}

/// Elementwise binary broadcast over atoms, vectors, and dicts (matching kdb+'s conformability rules).
pub fn broadcast_atoms(lhs: &K, rhs: &K, f: impl Fn(&K, &K) -> KResult<K> + Copy) -> KResult<K> {
    match (lhs, rhs) {
        (a, b) if a.is_atom() && b.is_atom() => f(a, b),
        (a, K::Vector(vb)) if a.is_atom() => {
            let mut out = Vec::with_capacity(vb.len());
            for i in 0..vb.len() {
                let bi = vb.get_atom(i);
                out.push(if bi.is_atom() { f(a, &bi)? } else { broadcast_atoms(a, &bi, f)? });
            }
            Ok(results(out, || f(a, &vb.null_atom())))
        }
        (K::Vector(va), b) if b.is_atom() => {
            let mut out = Vec::with_capacity(va.len());
            for i in 0..va.len() {
                let ai = va.get_atom(i);
                out.push(if ai.is_atom() { f(&ai, b)? } else { broadcast_atoms(&ai, b, f)? });
            }
            Ok(results(out, || f(&va.null_atom(), b)))
        }
        (K::Vector(va), K::Vector(vb)) => {
            if va.len() != vb.len() {
                return Err(KError::length(format!("length mismatch ({} vs {})", va.len(), vb.len())));
            }
            let mut out = Vec::with_capacity(va.len());
            for i in 0..va.len() {
                let ai = va.get_atom(i);
                let bi = vb.get_atom(i);
                out.push(broadcast_atoms(&ai, &bi, f)?);
            }
            Ok(results(out, || f(&va.null_atom(), &vb.null_atom())))
        }
        (K::Dict(da), K::Dict(db)) if da.keys == db.keys => {
            Ok(K::Dict(Arc::new(Dict { keys: da.keys.clone(), vals: Box::new(broadcast_atoms(&da.vals, &db.vals, f)?) })))
        }
        (a, K::Dict(db)) if a.is_atom() => {
            Ok(K::Dict(Arc::new(Dict { keys: db.keys.clone(), vals: Box::new(broadcast_atoms(a, &db.vals, f)?) })))
        }
        (K::Dict(da), b) if b.is_atom() => {
            Ok(K::Dict(Arc::new(Dict { keys: da.keys.clone(), vals: Box::new(broadcast_atoms(&da.vals, b, f)?) })))
        }
        _ => Err(KError::ty("incompatible operand shapes")),
    }
}

// ----- Structural Binary Verbs (`,`, `!`, `#`, `_`, `$`, `?`, ...) ----------

pub fn concat_k(lhs: &K, rhs: &K) -> KResult<K> {
    let other = |x: &K| !matches!(x, K::Vector(_)) && !x.is_atom();
    if matches!(lhs, K::Vector(ColVec::Strings(..))) && other(rhs) || matches!(rhs, K::Vector(ColVec::Strings(..))) && other(lhs) {
        return concat_k(&lhs.unpacked(), &rhs.unpacked());
    }
    match (lhs, rhs) {
        (K::Vector(a), K::Vector(b)) => Ok(K::Vector(a.concat(b))),
        (K::Vector(a), b) if b.is_atom() => Ok(K::Vector(a.concat(&ColVec::from_atoms(vec![b.clone()])))),
        (a, K::Vector(b)) if a.is_atom() => Ok(K::Vector(ColVec::from_atoms(vec![a.clone()]).concat(b))),
        (a, b) if a.is_atom() && b.is_atom() => Ok(K::Vector(ColVec::from_atoms(vec![a.clone(), b.clone()]))),
        (K::Table(ta), K::Table(tb)) if ta.cols == tb.cols => Ok(K::Table(Arc::new(rows::append(ta, tb)?))),
        (K::Table(_), K::Table(_)) => Err(KError::new("mismatch", "table columns do not match")),
        (K::Table(ta), K::Dict(d)) => {
            let one = enlist_op(&K::Dict(d.clone()));
            if let K::Table(tb) = one {
                Ok(K::Table(Arc::new(rows::append(ta, &tb)?)))
            } else {
                Err(KError::ty("cannot append non-row dictionary to table"))
            }
        }
        (K::KeyedTable(ka), K::KeyedTable(kb)) => crate::engine::joins::union_join(&K::KeyedTable(ka.clone()), &K::KeyedTable(kb.clone())),
        (K::Dict(da), K::Dict(db)) => dict_merge(da, db),
        // (nothing joined to a table is the table)
        (K::Vector(ColVec::General(_, a)), table @ (K::Table(_) | K::KeyedTable(_))) if a.is_empty() => Ok(table.clone()),
        (K::Vector(ColVec::General(_, a)), other) => {
            let mut v = (**a).clone();
            v.push(other.clone());
            Ok(K::Vector(ColVec::General(Attr::None, Arc::new(v))))
        }
        (other, K::Vector(ColVec::General(_, b))) => {
            let mut v = Vec::with_capacity(1 + b.len());
            v.push(other.clone());
            v.extend_from_slice(b);
            Ok(K::Vector(ColVec::General(Attr::None, Arc::new(v))))
        }
        _ => Err(KError::ty("cannot join incompatible values")),
    }
}

fn dict_merge(da: &Dict, db: &Dict) -> KResult<K> {
    let mut keys = Vec::new();
    let mut vals = Vec::new();
    let mut pos: HashMap<Vec<u8>, usize> = HashMap::new();
    for src in [da, db] {
        let n = src.keys.count();
        for i in 0..n {
            let k = index_k(&src.keys, &[Some(K::Long(i as i64))])?;
            let v = index_k(&src.vals, &[Some(K::Long(i as i64))])?;
            let hk = k.hash_key();
            if let Some(&idx) = pos.get(&hk) {
                vals[idx] = v;
            } else {
                pos.insert(hk, keys.len());
                keys.push(k);
                vals.push(v);
            }
        }
    }
    Ok(K::Dict(Arc::new(Dict {
        keys: Box::new(K::Vector(ColVec::from_atoms(keys))),
        vals: Box::new(K::Vector(ColVec::from_atoms(vals))),
    })))
}

fn bang_op(lhs: &K, rhs: &K) -> KResult<K> {
    // 1. `n ! table` -> key first `n` columns (`0 ! kt` unkeys a keyed table!)
    match (lhs, rhs) {
        (K::Long(n), K::Table(t)) => return KeyedTable::from_flip_nkeys(t, (*n).max(0) as usize),
        (K::Int(n), K::Table(t)) => return KeyedTable::from_flip_nkeys(t, (*n).max(0) as usize),
        (K::Long(n), K::KeyedTable(kt)) => return KeyedTable::from_flip_nkeys(&kt.unkey(), (*n).max(0) as usize),
        (K::Int(n), K::KeyedTable(kt)) => return KeyedTable::from_flip_nkeys(&kt.unkey(), (*n).max(0) as usize),
        // 2. `KeyedTable` from `Table ! Table` (`([k:...] ...)`)
        (K::Table(kt), K::Table(vt)) => return Ok(K::KeyedTable(Arc::new(KeyedTable::new((**kt).clone(), (**vt).clone())?))),
        _ => {}
    }
    // 3. Dictionary `keys ! vals` (if atoms, auto-enlist to 1-element vectors as in kdb+!)
    let k = if lhs.is_atom() { enlist_op(lhs) } else { lhs.clone() };
    let v = if rhs.is_atom() { enlist_op(rhs) } else { rhs.clone() };
    if k.count() != v.count() {
        return Err(KError::length("dictionary keys and values must have equal count"));
    }
    Ok(K::Dict(Arc::new(Dict { keys: Box::new(k), vals: Box::new(v) })))
}

fn take_or_attr_op(lhs: &K, rhs: &K) -> KResult<K> {
    // Attribute application: `` `s#x ``, `` `u#x ``, `` `p#x ``, `` `g#x ``, `` `#x ``
    if let K::Sym(s) = lhs {
        let s_str = resolve(*s);
        if let Some(attr) = Attr::from_sym(s_str) {
            return match rhs {
                K::Vector(cv) => Ok(K::Vector(cv.with_attr(attr)?)),
                K::Dict(d) => match &*d.keys {
                    K::Vector(keys) => Ok(K::Dict(Arc::new(Dict { keys: Box::new(K::Vector(keys.with_attr(attr)?)), vals: d.vals.clone() }))),
                    _ => Err(KError::ty("an attribute needs a dictionary with a list of keys")),
                },
                K::Table(t) => {
                    if t.vals.is_empty() {
                        Ok(rhs.clone())
                    } else {
                        let mut vals = t.vals.clone();
                        vals[0] = vals[0].with_attr(attr)?;
                        Ok(K::Table(Arc::new(Flip { cols: t.cols.clone(), vals })))
                    }
                }
                other => Ok(other.clone()),
            };
        }
        // Column subset take: `` `a`b # table `` or `` (enlist `a) # table ``
        let syms = vec![*s];
        return subset_table_or_dict(&syms, rhs);
    }
    if let K::Vector(ColVec::Sym(_, syms)) = lhs {
        return subset_table_or_dict(syms, rhs);
    }
    // entries of a dictionary whose keys are lists
    if let (K::Vector(ColVec::General(..)), K::Dict(d)) = (lhs, rhs) {
        let found: Vec<i64> = key_positions(d, lhs)?.into_iter().map(|p| p.map_or(-1, |p| p as i64)).collect();
        let vals = index_k(&d.vals, &[Some(K::Vector(ColVec::Long(Attr::None, Arc::new(found))))])?;
        return Ok(K::Dict(Arc::new(Dict { keys: Box::new(lhs.clone()), vals: Box::new(vals) })));
    }
    // Reshape `r c # vec` (2-element integer list on LHS)
    if let K::Vector(cv_shape) = lhs {
        if let Some(dims) = cv_shape.as_i64_vec() {
            if let ([r, c], K::Vector(src)) = (dims.as_slice(), rhs) {
                // one side left open: all of the list, cut to suit the other
                let n = src.len() as i64;
                let starts: Option<Vec<i64>> = match (*r, *c) {
                    (NULL_LONG, c) if c > 0 => Some((0..n).step_by(c as usize).collect()),
                    (r, NULL_LONG) if r > 0 => Some((0..r).map(|i| i * n / r).collect()),
                    _ => None,
                };
                if let Some(starts) = starts {
                    return cut_op(&K::Vector(ColVec::Long(Attr::None, Arc::new(starts))), rhs);
                }
            }
            if dims.len() == 2 && dims[0] >= 0 && dims[1] >= 0 {
                let r = dims[0] as usize;
                let c = dims[1] as usize;
                fits(r.saturating_mul(c).max(r), 32)?;
                let flat = take_or_attr_op(&K::Long((r * c) as i64), rhs)?;
                if let K::Vector(fcv) = flat {
                    let mut rows = Vec::with_capacity(r);
                    for i in 0..r {
                        let idx: Vec<usize> = (i * c..(i + 1) * c).collect();
                        rows.push(K::Vector(fcv.gather(&idx)));
                    }
                    return Ok(K::Vector(ColVec::General(Attr::None, Arc::new(rows))));
                }
            }
        }
    }

    let n = lhs.as_i64()?;
    fits(n.unsigned_abs() as usize, 16)?;
    match rhs {
        // (an empty general list is an item to take, as in `3#()`)
        K::Vector(ColVec::General(_, items)) if items.is_empty() => {
            Ok(K::Vector(ColVec::General(Attr::None, Arc::new(vec![rhs.clone(); n.unsigned_abs() as usize]))))
        }
        K::Vector(cv) => Ok(K::Vector(cv.take(n))),
        K::Table(t) => Ok(K::Table(Arc::new(t.take(n)))),
        K::KeyedTable(kt) => Ok(K::KeyedTable(Arc::new(KeyedTable::from_flips(kt.keys.take(n), kt.vals.take(n))))),
        K::Dict(d) => Ok(K::Dict(Arc::new(Dict {
            keys: Box::new(take_or_attr_op(lhs, &d.keys)?),
            vals: Box::new(take_or_attr_op(lhs, &d.vals)?),
        }))),
        atom => Ok(K::Vector(ColVec::from_atoms(vec![atom.clone()]).take(n))),
    }
}

fn subset_table_or_dict(syms: &[SymId], rhs: &K) -> KResult<K> {
    match rhs {
        K::Table(t) => {
            let mut cols = Vec::with_capacity(syms.len());
            let mut vals = Vec::with_capacity(syms.len());
            for &s in syms {
                let idx = t.col_idx(s).ok_or_else(|| KError::value(resolve(s)))?;
                cols.push(s);
                vals.push(t.vals[idx].clone());
            }
            Ok(K::Table(Arc::new(Flip { cols, vals })))
        }
        K::Dict(d) => {
            let mut vals = Vec::with_capacity(syms.len());
            for &s in syms {
                vals.push(dict_lookup(d, &K::Sym(s))?);
            }
            Ok(K::Dict(Arc::new(Dict {
                keys: Box::new(K::Vector(ColVec::Sym(Attr::None, Arc::new(syms.to_vec())))),
                vals: Box::new(K::Vector(ColVec::from_atoms(vals))),
            })))
        }
        _ => Err(KError::ty("symbol # expects table or dictionary")),
    }
}

fn drop_or_cut_op(lhs: &K, rhs: &K) -> KResult<K> {
    // Drop columns/keys by symbol: `` `col _ table `` or `` `a`b _ dict ``
    if let K::Sym(s) = lhs {
        return drop_syms(&[*s], rhs);
    }
    if let K::Vector(ColVec::Sym(_, syms)) = lhs {
        return drop_syms(syms, rhs);
    }
    // `d _ key`
    if let K::Dict(d) = lhs {
        return drop_keys(d, &if rhs.is_atom() { enlist_op(rhs) } else { rhs.clone() });
    }
    // Cut at index list `0 2 5 _ vec`
    if matches!(lhs, K::Vector(_)) {
        return cut_op(lhs, rhs);
    }
    let n = lhs.as_i64()?;
    match rhs {
        K::Vector(cv) => Ok(K::Vector(cv.drop_n(n))),
        K::Table(t) => Ok(K::Table(Arc::new(t.drop_n(n)))),
        K::KeyedTable(kt) => Ok(K::KeyedTable(Arc::new(KeyedTable::from_flips(kt.keys.drop_n(n), kt.vals.drop_n(n))))),
        K::Dict(d) => Ok(K::Dict(Arc::new(Dict {
            keys: Box::new(drop_or_cut_op(lhs, &d.keys)?),
            vals: Box::new(drop_or_cut_op(lhs, &d.vals)?),
        }))),
        _ => Err(KError::ty("drop expects vector, table, or dictionary")),
    }
}

fn drop_syms(syms: &[SymId], rhs: &K) -> KResult<K> {
    match rhs {
        K::Table(t) => {
            let mut cols = Vec::new();
            let mut vals = Vec::new();
            for (c, v) in t.cols.iter().zip(&t.vals) {
                if !syms.contains(c) {
                    cols.push(*c);
                    vals.push(v.clone());
                }
            }
            Ok(K::Table(Arc::new(Flip { cols, vals })))
        }
        K::Dict(d) => drop_keys(d, &K::Vector(ColVec::Sym(Attr::None, Arc::new(syms.to_vec())))),
        _ => Err(KError::ty("symbol _ expects table or dictionary")),
    }
}

pub fn sublist_op(lhs: &K, rhs: &K) -> KResult<K> {
    if let K::Vector(cv) = lhs {
        if let Some(pair) = cv.as_i64_vec() {
            if pair.len() == 2 {
                let dropped = drop_or_cut_op(&K::Long(pair[0].max(0)), rhs)?;
                let avail = dropped.count() as i64;
                return take_or_attr_op(&K::Long(pair[1].min(avail).max(0)), &dropped);
            }
        }
    }
    let n = lhs.as_i64()?;
    let avail = rhs.count() as i64;
    let clamped = if n >= 0 { n.min(avail) } else { n.max(-avail) };
    take_or_attr_op(&K::Long(clamped), rhs)
}

fn cut_op(lhs: &K, rhs: &K) -> KResult<K> {
    if lhs.is_atom() {
        let step = lhs.as_i64()?;
        if step <= 0 {
            return Err(KError::domain("cut size must be positive"));
        }
        let len = rhs.count() as i64;
        let starts: Vec<i64> = (0..len).step_by(step as usize).collect();
        return cut_op(&K::Vector(ColVec::Long(Attr::None, Arc::new(starts))), rhs);
    }
    if let (K::Vector(ColVec::Sym(..)), K::Dict(d)) = (lhs, rhs) {
        return drop_keys(d, lhs);
    }
    let K::Vector(idx_cv) = lhs else {
        return Err(KError::ty("cut expects integer or index vector"));
    };
    let idx = idx_cv.as_i64_vec().ok_or_else(|| KError::ty("cut expects integer indices"))?;
    let K::Vector(src) = rhs else {
        return Err(KError::ty("cut RHS must be a vector"));
    };
    let mut parts = Vec::with_capacity(idx.len());
    for i in 0..idx.len() {
        let s = idx[i].max(0) as usize;
        let e = if i + 1 < idx.len() { (idx[i + 1].max(0) as usize).min(src.len()) } else { src.len() };
        parts.push(K::Vector(if s < e { src.slice(s, e - s) } else { src.slice(0, 0) }));
    }
    Ok(K::Vector(ColVec::General(Attr::None, Arc::new(parts))))
}

// ----- Cast / Parse / Pad (`$`) ---------------------------------------------

pub fn cast_op(lhs: &K, rhs: &K) -> KResult<K> {
    // a type by its number: `7h$x`
    if let K::Short(n) = lhs {
        let letter = "bg?xhijefcspmdznuvt".chars().nth((*n as usize).wrapping_sub(1)).filter(|&c| c != '?');
        let name = letter.and_then(type_name_from_char).ok_or_else(|| KError::domain(format!("no type {n}h")))?;
        return cast_op(&K::sym(name), rhs);
    }
    // `x$y` of float lists and matrices is their product
    let floats = |k: &K| match k {
        K::Vector(ColVec::General(_, rows)) => !rows.is_empty() && rows.iter().all(|r| matches!(r, K::Vector(ColVec::Float(..)))),
        other => matches!(other, K::Vector(ColVec::Float(..))),
    };
    if floats(lhs) && floats(rhs) {
        return builtins::mmu(lhs, rhs);
    }
    // 1. Padding `width $ string` (`10$"abc"`, `-10$"abc"`)
    if let Ok(width) = lhs.as_i64() {
        let s = rhs.as_str().unwrap_or_else(|| rhs.cell_text());
        let w = width.unsigned_abs() as usize;
        fits(w, 2)?;
        let padded = if s.len() >= w {
            if width >= 0 { s[..w].to_string() } else { s[s.len() - w..].to_string() }
        } else if width >= 0 {
            format!("{s}{}", " ".repeat(w - s.len()))
        } else {
            format!("{}{s}", " ".repeat(w - s.len()))
        };
        return Ok(K::string(&padded));
    }

    // several types at once: `"ijf"$98.6`
    let types = match lhs {
        K::Vector(ColVec::Char(_, cs)) => Some(cs.iter().map(|&c| K::Char(c)).collect::<Vec<_>>()),
        K::Vector(ColVec::Sym(_, ss)) => Some(ss.iter().map(|&s| K::Sym(s)).collect()),
        _ => None,
    };
    if let Some(types) = types {
        let each = matches!(rhs, K::Vector(v) if v.len() == types.len());
        let item = |i: usize| match rhs {
            K::Vector(v) if each => v.get_atom(i),
            all => all.clone(),
        };
        let cast: KResult<Vec<K>> = types.iter().enumerate().map(|(i, t)| cast_op(t, &item(i))).collect();
        return Ok(K::Vector(ColVec::from_atoms(cast?)));
    }
    // 2. Symbol cast `` `int$x ``, `` `float$() ``, `` `$("a";"b") ``, `` `year$date ``
    if let K::Sym(tsym) = lhs {
        let tname = resolve(*tsym);
        // Temporal component cast `` `year$d ``, `` `mm$d ``, `` `minute$t ``
        if let Some(part) = try_temporal_field(rhs, tname) {
            return Ok(part);
        }
        let temporal = ["date", "month", "time", "second", "minute", "timespan", "timestamp"].contains(&tname);
        if matches!(rhs, K::Datetime(_) | K::Vector(ColVec::Datetime(..))) && temporal {
            return cast_op(lhs, &temporal::convert(rhs, 12));
        }
        return cast_by_name(tname, rhs);
    }

    // 3. Char cast `"I"$"42"` (uppercase = parse string!), `"i"$3.5` (lowercase = binary/value cast!)
    if let K::Char(ch) = lhs {
        let c = *ch as char;
        if c.is_ascii_uppercase() {
            return parse_from_string_type(c.to_ascii_lowercase(), rhs);
        } else {
            let tname = type_name_from_char(c).ok_or_else(|| KError::domain(format!("unknown cast char '{c}'")))?;
            return cast_op(&K::sym(tname), rhs);
        }
    }

    Err(KError::ty("unsupported cast LHS"))
}

/// Whether `` `name$x `` names a type or a part of a time, rather than a domain to enumerate from.
pub fn is_type_name(name: &str) -> bool {
    name.is_empty()
        || "bgxhijefcspmdznuvt".chars().filter_map(type_name_from_char).any(|t| t == name)
        || ["bool", "year", "mm", "dd", "hh", "uu", "ss", "week"].contains(&name)
}

fn type_name_from_char(c: char) -> Option<&'static str> {
    Some(match c {
        'b' => "boolean",
        'g' => "guid",
        'x' => "byte",
        'h' => "short",
        'i' => "int",
        'j' => "long",
        'e' => "real",
        'f' => "float",
        'c' => "char",
        's' => "symbol",
        'p' => "timestamp",
        'm' => "month",
        'd' => "date",
        'z' => "datetime",
        'n' => "timespan",
        'u' => "minute",
        'v' => "second",
        't' => "time",
        _ => return None,
    })
}

fn cast_by_name(tname: &str, rhs: &K) -> KResult<K> {
    if let K::Vector(ColVec::General(_, items)) = rhs {
        if !items.is_empty() && !matches!(tname, "" | "symbol") && items.iter().any(|i| matches!(i, K::Vector(v) if !matches!(v, ColVec::Char(..)))) {
            return Ok(K::Vector(ColVec::from_atoms(items.iter().map(|i| cast_by_name(tname, i)).collect::<KResult<_>>()?)));
        }
    }
    // An empty list casts to an empty list of the type: `` `float$() ``, `` `boolean$`long$() ``. (But `` `$"" `` is the
    // null symbol.)
    if let K::Vector(v) = rhs {
        if v.is_empty() && (matches!(v, ColVec::General(..)) || !matches!(tname, "" | "symbol")) {
            let ch = match tname {
                "" | "symbol" => 's',
                "boolean" | "bool" => 'b',
                "guid" => 'g',
                "byte" => 'x',
                "short" => 'h',
                "int" => 'i',
                "long" => 'j',
                "real" => 'e',
                "float" => 'f',
                "char" => 'c',
                "timestamp" => 'p',
                "month" => 'm',
                "date" => 'd',
                "datetime" => 'z',
                "timespan" => 'n',
                "minute" => 'u',
                "second" => 'v',
                "time" => 't',
                _ => return Err(KError::domain(format!("unknown type `{tname}"))),
            };
            return Ok(K::Vector(ColVec::empty_of_type_char(ch).unwrap()));
        }
    }

    // `` `$"hello" `` casts a char vector (string) into a SINGLE `Sym` atom! And `` `$("a";"b") `` casts a list of strings into a `Sym` vector!
    if tname.is_empty() || tname == "symbol" {
        return match rhs {
            K::Sym(_) => Ok(rhs.clone()),
            K::Char(c) => Ok(K::Sym(intern(&(*c as char).to_string()))),
            K::Vector(ColVec::Char(_, bs)) => Ok(K::Sym(intern(String::from_utf8_lossy(bs).trim()))),
            K::Vector(ColVec::Sym(_, _)) => Ok(rhs.clone()),
            K::Vector(ColVec::Strings(_, s)) => {
                let syms = s.iter().map(|b| intern(String::from_utf8_lossy(b).trim())).collect();
                Ok(K::Vector(ColVec::Sym(Attr::None, Arc::new(syms))))
            }
            K::Vector(ColVec::General(_, xs)) => {
                let mut syms = Vec::with_capacity(xs.len());
                for x in xs.iter() {
                    let s = x.as_str().ok_or_else(|| KError::ty("`$ expects string"))?;
                    syms.push(intern(s.trim()));
                }
                Ok(K::Vector(ColVec::Sym(Attr::None, Arc::new(syms))))
            }
            _ => Err(KError::ty("`$ expects string or char")),
        };
    }

    if let K::Vector(cv) = rhs {
        if let Some(done) = typed::cast(tname, cv) {
            return Ok(K::Vector(done));
        }
        let mut out = Vec::with_capacity(cv.len());
        for i in 0..cv.len() {
            out.push(cast_atom_by_name(tname, &cv.get_atom(i))?);
        }
        return Ok(K::Vector(ColVec::from_atoms(out)));
    }
    cast_atom_by_name(tname, rhs)
}

fn cast_atom_by_name(tname: &str, v: &K) -> KResult<K> {
    Ok(match tname {
        "boolean" | "bool" => K::Bool(match v {
            K::Char(c) => *c != 0,
            other => other.as_f64().is_ok_and(|n| n != 0.0 && !n.is_nan()),
        }),
        "byte" => K::Byte(v.as_i64()? as u8),
        "short" => {
            let n = v.as_f64()?;
            K::Short(if n.is_nan() { NULL_SHORT } else { n.round() as i16 })
        }
        "int" => {
            let n = v.as_f64()?;
            K::Int(if n.is_nan() { NULL_INT } else { n.round() as i32 })
        }
        "long" => {
            if let K::Char(c) = v {
                return Ok(K::Long(i64::from(*c)));
            }
            if let Ok(n) = v.as_i64() {
                return Ok(K::Long(n));
            }
            let n = v.as_f64()?;
            K::Long(if n.is_nan() { NULL_LONG } else { n.round() as i64 })
        }
        "real" => K::Real(v.as_f64()? as f32),
        "datetime" if temporal::nanos(v).is_some() => temporal::convert(v, 15),
        "datetime" => K::Datetime(v.as_f64()?),
        "float" => K::Float(v.as_f64()?),
        "char" => match v {
            K::Char(c) => K::Char(*c),
            n => K::Char(n.as_i64()? as u8),
        },
        "date" => {
            if matches!(v, K::Month(_) | K::Timestamp(_)) {
                temporal::convert(v, 14)
            } else {
                let n = v.as_i64()?;
                K::Date(if n == NULL_LONG { NULL_INT } else { n as i32 })
            }
        }
        "month" => {
            if let K::Date(d) = v {
                date_part(*d, "month").unwrap_or(K::Month(NULL_INT))
            } else {
                let n = v.as_i64()?;
                K::Month(if n == NULL_LONG { NULL_INT } else { n as i32 })
            }
        }
        "timestamp" => match v {
            K::Month(_) | K::Date(_) => temporal::convert(v, 12),
            other => K::Timestamp(other.as_i64()?),
        },
        "timespan" => match v {
            K::Time(ms) => K::Timespan(if *ms == NULL_INT { NULL_LONG } else { (*ms as i64) * NANOS_PER_MILLI }),
            K::Second(s) => K::Timespan(if *s == NULL_INT { NULL_LONG } else { (*s as i64) * NANOS_PER_SEC }),
            K::Minute(m) => K::Timespan(if *m == NULL_INT { NULL_LONG } else { (*m as i64) * NANOS_PER_MIN }),
            other => K::Timespan(other.as_i64()?),
        },
        "time" => match v {
            K::Timestamp(ns) | K::Timespan(ns) => K::Time(if *ns == NULL_LONG { NULL_INT } else { (ns.rem_euclid(NANOS_PER_DAY) / NANOS_PER_MILLI) as i32 }),
            K::Second(s) => K::Time(if *s == NULL_INT { NULL_INT } else { s * 1000 }),
            K::Minute(m) => K::Time(if *m == NULL_INT { NULL_INT } else { m * 60_000 }),
            other => K::Time(int_of_long(other.as_i64()?)),
        },
        "second" => match v {
            K::Time(ms) => K::Second(if *ms == NULL_INT { NULL_INT } else { ms / 1000 }),
            K::Minute(m) => K::Second(if *m == NULL_INT { NULL_INT } else { m * 60 }),
            other => K::Second(int_of_long(other.as_i64()?)),
        },
        "minute" => match v {
            K::Time(ms) => K::Minute(if *ms == NULL_INT { NULL_INT } else { ms / 60_000 }),
            K::Second(s) => K::Minute(if *s == NULL_INT { NULL_INT } else { s / 60 }),
            other => K::Minute(int_of_long(other.as_i64()?)),
        },
        _ => return Err(KError::domain(format!("unsupported cast target `{tname}"))),
    })
}

/// A long as the int of a time: its null stays one.
fn int_of_long(n: i64) -> i32 {
    if n == NULL_LONG { NULL_INT } else { n as i32 }
}

/// A point in time written with its date (`2026-01-01 12:00`, `20260101-12:00`, `-0Wz`) as the type `kind`.
fn parse_point(t: &str, kind: i16) -> K {
    let compact = |d: &&str| d.bytes().all(|b| b.is_ascii_digit()) && matches!(t.as_bytes().get(8), None | Some(b'-' | b'T' | b'D' | b' '));
    let norm = match t.get(..8).filter(compact) {
        Some(d) => format!("{}.{}.{}D{}", &d[..4], &d[4..6], &d[6..], t.get(9..).unwrap_or("")),
        None if t.starts_with('-') => t.to_string(),
        None => t.replace('-', ".").replace(['T', ' '], "D"),
    };
    match crate::lexer::parse_scalar_token(&norm) {
        Ok((k @ (K::Timestamp(_) | K::Date(_) | K::Datetime(_)), None)) => temporal::convert(&k, kind),
        _ => temporal::convert(&K::Timestamp(NULL_LONG), kind),
    }
}

pub fn parse_atom_from_str(type_ch: char, s: &str) -> K {
    let t = s.trim();
    match type_ch {
        'b' => K::Bool(matches!(t, "1" | "1b" | "true" | "TRUE" | "t" | "T")),
        'g' => K::Guid(parse_guid(t).unwrap_or(NULL_GUID)),
        'x' => K::Byte(u8::from_str_radix(t.trim_start_matches("0x"), 16).unwrap_or(0)),
        'h' => K::Short(t.trim_end_matches('h').parse().unwrap_or(NULL_SHORT)),
        'i' => K::Int(t.trim_end_matches('i').parse().unwrap_or(NULL_INT)),
        'j' => K::Long(t.trim_end_matches('j').parse().unwrap_or(NULL_LONG)),
        'e' => K::Real(t.trim_end_matches('e').parse().unwrap_or(f32::NAN)),
        'f' => K::Float(t.trim_end_matches('f').parse().unwrap_or(f64::NAN)),
        'c' => K::Char(s.as_bytes().first().copied().unwrap_or(b' ')),
        's' => K::Sym(intern(t)),
        'd' => {
            let norm = t.replace(['-', '/'], ".");
            let mut parts: Vec<&str> = norm.split('.').collect();
            if t.len() == 8 && t.bytes().all(|b| b.is_ascii_digit()) {
                parts = vec![&t[..4], &t[4..6], &t[6..]];
            }
            // a year written last follows the month and the day
            if parts.len() == 3 && parts[2].len() == 4 {
                parts.rotate_right(1);
                if CALENDAR.get().day_first {
                    parts.swap(1, 2);
                }
            }
            let date = match parts.as_slice() {
                [y, m, d] => y.parse().ok().zip(m.parse().ok()).zip(d.parse().ok()).and_then(|((y, m), d)| date_from_ymd(y, m, d)),
                _ => None,
            };
            K::Date(date.unwrap_or(NULL_INT))
        }
        'm' => {
            let norm = t.trim_end_matches('m').replace('-', ".");
            let parts: Vec<&str> = norm.split('.').collect();
            if parts.len() >= 2 {
                if let (Ok(y), Ok(m)) = (parts[0].parse::<i32>(), parts[1].parse::<i32>()) {
                    return K::Month((y - 2000) * 12 + (m - 1));
                }
            }
            K::Month(NULL_INT)
        }
        'p' => parse_point(t, 12),
        'z' => parse_point(t, 15),
        'n' => {
            // (hours, minutes, seconds and a fraction may be written as digits alone)
            let text = match t.len() >= 6 && t.bytes().all(|b| b.is_ascii_digit()) {
                true => format!("{}:{}:{}.{}", &t[..2], &t[2..4], &t[4..6], &t[6..]),
                false => t.to_string(),
            };
            match crate::lexer::parse_scalar_token(&text) {
                Ok((k @ (K::Timespan(_) | K::Time(_) | K::Second(_) | K::Minute(_)), None)) => temporal::convert(&k, 16),
                _ => K::Timespan(NULL_LONG),
            }
        }
        't' => {
            if let Ok((k, None)) = crate::lexer::parse_scalar_token(t) {
                if let Ok(K::Time(ms)) = cast_atom_by_name("time", &k) {
                    return K::Time(ms);
                }
            }
            K::Time(NULL_INT)
        }
        'u' => {
            if let Ok((K::Minute(m), None)) = crate::lexer::parse_scalar_token(t) {
                return K::Minute(m);
            }
            K::Minute(NULL_INT)
        }
        'v' => {
            if let Ok((K::Second(sec), None)) = crate::lexer::parse_scalar_token(t) {
                return K::Second(sec);
            }
            K::Second(NULL_INT)
        }
        _ => K::string(s),
    }
}

/// The values that `n` strings spell. They are read on several threads, except dates, which are read as this thread's
/// `\z` says.
fn parse_all<'a>(type_ch: char, n: usize, text: impl Fn(usize) -> Cow<'a, str> + Sync) -> K {
    let item = |i: usize| parse_atom_from_str(type_ch, &text(i));
    if type_ch == 'd' || n == 0 {
        return K::Vector(ColVec::from_atoms((0..n).map(item).collect()));
    }
    macro_rules! into {
        ($($letter:literal $variant:ident),*) => {
            match type_ch {
                $($letter => ColVec::$variant(Attr::None, Arc::new(par::tabulate(n, |i| match item(i) {
                    K::$variant(v) => v,
                    _ => unreachable!("text read as a type gives one"),
                }))),)*
                _ => ColVec::from_atoms(par::tabulate(n, item)),
            }
        };
    }
    K::Vector(into!('h' Short, 'i' Int, 'j' Long, 'e' Real, 'f' Float, 'p' Timestamp, 't' Time))
}

fn parse_from_string_type(type_ch: char, rhs: &K) -> KResult<K> {
    match rhs {
        K::Char(c) => Ok(parse_atom_from_str(type_ch, &(*c as char).to_string())),
        K::Vector(ColVec::Char(_, bs)) => Ok(parse_atom_from_str(type_ch, &String::from_utf8_lossy(bs))),
        K::Vector(ColVec::Strings(_, s)) => Ok(parse_all(type_ch, s.len(), |i| String::from_utf8_lossy(s.get(i)))),
        K::Vector(ColVec::General(_, xs)) => Ok(parse_all(type_ch, xs.len(), |i| xs[i].as_str().unwrap_or_default().into())),
        _ => Err(KError::ty("uppercase parse cast expects string or list of strings")),
    }
}

// ----- Search, Membership, Pattern & String Verbs ---------------------------

/// Numbers drawn below `bound`, in its type.
fn like_bound(drawn: Vec<i64>, bound: &K) -> KResult<K> {
    let drawn = K::Vector(ColVec::Long(Attr::None, Arc::new(drawn)));
    match bound {
        K::Long(_) => Ok(drawn),
        other => cast_by_name(ColVec::from_atoms(vec![other.clone()]).type_name(), &drawn),
    }
}

/// `n?y`: `n` items drawn from a list, or numbers below a bound, symbols of that many letters or guids; with `n`
/// negative, numbers each drawn once.
pub fn roll(n: i64, rhs: &K, rng: &mut impl Rng) -> KResult<K> {
    let un = n.unsigned_abs() as usize;
    fits(un, 16)?;
    if let K::Vector(cv) = rhs {
        if cv.is_empty() {
            return Err(KError::domain("cannot sample from empty vector"));
        }
        let idx: Vec<usize> = (0..un).map(|_| rng.gen_range(0..cv.len())).collect();
        return Ok(K::Vector(cv.gather(&idx)));
    }
    if let K::Sym(s) = rhs {
        let slen: usize = resolve(*s).parse().unwrap_or(4);
        let syms: Vec<SymId> = (0..un)
            .map(|_| {
                let word: String = (0..slen).map(|_| (b'a' + rng.gen_range(0..26)) as char).collect();
                intern(&word)
            })
            .collect();
        return Ok(K::Vector(ColVec::Sym(Attr::None, Arc::new(syms))));
    }
    if matches!(rhs, K::Guid(_)) {
        // (guids are to differ from run to run, whatever the seed)
        let out: Vec<[u8; 16]> = (0..un).map(|_| rand::thread_rng().gen()).collect();
        return Ok(K::Vector(ColVec::Guid(Attr::None, Arc::new(out))));
    }
    if let K::Float(bound) = rhs {
        let out: Vec<f64> = (0..un).map(|_| rng.gen_range(0.0..*bound)).collect();
        return Ok(K::Vector(ColVec::Float(Attr::None, Arc::new(out))));
    }
    let bound = rhs.as_i64()?;
    if bound <= 0 {
        return Err(KError::domain("roll bound must be positive"));
    }
    if n >= 0 {
        return like_bound((0..un).map(|_| rng.gen_range(0..bound)).collect(), rhs);
    }
    if (un as i64) > bound {
        return Err(KError::length("deal count exceeds bound"));
    }
    fits(bound as usize, 8)?;
    let mut pool: Vec<i64> = (0..bound).collect();
    for i in 0..un {
        let j = rng.gen_range(i..pool.len());
        pool.swap(i, j);
    }
    pool.truncate(un);
    like_bound(pool, rhs)
}

fn find_or_roll_op(lhs: &K, rhs: &K) -> KResult<K> {
    // 1. Roll / deal / sample. (A whole number on the left is always this: a list is searched.)
    if matches!(lhs, K::Long(_) | K::Int(_)) {
        return roll(lhs.as_i64()?, rhs, &mut rand::thread_rng());
    }

    // 2. Find (`vec ? x`): first index of each item of `rhs` in `lhs` (`count lhs` if not found, as in kdb+!)
    if let K::Vector(hay) = lhs {
        // a simple list is searched for each item of a list that holds lists, however deep they lie
        if let K::Vector(wanted) = rhs {
            if !hay.is_list() && wanted.is_list() && (0..wanted.len()).any(|i| !wanted.get_atom(i).is_atom()) {
                let found = (0..wanted.len()).map(|i| find_or_roll_op(lhs, &wanted.get_atom(i))).collect::<KResult<_>>()?;
                return Ok(K::Vector(ColVec::from_atoms(found)));
            }
        }
        // a list of lists is searched for a simple list as a whole: one that it does not hold is just past its end
        let of_lists = match hay {
            ColVec::Strings(..) => true,
            ColVec::General(_, items) => items.first().is_some_and(|first| !first.is_atom()),
            _ => false,
        };
        if of_lists && matches!(rhs, K::Vector(wanted) if !wanted.is_list()) {
            return Ok(K::Long(hay.position(rhs).unwrap_or(hay.len()) as i64));
        }
        // (a list of mixed values is looked for item by item, as q does, even where it is itself an item)
        if let (ColVec::General(_, items), K::Vector(wanted)) = (hay, rhs) {
            if let Some(i) = items.iter().position(|item| item == rhs).filter(|_| !wanted.is_list()) {
                return Ok(K::Long(i as i64));
            }
        }
        if crate::index::finds(hay) {
            if let K::Vector(needles) = rhs {
                let out: Vec<i64> = (0..needles.len())
                    .map(|i| crate::index::find_first(hay, &needles.get_atom(i)).unwrap_or_else(|| hay.len()) as i64)
                    .collect();
                return Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(out))));
            } else if let Some(idx) = crate::index::find_first(hay, rhs) {
                return Ok(K::Long(idx as i64));
            }
        }
        let miss = hay.len() as i64;
        let place = |needle: &K| hay.position(needle).map_or(miss, |i| i as i64);
        let places = |found: Vec<i64>| Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(found))));
        let needles = match rhs {
            K::Vector(needles) => needles,
            // one item, or each of a few, is looked for by reading as far as it
            atom => return Ok(K::Long(place(atom))),
        };
        if needles.len() <= 8 {
            return places((0..needles.len()).map(|i| place(&needles.get_atom(i))).collect());
        }
        // many of the list's own type: it is read once, no further than it takes to find them all
        if needles.type_num() == hay.type_num() && !matches!(hay, ColVec::Enum(..)) {
            if let (Some(have), Some(want)) = (hay.key_bits(), needles.key_bits()) {
                return places(first_places(have.iter().copied(), &want, hay.len()));
            }
        }
        if let (ColVec::Strings(_, have), Some(ColVec::Strings(_, want))) = (hay, needles.packed().as_deref()) {
            return places(first_places(have.iter(), &want.iter().collect::<Vec<_>>(), hay.len()));
        }
        let mut first_idx: HashMap<Vec<u8>, i64> = HashMap::with_capacity(hay.len());
        for i in 0..hay.len() {
            first_idx.entry(hay.get_atom(i).hash_key()).or_insert(i as i64);
        }
        return places((0..needles.len()).map(|i| *first_idx.get(&needles.get_atom(i).hash_key()).unwrap_or(&miss)).collect());
    }
    if let K::Dict(d) = lhs {
        let pos = find_or_roll_op(&d.vals, rhs)?;
        return index_k(&d.keys, &[Some(pos)]);
    }
    Err(KError::ty("? requires integer LHS (roll) or vector/dict LHS (find)"))
}

/// The first place of each of the `needles` among the `len` items of a list, which is read only until all are found.
fn first_places<T: Hash + Eq + Copy>(items: impl Iterator<Item = T>, needles: &[T], len: usize) -> Vec<i64> {
    let miss = len as i64;
    let mut at: HashMap<T, i64> = needles.iter().map(|&n| (n, miss)).collect();
    let mut sought = at.len();
    let mut items = items.enumerate();
    while sought > 0 {
        let Some((i, item)) = items.next() else { break };
        if let Some(place) = at.get_mut(&item).filter(|place| **place == miss) {
            *place = i as i64;
            sought -= 1;
        }
    }
    needles.iter().map(|n| at[n]).collect()
}

fn in_op(lhs: &K, rhs: &K) -> KResult<K> {
    // fixed-width values of one type compare as bits, without a key per element
    if let K::Vector(have) = lhs {
        let want = match rhs {
            K::Vector(v) => v.clone(),
            atom => ColVec::from_atoms(vec![atom.clone()]),
        };
        if have.type_num() == want.type_num() {
            if let (Some(have), Some(want)) = (have.key_bits(), want.key_bits()) {
                // a short list is quick to scan; a narrow range of values has a slot for each; others are hashed
                return Ok(bool_vec(if want.len() <= 8 {
                    par::map_bools(&have, |x| want.contains(x))
                } else if let Some((lo, span)) = narrow(&want, table_room(have.len() + want.len())) {
                    let mut slots = Bools::repeat(false, span);
                    want.iter().for_each(|x| slots.set(x.wrapping_sub(lo) as usize, true));
                    par::map_bools(&have, |x| {
                        let i = x.wrapping_sub(lo) as usize;
                        i < span && slots.get(i)
                    })
                } else {
                    let set: HashSet<u64> = want.iter().copied().collect();
                    par::map_bools(&have, |x| set.contains(x))
                }));
            }
        }
    }
    // strings are looked for among those of the right side
    if let K::Vector(ColVec::Strings(_, s)) = lhs {
        if let Some(K::Vector(among)) = Some(rhs).filter(|r| matches!(r, K::Vector(v) if v.is_list())) {
            if let Some(among) = among.packed() {
                let ColVec::Strings(_, among) = &*among else { unreachable!() };
                let set: HashSet<&[u8]> = among.iter().collect();
                return Ok(bool_vec(Bools::from_fn(s.len(), |i| set.contains(s.get(i)))));
            }
        }
    }
    let set: HashSet<Vec<u8>> = match rhs {
        K::Vector(cv) => (0..cv.len()).map(|i| cv.get_atom(i).hash_key()).collect(),
        atom => [atom.hash_key()].into_iter().collect(),
    };
    if let K::Vector(cv) = lhs {
        Ok(bool_vec(Bools::from_fn(cv.len(), |i| set.contains(&cv.get_atom(i).hash_key()))))
    } else {
        Ok(K::Bool(set.contains(&lhs.hash_key())))
    }
}

fn within_op(lhs: &K, rhs: &K) -> KResult<K> {
    let K::Vector(bounds) = rhs else {
        return Err(KError::ty("within requires 2-element range on RHS"));
    };
    if bounds.len() != 2 {
        return Err(KError::length("within requires 2-element range [lo; hi]"));
    }
    let lo = bounds.get_atom(0);
    let hi = bounds.get_atom(1);
    // a null sorts before a lower bound that is not null, so such a range leaves nulls out by itself
    if !lo.is_null() && !matches!(lo, K::Char(_)) {
        if let (Some(from), Some(to)) = (cmp_typed(lhs, &lo, CmpKind::Ge), cmp_typed(lhs, &hi, CmpKind::Le)) {
            return Ok(bool_vec(from.bit_and(&to)));
        }
    }
    if let K::Vector(cv) = lhs {
        Ok(bool_vec(Bools::from_fn(cv.len(), |i| {
            let a = cv.get_atom(i);
            !a.is_null() && a.k_cmp(&lo) != Ordering::Less && a.k_cmp(&hi) != Ordering::Greater
        })))
    } else {
        Ok(K::Bool(!lhs.is_null() && lhs.k_cmp(&lo) != Ordering::Less && lhs.k_cmp(&hi) != Ordering::Greater))
    }
}

fn kdb_like_regex_str(pat: &str) -> String {
    let mut rx = String::from("^");
    let chars: Vec<char> = pat.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '*' => rx.push_str(".*"),
            '?' => rx.push('.'),
            '[' => {
                rx.push('[');
                i += 1;
                if i < chars.len() && chars[i] == '^' {
                    rx.push('^');
                    i += 1;
                }
                while i < chars.len() && chars[i] != ']' {
                    if matches!(chars[i], '\\') {
                        rx.push('\\');
                    }
                    rx.push(chars[i]);
                    i += 1;
                }
                rx.push(']');
            }
            c if ".+()|{}^$\\".contains(c) => {
                rx.push('\\');
                rx.push(c);
            }
            c => rx.push(c),
        }
        i += 1;
    }
    rx.push('$');
    rx
}

pub fn compile_kdb_like(pat: &str) -> KResult<Regex> {
    // kdb+ `like` wildcards: `*` (any sequence), `?` (single char), `[abc]` / `[^abc]` character classes!
    Regex::new(&kdb_like_regex_str(pat)).map_err(|e| KError::domain(format!("invalid like pattern '{pat}': {e}")))
}

fn like_op(lhs: &K, rhs: &K) -> KResult<K> {
    let pat = rhs.as_str().ok_or_else(|| KError::ty("like pattern must be string or symbol"))?;
    enum FastLike<'a> {
        Exact(&'a [u8]),
        Prefix(&'a [u8]),
        Suffix(&'a [u8]),
        Regex { full: regex::bytes::Regex, inner: Option<regex::bytes::Regex> },
    }
    let matcher = if !pat.contains(['?', '[']) {
        if !pat.contains('*') {
            FastLike::Exact(pat.as_bytes())
        } else if let Some(pfx) = pat.strip_suffix('*').filter(|s| !s.contains('*')) {
            FastLike::Prefix(pfx.as_bytes())
        } else if let Some(sfx) = pat.strip_prefix('*').filter(|s| !s.contains('*')) {
            FastLike::Suffix(sfx.as_bytes())
        } else {
            let rx_str = kdb_like_regex_str(&pat);
            let full = regex::bytes::Regex::new(&rx_str).map_err(|e| KError::domain(format!("invalid like pattern '{pat}': {e}")))?;
            let inner_str = rx_str.trim_start_matches("^.*").trim_end_matches(".*$");
            let inner = (inner_str != rx_str)
                .then(|| regex::bytes::Regex::new(inner_str).map_err(|e| KError::domain(e.to_string())))
                .transpose()?;
            FastLike::Regex { full, inner }
        }
    } else {
        let rx_str = kdb_like_regex_str(&pat);
        let full = regex::bytes::Regex::new(&rx_str).map_err(|e| KError::domain(format!("invalid like pattern '{pat}': {e}")))?;
        let inner_str = rx_str.trim_start_matches("^.*").trim_end_matches(".*$");
        let inner = (inner_str != rx_str)
            .then(|| regex::bytes::Regex::new(inner_str).map_err(|e| KError::domain(e.to_string())))
            .transpose()?;
        FastLike::Regex { full, inner }
    };
    let match_valid_bytes = |bs: &[u8]| match &matcher {
        FastLike::Exact(p) => bs == *p,
        FastLike::Prefix(p) => bs.starts_with(p) && !bs[p.len()..].contains(&b'\n'),
        FastLike::Suffix(s) => bs.ends_with(s) && !bs[..bs.len() - s.len()].contains(&b'\n'),
        FastLike::Regex { full, inner } => match inner {
            Some(inn) if !bs.contains(&b'\n') => inn.is_match(bs),
            _ => full.is_match(bs),
        },
    };
    let symbol = |s: SymId| match_valid_bytes(resolve(s).as_bytes());
    let text = |bs: &[u8]| {
        if bs.is_ascii() || std::str::from_utf8(bs).is_ok() {
            match_valid_bytes(bs)
        } else {
            match_valid_bytes(String::from_utf8_lossy(bs).as_bytes())
        }
    };
    match lhs {
        K::Sym(s) => Ok(K::Bool(symbol(*s))),
        K::Char(c) => {
            let mut buf = [0u8; 4];
            Ok(K::Bool(match_valid_bytes((*c as char).encode_utf8(&mut buf).as_bytes())))
        }
        K::Vector(ColVec::Char(_, bs)) => Ok(K::Bool(text(bs))),
        K::Vector(ColVec::Sym(_, xs)) => Ok(bool_vec(par::map_bools(xs, |&s| symbol(s)))),
        K::Vector(ColVec::Strings(_, s)) => Ok(bool_vec(match par::split(s.len()) {
            false => Bools::from_fn(s.len(), |i| text(s.get(i))),
            true => {
                const CHUNK: usize = 32_768;
                let words: Vec<u64> = (0..s.len().div_ceil(CHUNK))
                    .into_par_iter()
                    .flat_map_iter(|c| {
                        let base = c * CHUNK;
                        let len = (s.len() - base).min(CHUNK);
                        Bools::from_fn(len, |i| text(s.get(base + i))).into_words()
                    })
                    .collect();
                Bools::from_words(s.len(), words)
            }
        })),
        K::Vector(ColVec::General(_, xs)) => Ok(bool_vec(par::map_bools(xs, |x| match x {
            K::Vector(ColVec::Char(_, bs)) => text(bs),
            other => other.as_str().is_some_and(|s| match_valid_bytes(s.as_bytes())),
        }))),
        _ => Err(KError::ty("like LHS must be string, symbol, or list of strings/symbols")),
    }
}

fn ss_op(lhs: &K, rhs: &K) -> KResult<K> {
    let hay = lhs.as_str().ok_or_else(|| KError::ty("ss expects string"))?;
    let needle = rhs.as_str().ok_or_else(|| KError::ty("ss pattern must be string"))?;
    if needle.is_empty() {
        return Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(vec![]))));
    }
    let idx: Vec<i64> = match needle.contains(['?', '[']) {
        // (`?` and `[...]` stand for one character, as in `like`)
        true => {
            let pattern = compile_kdb_like(&needle)?;
            let one = Regex::new(pattern.as_str().trim_start_matches('^').trim_end_matches('$')).map_err(|e| KError::domain(e.to_string()))?;
            one.find_iter(&hay).map(|m| m.start() as i64).collect()
        }
        false => hay.match_indices(&needle).map(|(i, _)| i as i64).collect(),
    };
    Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(idx))))
}

pub fn ssr_op(s: &K, pat: &K, rep: &K) -> KResult<K> {
    let hay = s.as_str().ok_or_else(|| KError::ty("ssr expects string"))?;
    let p = pat.as_str().ok_or_else(|| KError::ty("ssr pattern must be string"))?;
    let r = rep.as_str().ok_or_else(|| KError::ty("ssr replacement must be string"))?;
    Ok(K::string(&hay.replace(&p, &r)))
}

fn vs_op(lhs: &K, rhs: &K) -> KResult<K> {
    // `"," vs "a,b,c"` -> `("a";"b";"c")`; `` ` vs `a.b.c `` -> `` `a`b`c ``
    if let (K::Sym(sep), K::Sym(target)) = (lhs, rhs) {
        let d = if sep.is_null() { "." } else { resolve(*sep) };
        let s = resolve(*target);
        let parts: Vec<SymId> = s.split(d).map(intern).collect();
        return Ok(K::Vector(ColVec::Sym(Attr::None, Arc::new(parts))));
    }
    match (lhs, rhs) {
        // the bytes or bits of a whole number, high ones first
        (K::Byte(0) | K::Bool(false), K::Short(_) | K::Int(_) | K::Long(_)) => {
            let bytes = match rhs {
                K::Short(v) => v.to_be_bytes().to_vec(),
                K::Int(v) => v.to_be_bytes().to_vec(),
                other => other.as_i64()?.to_be_bytes().to_vec(),
            };
            return Ok(K::Vector(match lhs {
                K::Byte(_) => ColVec::Byte(Attr::None, Arc::new(bytes)),
                _ => ColVec::Bool(Attr::None, Arc::new(bytes.iter().flat_map(|b| (0..8).rev().map(move |i| (b >> i) & 1 == 1)).collect())),
            }));
        }
        // the digits of a number in a base, or in the bases of a list (`24 60 60 vs 3723`)
        (K::Long(_) | K::Int(_), K::Long(_) | K::Int(_)) => {
            let (base, mut n) = (lhs.as_i64()?, rhs.as_i64()?);
            if base < 2 || n < 0 {
                return Err(KError::domain("vs needs a base over 1 and a number that is not negative"));
            }
            let mut digits = vec![];
            while n > 0 || digits.is_empty() {
                digits.push(n % base);
                n /= base;
            }
            digits.reverse();
            return Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(digits))));
        }
        (K::Vector(bases), K::Long(_) | K::Int(_)) if bases.as_i64_vec().is_some() => {
            let mut n = rhs.as_i64()?;
            let mut digits: Vec<i64> = bases.as_i64_vec().unwrap_or_default().iter().rev().map(|&b| {
                let digit = n.checked_rem(b).unwrap_or(0);
                n = n.checked_div(b).unwrap_or(0);
                digit
            }).collect();
            digits.reverse();
            return Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(digits))));
        }
        _ => {}
    }
    let delim = lhs.as_str().ok_or_else(|| KError::ty("vs expects char/string/sym delimiter"))?;
    let text = rhs.as_str().ok_or_else(|| KError::ty("vs expects string RHS"))?;
    let parts: Vec<K> = if delim.is_empty() {
        text.lines().map(K::string).collect()
    } else {
        text.split(&delim).map(K::string).collect()
    };
    Ok(K::Vector(ColVec::General(Attr::None, Arc::new(parts))))
}

fn sv_op(lhs: &K, rhs: &K) -> KResult<K> {
    if let (K::Sym(sep), K::Vector(ColVec::Sym(_, syms))) = (lhs, rhs) {
        let joined: Vec<String> = syms.iter().map(|&s| resolve(s).into()).collect();
        // symbols that start with a path are joined into a path
        let path = joined.first().is_some_and(|s| s.starts_with(':'));
        let d = if !sep.is_null() { resolve(*sep) } else if path { "/" } else { "." };
        return Ok(K::Sym(intern(&joined.join(d))));
    }
    // lines of text, each ended
    if let (K::Sym(sep), K::Vector(ColVec::General(_, lines))) = (lhs, rhs) {
        if sep.is_null() {
            let text: Option<Vec<String>> = lines.iter().map(|l| l.as_str().map(|s| s + "\n")).collect();
            return text.map(|t| K::string(&t.concat())).ok_or_else(|| KError::ty("` sv joins strings"));
        }
    }
    // a number from its bytes, its bits, or its digits in a base or a list of bases
    match (lhs, rhs) {
        (K::Byte(0), K::Vector(ColVec::Byte(_, b))) => {
            return Ok(match b.as_slice() {
                [x, y] => K::Short(i16::from_be_bytes([*x, *y])),
                b if b.len() == 4 => K::Int(i32::from_be_bytes([b[0], b[1], b[2], b[3]])),
                b if b.len() == 8 => K::Long(i64::from_be_bytes(std::array::from_fn(|i| b[i]))),
                b if b.len() == 16 => K::Guid(std::array::from_fn(|i| b[i])),
                _ => return Err(KError::length("0x0 sv takes 2, 4, 8 or 16 bytes")),
            });
        }
        (K::Bool(false), K::Vector(ColVec::Bool(_, bits))) => {
            let n = bits.iter().fold(0u64, |n, b| n << 1 | u64::from(b));
            return Ok(match bits.len() {
                8 => K::Byte(n as u8),
                16 => K::Short(n as i16),
                32 => K::Int(n as i32),
                64 => K::Long(n as i64),
                _ => return Err(KError::length("0b sv takes 8, 16, 32 or 64 bits")),
            });
        }
        (K::Long(_) | K::Int(_) | K::Vector(_), K::Vector(digits)) if digits.as_i64_vec().is_some() => {
            let digits = digits.as_i64_vec().unwrap_or_default();
            let bases = match lhs {
                K::Vector(b) => b.as_i64_vec(),
                base => Some(vec![base.as_i64()?; digits.len()]),
            };
            if let Some(bases) = bases.filter(|b| b.len() == digits.len()) {
                return Ok(K::Long(digits.iter().zip(bases).fold(0i64, |n, (&d, b)| n.wrapping_mul(b).wrapping_add(d))));
            }
        }
        _ => {}
    }
    let delim = lhs.as_str().ok_or_else(|| KError::ty("sv expects char/string/sym delimiter"))?;
    let K::Vector(cv) = rhs else {
        return Err(KError::ty("sv expects list of strings/symbols"));
    };
    let mut parts = Vec::with_capacity(cv.len());
    for i in 0..cv.len() {
        parts.push(cv.get_atom(i).as_str().unwrap_or_else(|| cv.get_atom(i).cell_text()));
    }
    Ok(K::string(&parts.join(&delim)))
}

// ----- Time Bucketing (`xbar`), Moving Windows, Weighted Aggs ---------------

fn xbar_op(lhs: &K, rhs: &K) -> KResult<K> {
    if let K::Float(k) = *lhs {
        if k <= 0.0 {
            return Err(KError::domain("xbar interval must be positive"));
        }
        return float_arith_op(lhs, rhs, |k, v| k * (v / k).floor());
    }
    let k = lhs.as_i64()?;
    if k <= 0 {
        return Err(KError::domain("xbar interval must be positive"));
    }
    let bar_i64 = |v: i64| if v == NULL_LONG { NULL_LONG } else { k * v.div_euclid(k) };
    let bar_i32 = |v: i32| if v == NULL_INT { NULL_INT } else { (k as i32) * v.div_euclid(k as i32) };

    match rhs {
        K::Long(v) => Ok(K::Long(bar_i64(*v))),
        K::Int(v) => Ok(K::Int(bar_i32(*v))),
        K::Date(v) => Ok(K::Date(bar_i32(*v))),
        K::Month(v) => Ok(K::Month(bar_i32(*v))),
        K::Minute(v) => Ok(K::Minute(bar_i32(*v))),
        K::Second(v) => Ok(K::Second(bar_i32(*v))),
        K::Time(v) => Ok(K::Time(bar_i32(*v))),
        K::Timestamp(v) => Ok(K::Timestamp(bar_i64(*v))),
        K::Timespan(v) => Ok(K::Timespan(bar_i64(*v))),
        K::Float(v) => {
            let kf = k as f64;
            Ok(K::Float(if v.is_nan() { f64::NAN } else { kf * (v / kf).floor() }))
        }
        K::Vector(cv) => match cv {
            ColVec::Long(_, xs) => Ok(K::Vector(ColVec::Long(Attr::None, Arc::new(par::map(xs, |&v| bar_i64(v)))))),
            ColVec::Int(_, xs) => Ok(K::Vector(ColVec::Int(Attr::None, Arc::new(par::map(xs, |&v| bar_i32(v)))))),
            ColVec::Date(_, xs) => Ok(K::Vector(ColVec::Date(Attr::None, Arc::new(par::map(xs, |&v| bar_i32(v)))))),
            ColVec::Month(_, xs) => Ok(K::Vector(ColVec::Month(Attr::None, Arc::new(par::map(xs, |&v| bar_i32(v)))))),
            ColVec::Minute(_, xs) => Ok(K::Vector(ColVec::Minute(Attr::None, Arc::new(par::map(xs, |&v| bar_i32(v)))))),
            ColVec::Second(_, xs) => Ok(K::Vector(ColVec::Second(Attr::None, Arc::new(par::map(xs, |&v| bar_i32(v)))))),
            ColVec::Time(_, xs) => Ok(K::Vector(ColVec::Time(Attr::None, Arc::new(par::map(xs, |&v| bar_i32(v)))))),
            ColVec::Timestamp(_, xs) => Ok(K::Vector(ColVec::Timestamp(Attr::None, Arc::new(par::map(xs, |&v| bar_i64(v)))))),
            ColVec::Timespan(_, xs) => Ok(K::Vector(ColVec::Timespan(Attr::None, Arc::new(par::map(xs, |&v| bar_i64(v)))))),
            ColVec::Float(_, xs) => {
                let kf = k as f64;
                Ok(K::Vector(ColVec::Float(Attr::None, Arc::new(par::map(xs, |&v| if v.is_nan() { f64::NAN } else { kf * (v / kf).floor() })))))
            }
            _ => Err(KError::ty("xbar requires numeric or temporal vector")),
        },
        _ => Err(KError::ty("xbar requires numeric or temporal value")),
    }
}

fn moving_op(lhs: &K, rhs: &K, kind: Moving) -> KResult<K> {
    let w = lhs.as_i64()?.max(1) as usize;
    let K::Vector(cv) = rhs else {
        return Err(KError::ty("moving window requires vector RHS"));
    };
    windows::moving(kind, w, cv).map(K::Vector).ok_or_else(|| KError::ty("moving window requires numeric vector"))
}

fn ema_op(lhs: &K, rhs: &K) -> KResult<K> {
    let alpha = lhs.as_f64()?;
    let K::Vector(cv) = rhs else {
        return Err(KError::ty("ema requires numeric vector RHS"));
    };
    let fs = cv.as_f64_vec().ok_or_else(|| KError::ty("ema requires numeric vector"))?;
    let mut out = Vec::with_capacity(fs.len());
    let mut acc = f64::NAN;
    for v in fs {
        if v.is_nan() {
            out.push(acc);
        } else if acc.is_nan() {
            acc = v;
            out.push(acc);
        } else {
            acc = alpha * v + (1.0 - alpha) * acc;
            out.push(acc);
        }
    }
    Ok(K::Vector(ColVec::Float(Attr::None, Arc::new(out))))
}

fn weighted_op(lhs: &K, rhs: &K, divide_by_weights: bool) -> KResult<K> {
    if [lhs, rhs].iter().any(|x| matches!(x, K::Vector(ColVec::General(..)))) {
        let sum = sum_op(&arith_op(lhs, rhs, ArithOp::Mul)?)?;
        return if divide_by_weights { float_arith_op(&sum, &sum_op(lhs)?, |a, b| a / b) } else { Ok(sum) };
    }
    if lhs.is_atom() && rhs.is_atom() {
        let w = lhs.as_f64()?;
        let x = rhs.as_f64()?;
        return Ok(K::Float(if divide_by_weights { if w == 0.0 { f64::NAN } else { x } } else { w * x }));
    }
    let ws = match lhs {
        K::Vector(cv) => floats(cv).ok_or_else(|| KError::ty("wavg/wsum weights must be numeric"))?,
        a => Cow::Owned(vec![a.as_f64()?; rhs.count()]),
    };
    let xs = match rhs {
        K::Vector(cv) => floats(cv).ok_or_else(|| KError::ty("wavg/wsum values must be numeric"))?,
        b => Cow::Owned(vec![b.as_f64()?; lhs.count()]),
    };
    if ws.len() != xs.len() {
        return Err(KError::length("wavg/wsum length mismatch"));
    }
    let (num, den) = weighted_totals(&ws, &xs);
    Ok(K::Float(if divide_by_weights { if den == 0.0 { f64::NAN } else { num / den } } else { num }))
}

/// The sum of the products of weights and values, and that of the weights, where neither is null: added up in the
/// pieces that `sum` takes.
fn weighted_totals(ws: &[f64], xs: &[f64]) -> (f64, f64) {
    let part = |(ws, xs): (&[f64], &[f64])| {
        let pairs = ws.iter().zip(xs).filter(|(w, x)| !w.is_nan() && !x.is_nan());
        pairs.fold((0.0, 0.0), |(num, den), (w, x)| (num + w * x, den + w))
    };
    if ws.len() < par::PAR {
        return part((ws, xs));
    }
    let parts: Vec<(f64, f64)> = ws.par_chunks(par::PIECE).zip(xs.par_chunks(par::PIECE)).map(|(w, x)| part((w, x))).collect();
    parts.into_iter().fold((0.0, 0.0), |a, b| (a.0 + b.0, a.1 + b.1))
}

fn cov_cor_op(lhs: &K, rhs: &K, corr: bool) -> KResult<K> {
    let (K::Vector(ca), K::Vector(cb)) = (lhs, rhs) else {
        return Err(KError::ty("cov/cor requires two numeric vectors"));
    };
    let fa = ca.as_f64_vec().ok_or_else(|| KError::ty("cov/cor requires numeric vectors"))?;
    let fb = cb.as_f64_vec().ok_or_else(|| KError::ty("cov/cor requires numeric vectors"))?;
    if fa.len() != fb.len() {
        return Err(KError::length("cov/cor length mismatch"));
    }
    let pairs: Vec<(f64, f64)> = fa.into_iter().zip(fb).filter(|(a, b)| !a.is_nan() && !b.is_nan()).collect();
    if pairs.is_empty() {
        return Ok(K::Float(f64::NAN));
    }
    let n = pairs.len() as f64;
    let mx = pairs.iter().map(|p| p.0).sum::<f64>() / n;
    let my = pairs.iter().map(|p| p.1).sum::<f64>() / n;
    let cov = pairs.iter().map(|(x, y)| (x - mx) * (y - my)).sum::<f64>() / n;
    if !corr {
        return Ok(K::Float(cov));
    }
    let vx = pairs.iter().map(|(x, _)| (x - mx) * (x - mx)).sum::<f64>() / n;
    let vy = pairs.iter().map(|(_, y)| (y - my) * (y - my)).sum::<f64>() / n;
    let denom = (vx * vy).sqrt();
    Ok(K::Float(if denom == 0.0 { f64::NAN } else { cov / denom }))
}

// ----- Binary Search (`bin` / `binr`), Table Verbs, Set Ops -----------------

/// `bin`: for each item of `rhs` the last place `i` of the sorted `lhs` with `lhs[i] <= x` (`-1` if there is none);
/// `binr` (`right`): the first with `lhs[i] >= x` (`count lhs` if there is none).
fn bin_search_op(lhs: &K, rhs: &K, right: bool) -> KResult<K> {
    let K::Vector(sorted) = lhs else {
        return Err(KError::ty("bin/binr LHS must be a sorted vector"));
    };
    let probes = match rhs {
        K::Vector(probes) => probes.clone(),
        atom => ColVec::from_atoms(vec![atom.clone()]),
    };
    let order = typed::comparer(sorted, &probes);
    let place = |j: usize| match right {
        true => typed::partition(sorted.len(), |i| order(i, j) == Ordering::Less) as i64,
        false => typed::partition(sorted.len(), |i| order(i, j) != Ordering::Greater) as i64 - 1,
    };
    Ok(match rhs {
        K::Vector(_) => K::Vector(ColVec::Long(Attr::None, Arc::new(par::tabulate(probes.len(), place)))),
        _ => K::Long(place(0)),
    })
}

pub(crate) fn extract_sym_list(k: &K) -> KResult<Vec<SymId>> {
    match k {
        K::Sym(s) => Ok(if s.is_null() { vec![] } else { vec![*s] }),
        K::Vector(ColVec::Sym(_, xs)) => Ok((**xs).clone()),
        K::Vector(ColVec::General(_, xs)) if xs.is_empty() => Ok(vec![]),
        _ => Err(KError::ty("expected symbol or symbol vector")),
    }
}

/// Sort `rhs` by `stages` (outermost to innermost `(cols, desc)`), optionally taking only the first `top_k` rows.
pub(crate) fn table_sort_multi(stages: &[(Vec<SymId>, bool)], rhs: &K, top_k: Option<usize>) -> KResult<K> {
    let (flip, key_len) = match rhs {
        K::Table(t) => ((**t).clone(), None),
        K::KeyedTable(kt) => (kt.unkey(), Some(kt.keys.ncols())),
        _ => return Err(KError::ty("xasc/xdesc RHS must be a table")),
    };
    let mut specs_idx: Vec<(usize, bool)> = Vec::new();
    let mut first_stage_asc_col: Option<usize> = None;
    let mut saw_nonempty = false;
    for (cols, desc) in stages {
        if cols.is_empty() {
            continue;
        }
        for (j, &s) in cols.iter().enumerate() {
            let ci = flip.col_idx(s).ok_or_else(|| KError::value(resolve(s)))?;
            if !saw_nonempty && j == 0 && !*desc {
                first_stage_asc_col = Some(ci);
            }
            if !specs_idx.iter().any(|&(existing, _)| existing == ci) {
                specs_idx.push((ci, *desc));
            }
        }
        saw_nonempty = true;
    }
    if specs_idx.is_empty() {
        return match top_k {
            Some(k) => sublist_op(&K::Long(k as i64), rhs),
            None => Ok(rhs.clone()),
        };
    }
    let specs: Vec<(&ColVec, bool)> = specs_idx.iter().map(|&(ci, d)| (&flip.vals[ci], d)).collect();
    let row_idx = order_rows(&specs, flip.nrows(), top_k);
    let mut sorted = flip.gather(&row_idx);
    if top_k.is_none() {
        if let Some(first_ci) = first_stage_asc_col {
            sorted.vals[first_ci].set_attr_unchecked(Attr::Sorted);
        }
    }
    match key_len {
        Some(nk) => KeyedTable::from_flip_nkeys(&sorted, nk),
        None => Ok(K::Table(Arc::new(sorted))),
    }
}

pub fn table_sort_op(lhs: &K, rhs: &K, desc: bool) -> KResult<K> {
    let sort_cols = extract_sym_list(lhs)?;
    table_sort_multi(&[(sort_cols, desc)], rhs, None)
}

pub fn xkey_op(lhs: &K, rhs: &K) -> KResult<K> {
    let flip = match rhs {
        K::Table(t) => (**t).clone(),
        K::KeyedTable(kt) => kt.unkey(),
        _ => return Err(KError::ty("xkey RHS must be a table")),
    };
    if matches!(lhs, K::Vector(v) if v.is_empty()) {
        return Ok(K::Table(Arc::new(flip)));
    }
    let key_cols = extract_sym_list(lhs)?;
    KeyedTable::from_flip_key_names(&flip, &key_cols)
}

fn xcol_op(lhs: &K, rhs: &K) -> KResult<K> {
    let new_names = extract_sym_list(lhs)?;
    let (mut flip, key_len) = match rhs {
        K::Table(t) => ((**t).clone(), None),
        K::KeyedTable(kt) => (kt.unkey(), Some(kt.keys.ncols())),
        _ => return Err(KError::ty("xcol RHS must be a table")),
    };
    if new_names.len() > flip.cols.len() {
        return Err(KError::length("more column names given to xcol than table has"));
    }
    for (i, &n) in new_names.iter().enumerate() {
        flip.cols[i] = n;
    }
    match key_len {
        Some(nk) => KeyedTable::from_flip_nkeys(&flip, nk),
        None => Ok(K::Table(Arc::new(flip))),
    }
}

fn xcols_op(lhs: &K, rhs: &K) -> KResult<K> {
    let lead = extract_sym_list(lhs)?;
    let K::Table(t) = rhs else {
        return Err(KError::ty("xcols RHS must be an unkeyed table"));
    };
    let mut cols = Vec::with_capacity(t.ncols());
    let mut vals = Vec::with_capacity(t.ncols());
    for &s in &lead {
        let idx = t.col_idx(s).ok_or_else(|| KError::value(resolve(s)))?;
        cols.push(s);
        vals.push(t.vals[idx].clone());
    }
    for (c, v) in t.cols.iter().zip(&t.vals) {
        if !lead.contains(c) {
            cols.push(*c);
            vals.push(v.clone());
        }
    }
    Ok(K::Table(Arc::new(Flip { cols, vals })))
}

fn xgroup_op(lhs: &K, rhs: &K) -> KResult<K> {
    let key_cols = extract_sym_list(lhs)?;
    let flip = match rhs {
        K::Table(t) => (**t).clone(),
        K::KeyedTable(kt) => kt.unkey(),
        _ => return Err(KError::ty("xgroup RHS must be a table")),
    };
    let mut k_idx = Vec::with_capacity(key_cols.len());
    for &k in &key_cols {
        k_idx.push(flip.col_idx(k).ok_or_else(|| KError::value(resolve(k)))?);
    }
    let v_idx: Vec<usize> = (0..flip.ncols()).filter(|i| !k_idx.contains(i)).collect();

    let keys: Vec<ColVec> = k_idx.iter().map(|&ki| flip.vals[ki].clone()).collect();
    let (first_rows, groups) = group_rows(&keys, flip.nrows());
    let keys_flip = Flip {
        cols: key_cols,
        vals: k_idx.iter().map(|&ki| flip.vals[ki].gather(&first_rows)).collect(),
    };
    let vals_flip = Flip {
        cols: v_idx.iter().map(|&vi| flip.cols[vi]).collect(),
        vals: v_idx
            .iter()
            .map(|&vi| {
                let col_lists: Vec<K> = groups.iter().map(|g| K::Vector(flip.vals[vi].gather(g))).collect();
                ColVec::General(Attr::None, Arc::new(col_lists))
            })
            .collect(),
    };
    Ok(K::KeyedTable(Arc::new(KeyedTable::from_flips(keys_flip, vals_flip))))
}

fn set_op(lhs: &K, rhs: &K, kind: SetOp) -> KResult<K> {
    if let (K::Table(a), K::Table(b)) = (lhs, rhs) {
        return rows::set(a, b, kind);
    }
    let list = |x: &K| match x {
        K::Dict(d) => (*d.vals).clone(),
        atom if atom.is_atom() => enlist_op(atom),
        other => other.clone(),
    };
    let (a, b) = (list(lhs), list(rhs));
    let (K::Vector(va), K::Vector(vb)) = (&a, &b) else {
        return Err(KError::ty("inter/union/except expects vectors"));
    };
    // lists of one fixed-width type are told apart by their bits, as `in` does
    let bits = va.type_num() == vb.type_num() && !matches!(va, ColVec::Enum(..)) && va.key_bits().is_some() && vb.key_bits().is_some();
    if bits && !matches!(kind, SetOp::Union) {
        let K::Vector(ColVec::Bool(_, found)) = in_op(&a, &b)? else { unreachable!("`in` of a list gives booleans") };
        let found = if matches!(kind, SetOp::Inter) { (*found).clone() } else { found.not() };
        return Ok(K::Vector(va.gather(&par::true_rows(&found))));
    }
    match kind {
        SetOp::Union => distinct_op(&K::Vector(va.concat(vb))),
        SetOp::Inter => {
            let bset: HashSet<Vec<u8>> = (0..vb.len()).map(|i| vb.get_atom(i).hash_key()).collect();
            let keep: Vec<usize> = (0..va.len()).filter(|&i| bset.contains(&va.get_atom(i).hash_key())).collect();
            Ok(K::Vector(va.gather(&keep)))
        }
        SetOp::Except => {
            let bset: HashSet<Vec<u8>> = (0..vb.len()).map(|i| vb.get_atom(i).hash_key()).collect();
            let keep: Vec<usize> = (0..va.len()).filter(|&i| !bset.contains(&va.get_atom(i).hash_key())).collect();
            Ok(K::Vector(va.gather(&keep)))
        }
    }
}

fn cross_op(lhs: &K, rhs: &K) -> KResult<K> {
    match (lhs, rhs) {
        (K::Table(ta), K::Table(tb)) => {
            let na = ta.nrows();
            let nb = tb.nrows();
            fits(na.saturating_mul(nb), 32)?;
            let mut ia = Vec::with_capacity(na * nb);
            let mut ib = Vec::with_capacity(na * nb);
            for r1 in 0..na {
                for r2 in 0..nb {
                    ia.push(r1);
                    ib.push(r2);
                }
            }
            let fa = ta.gather(&ia);
            let fb = tb.gather(&ib);
            let mut cols = fa.cols;
            let mut vals = fa.vals;
            for (c, v) in fb.cols.into_iter().zip(fb.vals) {
                if let Some(pos) = cols.iter().position(|&x| x == c) {
                    vals[pos] = v;
                } else {
                    cols.push(c);
                    vals.push(v);
                }
            }
            Ok(K::Table(Arc::new(Flip { cols, vals })))
        }
        _ => {
            let a = if lhs.is_atom() { enlist_op(lhs) } else { lhs.clone() };
            let b = if rhs.is_atom() { enlist_op(rhs) } else { rhs.clone() };
            let (K::Vector(va), K::Vector(vb)) = (&a, &b) else {
                return Err(KError::ty("cross expects lists or tables"));
            };
            fits(va.len().saturating_mul(vb.len()), 64)?;
            let mut out = Vec::with_capacity(va.len() * vb.len());
            for i in 0..va.len() {
                for j in 0..vb.len() {
                    out.push(concat_k(&va.get_atom(i), &vb.get_atom(j))?);
                }
            }
            Ok(K::Vector(ColVec::General(Attr::None, Arc::new(out))))
        }
    }
}

// ----- Indexing (`x[i; j]`) & Dictionary Lookup -----------------------------

pub fn dict_lookup(d: &Dict, key: &K) -> KResult<K> {
    if matches!(key, K::Null) {
        return Ok((*d.vals).clone());
    }
    if let (K::Vector(ColVec::General(_, keys)), K::Vector(_)) = (&*d.keys, key) {
        if let Some(i) = keys.iter().position(|k| k == key) {
            return index_k(&d.vals, &[Some(K::Long(i as i64))]);
        }
    }
    if let K::Vector(kv) = key {
        // many keys of the simple type of the dictionary's own are found together, as `?` finds them
        if let (K::Vector(held), K::Vector(vals)) = (&*d.keys, &*d.vals) {
            if !kv.is_empty() && kv.type_num() == held.type_num() && !held.is_list() && !matches!(held, ColVec::Enum(..)) {
                return lookup_all(held, vals, kv);
            }
        }
        // (a string is one key, unless the keys are characters)
        if !matches!(kv, ColVec::Char(_, _)) || matches!(&*d.keys, K::Vector(ColVec::Char(_, _))) {
            let mut out = Vec::with_capacity(kv.len());
            for i in 0..kv.len() {
                out.push(dict_lookup(d, &kv.get_atom(i))?);
            }
            return Ok(K::Vector(ColVec::from_atoms(out)));
        }
    }
    let K::Vector(keys_cv) = &*d.keys else {
        return Err(KError::ty("corrupt dictionary keys"));
    };
    // (with sorted keys, a missing key has the value of the greatest key below it)
    let found = match keys_cv.attr() {
        Attr::Sorted => {
            let wanted = ColVec::from_atoms(vec![key.clone()]);
            let order = typed::comparer(keys_cv, &wanted);
            let below = typed::partition(keys_cv.len(), |i| order(i, 0) == Ordering::Less);
            let there = below < keys_cv.len() && keys_cv.slice(below, 1).position(key).is_some();
            if there { Some(below) } else { below.checked_sub(1) }
        }
        _ => match crate::index::find_first(keys_cv, key) {
            Some(i) => Some(i).filter(|&i| i < keys_cv.len()),
            None => keys_cv.position(key),
        },
    };
    if let Some(i) = found {
        return index_k(&d.vals, &[Some(K::Long(i as i64))]);
    }
    // Missing key in kdb+ returns a typed null of the value vector!
    if let K::Vector(vals_cv) = &*d.vals {
        Ok(vals_cv.null_atom())
    } else {
        Ok(K::Null)
    }
}

/// The values of a dictionary for each of the keys `wanted`, which are of the type of its keys `held`.
fn lookup_all(held: &ColVec, vals: &ColVec, wanted: &ColVec) -> KResult<K> {
    let found = find_or_roll_op(&K::Vector(held.clone()), &K::Vector(wanted.clone()))?;
    let K::Vector(ColVec::Long(_, found)) = found else { unreachable!("`?` of two simple lists gives longs") };
    let order = typed::comparer(held, wanted);
    let places = par::tabulate(found.len(), |j| {
        let place = found[j] as usize;
        if place < held.len() || held.attr() != Attr::Sorted {
            return place;
        }
        typed::partition(held.len(), |i| order(i, j) == Ordering::Less).checked_sub(1).unwrap_or(held.len())
    });
    Ok(K::Vector(match vals {
        // (a missing value of a list of lists is a null)
        ColVec::General(..) | ColVec::Strings(..) => {
            ColVec::from_atoms(places.into_iter().map(|p| if p < held.len() { vals.get_atom(p) } else { K::Null }).collect())
        }
        _ => vals.gather(&places),
    }))
}

pub fn index_k(target: &K, args: &[Option<K>]) -> KResult<K> {
    if args.is_empty() {
        return Ok(target.clone());
    }
    let first = args[0].as_ref();
    let rest = &args[1..];

    let step = match target {
        K::Vector(cv) => match first {
            None | Some(K::Null) => K::Vector(cv.clone()),
            Some(idx_k) if idx_k.is_atom() => cv.get_signed(idx_k.as_i64()?),
            Some(K::Dict(d)) => K::Dict(Arc::new(Dict { keys: d.keys.clone(), vals: Box::new(index_k(target, &[Some((*d.vals).clone())])?) })),
            Some(K::Vector(ColVec::General(_, parts))) => {
                let items: KResult<Vec<K>> = parts.iter().map(|p| index_k(target, &[Some(p.clone())])).collect();
                K::Vector(ColVec::from_atoms(items?))
            }
            Some(K::Vector(idx_cv)) => {
                let is = idx_cv.as_i64_vec().ok_or_else(|| KError::ty("vector index must be integer"))?;
                K::Vector(cv.gather_signed(&is))
            }
            _ => return Err(KError::ty("invalid vector index")),
        },
        K::Dict(d) if matches!(first, None | Some(K::Null)) && !rest.is_empty() => {
            return Ok(K::Dict(Arc::new(Dict { keys: d.keys.clone(), vals: Box::new(index_k(&d.vals, args)?) })));
        }
        K::Dict(d) => match first {
            None | Some(K::Null) => (*d.vals).clone(),
            Some(k) => dict_lookup(d, k)?,
        },
        K::Table(t) => {
            // `t[row_spec]` or `t[row_spec; col_spec]` or `t[`col]`!
            if rest.is_empty() {
                match first {
                    None | Some(K::Null) => K::Table(t.clone()),
                    Some(K::Sym(col)) => t.col(*col).cloned().map(K::Vector).ok_or_else(|| KError::value(resolve(*col)))?,
                    Some(K::Vector(ColVec::Sym(_, cols))) => {
                        let column = |&c| t.col(c).cloned().map(K::Vector).ok_or_else(|| KError::value(resolve(c)));
                        K::Vector(ColVec::from_atoms(cols.iter().map(column).collect::<KResult<_>>()?))
                    }
                    Some(row_k) if row_k.is_atom() => {
                        let r = row_k.as_i64()?;
                        if r < 0 || (r as usize) >= t.nrows() {
                            first_op(&K::Table(Arc::new(t.gather(&[]))))
                        } else {
                            K::Dict(Arc::new(t.row_dict(r as usize)))
                        }
                    }
                    Some(K::Vector(idx_cv)) => {
                        let is = idx_cv.as_i64_vec().ok_or_else(|| KError::ty("table row index must be integer or symbol"))?;
                        let u: Vec<usize> = is.into_iter().map(|i| if i >= 0 && (i as usize) < t.nrows() { i as usize } else { usize::MAX }).collect();
                        K::Table(Arc::new(t.gather(&u)))
                    }
                    _ => return Err(KError::ty("invalid table index")),
                }
            } else {
                // 2D table indexing `t[rows; cols]`
                let sub_rows = match first {
                    None | Some(K::Null) => (**t).clone(),
                    Some(rk) if rk.is_atom() => {
                        let r = rk.as_i64()?;
                        let idx = if r >= 0 && (r as usize) < t.nrows() { r as usize } else { usize::MAX };
                        let row_d = K::Dict(Arc::new(t.gather(&[idx]).row_dict(0)));
                        return match rest {
                            [None] => Ok(row_d),
                            _ => index_k(&row_d, rest),
                        };
                    }
                    Some(K::Vector(icv)) => {
                        let is = icv.as_i64_vec().ok_or_else(|| KError::ty("table row index must be integer"))?;
                        let u: Vec<usize> = is.into_iter().map(|i| if i >= 0 && (i as usize) < t.nrows() { i as usize } else { usize::MAX }).collect();
                        t.gather(&u)
                    }
                    _ => return Err(KError::ty("invalid table row index")),
                };
                return match rest[0].as_ref() {
                    None | Some(K::Null) => Ok(K::Table(Arc::new(sub_rows))),
                    Some(K::Sym(col)) => sub_rows.col(*col).cloned().map(K::Vector).ok_or_else(|| KError::value(resolve(*col))),
                    Some(K::Vector(ColVec::Sym(_, cols))) => subset_table_or_dict(cols, &K::Table(Arc::new(sub_rows))),
                    _ => Err(KError::ty("table column index must be symbol or symbol vector")),
                };
            }
        }
        K::KeyedTable(kt) => {
            // Indexing a KeyedTable looks up by key (`kt[\`AAPL]` or `kt[([] sym: \`AAPL\`MSFT)]`)!
            // (a key given by name is the list of its values)
            let by_name = match first {
                Some(K::Dict(d)) => {
                    let values: KResult<Vec<K>> = kt.keys.cols.iter().map(|&c| dict_lookup(d, &K::Sym(c))).collect();
                    let mut values = values?;
                    Some(if values.len() == 1 { values.remove(0) } else { K::Vector(ColVec::from_atoms(values)) })
                }
                _ => None,
            };
            match by_name.as_ref().or(first) {
                None | Some(K::Null) => K::Table(Arc::new(kt.vals.clone())),
                Some(K::Table(probe_keys)) => {
                    let joined = crate::engine::joins::lookup_keyed_rows(kt, probe_keys)?;
                    K::Table(Arc::new(joined))
                }
                Some(k) => {
                    if kt.keys.ncols() == 1 {
                        if k.is_atom() {
                            let wanted = ColVec::from_atoms(vec![k.clone()]);
                            let indexed = crate::index::key_rows(kt, &[&wanted], 1);
                            let found = indexed.map_or_else(|| kt.keys.vals[0].position(k), |rows| rows[0]);
                            match found {
                                Some(r) => K::Dict(Arc::new(kt.vals.row_dict(r))),
                                None => first_op(&K::Table(Arc::new(kt.vals.gather(&[])))),
                            }
                        } else if let K::Vector(probe_cv) = k {
                            let probe_flip = Flip { cols: vec![kt.keys.cols[0]], vals: vec![probe_cv.clone()] };
                            K::Table(Arc::new(crate::engine::joins::lookup_keyed_rows(kt, &probe_flip)?))
                        } else {
                            return Err(KError::ty("invalid keyed table lookup"));
                        }
                    } else if let K::Vector(tuple_cv) = k {
                        let several = match tuple_cv {
                            ColVec::General(_, items) => rows::from_rows(&kt.keys.cols, &kt.keys.vals, items),
                            _ => None,
                        };
                        if let Some(probe) = several {
                            K::Table(Arc::new(crate::engine::joins::lookup_keyed_rows(kt, &probe?)?))
                        } else if tuple_cv.len() == kt.keys.ncols() {
                            let wanted: Vec<ColVec> = (0..kt.keys.ncols()).map(|c| ColVec::from_atoms(vec![tuple_cv.get_atom(c)])).collect();
                            let indexed = crate::index::key_rows(kt, &wanted.iter().collect::<Vec<_>>(), 1);
                            let found = indexed.map_or_else(
                                || (0..kt.nrows()).find(|&r| (0..kt.keys.ncols()).all(|c| kt.keys.vals[c].get_atom(r).hash_key() == tuple_cv.get_atom(c).hash_key())),
                                |rows| rows[0],
                            );
                            match found {
                                Some(r) => K::Dict(Arc::new(kt.vals.row_dict(r))),
                                None => first_op(&K::Table(Arc::new(kt.vals.gather(&[])))),
                            }
                        } else {
                            return Err(KError::length("composite key lookup length mismatch"));
                        }
                    } else {
                        return Err(KError::ty("composite keyed table requires tuple or table key"));
                    }
                }
            }
        }
        _ => return Err(KError::ty(format!("cannot index value of type {}h", target.type_num()))),
    };

    if rest.is_empty() {
        Ok(step)
    } else if matches!(&step, K::Vector(v) if !matches!(v, ColVec::Char(_, _))) && first.is_none_or(|f| matches!(f, K::Null) || matches!(f, K::Vector(_))) {
        // Cross-section indexing `m[; 1]` or `m[0 1; 2]`!
        if let K::Vector(rows_cv) = &step {
            let mut out = Vec::with_capacity(rows_cv.len());
            for i in 0..rows_cv.len() {
                out.push(index_k(&rows_cv.get_atom(i), rest)?);
            }
            Ok(K::Vector(ColVec::from_atoms(out)))
        } else {
            unreachable!()
        }
    } else {
        index_k(&step, rest)
    }
}
