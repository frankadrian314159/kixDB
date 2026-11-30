//! Core `K` value model, typed columnar vectors (`ColVec`), attributes (`Attr`), tables (`Flip`, `KeyedTable`),
//! dictionaries (`Dict`), callables (`Func`), and temporal/null sentinels matching kdb+.
use crate::ast::Expr;
use crate::error::{KError, KResult};
use crate::sym::{intern, resolve, SymId};
use chrono::NaiveDate;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

// ----- Null & infinity sentinels (matching kdb+) ----------------------------

pub const NULL_SHORT: i16 = i16::MIN;
pub const NINF_SHORT: i16 = i16::MIN + 1;
pub const INF_SHORT: i16 = i16::MAX;

pub const NULL_INT: i32 = i32::MIN;
pub const NINF_INT: i32 = i32::MIN + 1;
pub const INF_INT: i32 = i32::MAX;

pub const NULL_LONG: i64 = i64::MIN;
pub const NINF_LONG: i64 = i64::MIN + 1;
pub const INF_LONG: i64 = i64::MAX;

pub const NULL_GUID: [u8; 16] = [0u8; 16];
pub const NULL_CHAR: u8 = b' ';

/// Days between 1970-01-01 and kdb+'s epoch 2000-01-01.
pub const KDB_EPOCH_UNIX_DAYS: i64 = 10_957;
pub const NANOS_PER_SEC: i64 = 1_000_000_000;
pub const NANOS_PER_MILLI: i64 = 1_000_000;
pub const NANOS_PER_MIN: i64 = 60 * NANOS_PER_SEC;
pub const NANOS_PER_HOUR: i64 = 3600 * NANOS_PER_SEC;
pub const NANOS_PER_DAY: i64 = 86_400 * NANOS_PER_SEC;

#[inline]
pub fn is_null_f32(v: f32) -> bool {
    v.is_nan()
}

#[inline]
pub fn is_null_f64(v: f64) -> bool {
    v.is_nan()
}

// ----- Temporal conversion & formatting helpers -----------------------------

fn kdb_epoch() -> NaiveDate {
    NaiveDate::from_ymd_opt(2000, 1, 1).unwrap()
}

pub fn date_from_ymd(year: i32, month: u32, day: u32) -> Option<i32> {
    let d = NaiveDate::from_ymd_opt(year, month, day)?;
    Some((d - kdb_epoch()).num_days() as i32)
}

pub fn ymd_from_date(days: i32) -> Option<(i32, u32, u32)> {
    if days == NULL_INT || days == INF_INT || days == NINF_INT {
        return None;
    }
    // Branchless civil-from-days shifted to 0000-03-01 (2000-01-01 = day 730_425).
    let z = (days as i64) + 730_425;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    Some(((y + i64::from(m <= 2)) as i32, m, d))
}

pub fn format_date(days: i32) -> String {
    if days == NULL_INT {
        "0Nd".into()
    } else if days == INF_INT {
        "0Wd".into()
    } else if days == NINF_INT {
        "-0Wd".into()
    } else if let Some((y, m, d)) = ymd_from_date(days) {
        format!("{y:04}.{m:02}.{d:02}")
    } else {
        "0Nd".into()
    }
}

pub fn format_month(months: i32) -> String {
    if months == NULL_INT {
        "0Nm".into()
    } else if months == INF_INT {
        "0Wm".into()
    } else if months == NINF_INT {
        "-0Wm".into()
    } else {
        // (a month far enough off wraps round, as it does in sums)
        let total = (2000 * 12i32).wrapping_add(months);
        let y = total.div_euclid(12);
        let m = total.rem_euclid(12) + 1;
        format!("{y:04}.{m:02}m")
    }
}

pub fn format_minute(mins: i32) -> String {
    if mins == NULL_INT {
        "0Nu".into()
    } else if mins == INF_INT {
        "0Wu".into()
    } else if mins == NINF_INT {
        "-0Wu".into()
    } else {
        let neg = if mins < 0 { "-" } else { "" };
        let a = mins.unsigned_abs();
        format!("{neg}{:02}:{:02}", a / 60, a % 60)
    }
}

pub fn format_second(secs: i32) -> String {
    if secs == NULL_INT {
        "0Nv".into()
    } else if secs == INF_INT {
        "0Wv".into()
    } else if secs == NINF_INT {
        "-0Wv".into()
    } else {
        let neg = if secs < 0 { "-" } else { "" };
        let a = secs.unsigned_abs();
        format!("{neg}{:02}:{:02}:{:02}", a / 3600, (a / 60) % 60, a % 60)
    }
}

pub fn format_time(ms: i32) -> String {
    if ms == NULL_INT {
        "0Nt".into()
    } else if ms == INF_INT {
        "0Wt".into()
    } else if ms == NINF_INT {
        "-0Wt".into()
    } else {
        let neg = if ms < 0 { "-" } else { "" };
        let a = ms.unsigned_abs();
        let s = a / 1000;
        format!("{neg}{:02}:{:02}:{:02}.{:03}", s / 3600, (s / 60) % 60, s % 60, a % 1000)
    }
}

pub fn format_timespan(ns: i64) -> String {
    if ns == NULL_LONG {
        "0Nn".into()
    } else if ns == INF_LONG {
        "0Wn".into()
    } else if ns == NINF_LONG {
        "-0Wn".into()
    } else {
        let neg = if ns < 0 { "-" } else { "" };
        let a = ns.unsigned_abs();
        let days = a / (NANOS_PER_DAY as u64);
        let rem = a % (NANOS_PER_DAY as u64);
        let secs = rem / 1_000_000_000;
        let sub = rem % 1_000_000_000;
        format!(
            "{neg}{days}D{:02}:{:02}:{:02}.{sub:09}",
            secs / 3600,
            (secs / 60) % 60,
            secs % 60
        )
    }
}

pub fn format_timestamp(ns: i64) -> String {
    if ns == NULL_LONG {
        "0Np".into()
    } else if ns == INF_LONG {
        "0Wp".into()
    } else if ns == NINF_LONG {
        "-0Wp".into()
    } else {
        let days = ns.div_euclid(NANOS_PER_DAY) as i32;
        let rem = ns.rem_euclid(NANOS_PER_DAY) as u64;
        let secs = rem / 1_000_000_000;
        let sub = rem % 1_000_000_000;
        let date_str = format_date(days);
        format!(
            "{date_str}D{:02}:{:02}:{:02}.{sub:09}",
            secs / 3600,
            (secs / 60) % 60,
            secs % 60
        )
    }
}

pub fn format_guid(g: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        g[0], g[1], g[2], g[3], g[4], g[5], g[6], g[7], g[8], g[9], g[10], g[11], g[12], g[13], g[14], g[15]
    )
}

pub fn parse_guid(s: &str) -> Option<[u8; 16]> {
    let hex: String = s.chars().filter(|c| *c != '-').collect();
    if hex.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    for i in 0..16 {
        out[i] = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

// ----- Column Attributes (`s#, `u#, `p#, `g#) -------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum Attr {
    #[default]
    None,
    /// `` `s# `` — sorted non-decreasing (enables binary search).
    Sorted,
    /// `` `u# `` — unique elements (hash lookup).
    Unique,
    /// `` `p# `` — parted / contiguous runs of identical values (HDB `sym`).
    Parted,
    /// `` `g# `` — grouped / dynamic inverted index.
    Grouped,
}

impl Attr {
    pub fn char(self) -> Option<char> {
        match self {
            Attr::None => None,
            Attr::Sorted => Some('s'),
            Attr::Unique => Some('u'),
            Attr::Parted => Some('p'),
            Attr::Grouped => Some('g'),
        }
    }

    pub fn prefix(self) -> &'static str {
        match self {
            Attr::None => "",
            Attr::Sorted => "`s#",
            Attr::Unique => "`u#",
            Attr::Parted => "`p#",
            Attr::Grouped => "`g#",
        }
    }

    pub fn from_sym(s: &str) -> Option<Self> {
        match s {
            "" => Some(Attr::None),
            "s" => Some(Attr::Sorted),
            "u" => Some(Attr::Unique),
            "p" => Some(Attr::Parted),
            "g" => Some(Attr::Grouped),
            _ => None,
        }
    }

    pub fn ipc_byte(self) -> u8 {
        match self {
            Attr::None => 0,
            Attr::Sorted => 1,
            Attr::Unique => 2,
            Attr::Parted => 3,
            Attr::Grouped => 4,
        }
    }

    pub fn from_ipc_byte(b: u8) -> Self {
        match b {
            1 => Attr::Sorted,
            2 => Attr::Unique,
            3 => Attr::Parted,
            4 => Attr::Grouped,
            _ => Attr::None,
        }
    }
}

// ----- Enumerations ---------------------------------------------------------

/// What the values of an enumeration are drawn from: the items of a list, the keys of a keyed table (a foreign key), or,
/// as row numbers, the rows of a table (a linked column).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Source {
    List,
    Keys,
    Rows,
}

/// The tag of enumerated values: the global they are drawn from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tag {
    pub domain: SymId,
    pub source: Source,
}

// ----- Typed Column Vectors (`ColVec`) --------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ColVec {
    General(Attr, Arc<Vec<K>>),
    Bool(Attr, Arc<crate::bools::Bools>),
    Guid(Attr, Arc<Vec<[u8; 16]>>),
    Byte(Attr, #[serde(with = "crate::bytes")] Arc<Vec<u8>>),
    Short(Attr, Arc<Vec<i16>>),
    Int(Attr, Arc<Vec<i32>>),
    Long(Attr, Arc<Vec<i64>>),
    Real(Attr, Arc<Vec<f32>>),
    Float(Attr, Arc<Vec<f64>>),
    Char(Attr, #[serde(with = "crate::bytes")] Arc<Vec<u8>>),
    Sym(Attr, Arc<Vec<SymId>>),
    Timestamp(Attr, Arc<Vec<i64>>),
    Month(Attr, Arc<Vec<i32>>),
    Date(Attr, Arc<Vec<i32>>),
    Datetime(Attr, Arc<Vec<f64>>),
    Timespan(Attr, Arc<Vec<i64>>),
    Minute(Attr, Arc<Vec<i32>>),
    Second(Attr, Arc<Vec<i32>>),
    Time(Attr, Arc<Vec<i32>>),
    /// Values (never themselves tagged) tagged with their domain.
    Enum(Tag, Box<ColVec>),
    /// A list of strings, packed (see `strings.rs`). (Here and the one before last, so that files saved before them load.)
    Strings(Attr, Arc<crate::strings::Strings>),
}

impl PartialEq for ColVec {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (ColVec::General(_, a), ColVec::General(_, b)) => a == b,
            (ColVec::Strings(_, a), ColVec::Strings(_, b)) => a == b,
            (ColVec::Strings(..), ColVec::General(..)) | (ColVec::General(..), ColVec::Strings(..)) => {
                self.len() == other.len() && (0..self.len()).all(|i| self.get_atom(i) == other.get_atom(i))
            }
            (ColVec::Bool(_, a), ColVec::Bool(_, b)) => a == b,
            (ColVec::Guid(_, a), ColVec::Guid(_, b)) => a == b,
            (ColVec::Byte(_, a), ColVec::Byte(_, b)) => a == b,
            (ColVec::Short(_, a), ColVec::Short(_, b)) => a == b,
            (ColVec::Int(_, a), ColVec::Int(_, b)) => a == b,
            (ColVec::Long(_, a), ColVec::Long(_, b)) => a == b,
            (ColVec::Real(_, a), ColVec::Real(_, b)) => {
                a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| x.to_bits() == y.to_bits() || (x.is_nan() && y.is_nan()))
            }
            (ColVec::Float(_, a), ColVec::Float(_, b)) => {
                a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| x.to_bits() == y.to_bits() || (x.is_nan() && y.is_nan()))
            }
            (ColVec::Char(_, a), ColVec::Char(_, b)) => a == b,
            (ColVec::Sym(_, a), ColVec::Sym(_, b)) => a == b,
            (ColVec::Timestamp(_, a), ColVec::Timestamp(_, b)) => a == b,
            (ColVec::Month(_, a), ColVec::Month(_, b)) => a == b,
            (ColVec::Date(_, a), ColVec::Date(_, b)) => a == b,
            (ColVec::Datetime(_, a), ColVec::Datetime(_, b)) => {
                a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| x.to_bits() == y.to_bits() || (x.is_nan() && y.is_nan()))
            }
            (ColVec::Timespan(_, a), ColVec::Timespan(_, b)) => a == b,
            (ColVec::Minute(_, a), ColVec::Minute(_, b)) => a == b,
            (ColVec::Second(_, a), ColVec::Second(_, b)) => a == b,
            (ColVec::Time(_, a), ColVec::Time(_, b)) => a == b,
            (ColVec::Enum(t, a), ColVec::Enum(u, b)) => t == u && a == b,
            _ => false,
        }
    }
}

impl ColVec {
    pub fn len(&self) -> usize {
        match self {
            ColVec::General(_, v) => v.len(),
            ColVec::Bool(_, v) => v.len(),
            ColVec::Guid(_, v) => v.len(),
            ColVec::Byte(_, v) => v.len(),
            ColVec::Short(_, v) => v.len(),
            ColVec::Int(_, v) => v.len(),
            ColVec::Long(_, v) => v.len(),
            ColVec::Real(_, v) => v.len(),
            ColVec::Float(_, v) => v.len(),
            ColVec::Char(_, v) => v.len(),
            ColVec::Sym(_, v) => v.len(),
            ColVec::Timestamp(_, v) => v.len(),
            ColVec::Month(_, v) => v.len(),
            ColVec::Date(_, v) => v.len(),
            ColVec::Datetime(_, v) => v.len(),
            ColVec::Timespan(_, v) => v.len(),
            ColVec::Minute(_, v) => v.len(),
            ColVec::Second(_, v) => v.len(),
            ColVec::Time(_, v) => v.len(),
            ColVec::Enum(_, v) => v.len(),
            ColVec::Strings(_, v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn attr(&self) -> Attr {
        match self {
            ColVec::General(a, _)
            | ColVec::Bool(a, _)
            | ColVec::Guid(a, _)
            | ColVec::Byte(a, _)
            | ColVec::Short(a, _)
            | ColVec::Int(a, _)
            | ColVec::Long(a, _)
            | ColVec::Real(a, _)
            | ColVec::Float(a, _)
            | ColVec::Char(a, _)
            | ColVec::Sym(a, _)
            | ColVec::Timestamp(a, _)
            | ColVec::Month(a, _)
            | ColVec::Date(a, _)
            | ColVec::Datetime(a, _)
            | ColVec::Timespan(a, _)
            | ColVec::Minute(a, _)
            | ColVec::Second(a, _)
            | ColVec::Time(a, _)
            | ColVec::Strings(a, _) => *a,
            ColVec::Enum(_, v) => v.attr(),
        }
    }

    pub fn set_attr_unchecked(&mut self, na: Attr) {
        match self {
            ColVec::General(a, _)
            | ColVec::Bool(a, _)
            | ColVec::Guid(a, _)
            | ColVec::Byte(a, _)
            | ColVec::Short(a, _)
            | ColVec::Int(a, _)
            | ColVec::Long(a, _)
            | ColVec::Real(a, _)
            | ColVec::Float(a, _)
            | ColVec::Char(a, _)
            | ColVec::Sym(a, _)
            | ColVec::Timestamp(a, _)
            | ColVec::Month(a, _)
            | ColVec::Date(a, _)
            | ColVec::Datetime(a, _)
            | ColVec::Timespan(a, _)
            | ColVec::Minute(a, _)
            | ColVec::Second(a, _)
            | ColVec::Time(a, _)
            | ColVec::Strings(a, _) => *a = na,
            ColVec::Enum(_, v) => v.set_attr_unchecked(na),
        }
    }

    /// Apply and validate a kdb+ attribute (`` `s# ``, `` `u# ``, `` `p# ``, `` `g# ``).
    pub fn with_attr(&self, na: Attr) -> KResult<ColVec> {
        use foldhash::{HashSet as FastSet, HashSetExt};
        match na {
            Attr::None | Attr::Grouped => {}
            Attr::Sorted => {
                let sorted = match self.plain() {
                    ColVec::Long(_, xs) | ColVec::Timestamp(_, xs) | ColVec::Timespan(_, xs) => xs.windows(2).all(|w| w[0] <= w[1]),
                    ColVec::Int(_, xs)
                    | ColVec::Month(_, xs)
                    | ColVec::Date(_, xs)
                    | ColVec::Minute(_, xs)
                    | ColVec::Second(_, xs)
                    | ColVec::Time(_, xs) => xs.windows(2).all(|w| w[0] <= w[1]),
                    ColVec::Short(_, xs) => xs.windows(2).all(|w| w[0] <= w[1]),
                    ColVec::Byte(_, xs) | ColVec::Char(_, xs) => xs.windows(2).all(|w| w[0] <= w[1]),
                    ColVec::Bool(_, xs) => xs.is_sorted(),
                    ColVec::Sym(_, xs) => xs.windows(2).all(|w| w[0] <= w[1]),
                    ColVec::Float(_, xs) | ColVec::Datetime(_, xs) => {
                        xs.windows(2).all(|w| w[0].is_nan() || (!w[1].is_nan() && w[0] <= w[1]))
                    }
                    _ => (1..self.len()).all(|i| self.get_atom(i - 1).k_cmp(&self.get_atom(i)) != std::cmp::Ordering::Greater),
                };
                if !sorted {
                    return Err(KError::new("s-fail", "vector is not sorted ascending"));
                }
            }
            Attr::Unique => {
                if let Some(bits) = self.key_bits() {
                    let mut seen = FastSet::with_capacity(bits.len());
                    for &b in bits.iter() {
                        if !seen.insert(b) {
                            return Err(KError::new("u-fail", "vector contains duplicate elements"));
                        }
                    }
                } else {
                    let mut seen = FastSet::with_capacity(self.len());
                    for i in 0..self.len() {
                        if !seen.insert(self.get_atom(i).hash_key()) {
                            return Err(KError::new("u-fail", "vector contains duplicate elements"));
                        }
                    }
                }
            }
            Attr::Parted => {
                if let Some(bits) = self.key_bits() {
                    let mut seen = FastSet::new();
                    let mut prev: Option<u64> = None;
                    for &b in bits.iter() {
                        if prev != Some(b) {
                            if !seen.insert(b) {
                                return Err(KError::new("u-fail", "vector values are not contiguous for `p#"));
                            }
                            prev = Some(b);
                        }
                    }
                } else {
                    let mut seen = FastSet::new();
                    let mut prev: Option<Vec<u8>> = None;
                    for i in 0..self.len() {
                        let key = self.get_atom(i).hash_key();
                        if prev.as_ref() != Some(&key) {
                            if !seen.insert(key.clone()) {
                                return Err(KError::new("u-fail", "vector values are not contiguous for `p#"));
                            }
                            prev = Some(key);
                        }
                    }
                }
            }
        }
        let mut out = self.clone();
        out.set_attr_unchecked(na);
        Ok(out)
    }

    pub fn type_num(&self) -> i16 {
        match self {
            ColVec::General(_, _) | ColVec::Strings(..) => 0,
            ColVec::Bool(_, _) => 1,
            ColVec::Guid(_, _) => 2,
            ColVec::Byte(_, _) => 4,
            ColVec::Short(_, _) => 5,
            ColVec::Int(_, _) => 6,
            ColVec::Long(_, _) => 7,
            ColVec::Real(_, _) => 8,
            ColVec::Float(_, _) => 9,
            ColVec::Char(_, _) => 10,
            ColVec::Sym(_, _) => 11,
            ColVec::Timestamp(_, _) => 12,
            ColVec::Month(_, _) => 13,
            ColVec::Date(_, _) => 14,
            ColVec::Datetime(_, _) => 15,
            ColVec::Timespan(_, _) => 16,
            ColVec::Minute(_, _) => 17,
            ColVec::Second(_, _) => 18,
            ColVec::Time(_, _) => 19,
            ColVec::Enum(..) => 20,
        }
    }

    /// Character shown in `meta t` (`c` column). For general lists of strings `("ab";"cd")`, returns `'C'`.
    pub fn meta_type_char(&self) -> char {
        match self {
            ColVec::General(_, v) => {
                if !v.is_empty() && v.iter().all(|x| matches!(x, K::Vector(ColVec::Char(_, _)))) {
                    'C'
                } else {
                    ' '
                }
            }
            ColVec::Bool(_, _) => 'b',
            ColVec::Guid(_, _) => 'g',
            ColVec::Byte(_, _) => 'x',
            ColVec::Short(_, _) => 'h',
            ColVec::Int(_, _) => 'i',
            ColVec::Long(_, _) => 'j',
            ColVec::Real(_, _) => 'e',
            ColVec::Float(_, _) => 'f',
            ColVec::Char(_, _) => 'c',
            ColVec::Sym(_, _) => 's',
            ColVec::Timestamp(_, _) => 'p',
            ColVec::Month(_, _) => 'm',
            ColVec::Date(_, _) => 'd',
            ColVec::Datetime(_, _) => 'z',
            ColVec::Timespan(_, _) => 'n',
            ColVec::Minute(_, _) => 'u',
            ColVec::Second(_, _) => 'v',
            ColVec::Time(_, _) => 't',
            ColVec::Enum(_, v) => v.meta_type_char(),
            ColVec::Strings(..) => 'C',
        }
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            ColVec::General(_, v) if !v.is_empty() && v.iter().all(|x| matches!(x, K::Vector(ColVec::Char(_, _)))) => "string",
            ColVec::General(_, _) => "list",
            ColVec::Bool(_, _) => "boolean",
            ColVec::Guid(_, _) => "guid",
            ColVec::Byte(_, _) => "byte",
            ColVec::Short(_, _) => "short",
            ColVec::Int(_, _) => "int",
            ColVec::Long(_, _) => "long",
            ColVec::Real(_, _) => "real",
            ColVec::Float(_, _) => "float",
            ColVec::Char(_, _) => "char",
            ColVec::Sym(_, _) => "symbol",
            ColVec::Timestamp(_, _) => "timestamp",
            ColVec::Month(_, _) => "month",
            ColVec::Date(_, _) => "date",
            ColVec::Datetime(_, _) => "datetime",
            ColVec::Timespan(_, _) => "timespan",
            ColVec::Minute(_, _) => "minute",
            ColVec::Second(_, _) => "second",
            ColVec::Time(_, _) => "time",
            ColVec::Enum(_, v) => v.type_name(),
            ColVec::Strings(..) => "string",
        }
    }

    pub fn null_atom(&self) -> K {
        match self {
            ColVec::General(_, _) | ColVec::Strings(..) => K::Null,
            ColVec::Bool(_, _) => K::Bool(false),
            ColVec::Guid(_, _) => K::Guid(NULL_GUID),
            ColVec::Byte(_, _) => K::Byte(0),
            ColVec::Short(_, _) => K::Short(NULL_SHORT),
            ColVec::Int(_, _) => K::Int(NULL_INT),
            ColVec::Long(_, _) => K::Long(NULL_LONG),
            ColVec::Real(_, _) => K::Real(f32::NAN),
            ColVec::Float(_, _) => K::Float(f64::NAN),
            ColVec::Char(_, _) => K::Char(NULL_CHAR),
            ColVec::Sym(_, _) => K::Sym(SymId::EMPTY),
            ColVec::Timestamp(_, _) => K::Timestamp(NULL_LONG),
            ColVec::Month(_, _) => K::Month(NULL_INT),
            ColVec::Date(_, _) => K::Date(NULL_INT),
            ColVec::Datetime(_, _) => K::Datetime(f64::NAN),
            ColVec::Timespan(_, _) => K::Timespan(NULL_LONG),
            ColVec::Minute(_, _) => K::Minute(NULL_INT),
            ColVec::Second(_, _) => K::Second(NULL_INT),
            ColVec::Time(_, _) => K::Time(NULL_INT),
            ColVec::Enum(t, v) => K::Enum(*t, Box::new(v.null_atom())),
        }
    }

    /// The values without an enumeration tag.
    pub fn plain(&self) -> &ColVec {
        match self {
            ColVec::Enum(_, v) => v,
            other => other,
        }
    }

    pub fn empty_of_type_char(ch: char) -> Option<ColVec> {
        Some(match ch {
            ' ' | '*' => ColVec::General(Attr::None, Arc::new(vec![])),
            'b' => ColVec::Bool(Attr::None, Arc::new(crate::bools::Bools::new())),
            'g' => ColVec::Guid(Attr::None, Arc::new(vec![])),
            'x' => ColVec::Byte(Attr::None, Arc::new(vec![])),
            'h' => ColVec::Short(Attr::None, Arc::new(vec![])),
            'i' => ColVec::Int(Attr::None, Arc::new(vec![])),
            'j' => ColVec::Long(Attr::None, Arc::new(vec![])),
            'e' => ColVec::Real(Attr::None, Arc::new(vec![])),
            'f' => ColVec::Float(Attr::None, Arc::new(vec![])),
            'c' => ColVec::Char(Attr::None, Arc::new(vec![])),
            's' => ColVec::Sym(Attr::None, Arc::new(vec![])),
            'p' => ColVec::Timestamp(Attr::None, Arc::new(vec![])),
            'm' => ColVec::Month(Attr::None, Arc::new(vec![])),
            'd' => ColVec::Date(Attr::None, Arc::new(vec![])),
            'z' => ColVec::Datetime(Attr::None, Arc::new(vec![])),
            'n' => ColVec::Timespan(Attr::None, Arc::new(vec![])),
            'u' => ColVec::Minute(Attr::None, Arc::new(vec![])),
            'v' => ColVec::Second(Attr::None, Arc::new(vec![])),
            't' => ColVec::Time(Attr::None, Arc::new(vec![])),
            _ => return None,
        })
    }

    pub fn get_atom(&self, idx: usize) -> K {
        if idx >= self.len() {
            return self.null_atom();
        }
        match self {
            ColVec::General(_, v) => v[idx].clone(),
            ColVec::Bool(_, v) => K::Bool(v.get(idx)),
            ColVec::Guid(_, v) => K::Guid(v[idx]),
            ColVec::Byte(_, v) => K::Byte(v[idx]),
            ColVec::Short(_, v) => K::Short(v[idx]),
            ColVec::Int(_, v) => K::Int(v[idx]),
            ColVec::Long(_, v) => K::Long(v[idx]),
            ColVec::Real(_, v) => K::Real(v[idx]),
            ColVec::Float(_, v) => K::Float(v[idx]),
            ColVec::Char(_, v) => K::Char(v[idx]),
            ColVec::Sym(_, v) => K::Sym(v[idx]),
            ColVec::Timestamp(_, v) => K::Timestamp(v[idx]),
            ColVec::Month(_, v) => K::Month(v[idx]),
            ColVec::Date(_, v) => K::Date(v[idx]),
            ColVec::Datetime(_, v) => K::Datetime(v[idx]),
            ColVec::Timespan(_, v) => K::Timespan(v[idx]),
            ColVec::Minute(_, v) => K::Minute(v[idx]),
            ColVec::Second(_, v) => K::Second(v[idx]),
            ColVec::Time(_, v) => K::Time(v[idx]),
            ColVec::Enum(t, v) => K::Enum(*t, Box::new(v.get_atom(idx))),
            ColVec::Strings(_, v) => crate::strings::value(v.get(idx)),
        }
    }

    /// Index by signed integer (out of bounds yields typed null, as in kdb+ `v[999]`).
    pub fn get_signed(&self, idx: i64) -> K {
        if idx < 0 || (idx as usize) >= self.len() {
            // past the end of a list of mixed values: a null like its first item
            if let ColVec::General(_, items) = self {
                return match items.first() {
                    Some(K::Vector(v)) => K::Vector(v.take(0)),
                    Some(atom) => ColVec::from_atoms(vec![atom.clone()]).null_atom(),
                    None => self.null_atom(),
                };
            }
            if let ColVec::Strings(..) = self {
                return crate::strings::value(b"");
            }
            self.null_atom()
        } else {
            self.get_atom(idx as usize)
        }
    }

    pub fn gather(&self, indices: &[usize]) -> ColVec {
        macro_rules! pick {
            ($variant:ident, $v:expr, $null:expr) => {{
                let out = crate::engine::par::map(indices, |&i| if i < $v.len() { $v[i].clone() } else { $null });
                ColVec::$variant(Attr::None, Arc::new(out))
            }};
        }
        match self {
            // (a missing item of a list of lists is an empty list like its first)
            ColVec::General(_, v) => pick!(General, v, match v.first() {
                Some(K::Vector(first)) => K::Vector(first.take(0)),
                _ => K::Null,
            }),
            ColVec::Bool(_, v) => {
                ColVec::Bool(Attr::None, Arc::new(crate::engine::par::map_bools(indices, |&i| i < v.len() && v.get(i))))
            }
            ColVec::Guid(_, v) => pick!(Guid, v, NULL_GUID),
            ColVec::Byte(_, v) => pick!(Byte, v, 0),
            ColVec::Short(_, v) => pick!(Short, v, NULL_SHORT),
            ColVec::Int(_, v) => pick!(Int, v, NULL_INT),
            ColVec::Long(_, v) => pick!(Long, v, NULL_LONG),
            ColVec::Real(_, v) => pick!(Real, v, f32::NAN),
            ColVec::Float(_, v) => pick!(Float, v, f64::NAN),
            ColVec::Char(_, v) => pick!(Char, v, NULL_CHAR),
            ColVec::Sym(_, v) => pick!(Sym, v, SymId::EMPTY),
            ColVec::Timestamp(_, v) => pick!(Timestamp, v, NULL_LONG),
            ColVec::Month(_, v) => pick!(Month, v, NULL_INT),
            ColVec::Date(_, v) => pick!(Date, v, NULL_INT),
            ColVec::Datetime(_, v) => pick!(Datetime, v, f64::NAN),
            ColVec::Timespan(_, v) => pick!(Timespan, v, NULL_LONG),
            ColVec::Minute(_, v) => pick!(Minute, v, NULL_INT),
            ColVec::Second(_, v) => pick!(Second, v, NULL_INT),
            ColVec::Time(_, v) => pick!(Time, v, NULL_INT),
            ColVec::Enum(t, v) => ColVec::Enum(*t, Box::new(v.gather(indices))),
            ColVec::Strings(_, v) => ColVec::of_strings(Attr::None, indices.iter().map(|&i| if i < v.len() { v.get(i) } else { b"" }).collect()),
        }
    }

    pub fn gather_signed(&self, indices: &[i64]) -> ColVec {
        macro_rules! pick {
            ($variant:ident, $v:expr, $null:expr) => {{
                let mut out = Vec::with_capacity(indices.len());
                for &i in indices {
                    if i >= 0 && (i as usize) < $v.len() {
                        out.push($v[i as usize].clone());
                    } else {
                        out.push($null);
                    }
                }
                ColVec::$variant(Attr::None, Arc::new(out))
            }};
        }
        match self {
            // (a missing item of a list of lists is an empty list like its first)
            ColVec::General(_, v) => pick!(General, v, match v.first() {
                Some(K::Vector(first)) => K::Vector(first.take(0)),
                _ => K::Null,
            }),
            ColVec::Bool(_, v) => ColVec::Bool(
                Attr::None,
                Arc::new(crate::engine::par::map_bools(indices, |&i| i >= 0 && (i as usize) < v.len() && v.get(i as usize))),
            ),
            ColVec::Guid(_, v) => pick!(Guid, v, NULL_GUID),
            ColVec::Byte(_, v) => pick!(Byte, v, 0),
            ColVec::Short(_, v) => pick!(Short, v, NULL_SHORT),
            ColVec::Int(_, v) => pick!(Int, v, NULL_INT),
            ColVec::Long(_, v) => pick!(Long, v, NULL_LONG),
            ColVec::Real(_, v) => pick!(Real, v, f32::NAN),
            ColVec::Float(_, v) => pick!(Float, v, f64::NAN),
            ColVec::Char(_, v) => pick!(Char, v, NULL_CHAR),
            ColVec::Sym(_, v) => pick!(Sym, v, SymId::EMPTY),
            ColVec::Timestamp(_, v) => pick!(Timestamp, v, NULL_LONG),
            ColVec::Month(_, v) => pick!(Month, v, NULL_INT),
            ColVec::Date(_, v) => pick!(Date, v, NULL_INT),
            ColVec::Datetime(_, v) => pick!(Datetime, v, f64::NAN),
            ColVec::Timespan(_, v) => pick!(Timespan, v, NULL_LONG),
            ColVec::Minute(_, v) => pick!(Minute, v, NULL_INT),
            ColVec::Second(_, v) => pick!(Second, v, NULL_INT),
            ColVec::Time(_, v) => pick!(Time, v, NULL_INT),
            ColVec::Enum(t, v) => ColVec::Enum(*t, Box::new(v.gather_signed(indices))),
            ColVec::Strings(_, v) => {
                let at = |&i: &i64| if i >= 0 && (i as usize) < v.len() { v.get(i as usize) } else { b"" };
                ColVec::of_strings(Attr::None, indices.iter().map(at).collect())
            }
        }
    }

    pub fn filter_mask(&self, mask: &[bool]) -> ColVec {
        let idx: Vec<usize> = mask.iter().enumerate().filter_map(|(i, &b)| if b { Some(i) } else { None }).collect();
        let mut out = self.gather(&idx);
        if self.attr() == Attr::Sorted {
            out.set_attr_unchecked(Attr::Sorted);
        }
        out
    }

    /// The `len` items from `start`, which are there.
    pub fn slice(&self, start: usize, len: usize) -> ColVec {
        macro_rules! part {
            ($($variant:ident),*) => {
                match self {
                    $(ColVec::$variant(_, v) => ColVec::$variant(Attr::None, Arc::new(v[start..start + len].to_vec())),)*
                    ColVec::Bool(_, v) => ColVec::Bool(Attr::None, Arc::new(v.slice(start, len))),
                    ColVec::Strings(_, s) => ColVec::of_strings(Attr::None, s.slice(start, len)),
                    ColVec::Enum(tag, v) => ColVec::Enum(tag.clone(), Box::new(v.slice(start, len))),
                }
            };
        }
        part!(General, Guid, Byte, Short, Int, Long, Real, Float, Char, Sym, Timestamp, Month, Date, Datetime, Timespan, Minute, Second, Time)
    }

    pub fn take(&self, n: i64) -> ColVec {
        let len = self.len();
        if n == 0 {
            return self.gather(&[]);
        }
        let un = n.unsigned_abs() as usize;
        if len == 0 {
            // kdb+: taking from an empty vector fills with typed nulls
            return self.gather(&vec![usize::MAX; un]);
        }
        if un <= len {
            return self.slice(if n > 0 { 0 } else { len - un }, un);
        }
        let mut idx = Vec::with_capacity(un);
        if n > 0 {
            for i in 0..un {
                idx.push(i % len);
            }
        } else {
            // negative take wraps from the tail
            let start = (len - (un % len)) % len;
            for i in 0..un {
                idx.push((start + i) % len);
            }
        }
        self.gather(&idx)
    }

    pub fn drop_n(&self, n: i64) -> ColVec {
        let len = self.len();
        if n == 0 {
            return self.clone();
        }
        let un = n.unsigned_abs() as usize;
        if un >= len {
            return self.gather(&[]);
        }
        let mut out = self.slice(if n > 0 { un } else { 0 }, len - un);
        if self.attr() == Attr::Sorted {
            out.set_attr_unchecked(Attr::Sorted);
        }
        out
    }

    pub fn reverse(&self) -> ColVec {
        let idx: Vec<usize> = (0..self.len()).rev().collect();
        self.gather(&idx)
    }

    /// `n` copies of an atom as a vector (of the atom's type even when `n` is 0).
    pub fn repeat(atom: K, n: usize) -> ColVec {
        if let K::Bool(b) = atom {
            return ColVec::Bool(Attr::None, Arc::new(crate::bools::Bools::repeat(b, n)));
        }
        if n == 0 {
            return ColVec::from_atoms(vec![atom]).take(0);
        }
        macro_rules! of {
            ($($v:ident)*) => {
                match atom {
                    $(K::$v(x) => ColVec::$v(Attr::None, Arc::new(vec![x; n])),)*
                    other => ColVec::from_atoms(vec![other; n]),
                }
            };
        }
        of!(Guid Byte Short Int Long Real Float Char Sym Timestamp Month Date Datetime Timespan Minute Second Time)
    }

    /// The first row that holds `atom`, as `hash_key`s have it (so all NaNs are one value, as are both zeros).
    pub fn position(&self, atom: &K) -> Option<usize> {
        macro_rules! on {
            ($($same:ident)*; $($float:ident)*) => {
                match (self, atom) {
                    (ColVec::Bool(_, v), K::Bool(x)) => v.first_pos(*x),
                    $((ColVec::$same(_, v), K::$same(x)) => v.iter().position(|y| y == x),)*
                    $((ColVec::$float(_, v), K::$float(x)) => v.iter().position(|y| y == x || y.is_nan() && x.is_nan()),)*
                    (ColVec::Strings(_, v), K::Vector(ColVec::Char(_, x))) => v.iter().position(|y| y == x.as_slice()),
                    (ColVec::Strings(..), _) => None,
                    // a list of one type holds nothing of another
                    _ if !self.is_list() && !matches!(self, ColVec::Enum(..)) && !matches!(atom, K::Enum(..)) && atom.type_num() != -self.type_num() => None,
                    _ => {
                        let key = atom.hash_key();
                        (0..self.len()).position(|i| self.get_atom(i).hash_key() == key)
                    }
                }
            };
        }
        on!(Guid Byte Short Int Long Char Sym Timestamp Month Date Timespan Minute Second Time; Real Float Datetime)
    }

    /// Normalize a general list of uniform atoms into a typed vector (kdb+'s auto-collapse rule).
    pub fn from_atoms(items: Vec<K>) -> ColVec {
        if items.is_empty() {
            return ColVec::General(Attr::None, Arc::new(items));
        }
        // atoms of one enumeration make an enumeration
        if let K::Enum(tag, _) = items[0] {
            if items.iter().all(|x| matches!(x, K::Enum(t, _) if *t == tag)) {
                let values = items.into_iter().map(|x| x.plain().into_owned()).collect();
                return ColVec::Enum(tag, Box::new(ColVec::from_atoms(values)));
            }
        }
        let t0 = items[0].type_num();
        if t0 < 0 && items.iter().all(|x| x.type_num() == t0) {
            match t0 {
                -1 => {
                    return ColVec::Bool(
                        Attr::None,
                        Arc::new(crate::bools::Bools::from_fn(items.len(), |i| {
                            if let K::Bool(v) = items[i] { v } else { unreachable!() }
                        })),
                    );
                }
                -2 => return ColVec::Guid(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Guid(v) = k { v } else { unreachable!() }).collect())),
                -4 => return ColVec::Byte(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Byte(v) = k { v } else { unreachable!() }).collect())),
                -5 => return ColVec::Short(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Short(v) = k { v } else { unreachable!() }).collect())),
                -6 => return ColVec::Int(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Int(v) = k { v } else { unreachable!() }).collect())),
                -7 => return ColVec::Long(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Long(v) = k { v } else { unreachable!() }).collect())),
                -8 => return ColVec::Real(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Real(v) = k { v } else { unreachable!() }).collect())),
                -9 => return ColVec::Float(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Float(v) = k { v } else { unreachable!() }).collect())),
                -10 => return ColVec::Char(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Char(v) = k { v } else { unreachable!() }).collect())),
                -11 => return ColVec::Sym(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Sym(v) = k { v } else { unreachable!() }).collect())),
                -12 => return ColVec::Timestamp(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Timestamp(v) = k { v } else { unreachable!() }).collect())),
                -13 => return ColVec::Month(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Month(v) = k { v } else { unreachable!() }).collect())),
                -14 => return ColVec::Date(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Date(v) = k { v } else { unreachable!() }).collect())),
                -15 => return ColVec::Datetime(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Datetime(v) = k { v } else { unreachable!() }).collect())),
                -16 => return ColVec::Timespan(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Timespan(v) = k { v } else { unreachable!() }).collect())),
                -17 => return ColVec::Minute(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Minute(v) = k { v } else { unreachable!() }).collect())),
                -18 => return ColVec::Second(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Second(v) = k { v } else { unreachable!() }).collect())),
                -19 => return ColVec::Time(Attr::None, Arc::new(items.into_iter().map(|k| if let K::Time(v) = k { v } else { unreachable!() }).collect())),
                _ => {}
            }
        }
        ColVec::General(Attr::None, Arc::new(items))
    }

    /// Concatenate two vectors; uniform types stay typed, mismatched types widen to a general list (matching `,` in kdb+).
    pub fn concat(&self, other: &ColVec) -> ColVec {
        macro_rules! cat {
            ($variant:ident, $a:expr, $b:expr) => {{
                let mut out = Vec::with_capacity($a.len() + $b.len());
                out.extend_from_slice($a);
                out.extend_from_slice($b);
                ColVec::$variant(Attr::None, Arc::new(out))
            }};
        }
        match (self, other) {
            (ColVec::Enum(t, a), ColVec::Enum(u, b)) if t == u => ColVec::Enum(*t, Box::new(a.concat(b))),
            // (values of different domains, or with others that have none, lose their tags)
            (ColVec::Enum(..), _) | (_, ColVec::Enum(..)) if !self.is_empty() && !other.is_empty() => self.plain().concat(other.plain()),
            (ColVec::Strings(..), _) | (_, ColVec::Strings(..)) if self.packed().is_some() && other.packed().is_some() => {
                let (Some(a), Some(b)) = (self.packed(), other.packed()) else { unreachable!() };
                let (ColVec::Strings(_, a), ColVec::Strings(_, b)) = (&*a, &*b) else { unreachable!() };
                let mut out = (**a).clone();
                out.extend_from(b);
                ColVec::of_strings(Attr::None, out)
            }
            (ColVec::Bool(_, a), ColVec::Bool(_, b)) => {
                let mut out = (**a).clone();
                out.extend_from(b);
                ColVec::Bool(Attr::None, Arc::new(out))
            }
            (ColVec::Guid(_, a), ColVec::Guid(_, b)) => cat!(Guid, a, b),
            (ColVec::Byte(_, a), ColVec::Byte(_, b)) => cat!(Byte, a, b),
            (ColVec::Short(_, a), ColVec::Short(_, b)) => cat!(Short, a, b),
            (ColVec::Int(_, a), ColVec::Int(_, b)) => cat!(Int, a, b),
            (ColVec::Long(_, a), ColVec::Long(_, b)) => cat!(Long, a, b),
            (ColVec::Real(_, a), ColVec::Real(_, b)) => cat!(Real, a, b),
            (ColVec::Float(_, a), ColVec::Float(_, b)) => cat!(Float, a, b),
            (ColVec::Char(_, a), ColVec::Char(_, b)) => cat!(Char, a, b),
            (ColVec::Sym(_, a), ColVec::Sym(_, b)) => cat!(Sym, a, b),
            (ColVec::Timestamp(_, a), ColVec::Timestamp(_, b)) => cat!(Timestamp, a, b),
            (ColVec::Month(_, a), ColVec::Month(_, b)) => cat!(Month, a, b),
            (ColVec::Date(_, a), ColVec::Date(_, b)) => cat!(Date, a, b),
            (ColVec::Datetime(_, a), ColVec::Datetime(_, b)) => cat!(Datetime, a, b),
            (ColVec::Timespan(_, a), ColVec::Timespan(_, b)) => cat!(Timespan, a, b),
            (ColVec::Minute(_, a), ColVec::Minute(_, b)) => cat!(Minute, a, b),
            (ColVec::Second(_, a), ColVec::Second(_, b)) => cat!(Second, a, b),
            (ColVec::Time(_, a), ColVec::Time(_, b)) => cat!(Time, a, b),
            _ if self.is_empty() && matches!(self, ColVec::General(_, _)) => other.clone(),
            _ if other.is_empty() && matches!(other, ColVec::General(_, _)) => self.clone(),
            _ => {
                let mut items = Vec::with_capacity(self.len() + other.len());
                for i in 0..self.len() {
                    items.push(self.get_atom(i));
                }
                for i in 0..other.len() {
                    items.push(other.get_atom(i));
                }
                ColVec::from_atoms(items)
            }
        }
    }

    /// The same items as a list of mixed values, unless they are a list of values already.
    pub fn into_list(self) -> ColVec {
        if self.is_list() {
            return self;
        }
        ColVec::General(Attr::None, Arc::new((0..self.len()).map(|i| self.get_atom(i)).collect()))
    }

    /// `concat` for the rows of a table: a list column stays one as it grows, though its items may then share a type.
    /// (An empty one takes the type of typed items.)
    pub fn grow(&self, other: &ColVec) -> ColVec {
        let joined = self.concat(other);
        match self.is_list() && (!self.is_empty() || matches!(other, ColVec::General(..))) {
            true => joined.into_list(),
            false => joined,
        }
    }

    /// Strict typed append for table `insert`/`upsert` (coerces int->long/float where safe, errors on incompatible types).
    pub fn append_strict(&self, other: &ColVec) -> KResult<ColVec> {
        // an enumeration takes only its own: the engine enumerates new values, checking them, before it adds them
        match (self, other) {
            (ColVec::Enum(t, a), ColVec::Enum(u, b)) if t == u => return Ok(ColVec::Enum(*t, Box::new(a.append_strict(b)?))),
            (ColVec::Enum(..), _) if other.is_empty() => return Ok(self.clone()),
            (ColVec::Enum(t, _), _) => return Err(KError::new("cast", format!("not values of `{}", resolve(t.domain)))),
            (ColVec::General(..), ColVec::Enum(..)) if self.is_empty() => return Ok(other.clone()),
            (_, ColVec::Enum(_, b)) => return self.append_strict(b),
            _ => {}
        }
        if self.type_num() == other.type_num() || self.is_list() {
            if matches!(self, ColVec::General(_, _)) && self.is_empty() && !matches!(other, ColVec::General(_, _)) {
                return Ok(other.clone());
            }
            let mut joined = self.grow(other);
            if self.attr() == Attr::Grouped {
                joined.set_attr_unchecked(Attr::Grouped);
            }
            return Ok(joined);
        }
        // Empty typed target vs empty general source
        if other.is_empty() {
            return Ok(self.clone());
        }
        // Safe numeric widening into float or long, and longs that fit into int
        match (self, other) {
            (ColVec::Int(_, a), ColVec::Long(_, b)) => {
                let mut out = (**a).clone();
                for &v in b.iter() {
                    out.push(long_as_int(v).ok_or_else(|| KError::ty(format!("{v} does not fit an int column")))?);
                }
                Ok(ColVec::Int(Attr::None, Arc::new(out)))
            }
            (ColVec::Float(_, a), _) if other.is_numeric() => {
                let mut out = (**a).clone();
                for i in 0..other.len() {
                    out.push(other.get_atom(i).as_f64().unwrap_or(f64::NAN));
                }
                Ok(ColVec::Float(Attr::None, Arc::new(out)))
            }
            (ColVec::Long(_, a), ColVec::Int(_, b)) => {
                let mut out = (**a).clone();
                out.extend(b.iter().map(|&v| if v == NULL_INT { NULL_LONG } else { v as i64 }));
                Ok(ColVec::Long(Attr::None, Arc::new(out)))
            }
            (ColVec::Long(_, a), ColVec::Short(_, b)) => {
                let mut out = (**a).clone();
                out.extend(b.iter().map(|&v| if v == NULL_SHORT { NULL_LONG } else { v as i64 }));
                Ok(ColVec::Long(Attr::None, Arc::new(out)))
            }
            _ => Err(KError::ty(format!(
                "cannot append {} column into {} column",
                other.type_name(),
                self.type_name()
            ))),
        }
    }

    pub fn set_at(&mut self, idx: usize, val: K) -> KResult<()> {
        if idx >= self.len() {
            return Err(KError::domain("index out of bounds"));
        }
        self.set_attr_unchecked(Attr::None);
        if let ColVec::Strings(..) = self {
            *self = self.listed().into_owned();
        }
        match (self, val) {
            (ColVec::General(_, v), x) => Arc::make_mut(v)[idx] = x,
            (ColVec::Bool(_, v), K::Bool(b)) => Arc::make_mut(v).set(idx, b),
            (ColVec::Guid(_, v), K::Guid(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Byte(_, v), K::Byte(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Short(_, v), K::Short(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Int(_, v), K::Int(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Long(_, v), K::Long(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Long(_, v), K::Int(x)) => Arc::make_mut(v)[idx] = if x == NULL_INT { NULL_LONG } else { x as i64 },
            (ColVec::Real(_, v), K::Real(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Float(_, v), K::Float(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Float(_, v), K::Long(x)) => Arc::make_mut(v)[idx] = if x == NULL_LONG { f64::NAN } else { x as f64 },
            (ColVec::Float(_, v), K::Int(x)) => Arc::make_mut(v)[idx] = if x == NULL_INT { f64::NAN } else { x as f64 },
            (ColVec::Char(_, v), K::Char(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Sym(_, v), K::Sym(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Timestamp(_, v), K::Timestamp(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Month(_, v), K::Month(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Date(_, v), K::Date(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Datetime(_, v), K::Datetime(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Timespan(_, v), K::Timespan(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Minute(_, v), K::Minute(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Second(_, v), K::Second(x)) => Arc::make_mut(v)[idx] = x,
            (ColVec::Time(_, v), K::Time(x)) => Arc::make_mut(v)[idx] = x,
            _ => return Err(KError::ty("incompatible element type for vector assignment")),
        }
        Ok(())
    }

    /// Each element of a fixed-width vector as 64 bits, two being equal exactly when the elements' `hash_key`s are
    /// (so all NaNs are one value, as are both zeros).
    pub fn key_bits(&self) -> Option<Cow<'_, [u64]>> {
        fn float(v: f64) -> u64 {
            if v.is_nan() { f64::NAN.to_bits() } else if v == 0.0 { 0 } else { v.to_bits() }
        }
        use crate::engine::par::map as par;
        if let ColVec::Long(_, v) | ColVec::Timestamp(_, v) | ColVec::Timespan(_, v) = self {
            // SAFETY: the two are as large and as aligned, and every pattern of bits is a value of each
            return Some(Cow::Borrowed(unsafe { std::slice::from_raw_parts(v.as_ptr().cast::<u64>(), v.len()) }));
        }
        Some(Cow::Owned(match self {
            ColVec::Bool(_, v) => (0..v.len()).map(|i| u64::from(v.get(i))).collect(),
            ColVec::Byte(_, v) | ColVec::Char(_, v) => par(v, |&x| u64::from(x)),
            ColVec::Short(_, v) => par(v, |&x| x as u64),
            ColVec::Int(_, v)
            | ColVec::Month(_, v)
            | ColVec::Date(_, v)
            | ColVec::Minute(_, v)
            | ColVec::Second(_, v)
            | ColVec::Time(_, v) => par(v, |&x| x as u64),
            ColVec::Long(..) | ColVec::Timestamp(..) | ColVec::Timespan(..) => unreachable!("read above"),
            ColVec::Real(_, v) => par(v, |&x| float(f64::from(x))),
            ColVec::Float(_, v) | ColVec::Datetime(_, v) => par(v, |&x| float(x)),
            ColVec::Sym(_, v) => par(v, |&x| u64::from(x.0)),
            ColVec::General(..) | ColVec::Guid(..) | ColVec::Strings(..) => return None,
            ColVec::Enum(_, v) => return v.key_bits(),
        }))
    }

    pub fn is_numeric(&self) -> bool {
        matches!(
            self,
            ColVec::Bool(_, _)
                | ColVec::Byte(_, _)
                | ColVec::Short(_, _)
                | ColVec::Int(_, _)
                | ColVec::Long(_, _)
                | ColVec::Real(_, _)
                | ColVec::Float(_, _)
        )
    }

    pub fn as_f64_vec(&self) -> Option<Vec<f64>> {
        match self {
            ColVec::Bool(_, v) => Some(v.iter().map(|b| if b { 1.0 } else { 0.0 }).collect()),
            ColVec::Byte(_, v) => Some(v.iter().map(|&x| x as f64).collect()),
            ColVec::Short(_, v) => Some(v.iter().map(|&x| if x == NULL_SHORT { f64::NAN } else { x as f64 }).collect()),
            ColVec::Int(_, v)
            | ColVec::Month(_, v)
            | ColVec::Date(_, v)
            | ColVec::Minute(_, v)
            | ColVec::Second(_, v)
            | ColVec::Time(_, v) => Some(v.iter().map(|&x| if x == NULL_INT { f64::NAN } else { x as f64 }).collect()),
            ColVec::Long(_, v) | ColVec::Timestamp(_, v) | ColVec::Timespan(_, v) => {
                Some(v.iter().map(|&x| if x == NULL_LONG { f64::NAN } else { x as f64 }).collect())
            }
            ColVec::Real(_, v) => Some(v.iter().map(|&x| x as f64).collect()),
            ColVec::Float(_, v) | ColVec::Datetime(_, v) => Some((**v).clone()),
            ColVec::Enum(_, v) => v.as_f64_vec(),
            _ => None,
        }
    }

    pub fn as_i64_vec(&self) -> Option<Vec<i64>> {
        match self {
            ColVec::Bool(_, v) => Some(v.iter().map(i64::from).collect()),
            ColVec::Byte(_, v) => Some(v.iter().map(|&x| x as i64).collect()),
            ColVec::Short(_, v) => Some(v.iter().map(|&x| if x == NULL_SHORT { NULL_LONG } else { x as i64 }).collect()),
            ColVec::Int(_, v)
            | ColVec::Month(_, v)
            | ColVec::Date(_, v)
            | ColVec::Minute(_, v)
            | ColVec::Second(_, v)
            | ColVec::Time(_, v) => Some(v.iter().map(|&x| if x == NULL_INT { NULL_LONG } else { x as i64 }).collect()),
            ColVec::Long(_, v) | ColVec::Timestamp(_, v) | ColVec::Timespan(_, v) => Some((**v).clone()),
            ColVec::Enum(_, v) => v.as_i64_vec(),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<String> {
        if let ColVec::Char(_, bytes) = self.plain() {
            Some(String::from_utf8_lossy(bytes).into_owned())
        } else {
            None
        }
    }

    /// Approximate heap memory bytes occupied by this vector (for `\w` stats).
    pub fn approx_bytes(&self) -> usize {
        let n = self.len();
        match self {
            ColVec::General(_, v) => v.iter().map(|k| k.approx_bytes()).sum::<usize>() + n * std::mem::size_of::<K>(),
            ColVec::Bool(_, v) => v.bytes_held(),
            ColVec::Byte(_, _) | ColVec::Char(_, _) => n,
            ColVec::Short(_, _) => n * 2,
            ColVec::Int(_, _)
            | ColVec::Real(_, _)
            | ColVec::Sym(_, _)
            | ColVec::Month(_, _)
            | ColVec::Date(_, _)
            | ColVec::Minute(_, _)
            | ColVec::Second(_, _)
            | ColVec::Time(_, _) => n * 4,
            ColVec::Long(_, _)
            | ColVec::Float(_, _)
            | ColVec::Timestamp(_, _)
            | ColVec::Datetime(_, _)
            | ColVec::Timespan(_, _) => n * 8,
            ColVec::Guid(_, _) => n * 16,
            ColVec::Enum(_, v) => v.approx_bytes(),
            ColVec::Strings(_, v) => v.bytes_held(),
        }
    }
}

// ----- Tables (`Flip` and `KeyedTable`) and `Dict` --------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Flip {
    pub cols: Vec<SymId>,
    pub vals: Vec<ColVec>,
}

impl Flip {
    pub fn new(cols: Vec<SymId>, vals: Vec<ColVec>) -> KResult<Self> {
        if cols.len() != vals.len() {
            return Err(KError::length("table column names and vectors differ in count"));
        }
        let nrows = vals.first().map(|v| v.len()).unwrap_or(0);
        for v in &vals {
            if v.len() != nrows {
                return Err(KError::length("table columns must have equal length"));
            }
        }
        Ok(Self { cols, vals })
    }

    pub fn nrows(&self) -> usize {
        self.vals.first().map(|v| v.len()).unwrap_or(0)
    }

    pub fn ncols(&self) -> usize {
        self.cols.len()
    }

    pub fn col_idx(&self, name: SymId) -> Option<usize> {
        self.cols.iter().position(|&c| c == name)
    }

    pub fn col(&self, name: SymId) -> Option<&ColVec> {
        self.col_idx(name).map(|i| &self.vals[i])
    }

    pub fn gather(&self, indices: &[usize]) -> Flip {
        Flip {
            cols: self.cols.clone(),
            vals: self.vals.iter().map(|v| v.gather(indices)).collect(),
        }
    }

    pub fn filter_mask(&self, mask: &[bool]) -> Flip {
        Flip {
            cols: self.cols.clone(),
            vals: self.vals.iter().map(|v| v.filter_mask(mask)).collect(),
        }
    }

    pub fn take(&self, n: i64) -> Flip {
        let un = n.unsigned_abs() as usize;
        if un <= self.nrows() {
            let start = if n >= 0 { 0 } else { self.nrows() - un };
            return Flip { cols: self.cols.clone(), vals: self.vals.iter().map(|v| v.slice(start, un)).collect() };
        }
        Flip {
            cols: self.cols.clone(),
            vals: self.vals.iter().map(|v| v.take(n)).collect(),
        }
    }

    pub fn drop_n(&self, n: i64) -> Flip {
        Flip {
            cols: self.cols.clone(),
            vals: self.vals.iter().map(|v| v.drop_n(n)).collect(),
        }
    }

    /// Extract row `r` as a dictionary `cols ! row_atoms` (what `t[0]` returns in kdb+).
    pub fn row_dict(&self, r: usize) -> Dict {
        let keys = K::Vector(ColVec::Sym(Attr::None, Arc::new(self.cols.clone())));
        let atoms: Vec<K> = self.vals.iter().map(|c| c.get_atom(r)).collect();
        let vals = K::Vector(ColVec::from_atoms(atoms));
        Dict { keys: Box::new(keys), vals: Box::new(vals) }
    }

    pub fn concat(&self, other: &Flip) -> KResult<Flip> {
        if self.cols != other.cols {
            return Err(KError::new("mismatch", "table columns do not match"));
        }
        let mut vals = Vec::with_capacity(self.vals.len());
        for (a, b) in self.vals.iter().zip(&other.vals) {
            vals.push(a.append_strict(b)?);
        }
        Ok(Flip { cols: self.cols.clone(), vals })
    }

    pub fn approx_bytes(&self) -> usize {
        self.vals.iter().map(|v| v.approx_bytes()).sum::<usize>() + self.cols.len() * 4
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KeyedTable {
    pub keys: Flip,
    pub vals: Flip,
    #[serde(skip, default)]
    pub key_index: crate::index::KeySlot,
}

impl KeyedTable {
    pub fn from_flips(keys: Flip, vals: Flip) -> Self {
        Self {
            keys,
            vals,
            key_index: crate::index::KeySlot::default(),
        }
    }

    pub fn new(keys: Flip, vals: Flip) -> KResult<Self> {
        if !keys.cols.is_empty() && !vals.cols.is_empty() && keys.nrows() != vals.nrows() {
            return Err(KError::length("keyed table key and value row counts differ"));
        }
        Ok(Self::from_flips(keys, vals))
    }

    pub fn nrows(&self) -> usize {
        if !self.keys.cols.is_empty() {
            self.keys.nrows()
        } else {
            self.vals.nrows()
        }
    }

    pub fn unkey(&self) -> Flip {
        let mut cols = Vec::with_capacity(self.keys.cols.len() + self.vals.cols.len());
        let mut vals = Vec::with_capacity(self.keys.vals.len() + self.vals.vals.len());
        cols.extend_from_slice(&self.keys.cols);
        vals.extend_from_slice(&self.keys.vals);
        cols.extend_from_slice(&self.vals.cols);
        vals.extend_from_slice(&self.vals.vals);
        Flip { cols, vals }
    }

    pub fn from_flip_nkeys(f: &Flip, nkeys: usize) -> KResult<K> {
        if nkeys == 0 {
            return Ok(K::Table(Arc::new(f.clone())));
        }
        if nkeys > f.ncols() {
            return Err(KError::domain("more key columns requested than table has"));
        }
        let keys = Flip { cols: f.cols[..nkeys].to_vec(), vals: f.vals[..nkeys].to_vec() };
        let vals = Flip { cols: f.cols[nkeys..].to_vec(), vals: f.vals[nkeys..].to_vec() };
        Ok(K::KeyedTable(Arc::new(KeyedTable::from_flips(keys, vals))))
    }

    pub fn from_flip_key_names(f: &Flip, key_names: &[SymId]) -> KResult<K> {
        if key_names.is_empty() {
            return Ok(K::Table(Arc::new(f.clone())));
        }
        let mut kcols = Vec::with_capacity(key_names.len());
        let mut kvals = Vec::with_capacity(key_names.len());
        for &kn in key_names {
            let idx = f.col_idx(kn).ok_or_else(|| KError::domain(format!("unknown key column `{kn}")))?;
            kcols.push(kn);
            kvals.push(f.vals[idx].clone());
        }
        let mut vcols = Vec::new();
        let mut vvals = Vec::new();
        for (c, v) in f.cols.iter().zip(&f.vals) {
            if !key_names.contains(c) {
                vcols.push(*c);
                vvals.push(v.clone());
            }
        }
        Ok(K::KeyedTable(Arc::new(KeyedTable::from_flips(
            Flip { cols: kcols, vals: kvals },
            Flip { cols: vcols, vals: vvals },
        ))))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Dict {
    pub keys: Box<K>,
    pub vals: Box<K>,
}

// ----- Callables (`Lambda`, `AdverbKind`, `Func`) ---------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AdverbKind {
    Each,
    Over,
    Scan,
    EachPrior,
    EachRight,
    EachLeft,
}

impl AdverbKind {
    pub fn symbol(self) -> &'static str {
        match self {
            AdverbKind::Each => "'",
            AdverbKind::Over => "/",
            AdverbKind::Scan => "\\",
            AdverbKind::EachPrior => "':",
            AdverbKind::EachRight => "/:",
            AdverbKind::EachLeft => "\\:",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Lambda {
    pub params: Vec<SymId>,
    pub implicit: bool,
    pub body: Vec<Expr>,
    pub source: String,
    pub ns: String,
    #[serde(skip)]
    pub(crate) code: crate::engine::Compiled,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Func {
    Prim(SymId),
    Lambda(Arc<Lambda>),
    Adverb { kind: AdverbKind, inner: Box<Func> },
    Proj { func: Box<Func>, args: Vec<Option<K>>, total_arity: usize },
    Comp(Box<Func>, Box<Func>),
}

impl Func {
    pub fn source_text(&self) -> String {
        match self {
            Func::Prim(s) => resolve(*s).into(),
            Func::Lambda(l) => l.source.clone(),
            Func::Adverb { kind, inner } => format!("{}{}", inner.source_text(), kind.symbol()),
            Func::Proj { func, args, .. } => {
                let given = args.iter().rposition(Option::is_some).map_or(0, |last| last + 1);
                let parts: Vec<String> = args[..given]
                    .iter()
                    .map(|a| a.as_ref().map(|k| k.q_repr()).unwrap_or_default())
                    .collect();
                format!("{}[{}]", func.source_text(), parts.join(";"))
            }
            Func::Comp(f, g) => format!("'[{};{}]", f.source_text(), g.source_text()),
        }
    }
}

// ----- `K` Value Enum -------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum K {
    /// Generic null `(::)` / omitted argument slot (`101h`).
    Null,
    Bool(bool),
    Guid([u8; 16]),
    Byte(u8),
    Short(i16),
    Int(i32),
    Long(i64),
    Real(f32),
    Float(f64),
    Char(u8),
    Sym(SymId),
    Timestamp(i64),
    Month(i32),
    Date(i32),
    Datetime(f64),
    Timespan(i64),
    Minute(i32),
    Second(i32),
    Time(i32),
    Vector(ColVec),
    Table(Arc<Flip>),
    KeyedTable(Arc<KeyedTable>),
    Dict(Arc<Dict>),
    Func(Func),
    /// An atom (or the key of a compound foreign key) tagged with its domain. (Last, as for `ColVec::Enum`.)
    Enum(Tag, Box<K>),
}

impl PartialEq for K {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (K::Null, K::Null) => true,
            (K::Bool(a), K::Bool(b)) => a == b,
            (K::Guid(a), K::Guid(b)) => a == b,
            (K::Byte(a), K::Byte(b)) => a == b,
            (K::Short(a), K::Short(b)) => a == b,
            (K::Int(a), K::Int(b)) => a == b,
            (K::Long(a), K::Long(b)) => a == b,
            (K::Real(a), K::Real(b)) => a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan()),
            (K::Float(a), K::Float(b)) => a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan()),
            (K::Char(a), K::Char(b)) => a == b,
            (K::Sym(a), K::Sym(b)) => a == b,
            (K::Timestamp(a), K::Timestamp(b)) => a == b,
            (K::Month(a), K::Month(b)) => a == b,
            (K::Date(a), K::Date(b)) => a == b,
            (K::Datetime(a), K::Datetime(b)) => a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan()),
            (K::Timespan(a), K::Timespan(b)) => a == b,
            (K::Minute(a), K::Minute(b)) => a == b,
            (K::Second(a), K::Second(b)) => a == b,
            (K::Time(a), K::Time(b)) => a == b,
            (K::Vector(a), K::Vector(b)) => a == b,
            (K::Table(a), K::Table(b)) => a == b,
            (K::KeyedTable(a), K::KeyedTable(b)) => a == b,
            (K::Dict(a), K::Dict(b)) => a == b,
            (K::Func(a), K::Func(b)) => a == b,
            (K::Enum(t, a), K::Enum(u, b)) => t == u && a == b,
            _ => false,
        }
    }
}

impl K {
    pub fn string(s: &str) -> K {
        K::Vector(ColVec::Char(Attr::None, Arc::new(s.as_bytes().to_vec())))
    }

    pub fn sym(s: &str) -> K {
        K::Sym(intern(s))
    }

    /// Whether there are enumeration tags at the top or in the items of a list of mixed values; with `deep`, in tables
    /// and dictionaries too.
    fn has_tags(&self, deep: bool) -> bool {
        let column = |c: &ColVec| match c {
            ColVec::Enum(..) => true,
            ColVec::General(_, items) => items.iter().any(|i| i.has_tags(deep)),
            _ => false,
        };
        match self {
            K::Enum(..) => true,
            K::Vector(c) => column(c),
            K::Table(t) if deep => t.vals.iter().any(column),
            K::KeyedTable(t) if deep => t.keys.vals.iter().chain(&t.vals.vals).any(column),
            K::Dict(d) if deep => d.keys.has_tags(true) || d.vals.has_tags(true),
            _ => false,
        }
    }

    /// The value without the tags that `has_tags` finds.
    fn stripped(&self, deep: bool) -> K {
        let column = |c: &ColVec| match c {
            ColVec::Enum(_, values) => (**values).clone(),
            ColVec::General(a, items) => ColVec::General(*a, Arc::new(items.iter().map(|i| i.stripped(deep)).collect())),
            other => other.clone(),
        };
        let flip = |f: &Flip| Flip { cols: f.cols.clone(), vals: f.vals.iter().map(column).collect() };
        match self {
            K::Enum(_, v) => (**v).clone(),
            K::Vector(c) => K::Vector(column(c)),
            K::Table(t) if deep => K::Table(Arc::new(flip(t))),
            K::KeyedTable(t) if deep => K::KeyedTable(Arc::new(KeyedTable {
                keys: flip(&t.keys),
                vals: flip(&t.vals),
                key_index: if t.keys.vals.iter().any(|c| matches!(c, ColVec::Enum(..) | ColVec::General(..))) {
                    Default::default()
                } else {
                    t.key_index.clone()
                },
            })),
            K::Dict(d) if deep => K::Dict(Arc::new(Dict { keys: Box::new(d.keys.stripped(true)), vals: Box::new(d.vals.stripped(true)) })),
            other => other.clone(),
        }
    }

    /// The value as verbs that work on values see it: without enumeration tags.
    pub fn plain(&self) -> Cow<'_, K> {
        match self.has_tags(false) {
            true => Cow::Owned(self.stripped(false)),
            false => Cow::Borrowed(self),
        }
    }

    /// The value as it goes to another program: with no enumeration tags anywhere.
    pub fn untagged(&self) -> Cow<'_, K> {
        match self.has_tags(true) {
            true => Cow::Owned(self.stripped(true)),
            false => Cow::Borrowed(self),
        }
    }

    /// The domain of an enumerated atom or vector.
    pub fn tag(&self) -> Option<Tag> {
        match self {
            K::Enum(t, _) | K::Vector(ColVec::Enum(t, _)) => Some(*t),
            _ => None,
        }
    }

    pub fn type_num(&self) -> i16 {
        match self {
            K::Enum(..) => -20,
            K::Null => 101,
            K::Bool(_) => -1,
            K::Guid(_) => -2,
            K::Byte(_) => -4,
            K::Short(_) => -5,
            K::Int(_) => -6,
            K::Long(_) => -7,
            K::Real(_) => -8,
            K::Float(_) => -9,
            K::Char(_) => -10,
            K::Sym(_) => -11,
            K::Timestamp(_) => -12,
            K::Month(_) => -13,
            K::Date(_) => -14,
            K::Datetime(_) => -15,
            K::Timespan(_) => -16,
            K::Minute(_) => -17,
            K::Second(_) => -18,
            K::Time(_) => -19,
            K::Vector(v) => v.type_num(),
            K::Table(_) => 98,
            K::KeyedTable(_) | K::Dict(_) => 99,
            K::Func(Func::Lambda(_)) => 100,
            K::Func(Func::Prim(_)) => 102,
            K::Func(Func::Proj { .. }) => 104,
            K::Func(Func::Comp(_, _)) => 105,
            K::Func(Func::Adverb { kind, .. }) => match kind {
                AdverbKind::Each => 106,
                AdverbKind::Over => 107,
                AdverbKind::Scan => 108,
                AdverbKind::EachPrior => 109,
                AdverbKind::EachRight => 110,
                AdverbKind::EachLeft => 111,
            },
        }
    }

    pub fn is_atom(&self) -> bool {
        self.type_num() < 0
    }

    pub fn is_null(&self) -> bool {
        match self {
            K::Null => true,
            K::Guid(g) => *g == NULL_GUID,
            K::Short(v) => *v == NULL_SHORT,
            K::Int(v) | K::Month(v) | K::Date(v) | K::Minute(v) | K::Second(v) | K::Time(v) => *v == NULL_INT,
            K::Long(v) | K::Timestamp(v) | K::Timespan(v) => *v == NULL_LONG,
            K::Real(v) => v.is_nan(),
            K::Float(v) | K::Datetime(v) => v.is_nan(),
            K::Char(c) => *c == NULL_CHAR,
            K::Sym(s) => s.is_null(),
            K::Enum(_, v) => v.is_null(),
            _ => false,
        }
    }

    pub fn as_bool(&self) -> KResult<bool> {
        match self {
            K::Bool(b) => Ok(*b),
            K::Byte(v) => Ok(*v != 0),
            K::Short(v) => Ok(*v != 0),
            K::Int(v) => Ok(*v != 0),
            K::Long(v) => Ok(*v != 0),
            K::Enum(_, v) => v.as_bool(),
            _ => Err(KError::ty("expected boolean condition")),
        }
    }

    pub fn as_i64(&self) -> KResult<i64> {
        match self {
            K::Bool(b) => Ok(i64::from(*b)),
            K::Byte(v) => Ok(*v as i64),
            K::Short(v) => Ok(if *v == NULL_SHORT { NULL_LONG } else { *v as i64 }),
            K::Int(v) | K::Month(v) | K::Date(v) | K::Minute(v) | K::Second(v) | K::Time(v) => {
                Ok(if *v == NULL_INT { NULL_LONG } else { *v as i64 })
            }
            K::Long(v) | K::Timestamp(v) | K::Timespan(v) => Ok(*v),
            K::Enum(_, v) => v.as_i64(),
            _ => Err(KError::ty("expected integer")),
        }
    }

    pub fn as_f64(&self) -> KResult<f64> {
        match self {
            K::Bool(b) => Ok(if *b { 1.0 } else { 0.0 }),
            K::Byte(v) => Ok(*v as f64),
            K::Short(v) => Ok(if *v == NULL_SHORT { f64::NAN } else { *v as f64 }),
            K::Int(v) | K::Month(v) | K::Date(v) | K::Minute(v) | K::Second(v) | K::Time(v) => {
                Ok(if *v == NULL_INT { f64::NAN } else { *v as f64 })
            }
            K::Long(v) | K::Timestamp(v) | K::Timespan(v) => Ok(if *v == NULL_LONG { f64::NAN } else { *v as f64 }),
            K::Real(v) => Ok(*v as f64),
            K::Float(v) | K::Datetime(v) => Ok(*v),
            K::Enum(_, v) => v.as_f64(),
            _ => Err(KError::ty("expected number")),
        }
    }

    pub fn as_str(&self) -> Option<String> {
        match self {
            K::Char(c) => Some((*c as char).to_string()),
            K::Sym(s) => Some(resolve(*s).into()),
            K::Vector(v) => v.as_str(),
            K::Enum(_, v) => v.as_str(),
            _ => None,
        }
    }

    pub fn count(&self) -> usize {
        match self {
            K::Vector(v) => v.len(),
            K::Table(t) => t.nrows(),
            K::KeyedTable(kt) => kt.nrows(),
            K::Dict(d) => d.keys.count(),
            _ => 1,
        }
    }

    /// Total ordering across `K` values (nulls sort first, matching kdb+'s `iasc`).
    pub fn k_cmp(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        match (self, other) {
            (K::Enum(_, a), b) => a.k_cmp(b),
            (a, K::Enum(_, b)) => a.k_cmp(b),
            (K::Sym(a), K::Sym(b)) => a.cmp(b),
            (K::Char(a), K::Char(b)) => a.cmp(b),
            (K::Guid(a), K::Guid(b)) => a.cmp(b),
            (K::Bool(a), K::Bool(b)) => a.cmp(b),
            (K::Byte(a), K::Byte(b)) => a.cmp(b),
            (K::Short(a), K::Short(b)) => a.cmp(b),
            (K::Int(a), K::Int(b))
            | (K::Month(a), K::Month(b))
            | (K::Date(a), K::Date(b))
            | (K::Minute(a), K::Minute(b))
            | (K::Second(a), K::Second(b))
            | (K::Time(a), K::Time(b)) => a.cmp(b),
            (K::Long(a), K::Long(b)) | (K::Timestamp(a), K::Timestamp(b)) | (K::Timespan(a), K::Timespan(b)) => a.cmp(b),
            (K::Float(a), K::Float(b)) | (K::Datetime(a), K::Datetime(b)) => match (a.is_nan(), b.is_nan()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Less,
                (false, true) => Ordering::Greater,
                (false, false) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
            },
            (K::Real(a), K::Real(b)) => match (a.is_nan(), b.is_nan()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Less,
                (false, true) => Ordering::Greater,
                (false, false) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
            },
            (K::Vector(ColVec::Char(_, a)), K::Vector(ColVec::Char(_, b))) => a.cmp(b),
            _ => {
                if let (Ok(fa), Ok(fb)) = (self.as_f64(), other.as_f64()) {
                    match (fa.is_nan(), fb.is_nan()) {
                        (true, true) => Ordering::Equal,
                        (true, false) => Ordering::Less,
                        (false, true) => Ordering::Greater,
                        (false, false) => fa.partial_cmp(&fb).unwrap_or(Ordering::Equal),
                    }
                } else {
                    self.type_num().cmp(&other.type_num()).then_with(|| self.hash_key().cmp(&other.hash_key()))
                }
            }
        }
    }

    /// 64-bit canonical key for fixed-width atoms, matching `ColVec::key_bits` elementwise.
    pub fn atom_key_bits(&self) -> Option<u64> {
        match self {
            K::Bool(x) => Some(u64::from(*x)),
            K::Byte(x) | K::Char(x) => Some(u64::from(*x)),
            K::Short(x) => Some(*x as u64),
            K::Int(x) | K::Month(x) | K::Date(x) | K::Minute(x) | K::Second(x) | K::Time(x) => Some(*x as u64),
            K::Long(x) | K::Timestamp(x) | K::Timespan(x) => Some(*x as u64),
            K::Real(x) => {
                let v = f64::from(*x);
                Some(if v.is_nan() { f64::NAN.to_bits() } else if v == 0.0 { 0 } else { v.to_bits() })
            }
            K::Float(x) | K::Datetime(x) => {
                Some(if x.is_nan() { f64::NAN.to_bits() } else if *x == 0.0 { 0 } else { x.to_bits() })
            }
            K::Sym(s) => Some(u64::from(s.0)),
            K::Enum(_, v) => v.atom_key_bits(),
            _ => None,
        }
    }

    /// Canonical byte key for hashing/grouping/distinct (`NaN` canonicalized so nulls group together).
    pub fn hash_key(&self) -> Vec<u8> {
        if let K::Enum(_, v) = self {
            return v.hash_key();
        }
        let mut out = Vec::with_capacity(12);
        out.extend_from_slice(&self.type_num().to_le_bytes());
        match self {
            K::Null => {}
            K::Bool(b) => out.push(u8::from(*b)),
            K::Guid(g) => out.extend_from_slice(g),
            K::Byte(b) | K::Char(b) => out.push(*b),
            K::Short(v) => out.extend_from_slice(&v.to_le_bytes()),
            K::Int(v) | K::Month(v) | K::Date(v) | K::Minute(v) | K::Second(v) | K::Time(v) => {
                out.extend_from_slice(&v.to_le_bytes())
            }
            K::Long(v) | K::Timestamp(v) | K::Timespan(v) => out.extend_from_slice(&v.to_le_bytes()),
            K::Real(v) => {
                let bits = if v.is_nan() { 0x7fc0_0000u32 } else if *v == 0.0 { 0 } else { v.to_bits() };
                out.extend_from_slice(&bits.to_le_bytes());
            }
            K::Float(v) | K::Datetime(v) => {
                let bits = if v.is_nan() { 0x7ff8_0000_0000_0000u64 } else if *v == 0.0 { 0 } else { v.to_bits() };
                out.extend_from_slice(&bits.to_le_bytes());
            }
            K::Sym(s) => out.extend_from_slice(&s.0.to_le_bytes()),
            K::Vector(ColVec::Char(_, bytes)) => out.extend_from_slice(bytes),
            K::Vector(v) => {
                out.extend_from_slice(&(v.len() as u32).to_le_bytes());
                for i in 0..v.len() {
                    out.extend_from_slice(&v.get_atom(i).hash_key());
                }
            }
            // (in full: printing rounds)
            _ => out.extend_from_slice(format!("{self:?}").as_bytes()),
        }
        out
    }

    pub fn approx_bytes(&self) -> usize {
        match self {
            K::Vector(v) => v.approx_bytes(),
            K::Table(t) => t.approx_bytes(),
            K::KeyedTable(kt) => kt.keys.approx_bytes() + kt.vals.approx_bytes(),
            K::Dict(d) => d.keys.approx_bytes() + d.vals.approx_bytes(),
            _ => 16,
        }
    }

    /// `cell_text` with floats in full, for files: what the console rounds away must not be lost.
    pub fn data_text(&self) -> String {
        match self {
            K::Float(v) if v.is_finite() => v.to_string(),
            K::Real(v) if v.is_finite() => v.to_string(),
            K::Enum(_, v) => v.data_text(),
            other => other.cell_text(),
        }
    }

    /// Plain cell text for grids and `string` (no quotes around strings or backticks on symbols).
    pub fn cell_text(&self) -> String {
        match self {
            K::Null => String::new(),
            K::Bool(b) => if *b { "1".into() } else { "0".into() },
            K::Guid(g) => if *g == NULL_GUID { String::new() } else { format_guid(g) },
            K::Byte(b) => format!("0x{b:02x}"),
            K::Short(v) => if *v == NULL_SHORT { String::new() } else if *v == INF_SHORT { "0Wh".into() } else if *v == NINF_SHORT { "-0Wh".into() } else { v.to_string() },
            K::Int(v) => if *v == NULL_INT { String::new() } else if *v == INF_INT { "0Wi".into() } else if *v == NINF_INT { "-0Wi".into() } else { v.to_string() },
            K::Long(v) => if *v == NULL_LONG { String::new() } else if *v == INF_LONG { "0W".into() } else if *v == NINF_LONG { "-0W".into() } else { v.to_string() },
            K::Real(v) => format_float_cell(*v as f64),
            K::Float(v) => format_float_cell(*v),
            K::Datetime(v) => if v.is_nan() { String::new() } else { format_datetime(*v) },
            K::Char(c) => (*c as char).to_string(),
            K::Sym(s) => resolve(*s).into(),
            K::Timestamp(v) => if *v == NULL_LONG { String::new() } else { format_timestamp(*v) },
            K::Month(v) => if *v == NULL_INT { String::new() } else { format_month(*v) },
            K::Date(v) => if *v == NULL_INT { String::new() } else { format_date(*v) },
            K::Timespan(v) => if *v == NULL_LONG { String::new() } else { format_timespan(*v) },
            K::Minute(v) => if *v == NULL_INT { String::new() } else { format_minute(*v) },
            K::Second(v) => if *v == NULL_INT { String::new() } else { format_second(*v) },
            K::Time(v) => if *v == NULL_INT { String::new() } else { format_time(*v) },
            K::Vector(ColVec::Char(_, bytes)) => String::from_utf8_lossy(bytes).into_owned(),
            K::Enum(_, v) => v.cell_text(),
            other => other.q_repr(),
        }
    }

    /// Authentic `q` console representation of a `K` value.
    pub fn q_repr(&self) -> String {
        match self {
            K::Null => "::".into(),
            K::Bool(b) => if *b { "1b".into() } else { "0b".into() },
            K::Guid(g) => format_guid(g),
            K::Byte(b) => format!("0x{b:02x}"),
            K::Short(v) => match *v {
                NULL_SHORT => "0Nh".into(),
                INF_SHORT => "0Wh".into(),
                NINF_SHORT => "-0Wh".into(),
                n => format!("{n}h"),
            },
            K::Int(v) => match *v {
                NULL_INT => "0Ni".into(),
                INF_INT => "0Wi".into(),
                NINF_INT => "-0Wi".into(),
                n => format!("{n}i"),
            },
            K::Long(v) => match *v {
                NULL_LONG => "0N".into(),
                INF_LONG => "0W".into(),
                NINF_LONG => "-0W".into(),
                n => n.to_string(),
            },
            K::Real(v) => {
                if v.is_nan() {
                    "0Ne".into()
                } else if *v == f32::INFINITY {
                    "0We".into()
                } else if *v == f32::NEG_INFINITY {
                    "-0We".into()
                } else {
                    format!("{}e", crate::display::float(f64::from(*v)))
                }
            }
            K::Float(v) => format_float_q(*v),
            K::Datetime(v) => format_datetime(*v),
            K::Char(c) => format!("\"{}\"", escape_q_char(*c)),
            K::Sym(s) => format!("`{}", resolve(*s)),
            K::Timestamp(v) => format_timestamp(*v),
            K::Month(v) => format_month(*v),
            K::Date(v) => format_date(*v),
            K::Timespan(v) => format_timespan(*v),
            K::Minute(v) => format_minute(*v),
            K::Second(v) => format_second(*v),
            K::Time(v) => format_time(*v),
            K::Vector(v) => format_vector_q(v),
            K::Table(t) => table_repr(t),
            K::KeyedTable(kt) => format!("({})!{}", table_repr(&kt.keys), table_repr(&kt.vals)),
            K::Dict(d) => dict_repr(d.keys.q_repr(), d.vals.q_repr()),
            K::Func(f) => f.source_text(),
            K::Enum(tag, v) => enum_repr(tag, v),
        }
    }
}

fn format_float_cell(v: f64) -> String {
    if v.is_nan() { String::new() } else { crate::display::float(v) }
}

/// A float atom: one that looks like a whole number is marked `f`.
fn format_float_q(v: f64) -> String {
    let s = crate::display::float(v);
    match s.contains(['.', 'e', 'n', 'w']) {
        true => s,
        false => format!("{s}f"),
    }
}

/// A datetime (days since 2000.01.01), to the millisecond.
pub fn format_datetime(days: f64) -> String {
    if !days.is_finite() {
        return format!("{}z", &crate::display::float(days).replace('n', "N").replace('w', "W"));
    }
    let ms = (days * 86_400_000.0).round() as i64;
    format!("{}T{}", format_date(ms.div_euclid(86_400_000) as i32), format_time(ms.rem_euclid(86_400_000) as i32))
}

/// `keys!values` as q writes it; keys that begin with a verb are put in brackets.
fn dict_repr(keys: String, values: String) -> String {
    match keys.starts_with([',', '+']) {
        true => format!("({keys})!{values}"),
        false => format!("{keys}!{values}"),
    }
}

/// `+names!columns`
fn table_repr(t: &Flip) -> String {
    let names = K::Vector(ColVec::Sym(Attr::None, Arc::new(t.cols.clone())));
    let columns = K::Vector(ColVec::General(Attr::None, Arc::new(t.vals.iter().cloned().map(K::Vector).collect())));
    format!("+{}", dict_repr(names.q_repr(), columns.q_repr()))
}

fn escape_q_char(b: u8) -> String {
    match b {
        b'"' => "\\\"".into(),
        b'\\' => "\\\\".into(),
        b'\n' => "\\n".into(),
        b'\r' => "\\r".into(),
        b'\t' => "\\t".into(),
        0x20..=0x7e => (b as char).to_string(),
        _ => format!("\\{b:03o}"),
    }
}

/// `` `sym$`a `` for an enumeration of a list or of keys, `` `t!0 `` for row numbers.
fn enum_repr(tag: &Tag, values: &K) -> String {
    let verb = if tag.source == Source::Rows { '!' } else { '$' };
    format!("`{}{verb}{}", resolve(tag.domain), values.q_repr())
}

/// A long as an int, if it is one: nulls and infinities become int ones.
fn long_as_int(v: i64) -> Option<i32> {
    match v {
        NULL_LONG => Some(NULL_INT),
        INF_LONG => Some(INF_INT),
        NINF_LONG => Some(NINF_INT),
        other => i32::try_from(other).ok().filter(|&i| i != NULL_INT),
    }
}

fn format_vector_q(v: &ColVec) -> String {
    let pfx = v.attr().prefix();
    let single = v.len() == 1;
    let enlist = if single && !matches!(v, ColVec::Char(_, _)) { "," } else { "" };
    match v {
        ColVec::Enum(tag, values) => enum_repr(tag, &K::Vector((**values).clone())),
        ColVec::Bool(_, xs) => {
            if xs.is_empty() {
                format!("{pfx}`boolean$()")
            } else {
                let bits: String = xs.iter().map(|b| if b { '1' } else { '0' }).collect();
                format!("{pfx}{enlist}{bits}b")
            }
        }
        ColVec::Byte(_, xs) => {
            if xs.is_empty() {
                format!("{pfx}`byte$()")
            } else {
                let hex: String = xs.iter().map(|b| format!("{b:02x}")).collect();
                format!("{pfx}{enlist}0x{hex}")
            }
        }
        ColVec::Char(_, xs) => {
            let body: String = xs.iter().map(|&b| escape_q_char(b)).collect();
            if single {
                format!("{pfx},\"{body}\"")
            } else {
                format!("{pfx}\"{body}\"")
            }
        }
        ColVec::Sym(_, xs) => {
            if xs.is_empty() {
                format!("{pfx}`symbol$()")
            } else {
                let syms: String = xs.iter().map(|s| format!("`{}", resolve(*s))).collect();
                format!("{pfx}{enlist}{syms}")
            }
        }
        ColVec::Short(_, xs) => {
            if xs.is_empty() {
                format!("{pfx}`short$()")
            } else {
                let parts: Vec<String> = xs
                    .iter()
                    .map(|&n| match n {
                        NULL_SHORT => "0N".into(),
                        INF_SHORT => "0W".into(),
                        NINF_SHORT => "-0W".into(),
                        x => x.to_string(),
                    })
                    .collect();
                format!("{pfx}{enlist}{}h", parts.join(" "))
            }
        }
        ColVec::Int(_, xs) => {
            if xs.is_empty() {
                format!("{pfx}`int$()")
            } else {
                let parts: Vec<String> = xs
                    .iter()
                    .map(|&n| match n {
                        NULL_INT => "0N".into(),
                        INF_INT => "0W".into(),
                        NINF_INT => "-0W".into(),
                        x => x.to_string(),
                    })
                    .collect();
                format!("{pfx}{enlist}{}i", parts.join(" "))
            }
        }
        ColVec::Long(_, xs) => {
            if xs.is_empty() {
                format!("{pfx}`long$()")
            } else {
                let parts: Vec<String> = xs
                    .iter()
                    .map(|&n| match n {
                        NULL_LONG => "0N".into(),
                        INF_LONG => "0W".into(),
                        NINF_LONG => "-0W".into(),
                        x => x.to_string(),
                    })
                    .collect();
                format!("{pfx}{enlist}{}", parts.join(" "))
            }
        }
        ColVec::Float(_, xs) => {
            if xs.is_empty() {
                format!("{pfx}`float$()")
            } else {
                let parts: Vec<String> = xs.iter().map(|&x| crate::display::float(x)).collect();
                let tail = if parts.iter().any(|p| p.contains(['.', 'e', 'n', 'w'])) { "" } else { "f" };
                format!("{pfx}{enlist}{}{tail}", parts.join(" "))
            }
        }
        ColVec::Real(_, xs) => {
            if xs.is_empty() {
                format!("{pfx}`real$()")
            } else {
                let parts: Vec<String> = xs.iter().map(|&x| crate::display::float(f64::from(x))).collect();
                format!("{pfx}{enlist}{}e", parts.join(" "))
            }
        }
        packed @ ColVec::Strings(..) => K::Vector(packed.listed().into_owned()).q_repr(),
        ColVec::General(_, xs) => {
            if xs.is_empty() {
                "()".into()
            } else if xs.len() == 1 {
                format!(",{}", xs[0].q_repr())
            } else {
                let parts: Vec<String> = xs.iter().map(|x| x.q_repr()).collect();
                format!("({})", parts.join(";"))
            }
        }
        _ => {
            if v.is_empty() {
                format!("{pfx}`{}$()", v.type_name())
            } else {
                let parts: Vec<String> = (0..v.len()).map(|i| v.get_atom(i).q_repr()).collect();
                format!("{pfx}{enlist}{}", parts.join(" "))
            }
        }
    }
}

impl fmt::Display for K {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.q_repr())
    }
}
