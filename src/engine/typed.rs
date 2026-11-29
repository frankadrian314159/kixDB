//! Typed loops for verbs that would otherwise make an atom of every item. Each gives `None` for operands that it has no
//! loop for, and the item-by-item way then serves: the two give the same results.
use crate::bools::Bools;
use crate::engine::ops::zip;
use crate::engine::par;
use crate::types::*;
use std::sync::Arc;

fn long(v: Vec<i64>) -> K {
    K::Vector(ColVec::Long(Attr::None, Arc::new(v)))
}

fn int(v: Vec<i32>) -> K {
    K::Vector(ColVec::Int(Attr::None, Arc::new(v)))
}

/// Booleans, bytes, shorts and ints, of which arithmetic makes ints.
fn small(c: &ColVec) -> bool {
    matches!(c, ColVec::Bool(..) | ColVec::Byte(..) | ColVec::Short(..) | ColVec::Int(..))
}

fn whole(c: &ColVec) -> bool {
    small(c) || matches!(c, ColVec::Long(..))
}

fn number(c: &ColVec) -> bool {
    whole(c) || matches!(c, ColVec::Real(..) | ColVec::Float(..))
}

/// A long as an int, its null as the int's.
fn narrowed(n: i64) -> i32 {
    if n == NULL_LONG { NULL_INT } else { n as i32 }
}

/// `a div b` or `a mod b` of lists of numbers, and of times by whole numbers. `a` and `b` are equally long, or one has a
/// single item.
pub fn div_mod(a: &ColVec, b: &ColVec, div: bool) -> Option<K> {
    if matches!(a, ColVec::Real(..) | ColVec::Float(..)) || matches!(b, ColVec::Real(..) | ColVec::Float(..)) {
        if !(number(a) && number(b)) {
            return None;
        }
        let (x, y) = (a.as_f64_vec()?, b.as_f64_vec()?);
        return Some(match div {
            true => long(zip(&x, &y, |x, y| Some((x / y).floor()).filter(|q| q.is_finite()).map_or(NULL_LONG, |q| q as i64))),
            false => K::Vector(ColVec::Float(Attr::None, Arc::new(zip(&x, &y, |x, y| x - y * (x / y).floor())))),
        });
    }
    let timed = matches!(a, ColVec::Date(..) | ColVec::Month(..) | ColVec::Minute(..) | ColVec::Second(..) | ColVec::Time(..) | ColVec::Timestamp(..) | ColVec::Timespan(..));
    if !(whole(b) && (whole(a) || timed)) {
        return None;
    }
    let (x, y) = (a.as_i64_vec()?, b.as_i64_vec()?);
    let out = zip(&x, &y, |&x, &y| {
        if x == NULL_LONG || y == NULL_LONG || y == 0 {
            return NULL_LONG;
        }
        let q = x.wrapping_div(y) - i64::from(x.wrapping_rem(y) != 0 && (x < 0) != (y < 0));
        if div { q } else { x.wrapping_sub(y.wrapping_mul(q)) }
    });
    // (a date or month reduced is an int, but a long where it is null: such a list is mixed)
    if !div && matches!(a, ColVec::Date(..) | ColVec::Month(..)) {
        return (!out.contains(&NULL_LONG)).then(|| int(par::map(&out, |&n| n as i32)));
    }
    Some(match small(a) && small(b) {
        true => int(par::map(&out, |&n| narrowed(n))),
        false => long(out),
    })
}

/// `a + b` or `a - b` of lists of times, spans and numbers, for the pairs of types that have a loop here.
pub fn time_arithmetic(a: &ColVec, b: &ColVec, add: bool) -> Option<K> {
    use ColVec::{Minute, Month, Second, Time, Timespan, Timestamp};
    let step = move |x: i64, y: i64| if add { x.saturating_add(y) } else { x.saturating_sub(y) };
    let checked = move |x: &i64, y: &i64| if *x == NULL_LONG || *y == NULL_LONG { NULL_LONG } else { step(*x, *y) };
    let vector = |c: ColVec| Some(K::Vector(c));
    match (a, b) {
        (Timestamp(_, x), Timespan(_, y) | ColVec::Long(_, y)) => vector(Timestamp(Attr::None, Arc::new(zip(x, y, checked)))),
        (Timespan(_, x) | ColVec::Long(_, x), Timestamp(_, y)) if add => vector(Timestamp(Attr::None, Arc::new(zip(x, y, checked)))),
        (Timestamp(_, x), Timestamp(_, y)) if !add => {
            vector(Timespan(Attr::None, Arc::new(zip(x, y, |&x, &y| if x == NULL_LONG || y == NULL_LONG { NULL_LONG } else { x.wrapping_sub(y) }))))
        }
        (Timespan(_, x), Timespan(_, y)) => vector(Timespan(Attr::None, Arc::new(zip(x, y, move |&x, &y| step(x, y))))),
        _ => {
            let counted = |c: &ColVec| matches!(c, Month(..) | Minute(..) | Second(..) | Time(..));
            // (the type of the result; `None`: two of one type differ by an int)
            let of = if counted(a) && (whole(b) || add && a.type_num() == b.type_num()) {
                Some(a)
            } else if add && whole(a) && counted(b) {
                Some(b)
            } else if !add && counted(a) && a.type_num() == b.type_num() {
                None
            } else {
                return None;
            };
            let (x, y) = (a.as_i64_vec()?, b.as_i64_vec()?);
            let out = Arc::new(zip(&x, &y, |&x, &y| match (x == NULL_LONG || y == NULL_LONG, add) {
                (true, _) => NULL_INT,
                (false, true) => x.wrapping_add(y) as i32,
                (false, false) => x.wrapping_sub(y) as i32,
            }));
            vector(match of {
                Some(Month(..)) => Month(Attr::None, out),
                Some(Minute(..)) => Minute(Attr::None, out),
                Some(Second(..)) => Second(Attr::None, out),
                Some(Time(..)) => Time(Attr::None, out),
                _ => ColVec::Int(Attr::None, out),
            })
        }
    }
}

/// `a`'s item where `flags` holds and `b`'s elsewhere, for two lists of one simple type, each as long as `flags` or of a
/// single item.
pub fn select(flags: &Bools, a: &ColVec, b: &ColVec) -> Option<ColVec> {
    let n = flags.len();
    macro_rules! pick {
        ($variant:ident, $x:expr, $y:expr) => {{
            let (x, y) = ($x, $y);
            // (a list of one item serves every place)
            let at = |len: usize, i: usize| if len == 1 { 0 } else { i };
            ColVec::$variant(Attr::None, Arc::new(par::tabulate(n, |i| if flags.get(i) { x[at(x.len(), i)] } else { y[at(y.len(), i)] })))
        }};
    }
    macro_rules! of_one_type {
        ($($variant:ident),*) => {
            match (a, b) {
                $((ColVec::$variant(_, x), ColVec::$variant(_, y)) => pick!($variant, x, y),)*
                (ColVec::Bool(_, x), ColVec::Bool(_, y)) => ColVec::Bool(Attr::None, Arc::new(Bools::from_fn(n, |i| {
                    let from = if flags.get(i) { x } else { y };
                    from.get(if from.len() == 1 { 0 } else { i })
                }))),
                _ => return None,
            }
        };
    }
    Some(of_one_type!(Guid, Byte, Short, Int, Long, Real, Float, Char, Sym, Timestamp, Month, Date, Datetime, Timespan, Minute, Second, Time))
}

/// `` `name$c `` for a list of numbers to a type of numbers.
pub fn cast(name: &str, c: &ColVec) -> Option<ColVec> {
    if !number(c) || c.is_empty() {
        return None;
    }
    let ints = || if whole(c) { c.as_i64_vec() } else { None };
    let floats = || c.as_f64_vec();
    macro_rules! each {
        ($variant:ident, $from:expr, $to:expr) => {
            ColVec::$variant(Attr::None, Arc::new(par::map(&$from?, $to)))
        };
    }
    Some(match name {
        "boolean" | "bool" => ColVec::Bool(Attr::None, Arc::new(par::map_bools(&floats()?, |&n| n != 0.0 && !n.is_nan()))),
        "short" => each!(Short, floats(), |&n| if n.is_nan() { NULL_SHORT } else { n.round() as i16 }),
        "int" => each!(Int, floats(), |&n| if n.is_nan() { NULL_INT } else { n.round() as i32 }),
        "long" if whole(c) => ColVec::Long(Attr::None, Arc::new(ints()?)),
        "long" => each!(Long, floats(), |&n| if n.is_nan() { NULL_LONG } else { n.round() as i64 }),
        "real" => each!(Real, floats(), |&n| n as f32),
        "float" => ColVec::Float(Attr::None, Arc::new(floats()?)),
        _ => return None,
    })
}
