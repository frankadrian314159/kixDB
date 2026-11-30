//! Typed loops for verbs that would otherwise make an atom of every item. Each gives `None` for operands that it has no
//! loop for, and the item-by-item way then serves: the two give the same results.
use crate::bools::Bools;
use crate::engine::ops::zip;
use crate::engine::par;
use crate::sym::SymId;
use crate::types::*;
use std::cmp::Ordering;
use std::iter;
use std::sync::Arc;

/// How item `i` of `a` and item `j` of `b` compare, as `k_cmp` compares them; two lists of one fixed-width type are read
/// where they are.
pub fn comparer<'a>(a: &'a ColVec, b: &'a ColVec) -> Box<dyn Fn(usize, usize) -> Ordering + Sync + 'a> {
    // (a NaN, which is unlike itself, comes before every number)
    #[allow(clippy::eq_op)]
    fn order<T: PartialOrd>(x: &T, y: &T) -> Ordering {
        x.partial_cmp(y).unwrap_or_else(|| (y != y).cmp(&(x != x)))
    }
    macro_rules! of_one_type {
        ($($variant:ident),*) => {
            match (a, b) {
                $((ColVec::$variant(_, x), ColVec::$variant(_, y)) => Box::new(move |i, j| order(&x[i], &y[j])),)*
                _ => Box::new(move |i, j| a.get_atom(i).k_cmp(&b.get_atom(j))),
            }
        };
    }
    of_one_type!(Guid, Byte, Short, Int, Long, Real, Float, Char, Sym, Timestamp, Month, Date, Datetime, Timespan, Minute, Second, Time)
}

/// The first of `0..n` for which `before` does not hold, where it holds for all before that one and none after.
pub fn partition(n: usize, before: impl Fn(usize) -> bool) -> usize {
    let (mut low, mut high) = (0, n);
    while low < high {
        let middle = low + (high - low) / 2;
        if before(middle) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low
}

/// What a verb that reads along a list makes of it.
#[derive(Clone, Copy)]
pub enum Along {
    Fills,
    Mins,
    Maxs,
    Prev,
    Next,
}

fn along_items<T: Copy + PartialOrd>(items: &[T], null: T, is_null: impl Fn(&T) -> bool, how: Along) -> Vec<T> {
    match how {
        Along::Prev => iter::once(null).chain(items[..items.len() - 1].iter().copied()).collect(),
        Along::Next => items[1..].iter().copied().chain([null]).collect(),
        // the item held so far: the last, least or greatest that is not null
        _ => {
            let mut held: Option<T> = None;
            let step = |x: &T| {
                let taken = match (&held, how) {
                    (Some(held), Along::Mins) => x < held,
                    (Some(held), Along::Maxs) => x > held,
                    _ => true,
                };
                if taken && !is_null(x) {
                    held = Some(*x);
                }
                held.unwrap_or(null)
            };
            items.iter().map(step).collect()
        }
    }
}

/// `how` for a list of one fixed-width type; `None` for other lists, and for an empty one.
pub fn along(c: &ColVec, how: Along) -> Option<ColVec> {
    if c.is_empty() {
        return None;
    }
    macro_rules! of {
        ($($variant:ident: $null:expr, $test:expr;)*) => {
            Some(match c {
                $(ColVec::$variant(_, v) => ColVec::$variant(Attr::None, Arc::new(along_items(v, $null, $test, how))),)*
                _ => return None,
            })
        };
    }
    of! {
        Byte: 0, |_: &u8| false;
        Char: NULL_CHAR, |x: &u8| *x == NULL_CHAR;
        Guid: NULL_GUID, |x| *x == NULL_GUID;
        Short: NULL_SHORT, |x| *x == NULL_SHORT;
        Int: NULL_INT, |x| *x == NULL_INT;
        Month: NULL_INT, |x| *x == NULL_INT;
        Date: NULL_INT, |x| *x == NULL_INT;
        Minute: NULL_INT, |x| *x == NULL_INT;
        Second: NULL_INT, |x| *x == NULL_INT;
        Time: NULL_INT, |x| *x == NULL_INT;
        Long: NULL_LONG, |x| *x == NULL_LONG;
        Timestamp: NULL_LONG, |x| *x == NULL_LONG;
        Timespan: NULL_LONG, |x| *x == NULL_LONG;
        Real: f32::NAN, |x: &f32| x.is_nan();
        Float: f64::NAN, |x: &f64| x.is_nan();
        Datetime: f64::NAN, |x: &f64| x.is_nan();
        Sym: SymId::EMPTY, |x: &SymId| x.is_null();
    }
}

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
