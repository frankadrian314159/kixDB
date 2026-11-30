//! The commonest verbs of two numbers (and `neg` and `not` of one) worked out at once: loops of q spend their time on
//! them, and the general way asks about every kind of value before it gets to them. Each gives what that way gives, and
//! `None` for what it leaves to it.
use crate::engine::ops::divided;
use crate::types::*;

/// A verb that has a short way for two numbers. Compiled code finds which when it is compiled.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Verb {
    Add,
    Subtract,
    Multiply,
    Divide,
    Equal,
    Differ,
    Less,
    AtMost,
    More,
    AtLeast,
    Min,
    Max,
    Div,
    Mod,
}

pub(crate) fn verb(name: &str) -> Option<Verb> {
    Some(match name {
        "+" => Verb::Add,
        "-" => Verb::Subtract,
        "*" => Verb::Multiply,
        "%" => Verb::Divide,
        "=" => Verb::Equal,
        "<>" => Verb::Differ,
        "<" => Verb::Less,
        "<=" => Verb::AtMost,
        ">" => Verb::More,
        ">=" => Verb::AtLeast,
        "&" => Verb::Min,
        "|" => Verb::Max,
        "div" => Verb::Div,
        "mod" => Verb::Mod,
        _ => return None,
    })
}

/// A long as a float, its null as the float's.
pub(super) fn float(n: i64) -> f64 {
    if n == NULL_LONG { f64::NAN } else { n as f64 }
}

fn real(verb: Verb, a: f64, b: f64) -> Option<K> {
    Some(K::Float(match verb {
        Verb::Add => a + b,
        Verb::Subtract => a - b,
        Verb::Multiply => a * b,
        Verb::Divide => a / b,
        _ => return None,
    }))
}

/// `x verb y` of two longs or floats.
#[inline(always)]
pub(crate) fn apply(verb: Verb, x: &K, y: &K) -> Option<K> {
    Some(match (x, y) {
        (&K::Long(a), &K::Long(b)) => {
            // (the null is the least long, so comparisons, `&` and `|` need not look for it)
            let long = |r: i64| K::Long(if a == NULL_LONG || b == NULL_LONG { NULL_LONG } else { r });
            match verb {
                Verb::Add => long(a.wrapping_add(b)),
                Verb::Subtract => long(a.wrapping_sub(b)),
                Verb::Multiply => long(a.wrapping_mul(b)),
                Verb::Divide => K::Float(float(a) / float(b)),
                Verb::Equal => K::Bool(a == b),
                Verb::Differ => K::Bool(a != b),
                Verb::Less => K::Bool(a < b),
                Verb::AtMost => K::Bool(a <= b),
                Verb::More => K::Bool(a > b),
                Verb::AtLeast => K::Bool(a >= b),
                Verb::Min => K::Long(a.min(b)),
                Verb::Max => K::Long(a.max(b)),
                Verb::Div | Verb::Mod => K::Long(divided(a, b, matches!(verb, Verb::Div))),
            }
        }
        (&K::Float(a), &K::Float(b)) => real(verb, a, b)?,
        (&K::Float(a), &K::Long(b)) => real(verb, a, float(b))?,
        (&K::Long(a), &K::Float(b)) => real(verb, float(a), b)?,
        _ => return None,
    })
}

pub fn binary(op: &str, x: &K, y: &K) -> Option<K> {
    // (most operands are not numbers by themselves: their verbs are not looked up)
    match (x, y) {
        (K::Long(_) | K::Float(_), K::Long(_) | K::Float(_)) => apply(verb(op)?, x, y),
        _ => None,
    }
}

pub fn unary(op: &str, x: &K) -> Option<K> {
    Some(match (op, x) {
        ("neg", &K::Long(n)) => K::Long(n.wrapping_neg()),
        ("neg", &K::Float(f)) => K::Float(-f),
        ("not", &K::Bool(b)) => K::Bool(!b),
        _ => return None,
    })
}
