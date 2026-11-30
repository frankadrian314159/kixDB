//! The commonest verbs of two numbers (and `neg` and `not` of one) worked out at once: loops of q spend their time on
//! them, and the general way asks about every kind of value before it gets to them. Each gives what that way gives, and
//! `None` for what it leaves to it.
use crate::engine::ops::div_mod;
use crate::types::*;

/// A long as a float, its null as the float's.
pub(super) fn float(n: i64) -> f64 {
    if n == NULL_LONG { f64::NAN } else { n as f64 }
}

fn real(op: &str, a: f64, b: f64) -> Option<K> {
    Some(K::Float(match op {
        "+" => a + b,
        "-" => a - b,
        "*" => a * b,
        "%" => a / b,
        _ => return None,
    }))
}

pub fn binary(op: &str, x: &K, y: &K) -> Option<K> {
    Some(match (x, y) {
        (&K::Long(a), &K::Long(b)) => {
            // (the null is the least long, so comparisons, `&` and `|` need not look for it)
            let long = |r: i64| K::Long(if a == NULL_LONG || b == NULL_LONG { NULL_LONG } else { r });
            match op {
                "+" => long(a.wrapping_add(b)),
                "-" => long(a.wrapping_sub(b)),
                "*" => long(a.wrapping_mul(b)),
                "%" => K::Float(float(a) / float(b)),
                "=" => K::Bool(a == b),
                "<>" => K::Bool(a != b),
                "<" => K::Bool(a < b),
                "<=" => K::Bool(a <= b),
                ">" => K::Bool(a > b),
                ">=" => K::Bool(a >= b),
                "&" => K::Long(a.min(b)),
                "|" => K::Long(a.max(b)),
                "div" | "mod" => return div_mod(x, y, op == "div").ok(),
                _ => return None,
            }
        }
        (&K::Float(a), &K::Float(b)) => real(op, a, b)?,
        (&K::Float(a), &K::Long(b)) => real(op, a, float(b))?,
        (&K::Long(a), &K::Float(b)) => real(op, float(a), b)?,
        _ => return None,
    })
}

pub fn unary(op: &str, x: &K) -> Option<K> {
    Some(match (op, x) {
        ("neg", &K::Long(n)) => K::Long(n.wrapping_neg()),
        ("neg", &K::Float(f)) => K::Float(-f),
        ("not", &K::Bool(b)) => K::Bool(!b),
        _ => return None,
    })
}
