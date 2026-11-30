//! `msum`, `mavg`, `mcount`, `mmin`, `mmax` and `mdev`, in a few steps an item however wide the windows are. Nothing is
//! taken away from a running total, so rounding errors do not build up and an infinity that has left a window leaves no
//! trace. (A total of floating point numbers may differ in its last digits from one added from left to right.)
use crate::engine::typed;
use crate::types::*;
use std::cmp::Ordering;
use std::sync::Arc;

/// What `join` makes of the items `lift` gives for the places in each window: the up to `w` places ending at each of `n`.
/// The places are taken in blocks of `w`: a window is the end of one block joined to the start of the next.
fn windows<T: Clone>(n: usize, w: usize, zero: T, lift: impl Fn(usize) -> T, join: impl Fn(&T, &T) -> T) -> Vec<T> {
    let w = w.min(n.max(1));
    let mut out = Vec::with_capacity(n);
    // what lies from each place of the block before to the end of that block
    let mut ends: Vec<T> = Vec::new();
    for start in (0..n).step_by(w) {
        let block = start..(start + w).min(n);
        let mut head = zero.clone();
        for (i, at) in block.clone().enumerate() {
            head = join(&head, &lift(at));
            out.push(match ends.get(i + 1) {
                Some(end) => join(end, &head),
                None => head.clone(),
            });
        }
        ends.clear();
        ends.extend(block.rev().scan(zero.clone(), |end, at| {
            *end = join(&lift(at), end);
            Some(end.clone())
        }));
        ends.reverse();
    }
    out
}

/// How many numbers there are, their mean, and the sum of the squares of their distances from it.
#[derive(Clone, Copy)]
struct Spread(f64, f64, f64);

impl Spread {
    fn join(&self, other: &Spread) -> Spread {
        let (&Spread(a, x, s), &Spread(b, y, t)) = (self, other);
        if a == 0.0 || b == 0.0 {
            return if a == 0.0 { *other } else { *self };
        }
        let (n, apart) = (a + b, y - x);
        Spread(n, x + apart * (b / n), s + t + apart * apart * (a * b / n))
    }
}

#[derive(Clone, Copy)]
pub enum Moving {
    Avg,
    Sum,
    Count,
    Min,
    Max,
    Dev,
}

/// The moving `kind` of `cv` over windows of `w`; `None` for a list that is not of numbers or times.
pub fn moving(kind: Moving, w: usize, cv: &ColVec) -> Option<ColVec> {
    let whole = if matches!(kind, Moving::Sum) { cv.as_i64_vec() } else { None };
    if let Some(is) = whole {
        let out = windows(is.len(), w, 0i64, |i| if is[i] == NULL_LONG { 0 } else { is[i] }, |a, b| a.wrapping_add(*b));
        return Some(ColVec::Long(Attr::None, Arc::new(out)));
    }
    let fs = cv.as_f64_vec()?;
    let n = fs.len();
    let floats = |out: Vec<f64>| ColVec::Float(Attr::None, Arc::new(out));
    Some(match kind {
        Moving::Count => ColVec::Int(Attr::None, Arc::new(windows(n, w, 0i32, |i| i32::from(!fs[i].is_nan()), |a, b| a + b))),
        Moving::Sum => floats(windows(n, w, -0.0, |i| if fs[i].is_nan() { -0.0 } else { fs[i] }, |a, b| a + b)),
        Moving::Avg => {
            let one = |i: usize| if fs[i].is_nan() { (0.0, 0usize) } else { (fs[i], 1) };
            let totals = windows(n, w, (0.0, 0), one, |a, b| (a.0 + b.0, a.1 + b.1));
            floats(totals.into_iter().map(|(sum, count)| if count == 0 { f64::NAN } else { sum / count as f64 }).collect())
        }
        Moving::Dev => {
            let one = |i: usize| if fs[i].is_nan() { Spread(0.0, 0.0, 0.0) } else { Spread(1.0, fs[i], 0.0) };
            let spreads = windows(n, w, Spread(0.0, 0.0, 0.0), one, Spread::join);
            // (a window that holds an infinity has no deviation)
            let dev = |Spread(count, mean, squares): Spread| if count > 0.0 && mean.is_finite() { (squares / count).sqrt() } else { f64::NAN };
            floats(spreads.into_iter().map(dev).collect())
        }
        // the place of the least or greatest item, the earliest of equals; a window of nulls alone gives a null
        Moving::Min | Moving::Max => {
            let better = if matches!(kind, Moving::Min) { Ordering::Less } else { Ordering::Greater };
            let order = typed::comparer(cv, cv);
            let pick = |a: &Option<usize>, b: &Option<usize>| match (*a, *b) {
                (Some(x), Some(y)) => Some(if order(y, x) == better { y } else { x }),
                (x, y) => x.or(y),
            };
            let found = windows(n, w, None, |i| (!fs[i].is_nan()).then_some(i), pick);
            // (an empty list gives the general empty list)
            match n {
                0 => ColVec::from_atoms(vec![]),
                _ => cv.gather(&found.into_iter().map(|at| at.unwrap_or(usize::MAX)).collect::<Vec<_>>()),
            }
        }
    })
}
