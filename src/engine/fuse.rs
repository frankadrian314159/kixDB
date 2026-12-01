//! `+ - * %` of large lists of floats, several of them in one pass: `(x*y)+z-x` reads `x`, `y` and `z` and writes the
//! result, without first making a list for `x*y` and one for `z-x`. The pass goes over the lists a piece at a time, on
//! all threads.
//!
//! `sum` of such an expression adds it up as it goes, and makes no list at all.
//!
//! An expression of these verbs, with one among the arguments of another, is evaluated here, right to left as ever. A
//! verb whose arguments are a large list of floats and another as long, or a long or float atom, is only noted; its result is worked out together with those
//! of the verbs around it, when something else needs the value. As that can neither signal nor be seen to happen later,
//! the answers are the same. Every other use of the verbs is applied where it stands, so there are no rules here for
//! other types.
use super::{atoms, ops, par, Engine, StepErr};
use crate::ast::Expr;
use crate::error::KResult;
use crate::sym::{resolve, SymId};
use crate::types::*;
use rayon::prelude::*;
use std::sync::Arc;

/// The items worked through at a time: few enough to stay in the processor's cache.
const PIECE: usize = 4096;
/// A list yet to be worked out from this many verbs or more is worked out before another is added to them: working it
/// out calls a level deeper for each, on threads that have little room.
const VERBS: usize = 32;

/// A verb that can be taken together with others.
#[derive(Clone, Copy)]
pub(super) enum Op {
    Add,
    Subtract,
    Multiply,
    Divide,
}

pub(super) fn op(name: &str) -> Option<Op> {
    Some(match name {
        "+" => Op::Add,
        "-" => Op::Subtract,
        "*" => Op::Multiply,
        "%" => Op::Divide,
        _ => return None,
    })
}

/// The verb `name`, if it is one of these and has a verb among its arguments that might be taken with it.
pub(super) fn together(name: &str, lhs: &Expr, rhs: &Expr) -> Option<Op> {
    op(name).filter(|_| matches!(lhs, Expr::Binary { .. }) || matches!(rhs, Expr::Binary { .. }))
}

/// A list of floats yet to be worked out.
pub(super) enum Node {
    Column(Arc<Vec<f64>>),
    Number(f64),
    Apply(Op, Box<(Node, Node)>),
}

impl Node {
    /// The items from place `start`, as many as `out` has room for.
    fn fill(&self, start: usize, out: &mut [f64]) {
        match self {
            Node::Column(items) => out.copy_from_slice(&items[start..start + out.len()]),
            Node::Number(x) => out.fill(*x),
            Node::Apply(op, sides) => match op {
                Op::Add => join(sides, start, out, |x, y| x + y),
                Op::Subtract => join(sides, start, out, |x, y| x - y),
                Op::Multiply => join(sides, start, out, |x, y| x * y),
                Op::Divide => join(sides, start, out, |x, y| x / y),
            },
        }
    }
}

/// `f` of the two sides, item by item: one side is worked out in `out`, and only if neither is there to be read does
/// the other need room of its own.
fn join((left, right): &(Node, Node), start: usize, out: &mut [f64], f: impl Fn(f64, f64) -> f64) {
    match (left, right) {
        (Node::Column(x), Node::Column(y)) => out.iter_mut().zip(&x[start..]).zip(&y[start..]).for_each(|((o, &x), &y)| *o = f(x, y)),
        (_, Node::Column(y)) => {
            left.fill(start, out);
            out.iter_mut().zip(&y[start..]).for_each(|(o, &y)| *o = f(*o, y));
        }
        (_, &Node::Number(y)) => {
            left.fill(start, out);
            out.iter_mut().for_each(|o| *o = f(*o, y));
        }
        (Node::Column(x), _) => {
            right.fill(start, out);
            out.iter_mut().zip(&x[start..]).for_each(|(o, &x)| *o = f(x, *o));
        }
        (&Node::Number(x), _) => {
            right.fill(start, out);
            out.iter_mut().for_each(|o| *o = f(x, *o));
        }
        _ => {
            left.fill(start, out);
            let mut other = vec![0.0; out.len()];
            right.fill(start, &mut other);
            out.iter_mut().zip(other).for_each(|(o, y)| *o = f(*o, y));
        }
    }
}

/// What an argument of a verb is: a value, or a list yet to be worked out, with its length and number of verbs.
pub(super) enum Term {
    Value(K),
    Later(Node, usize, usize),
}

impl Term {
    /// The length of a list that can be worked on later, or `None` for a number; nothing for any other value.
    fn fits(&self) -> Option<Option<usize>> {
        match self {
            Term::Later(_, len, _) => Some(Some(*len)),
            Term::Value(K::Vector(ColVec::Float(_, items))) if items.len() >= par::PAR => Some(Some(items.len())),
            Term::Value(K::Long(_) | K::Float(_)) => Some(None),
            _ => None,
        }
    }

    fn verbs(&self) -> usize {
        match self {
            Term::Later(_, _, verbs) => *verbs,
            Term::Value(_) => 0,
        }
    }

    /// The term itself, or its value if there is no room for more verbs.
    fn with_room(self) -> Term {
        match self.verbs() < VERBS {
            true => self,
            false => Term::Value(self.value()),
        }
    }

    fn node(self) -> Node {
        match self {
            Term::Later(node, ..) => node,
            Term::Value(K::Vector(ColVec::Float(_, items))) => Node::Column(items),
            Term::Value(K::Long(n)) => Node::Number(atoms::float(n)),
            Term::Value(K::Float(x)) => Node::Number(x),
            Term::Value(_) => unreachable!("`fits` takes no other value"),
        }
    }

    pub fn value(self) -> K {
        match self {
            Term::Value(value) => value,
            Term::Later(node, len, _) => {
                let mut out = vec![0.0; len];
                out.par_chunks_mut(PIECE).enumerate().for_each(|(i, piece)| node.fill(i * PIECE, piece));
                K::Vector(ColVec::Float(Attr::None, Arc::new(out)))
            }
        }
    }
}

impl Engine<'_> {
    /// `lhs name rhs`, where the verb `name` is `op`.
    pub(super) fn eval_arithmetic(&mut self, op: Op, name: &str, lhs: &Expr, rhs: &Expr) -> Result<K, StepErr> {
        Ok(self.arithmetic(op, name, lhs, rhs)?.value())
    }

    fn arithmetic(&mut self, op: Op, name: &str, lhs: &Expr, rhs: &Expr) -> Result<Term, StepErr> {
        let right = self.term(rhs)?;
        let left = self.term(lhs)?;
        Ok(self.combine(op, name, left, right)?)
    }

    /// `left name right`, where the verb `name` is `op`: noted for later where it can be, and else applied.
    pub(super) fn combine(&mut self, op: Op, name: &str, left: Term, right: Term) -> KResult<Term> {
        let (right, left) = (right.with_room(), left.with_room());
        // (numbers, as in a loop, are seen to at once)
        if let (Term::Value(x), Term::Value(y)) = (&left, &right) {
            if let Some(done) = atoms::binary(name, x, y) {
                return Ok(Term::Value(done));
            }
        }
        let len = match (left.fits(), right.fits()) {
            (Some(Some(x)), Some(Some(y))) if x == y => Some(x),
            (Some(Some(len)), Some(None)) | (Some(None), Some(Some(len))) => Some(len),
            _ => None,
        };
        Ok(match len {
            Some(len) => {
                let verbs = left.verbs() + right.verbs() + 1;
                Term::Later(Node::Apply(op, Box::new((left.node(), right.node()))), len, verbs)
            }
            None => Term::Value(self.eval_binary_dispatch(name, &left.value(), &right.value())?),
        })
    }

    /// `sum arg`, where `arg` applies one of these verbs.
    pub(super) fn eval_sum(&mut self, op: SymId, arg: &Expr) -> Result<K, StepErr> {
        let term = self.term(arg)?;
        Ok(self.sum(op, term)?)
    }

    /// `sum` (which `op` names) of `term`.
    pub(super) fn sum(&mut self, op: SymId, term: Term) -> KResult<K> {
        let Term::Later(node, len, _) = term else { return self.eval_unary_dispatch(op, &term.value()) };
        // (added up in the pieces that `sum` of a list takes, so that the answer is the same in every bit)
        let total = |room: &mut Vec<f64>, i: usize| {
            let start = i * par::PIECE;
            let items = &mut room[..(len - start).min(par::PIECE)];
            items.chunks_mut(PIECE).enumerate().for_each(|(j, part)| node.fill(start + j * PIECE, part));
            ops::float_part(items)
        };
        let totals: Vec<f64> = (0..len.div_ceil(par::PIECE)).into_par_iter().map_init(|| vec![0.0; par::PIECE], total).collect();
        Ok(K::Float(totals.into_iter().sum()))
    }

    /// An argument: one of these verbs applied is left to be worked out later, if it can be.
    fn term(&mut self, e: &Expr) -> Result<Term, StepErr> {
        if let Expr::Binary { op: name, lhs, rhs } = e {
            let name = resolve(*name);
            if let Some(op) = op(name) {
                return self.deeper(|engine| engine.arithmetic(op, name, lhs, rhs));
            }
        }
        Ok(Term::Value(self.eval_step(e)?))
    }
}
