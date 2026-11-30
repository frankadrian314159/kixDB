//! Runs the instructions that `compile.rs` makes, in the frame that the call has made ready. Verbs, calls and
//! assignments are the engine's own, so that they do what they do where the tree walker runs.
use crate::engine::compile::{Code, Op, Operand, Reg};
use crate::engine::fuse::{self, Term};
use crate::engine::{atoms, ops, rows, Engine, Frame, StepErr};
use crate::error::{KError, KResult};
use crate::sym::resolve;
use crate::types::*;

impl Engine<'_> {
    fn frame(&mut self) -> &mut Frame {
        self.locals.last_mut().expect("a call has a frame")
    }

    fn put(&mut self, to: Reg, value: K) {
        self.frame().registers[to] = Some(value);
    }

    /// The value of an operand where it is.
    fn peek<'a>(&'a self, code: &'a Code, operand: Operand) -> &'a K {
        match operand {
            Operand::Const(at) => &code.constants[at],
            Operand::Reg(r) => self.locals.last().and_then(|f| f.registers[r].as_ref()).expect("a register that has been written"),
        }
    }

    /// The value of an operand for keeping: a temporary's is taken out of it.
    fn take(&mut self, code: &Code, operand: Operand) -> K {
        match operand {
            Operand::Reg(r) if r >= code.names.len() => self.frame().registers[r].take().expect("a temporary that has been written"),
            _ => self.peek(code, operand).clone(),
        }
    }

    fn given(&mut self, code: &Code, args: &[Option<Operand>]) -> Vec<Option<K>> {
        args.iter().map(|a| a.map(|a| self.take(code, a))).collect()
    }

    pub(super) fn run(&mut self, code: &Code) -> KResult<K> {
        self.halted()?;
        // lists of floats that are yet to be worked out, by the register that stands for each
        let mut later: Vec<(Reg, Term)> = Vec::new();
        let mut at = 0;
        loop {
            let op = &code.ops[at];
            at += 1;
            match *op {
                Op::Move { to, from } => {
                    let value = self.take(code, from);
                    self.put(to, value);
                }
                Op::Clear { register } => self.frame().registers[register] = None,
                Op::Load { to, name } => {
                    let value = self.get_var(name)?;
                    self.put(to, value);
                }
                Op::Global { to, name, full } => {
                    // (unless names have been made as the function ran, or another namespace has been made current)
                    let direct = !self.frame().has_others() && self.session.current_ns == code.namespace;
                    let value = match self.ws.vars.get(&full).filter(|_| direct) {
                        Some(value) => value.clone(),
                        None => self.get_var(name)?,
                    };
                    self.put(to, value);
                }
                Op::Assign { to, name, global, verb, from } => {
                    let value = self.take(code, from);
                    let value = self.assign(name, global, verb, value)?;
                    self.halted()?;
                    self.put(to, value);
                }
                Op::IndexAssign { name, ref indices, verb, from } => {
                    let value = self.take(code, from);
                    let indices = self.given(code, indices);
                    self.index_assign(name, &indices, verb, &value)?;
                    self.halted()?;
                }
                Op::Binary { to, verb, name, x, y, later: argument } => {
                    if later.is_empty() {
                        if let Some(done) = verb.and_then(|v| atoms::apply(v, self.peek(code, x), self.peek(code, y))) {
                            self.put(to, done);
                            continue;
                        }
                        if !argument {
                            let (x, y) = (self.take(code, x), self.take(code, y));
                            let value = self.eval_binary_dispatch(name, &x, &y)?;
                            self.halted()?;
                            self.put(to, value);
                            continue;
                        }
                    }
                    let mut term = |engine: &mut Self, operand: Operand| {
                        let value = engine.take(code, operand);
                        match later.iter().position(|(r, _)| Operand::Reg(*r) == operand) {
                            Some(i) => later.swap_remove(i).1,
                            None => Term::Value(value),
                        }
                    };
                    let (right, left) = (term(self, y), term(self, x));
                    let result = match fuse::op(name) {
                        Some(op) => self.combine(op, name, left, right)?,
                        None => Term::Value(self.eval_binary_dispatch(name, &left.value(), &right.value())?),
                    };
                    self.halted()?;
                    match result {
                        Term::Value(value) => self.put(to, value),
                        pending if argument => {
                            self.put(to, K::Null);
                            later.push((to, pending));
                        }
                        pending => self.put(to, pending.value()),
                    }
                }
                Op::Unary { to, name, x } => {
                    let x = self.take(code, x);
                    let value = self.eval_unary_dispatch(name, &x)?;
                    self.halted()?;
                    self.put(to, value);
                }
                Op::List { to, ref items } => {
                    let items = items.iter().map(|&item| self.take(code, item)).collect();
                    self.put(to, rows::collapse(items));
                }
                Op::Call { to, function, ref args } => {
                    let args = self.given(code, args);
                    let function = self.take(code, function);
                    let value = match (&function, args.as_slice()) {
                        (K::Func(Func::Prim(s)), [Some(c), Some(a), Some(b)]) if resolve(*s) == "?" => ops::choose(c, a, b)?,
                        _ => self.apply_value(&function, &args)?,
                    };
                    // (a trap may have caught what ended the call, or what a verb ran, as `each` runs functions: nothing
                    // more is then to be done)
                    self.halted()?;
                    self.put(to, value);
                }
                Op::Lambda { to, constant, handed } => {
                    if self.session.current_ns == code.namespace {
                        let value = code.constants[constant].clone();
                        self.put(to, value);
                    } else if let Some(returned) = self.hand_back(code, to, handed)? {
                        return Ok(returned);
                    }
                }
                Op::Adverb { to, kind, function } => {
                    let K::Func(inner) = self.take(code, function) else {
                        return Err(KError::ty("adverb requires a function or operator"));
                    };
                    self.put(to, K::Func(Func::Adverb { kind, inner: Box::new(inner) }));
                }
                Op::Jump { to } => at = to,
                Op::JumpUnless { test, to } => {
                    if !self.peek(code, test).as_bool()? {
                        at = to;
                    }
                }
                Op::Loop { to } => {
                    self.halted()?;
                    at = to;
                }
                Op::Rounds { to, from } => {
                    let rounds = self.take(code, from).as_i64()?.max(0);
                    self.put(to, K::Long(rounds));
                }
                Op::Round { counter, end } => match self.frame().registers[counter] {
                    Some(K::Long(left)) if left > 0 => self.put(counter, K::Long(left - 1)),
                    _ => at = end,
                },
                Op::Return { value } => return Ok(self.take(code, value)),
                Op::Signal { value } => {
                    let value = self.take(code, value);
                    return Err(KError::signal(value.as_str().unwrap_or_else(|| value.cell_text())));
                }
                Op::Interpret { to, handed } => {
                    if let Some(returned) = self.hand_back(code, to, handed)? {
                        return Ok(returned);
                    }
                }
            }
        }
    }

    /// Have the tree walker evaluate an expression into `to`; the value to return from the function, if it did that.
    fn hand_back(&mut self, code: &Code, to: Reg, handed: usize) -> KResult<Option<K>> {
        match self.eval_step(&code.handed[handed]) {
            Ok(value) => {
                self.halted()?;
                self.put(to, value);
                Ok(None)
            }
            Err(StepErr::Ret(returned)) => Ok(Some(returned.0)),
            Err(StepErr::Err(e)) => Err(e),
        }
    }
}
