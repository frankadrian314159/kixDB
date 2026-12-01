//! Runs the instructions that `compile.rs` makes, in the frame that the call has made ready. Verbs, calls and
//! assignments are the engine's own, so that they do what they do where the tree walker runs. A call of a function with
//! just its arguments goes straight from the caller's registers to the callee's.
use crate::engine::amend::set_item;
use crate::engine::atoms::Verb;
use crate::engine::compile::{Code, Op, Operand, Reg};
use crate::engine::frame::{copy, write};
use crate::engine::fuse::{self, Term};
use crate::engine::{atoms, ops, rows, Engine, Frame, StepErr};
use crate::error::{KError, KResult};
use crate::sym::{resolve, SymId};
use crate::types::*;
use std::sync::Arc;

/// The value of an operand for keeping, from the registers of `frame`: a temporary's is taken out of it.
#[inline]
fn take(frame: &mut Frame, code: &Code, operand: Operand) -> K {
    match operand {
        Operand::Reg(r) if r >= code.names.len() => frame.registers[r].take().expect("a temporary that has been written"),
        Operand::Reg(r) => copy(frame.registers[r].as_ref().expect("a local that is set")),
        Operand::Const(at) => copy(&code.constants[at]),
    }
}

/// The value of an operand where it is.
#[inline(always)]
fn peek<'a>(registers: &'a [Option<K>], code: &'a Code, operand: Operand) -> &'a K {
    match operand {
        Operand::Const(at) => &code.constants[at],
        Operand::Reg(r) => registers[r].as_ref().expect("a register that has been written"),
    }
}

impl Engine<'_> {
    #[inline(always)]
    fn frame(&mut self) -> &mut Frame {
        self.locals.last_mut().expect("a call has a frame")
    }

    #[inline(always)]
    fn put(&mut self, to: Reg, value: K) {
        write(&mut self.frame().registers[to], Some(value));
    }

    #[inline]
    fn take(&mut self, code: &Code, operand: Operand) -> K {
        take(self.frame(), code, operand)
    }

    fn given(&mut self, code: &Code, args: &[Option<Operand>]) -> Vec<Option<K>> {
        args.iter().map(|a| a.map(|a| self.take(code, a))).collect()
    }

    /// The value of the global `name`, `full` in the namespace of `code`, if it can be read straight from the
    /// workspace: not if names have been made as the function ran, nor with another namespace made current.
    #[inline]
    fn global(&self, code: &Code, full: SymId) -> Option<&K> {
        let direct = self.locals.last().is_some_and(|f| !f.has_others()) && self.session.current_ns == code.namespace;
        self.ws.vars.get(&full).filter(|_| direct)
    }

    /// `lambda` applied to the arguments that `args` names. A function that is given just what it takes, none of it
    /// left out, or `::` where that would leave a projection, has them moved into its registers.
    fn call_function(&mut self, code: &Code, lambda: Arc<Lambda>, args: &[Option<Operand>]) -> KResult<K> {
        let registers = &self.frame().registers;
        let whole = !args.is_empty()
            && args.len() == lambda.params.len()
            && args.iter().all(|a| a.is_some_and(|a| args.len() == 1 || !matches!(peek(registers, code, a), K::Null)));
        if let Some(callee) = self.compiled(&lambda).filter(|_| whole) {
            return self.invoke(lambda, |engine| {
                engine.call_lambda(&callee.namespace, Some(&callee), &[], |frame, caller| {
                    let caller = caller.expect("compiled code runs in a call");
                    let given = |r: usize| args.get(r).copied().flatten().map(|a| take(caller, code, a));
                    frame.registers.extend((0..callee.registers).map(given));
                })
            });
        }
        let args = self.given(code, args);
        self.apply_value(&K::Func(Func::Lambda(lambda)), &args)
    }

    /// Write an item into the list or dictionary that the register `to` holds, if `set_item` can: not if the local is not
    /// set, as it then means a global.
    fn set_local_item(&mut self, code: &Code, (to, verb): (Reg, Option<Verb>), index: Operand, from: Operand) -> bool {
        let registers = &mut self.frame().registers;
        // (taken as copies, as either may be the very value that changes)
        let (index, y) = (copy(peek(registers, code, index)), copy(peek(registers, code, from)));
        registers[to].as_mut().is_some_and(|x| set_item(x, &index, verb, &y))
    }

    /// `function` applied to the arguments that `args` names.
    fn call(&mut self, code: &Code, function: &K, args: &[Option<Operand>]) -> KResult<K> {
        if let K::Func(Func::Lambda(lambda)) = function {
            return self.call_function(code, lambda.clone(), args);
        }
        // one item of a list or a dictionary needs no list of arguments
        if let [Some(index)] = *args {
            match (function, peek(&self.frame().registers, code, index)) {
                (K::Vector(list), &K::Long(i)) => return Ok(list.get_signed(i)),
                (K::Dict(d), key) if key.is_atom() && !matches!(key, K::Null) => return ops::dict_lookup(d, key),
                _ => {}
            }
        }
        let args = self.given(code, args);
        match (function, args.as_slice()) {
            (K::Func(Func::Prim(s)), [Some(c), Some(a), Some(b)]) if resolve(*s) == "?" => ops::choose(c, a, b),
            _ => self.apply_value(function, &args),
        }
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
                Op::Clear { register } => write(&mut self.frame().registers[register], None),
                Op::Load { to, name } => {
                    let value = self.get_var(name)?;
                    self.put(to, value);
                }
                Op::Global { to, name, full } => {
                    let value = match self.global(code, full) {
                        Some(value) => copy(value),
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
                Op::IndexAssign { name, ref indices, verb, from, item } => {
                    if let (Some(item), [Some(index)]) = (item, &indices[..]) {
                        if self.set_local_item(code, item, *index, from) {
                            continue;
                        }
                    }
                    let value = self.take(code, from);
                    let indices = self.given(code, indices);
                    self.index_assign(name, &indices, verb, &value)?;
                    self.halted()?;
                }
                Op::Binary { to, verb, name, x, y, later: argument } => {
                    if later.is_empty() {
                        let registers = &self.frame().registers;
                        if let Some(done) = verb.and_then(|v| atoms::apply(v, peek(registers, code, x), peek(registers, code, y))) {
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
                Op::Unless { verb, name, x, y, to } => {
                    let registers = &self.frame().registers;
                    let holds = match atoms::apply(verb, peek(registers, code, x), peek(registers, code, y)) {
                        Some(K::Bool(holds)) => holds,
                        _ => {
                            let (x, y) = (self.take(code, x), self.take(code, y));
                            let value = self.eval_binary_dispatch(name, &x, &y)?;
                            self.halted()?;
                            value.as_bool()?
                        }
                    };
                    if !holds {
                        at = to;
                    }
                }
                Op::Unary { to, name, x } => {
                    // (a list that is yet to be worked out is given only to `sum`)
                    let pending = later.iter().position(|(r, _)| Operand::Reg(*r) == x);
                    let x = self.take(code, x);
                    let value = match pending {
                        Some(i) => self.sum(name, later.swap_remove(i).1)?,
                        None => self.eval_unary_dispatch(name, &x)?,
                    };
                    self.halted()?;
                    self.put(to, value);
                }
                Op::List { to, ref items } => {
                    let items = items.iter().map(|&item| self.take(code, item)).collect();
                    self.put(to, rows::collapse(items));
                }
                Op::Call { to, function, ref args } => {
                    let function = self.take(code, function);
                    let value = self.call(code, &function, args)?;
                    // (a trap may have caught what ended the call, or what a verb ran, as `each` runs functions: nothing
                    // more is then to be done)
                    self.halted()?;
                    self.put(to, value);
                }
                Op::CallGlobal { to, name, full, ref args } => {
                    // (a function is held while it runs, as the global may be given another value)
                    let function = match self.global(code, full) {
                        Some(K::Func(Func::Lambda(lambda))) => Ok(lambda.clone()),
                        Some(other) => Err(copy(other)),
                        None => Err(self.get_var(name)?),
                    };
                    let value = match function {
                        Ok(lambda) => self.call_function(code, lambda, args)?,
                        Err(other) => self.call(code, &other, args)?,
                    };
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
                    if !peek(&self.frame().registers, code, test).as_bool()? {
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
