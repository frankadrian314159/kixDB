//! Compiles the body of a function to instructions over registers, which `vm.rs` runs (see docs/bytecode-design.md).
//! Each parameter and local has a register, reached by number. What the compiler does not do itself it hands back to
//! the tree walker, an expression at a time. The instructions keep to the order in which the walker evaluates.
use crate::ast::Expr;
use crate::engine::atoms::{self, Verb};
use crate::engine::fuse;
use crate::parser::names_builtin;
use crate::sym::{intern, resolve, SymId};
use crate::types::{AdverbKind, Func, Lambda, K};
use std::sync::{Arc, OnceLock};

pub(crate) type Reg = usize;

/// What a function has been compiled to, made when it is first called. It is not part of what the function is: it is
/// neither saved nor sent, and plays no part in comparing functions.
#[derive(Clone, Debug, Default)]
pub(crate) struct Compiled(OnceLock<Option<Arc<Code>>>);

impl PartialEq for Compiled {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Compiled {
    /// The code of `lambda`, whose this is.
    pub fn of(&self, lambda: &Lambda) -> Option<Arc<Code>> {
        self.0.get_or_init(|| compile(lambda)).clone()
    }
}

/// Where an instruction reads a value. A temporary register is read once, and is empty afterwards.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Operand {
    Reg(Reg),
    Const(usize),
}

#[derive(Debug)]
pub(crate) enum Op {
    Move { to: Reg, from: Operand },
    /// Empty a temporary whose value nothing wants, so that it holds on to nothing.
    Clear { register: Reg },
    /// The value of a name, found as the tree walker finds it: a local that may not be set, or a name of q's own.
    Load { to: Reg, name: SymId },
    /// The value of a global, `full` being its name in the function's namespace.
    Global { to: Reg, name: SymId, full: SymId },
    /// An assignment that is more than setting a register: of a global, of a local that may not be set, or with `,`.
    Assign { to: Reg, name: SymId, global: bool, verb: Option<SymId>, from: Operand },
    /// `item`: the register of a local that is given one index, and the verb if there is one, with which the item may be
    /// written straight into what the register holds.
    IndexAssign { name: SymId, indices: Vec<Option<Operand>>, verb: Option<SymId>, from: Operand, item: Option<(Reg, Option<Verb>)> },
    /// `x name y`. `later`: an argument of another such verb, or of `sum`, which may leave a list of floats to be worked
    /// out by that.
    Binary { to: Reg, verb: Option<Verb>, name: &'static str, x: Operand, y: Operand, later: bool },
    Unary { to: Reg, name: SymId, x: Operand },
    /// A list of the values, which are given first item first.
    List { to: Reg, items: Vec<Operand> },
    Call { to: Reg, function: Operand, args: Vec<Option<Operand>> },
    /// A call of the function that a global holds, which is read when the arguments have been.
    CallGlobal { to: Reg, name: SymId, full: SymId, args: Vec<Option<Operand>> },
    /// A function that the text writes; `handed` makes it where another namespace is current.
    Lambda { to: Reg, constant: usize, handed: usize },
    Adverb { to: Reg, kind: AdverbKind, function: Operand },
    Jump { to: usize },
    JumpUnless { test: Operand, to: usize },
    /// Jump unless `x name y`, a comparison, holds.
    Unless { verb: Verb, name: &'static str, x: Operand, y: Operand, to: usize },
    /// Go back to the start of a loop, unless the request has been cancelled.
    Loop { to: usize },
    /// The rounds that `do` is to make.
    Rounds { to: Reg, from: Operand },
    /// Count off a round of `do`, or leave the loop when none is left.
    Round { counter: Reg, end: usize },
    Return { value: Operand },
    Signal { value: Operand },
    /// Have the tree walker evaluate an expression.
    Interpret { to: Reg, handed: usize },
}

#[derive(Debug)]
pub(crate) struct Code {
    pub ops: Vec<Op>,
    pub constants: Vec<K>,
    /// The names of the first registers: the parameters, then the other locals.
    pub names: Arc<[SymId]>,
    /// The expressions that the instructions hand back to the tree walker.
    pub handed: Vec<Expr>,
    pub registers: usize,
    /// The namespace that globals were named in.
    pub namespace: String,
}

impl Code {
    /// The registers and the instructions, for a person to read.
    pub fn listing(&self) -> Vec<String> {
        let names = self.names.iter().enumerate().map(|(r, &n)| format!("r{r} {}", resolve(n)));
        let mut lines = vec![format!("{} registers: {}", self.registers, names.collect::<Vec<_>>().join(", "))];
        if !self.constants.is_empty() {
            let constants = self.constants.iter().enumerate().map(|(k, c)| format!("k{k} {}", c.q_repr()));
            lines.push(format!("constants: {}", constants.collect::<Vec<_>>().join(", ")));
        }
        lines.extend(self.ops.iter().enumerate().map(|(at, op)| format!("{at:3}  {op:?}")));
        lines
    }
}

/// The names that `e` assigns as locals, those of functions written in it aside.
fn assigned(e: &Expr, names: &mut Vec<SymId>) {
    if matches!(e, Expr::Lambda { .. }) {
        return;
    }
    if let Expr::Assign { name, global: false, .. } = e {
        if !resolve(*name).starts_with('.') && !names.contains(name) {
            names.push(*name);
        }
    }
    e.children().into_iter().for_each(|child| assigned(child, names));
}

/// Whether evaluating `e` cannot assign a local.
fn harmless(e: &Expr) -> bool {
    match e {
        Expr::Lit(_) | Expr::Var(_) => true,
        Expr::Binary { op, lhs, rhs } => atoms::verb(resolve(*op)).is_some() && harmless(lhs) && harmless(rhs),
        _ => false,
    }
}

struct Compiler {
    code: Code,
    /// For each local, whether it is set however the code gets here.
    set: Vec<bool>,
    /// The next free temporary. Temporaries are taken and given back as a stack is: an instruction that has read the
    /// ones above a mark may write its result at the mark.
    next: Reg,
}

impl Compiler {
    fn emit(&mut self, op: Op) -> usize {
        self.code.ops.push(op);
        self.code.ops.len() - 1
    }

    /// Point the jump at `from` to the next instruction.
    fn land(&mut self, from: usize) {
        let here = self.code.ops.len();
        match &mut self.code.ops[from] {
            Op::Jump { to } | Op::JumpUnless { to, .. } | Op::Unless { to, .. } | Op::Round { end: to, .. } => *to = here,
            _ => unreachable!("only jumps land"),
        }
    }

    fn temporary(&mut self) -> Reg {
        self.next += 1;
        self.code.registers = self.code.registers.max(self.next);
        self.next - 1
    }

    /// As `result`, for an instruction that reads the temporaries from `mark` up, which are then free.
    fn result_at(&mut self, mark: Reg, op: impl FnOnce(Reg) -> Op) -> Operand {
        self.next = mark;
        self.result(op)
    }

    /// Emit the instruction that `op` makes for a new temporary, which holds its result.
    fn result(&mut self, op: impl FnOnce(Reg) -> Op) -> Operand {
        let to = self.temporary();
        self.emit(op(to));
        Operand::Reg(to)
    }

    fn constant(&mut self, value: K) -> Operand {
        self.code.constants.push(value);
        Operand::Const(self.code.constants.len() - 1)
    }

    fn local(&self, name: SymId) -> Option<Reg> {
        self.code.names.iter().position(|&n| n == name)
    }

    fn hand(&mut self, e: &Expr) -> usize {
        self.code.handed.push(e.clone());
        self.code.handed.len() - 1
    }

    fn handed(&mut self, e: &Expr) -> Operand {
        let handed = self.hand(e);
        self.result(|to| Op::Interpret { to, handed })
    }

    /// `value`, copied if it is a local that what is evaluated `after` it may assign: an instruction reads its operands
    /// when it runs.
    fn keep(&mut self, value: Operand, after: &[&Expr]) -> Operand {
        match value {
            Operand::Reg(r) if r < self.code.names.len() && !after.iter().all(|e| harmless(e)) => {
                self.result(|to| Op::Move { to, from: value })
            }
            _ => value,
        }
    }

    /// The name in the function's namespace of the global that `name` means, if it can only mean a global.
    fn global(&self, name: SymId) -> Option<SymId> {
        let text = resolve(name);
        if self.local(name).is_some() || names_builtin(name) || text.starts_with(['.', ':']) {
            return None;
        }
        let namespace = &self.code.namespace;
        Some(if namespace.is_empty() { name } else { intern(&format!("{namespace}.{text}")) })
    }

    fn read(&mut self, name: SymId) -> Operand {
        match (self.local(name), self.global(name)) {
            (Some(r), _) if self.set[r] => Operand::Reg(r),
            (_, Some(full)) => self.result(|to| Op::Global { to, name, full }),
            _ => self.result(|to| Op::Load { to, name }),
        }
    }

    /// A call of `target` with the arguments, which have been evaluated into the temporaries from `mark` up.
    fn call(&mut self, mark: Reg, target: &Expr, args: Vec<Option<Operand>>) -> Operand {
        if let Expr::Var(name) = target {
            if let Some(full) = self.global(*name) {
                return self.result_at(mark, |to| Op::CallGlobal { to, name: *name, full, args });
            }
        }
        let function = self.value(target);
        self.result_at(mark, |to| Op::Call { to, function, args })
    }

    /// The instructions that jump unless `cond` holds: where the jump is, to be landed.
    fn unless(&mut self, cond: &Expr) -> usize {
        use Verb::{AtLeast, AtMost, Differ, Equal, Less, More};
        let mark = self.next;
        // a comparison jumps by itself
        if let Expr::Binary { op, lhs, rhs } = cond {
            let name = resolve(*op);
            if let Some(verb @ (Equal | Differ | Less | AtMost | More | AtLeast)) = atoms::verb(name) {
                let y = self.value(rhs);
                let y = self.keep(y, &[lhs]);
                let x = self.value(lhs);
                self.next = mark;
                return self.emit(Op::Unless { verb, name, x, y, to: 0 });
            }
        }
        let test = self.value(cond);
        self.next = mark;
        self.emit(Op::JumpUnless { test, to: 0 })
    }

    /// An expression whose value nothing wants.
    fn statement(&mut self, e: &Expr) {
        let mark = self.next;
        let value = self.value(e);
        match value {
            Operand::Reg(register) if register >= self.code.names.len() => {
                self.emit(Op::Clear { register });
            }
            _ => {}
        }
        self.next = mark;
    }

    /// The instructions of `e`, and where its value then is.
    fn value(&mut self, e: &Expr) -> Operand {
        match e {
            Expr::Nop => self.constant(K::Null),
            Expr::Lit(k) => self.constant(k.clone()),
            Expr::Var(name) => self.read(*name),
            Expr::Assign { name, global, op, val } => self.assign(*name, *global, *op, val),
            Expr::IndexAssign { name, indices, op, val } => {
                let mark = self.next;
                let value = self.value(val);
                let given: Vec<&Expr> = indices.iter().flatten().collect();
                let value = self.keep(value, &given);
                let indices = self.arguments(indices, None);
                let verb = op.map(|op| atoms::verb(resolve(op)));
                let one = matches!(indices[..], [Some(_)]) && !matches!(verb, Some(None));
                let item = self.local(*name).filter(|_| one).map(|register| (register, verb.flatten()));
                self.emit(Op::IndexAssign { name: *name, indices, verb: *op, from: value, item });
                self.next = mark;
                self.constant(K::Null)
            }
            Expr::Binary { .. } => self.binary(e, false),
            Expr::Unary { op, arg } => {
                // (these read a partitioned table named by a global without loading it)
                if matches!(resolve(*op), "cols" | "count" | "meta") && matches!(&**arg, Expr::Var(s) if self.local(*s).is_none()) {
                    return self.handed(e);
                }
                let mark = self.next;
                // (`sum` can take a list that is yet to be worked out, and add it up without making it)
                let x = match &**arg {
                    Expr::Binary { op: verb, .. } if resolve(*op) == "sum" && fuse::op(resolve(*verb)).is_some() => self.binary(arg, true),
                    _ => self.value(arg),
                };
                self.result_at(mark, |to| Op::Unary { to, name: *op, x })
            }
            Expr::List(items) => {
                let mark = self.next;
                let mut values = vec![Operand::Const(0); items.len()];
                for (i, item) in items.iter().enumerate().rev() {
                    let value = self.value(item);
                    values[i] = self.keep(value, &items[..i].iter().collect::<Vec<_>>());
                }
                self.result_at(mark, |to| Op::List { to, items: values })
            }
            Expr::Apply { target, args } => {
                let special = match &**target {
                    Expr::Var(f) => resolve(*f).starts_with(".Q."),
                    // trapped evaluation, amending, the functional forms of qSQL and statements in a row
                    Expr::Lit(K::Func(Func::Prim(p))) => match resolve(*p) {
                        "@" | "." => args.len() >= 3 && args.iter().all(Option::is_some),
                        "?" => (4..=6).contains(&args.len()),
                        "!" => args.len() == 4,
                        p => p == ";",
                    },
                    _ => false,
                };
                if special {
                    return self.handed(e);
                }
                let mark = self.next;
                let args = self.arguments(args, Some(target));
                self.call(mark, target, args)
            }
            Expr::Juxt { func, arg } => {
                if matches!(&**func, Expr::Var(f) if resolve(*f).starts_with(".Q.")) {
                    return self.handed(e);
                }
                let mark = self.next;
                let argument = self.value(arg);
                let argument = self.keep(argument, &[func]);
                self.call(mark, func, vec![Some(argument)])
            }
            Expr::Adverb { kind, func } => {
                let mark = self.next;
                let function = self.value(func);
                self.result_at(mark, |to| Op::Adverb { to, kind: *kind, function })
            }
            Expr::Lambda { params, implicit, body, source } => {
                let lambda = Lambda {
                    params: params.clone(),
                    implicit: *implicit,
                    body: body.clone(),
                    source: source.clone(),
                    ns: self.code.namespace.clone(),
                    code: Default::default(),
                };
                self.code.constants.push(K::Func(Func::Lambda(Arc::new(lambda))));
                let (constant, handed) = (self.code.constants.len() - 1, self.hand(e));
                self.result(|to| Op::Lambda { to, constant, handed })
            }
            Expr::Cond(parts) => self.cond(parts),
            Expr::If { cond, body } => {
                let past = self.unless(cond);
                let before = self.set.clone();
                body.iter().for_each(|s| self.statement(s));
                self.set = before;
                self.land(past);
                self.constant(K::Null)
            }
            Expr::While { cond, body } => {
                let start = self.code.ops.len();
                let past = self.unless(cond);
                let before = self.set.clone();
                body.iter().for_each(|s| self.statement(s));
                self.set = before;
                self.emit(Op::Loop { to: start });
                self.land(past);
                self.constant(K::Null)
            }
            Expr::Do { count, body } => {
                let mark = self.next;
                let from = self.value(count);
                self.next = mark;
                let counter = self.temporary();
                self.emit(Op::Rounds { to: counter, from });
                let start = self.emit(Op::Round { counter, end: 0 });
                let before = self.set.clone();
                body.iter().for_each(|s| self.statement(s));
                self.set = before;
                self.emit(Op::Loop { to: start });
                self.land(start);
                self.constant(K::Null)
            }
            Expr::Return(inner) => {
                let mark = self.next;
                let value = self.value(inner);
                self.emit(Op::Return { value });
                self.next = mark;
                self.constant(K::Null)
            }
            Expr::Signal(inner) => {
                let mark = self.next;
                let value = self.value(inner);
                self.emit(Op::Signal { value });
                self.next = mark;
                self.constant(K::Null)
            }
            Expr::Field(..) | Expr::TableLit { .. } | Expr::Query(_) | Expr::SysCmd { .. } | Expr::Compose(..) => self.handed(e),
        }
    }

    /// The values of the arguments that are given, evaluated right to left, before `target`.
    fn arguments(&mut self, args: &[Option<Expr>], target: Option<&Expr>) -> Vec<Option<Operand>> {
        let mut values = vec![None; args.len()];
        for (i, arg) in args.iter().enumerate().rev() {
            if let Some(arg) = arg {
                let value = self.value(arg);
                let after: Vec<&Expr> = args[..i].iter().flatten().chain(target).collect();
                values[i] = Some(self.keep(value, &after));
            }
        }
        values
    }

    fn binary(&mut self, e: &Expr, later: bool) -> Operand {
        let Expr::Binary { op, lhs, rhs } = e else { unreachable!("a verb of two") };
        let name = resolve(*op);
        let sorts = |e: &Expr| matches!(e, Expr::Binary { op, .. } if matches!(resolve(*op), "xasc" | "xdesc"));
        // sorts taken together, and `0N!x`, are the walker's
        if matches!(name, "sublist" | "xasc" | "xdesc") && sorts(rhs) || name == "!" && matches!(&**lhs, Expr::Lit(K::Long(crate::types::NULL_LONG))) {
            return self.handed(e);
        }
        let arithmetic = fuse::op(name).is_some();
        let argument = |c: &mut Compiler, e: &Expr| match e {
            Expr::Binary { op, .. } if arithmetic && fuse::op(resolve(*op)).is_some() => c.binary(e, true),
            _ => c.value(e),
        };
        let mark = self.next;
        let y = argument(self, rhs);
        let y = self.keep(y, &[lhs]);
        let x = argument(self, lhs);
        self.result_at(mark, |to| Op::Binary { to, verb: atoms::verb(name), name, x, y, later })
    }

    fn assign(&mut self, name: SymId, global: bool, op: Option<SymId>, val: &Expr) -> Operand {
        let mark = self.next;
        let from = self.value(val);
        if let Some(to) = self.local(name).filter(|_| !global) {
            match op.map(resolve) {
                None => {
                    self.emit(Op::Move { to, from });
                    self.next = mark;
                    self.set[to] = true;
                    return Operand::Reg(to);
                }
                // a local that is set changes where it is (`,` has rules of its own)
                Some(verb) if verb != "," && self.set[to] => {
                    self.emit(Op::Binary { to, verb: atoms::verb(verb), name: verb, x: Operand::Reg(to), y: from, later: false });
                    self.next = mark;
                    return Operand::Reg(to);
                }
                Some(_) => {}
            }
        }
        self.result_at(mark, |to| Op::Assign { to, name, global, verb: op, from })
    }

    fn cond(&mut self, parts: &[Expr]) -> Operand {
        let to = self.temporary();
        let (mut ends, mut set_by_all): (Vec<usize>, Option<Vec<bool>>) = (vec![], None);
        let mut i = 0;
        while i + 1 < parts.len() {
            let next = self.unless(&parts[i]);
            let before = self.set.clone();
            let from = self.value(&parts[i + 1]);
            self.emit(Op::Move { to, from });
            self.next = to + 1;
            ends.push(self.emit(Op::Jump { to: 0 }));
            let after = std::mem::replace(&mut self.set, before);
            set_by_all = Some(set_by_all.map_or_else(|| after.clone(), |all| all.iter().zip(&after).map(|(a, b)| *a && *b).collect()));
            self.land(next);
            i += 2;
        }
        if let Some(last) = parts.last() {
            let from = self.value(last);
            self.emit(Op::Move { to, from });
            self.next = to + 1;
        }
        ends.into_iter().for_each(|end| self.land(end));
        if let Some(all) = set_by_all {
            self.set.iter_mut().zip(all).for_each(|(s, a)| *s &= a);
        }
        Operand::Reg(to)
    }
}

/// The code of a function, or `None` for one that only the tree walker runs: two of its parameters have one name.
fn compile(lambda: &Lambda) -> Option<Arc<Code>> {
    let mut names = lambda.params.clone();
    if names.iter().enumerate().any(|(i, name)| names[..i].contains(name)) {
        return None;
    }
    lambda.body.iter().for_each(|e| assigned(e, &mut names));
    let mut set = vec![false; names.len()];
    set[..lambda.params.len()].fill(true);
    let next = names.len();
    let code = Code { ops: vec![], constants: vec![], names: names.into(), handed: vec![], registers: next, namespace: lambda.ns.clone() };
    let mut compiler = Compiler { code, set, next };
    for (i, statement) in lambda.body.iter().enumerate() {
        if i + 1 < lambda.body.len() {
            compiler.statement(statement);
        } else {
            let value = compiler.value(statement);
            compiler.emit(Op::Return { value });
        }
    }
    if lambda.body.is_empty() {
        let value = compiler.constant(K::Null);
        compiler.emit(Op::Return { value });
    }
    Some(Arc::new(compiler.code))
}
