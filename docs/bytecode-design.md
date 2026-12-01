# Bytecode for q functions

**Status: all four stages are built** (see [Stages](#stages)).

## Aim

Run the body of a q function as a short list of instructions over numbered registers, instead of walking its syntax tree
and looking everything up by name. In the [profile](benchmark-results.md) that led to this, walking the tree, finding
and setting variables and choosing operators were 77% to 84% of the instructions of the three loop cases, and copying
values 15% to 17%.

## Where it sits

```
q text ── parser ──> Expr tree ──┬──> tree walker: top-level statements, qSQL, parse trees,
                                 │                 `value` strings, system commands
                                 └──> compiler ──> Code ──> register machine: function bodies
                                                              │
                                                              └── `Interpret` hands one expression back to the walker
```

* A function is compiled on its first call ([compile.rs](../src/engine/compile.rs)), and the result is kept with it. It
  is not saved or sent: a function is still its source text.
* Both ways use the same verbs, assignments and calls ([vm.rs](../src/engine/vm.rs)), so only control flow and the
  finding of names exist twice.
* Handed back to the walker: qSQL, table literals, `a.b` fields, system commands, compositions, `@` and `.` with three
  or more arguments (trap and amend), the functional forms of qSQL, statements joined by `;` in a parse tree, `.Q.qp`
  and other `.Q` calls written as such, `cols`, `count` and `meta` of a global (which may be a partitioned table),
  chained sorts, and `0N!x`.
* Not compiled: a function with two parameters of one name, and a call that gives fewer values than there are
  parameters.

## What it looks like

`.kix.code f` shows a function's instructions. Written briefly, where `r` is a register and `k` a constant:

### A loop

```q
{[n] s:0; i:0; while[i<n; s+:i*i; i+:1]; s}
```

```
r0 n   r1 s   r2 i   r3 temporary    k0 = 0   k1 = 0   k2 = 1

0   move         r1 <- k0                  s:0
1   move         r2 <- k1                  i:0
2   unless       r2 < r0, 7                i<n, or leave the loop
3   multiply     r3 <- r2, r2              i*i
4   add          r1 <- r1, r3              s+:
5   add          r2 <- r2, k2              i+:1
6   loop         2                         also looks for a cancelled request
7   return       r1
```

An iteration is 5 instructions. The walker visits 9 tree nodes, finding each local by hashing its name and each
operator by comparing strings. Operands are read where they are, so nothing is copied to add two numbers. A temporary
that an instruction reads is emptied by it, so that no list is held onto, which would make the next change to it copy
it.

### Calls

```q
fib:{$[x<2; x; fib[x-1]+fib x-2]}
```

```
r0 x   r1, r2, r3 temporaries    k0 = 2   k1 = 2   k2 = 1

0   unless       r0 < k0, 3
1   move         r1 <- r0
2   jump         9
3   subtract     r2 <- r0, k1              x-2: the right side first, as q does
4   call_global  r2 <- fib (r2)
5   subtract     r3 <- r0, k2              x-1
6   call_global  r3 <- fib (r3)
7   add          r2 <- r3, r2
8   move         r1 <- r2
9   return       r1
```

When a compiled function calls another with just the arguments it takes, they go straight from the caller's registers to
the callee's, in a frame that an earlier call at that depth used: once warm, such a call of numbers allocates nothing. A
temporary's register is used again as soon as it is free, so that frames stay small. A call of a global reads the function
where it is rather than copying it into a register first. Other calls (projections, calls with gaps, primitives,
adverbs) go the way the walker's calls go.

### Items of lists and dictionaries

```q
v[i]        / read
v[i]:x      / written, or changed as by v[i]+:x
```

An item of a list at a long, or of a dictionary at a key, is read without making a list of arguments. An item of a local
is written straight into the list or dictionary that its register holds
([`set_item`](../src/engine/amend.rs)) where it is one item, there already, and of the type that all the others are, and
the verb, if any, is one that the machine works out itself; what shares the list keeps the old one, and the list loses
its attribute, as before. Everything else (several items, new keys, other types, globals, which are logged, and locals
that are not set) is done by the code that the walker uses.

### A local that may not be set

In kix a name that a function assigns is its local only once that has happened; until then it means the global. Where
the compiler can see that a local is set on every path, which is the usual case, instructions use its register. Where it
cannot, `Load` and `Assign` look for the local and then the global, as the walker does.

## What stays the same

| Behaviour | How it is kept |
| --- | --- |
| Arguments are evaluated right to left | Instructions are emitted in that order |
| `(x:5)+x` reads the right `x` before the left side assigns it | An operand is read when its instruction runs, so a local is first copied if what is evaluated after it might assign it |
| An unset local reads, and `+:` changes, the global | `Load` and `Assign` |
| `value "a:5"`, qSQL and parse trees read and make locals by name | A call's frame is searched by name, and takes names made as it runs |
| `\d` inside a function changes which globals it means | A global is looked up again if another namespace is current |
| A function does not see the locals of its caller | Each call has its own registers |
| `x*y+z` and `sum x*y` of large float lists go through them once | A verb that is an argument of another, or of `sum`, is marked `later`; only the instruction that takes its result sees it pending |
| A request can be cancelled, and `exit` stops everything | Looked for on entering a function, at the foot of loops, and after whatever may run q: calls, assignments, handed-back expressions and verbs that are not worked out in the instruction |
| `'stack` after 2,000 nested calls, `.z.s`, the backtrace | The same list of running functions |
| `peach` and cluster shards | `Code` never changes once made, and is shared |

## Checking it

* `kix --interpret`, `KIX_INTERPRET` in the environment (for tests) and `Server::interpret_only` run everything by the
  tree walker.
* The tests are run both ways. [tests/compiled.rs](../tests/compiled.rs) compares the two on the cases above and on
  4,000 generated functions that mix assignments, branches and loops, with the globals they leave behind.

## Stages

Each stage ends with the tests passing, a measurement and a decision whether to go on.

| Stage | Work | Go on if | Result |
| --- | --- | --- | --- |
| 1 | Locals behind one interface; the switch | the corpus is no slower | Narrowly missed: the walker takes 2% to 4% more instructions |
| 2 | Compiler and machine | `sumsq`, `collatz` and `newton` are at least twice as fast | Met: 5.9, 3.2 and 3.4 times ([results](benchmark-results.md)) |
| 3 | Calls between compiled functions that allocate nothing | `fib` and `gcds` are at least twice as fast | Partly met: `gcds` 2.0 times, `fib` 1.7 ([results](benchmark-results.md#cheaper-calls)) |
| 4 | Indexed assignment in place on registers, and indexing | `sieve`, `isort` and `dictionary` gain | Met: 3.5, 2.4 and 2.7 times ([results](benchmark-results.md#items-in-place)) |

What is left of the cost of a call is spread over setting up and emptying the frame, the engine's list of running
functions and its limit on nesting, looking the function up, and each call of q being a call of Rust. Going much further
would mean one stack of registers for all calls and calls made within the machine's own loop, which changes how the
machine is built.

Instructions that specialize on the types they see, and a native compiler, would be later decisions.
