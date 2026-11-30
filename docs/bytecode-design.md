# Bytecode for q functions

**Status: stages 1 and 2 are built; stages 3 and 4 are not** (see [Stages](#stages)).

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
r0 n   r1 s   r2 i   r3, r4 temporaries    k0 = 0   k1 = 0   k2 = 1

0   move         r1 <- k0                  s:0
1   move         r2 <- k1                  i:0
2   less         r3 <- r2, r0              i<n
3   jump_unless  r3, 8
4   multiply     r4 <- r2, r2              i*i
5   add          r1 <- r1, r4              s+:
6   add          r2 <- r2, k2              i+:1
7   loop         2                         also looks for a cancelled request
8   return       r1
```

An iteration is 6 instructions. The walker visits 9 tree nodes, finding each local by hashing its name and each
operator by comparing strings. Operands are read where they are, so nothing is copied to add two numbers. A temporary
that an instruction reads is emptied by it, so that no list is held onto, which would make the next change to it copy
it.

### Calls

```q
fib:{$[x<2; x; fib[x-1]+fib x-2]}
```

```
0   less         r2 <- r0, k0
1   jump_unless  r2, 4
2   move         r1 <- r0
3   jump         12
4   subtract     r3 <- r0, k1              x-2: the right side first, as q does
5   global       r4 <- fib
6   call         r5 <- r4 (r3)
7   subtract     r6 <- r0, k2              x-1
8   global       r7 <- fib
9   call         r8 <- r7 (r6)
10  add          r9 <- r8, r5
11  move         r1 <- r9
12  return       r1
```

A call still goes the way the walker's calls go (making a list of its arguments, among other things); making it cheaper
is stage 3.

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
| `x*y+z` of large float lists goes through them once | A verb that is an argument of another is marked `later`; only the instruction that takes its result sees it pending |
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
| 3 | Calls between compiled functions that allocate nothing | `fib` and `gcds` are at least twice as fast | not built |
| 4 | Indexed assignment in place on registers, and indexing | `sieve`, `isort` and `dictionary` gain | not built |

Instructions that specialize on the types they see, and a native compiler, would be later decisions.
