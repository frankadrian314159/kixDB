# Benchmark results: scale factor 0.3

## Moving results between nodes and to clients

Measured 2026-11-30 **on battery**, which is slower than mains power: commit `91286cb` and this change, run back to
back by a temporary program, **one run each**, shard nodes in one process over loopback. Milliseconds:

| Work | Before | now |
| --- | ---: | ---: |
| a cluster of 3 shards returning 2,000,000 rows of two longs | 90 | 59 |
| the same of two symbol columns of 100 names | 235 | 84 |
| those two, with a `where` clause that keeps every row: longs, symbols | 135, 468 | 64, 88 |
| a 48 MB table sent to a shard, no delay and 5 and 25 ms each way | 246, 1736, 3941 | 234, 237, 651 |
| the same table fetched from it | 180, 943, 2018 | 119, 207, 358 |
| 200,000 messages published to a subscriber from q | 8357 | 4728 |

* A shard held, beside a result of 114 MB, another 115 MB of Arrow batches, all made before the first was sent; it now
  makes each as it is sent and holds 0.2 MB more.
* The delays are those of a program that holds back what passes through it, with no limit on how much may be on its way:
  a real network also limits how fast bytes go, which narrows what the larger HTTP/2 windows gain.
* HTTP/2's own adjustment of window sizes was tried instead of fixed sizes, and was far slower with a delay.
* A column of symbols of many names goes as before: as a dictionary, 450,000 names in 2,000,000 rows took longer to
  encode and half as many bytes again.
* A symbol that is decoded from IPC bytes, a saved column or what another node sends is no longer made into a string
  first. (Not timed.)

## Less repeated work in several places

Measured 2026-11-30 **on battery**, which is slower than mains power: commit `a267e97` and this change, run back to
back, **one run each**, on 6 cores. Milliseconds for one go at each:

| Work | Before | now |
| --- | ---: | ---: |
| `sum x*y` of 10,000,000 floats, now added up without making `x*y` | 16.8 | 8.0 |
| `x wsum y` of the same, now without copies and on all threads | 49.8 | 5.3 |
| `.j.j` of a table of 100,000 rows and 3 columns, written into one buffer | 199 | 69 |
| `wj` on 2,000,000 parted quotes for 100,000 trades, which are now found where they lie | 73 | 53 |
| a symbol and a string column of 100 rows of a partition of 2,000,000 | 723 | 25 |
| the same for every 100th row, asked as `0=n mod 100`, which is not applied while loading | 744 | 700 |
| `.Q.chk` of 20 partitions, now reading the columns' types and not the tables | 1072 | 34 |
| opening and closing a workspace holding 10,000,000 symbols | 3017 | 2144 |

* A symbol is no longer made into a string of its own while it is read from the log or a snapshot, and a
  snapshot and each log record are serialized once, into one buffer with their headers, instead of being copied there.
  Their format is unchanged.
* Raft no longer goes through its log for each entry that it appends, nor through every uncommitted entry for each
  reply, and the cluster no longer makes a list of values for each row that it routes to a shard. These were not timed.
* `wsum` and `wavg` of 100,000 items or more are now added up in the pieces that `sum` takes, so that their last digits
  can differ from before; `x wsum y` is now `sum x*y`, where neither list has nulls.

## Functions as compiled code

Measured 2026-11-30 on the [loops corpus](benchmarks.md#loops-and-calls): commit `8605229`, and functions compiled to
[bytecode](bytecode-design.md) (stages 1 and 2). Windows, mains power, run back to back, **one run each**,
milliseconds:

| Case | Before | now | Times faster |
| --- | ---: | ---: | ---: |
| `sumsq` | 767 | 129 | 5.9 |
| `collatz` | 861 | 267 | 3.2 |
| `newton` | 569 | 166 | 3.4 |
| `helpers` | 334 | 164 | 2.0 |
| `sieve` | 711 | 414 | 1.7 |
| `rows` | 123 | 77 | 1.6 |
| `gcds` | 468 | 304 | 1.5 |
| `isort` | 576 | 384 | 1.5 |
| `eachboth` | 306 | 207 | 1.5 |
| `fold` | 293 | 191 | 1.5 |
| `dictionary` | 214 | 142 | 1.5 |
| `fib` | 190 | 132 | 1.4 |
| `each` | 211 | 160 | 1.3 |
| `ticks` | 162 | 140 | 1.2 |
| `tally` | 215 | 198 | 1.1 |

* In stages 1 and 2, cases that are mostly calls, or writes of globals, gain least: calls go the same way as before.
* Float arithmetic on 10,000,000 items inside a function takes as long as before (30 runs of `(x*y)+z-x`: 446 and
  441 ms; of `sum x*(1-y)*1+z`: 497 and 490 ms).
* The tree walker, which `--interpret` selects, takes 2% to 4% more instructions than before (Callgrind, Linux), as it
  now reaches locals through an interface that compiled code shares.

### Cheaper calls

Stage 3 (calls between compiled functions that allocate nothing, compare-and-branch, reused temporaries) against stages
1 and 2, measured as above, in a later run: milliseconds, **one run each**. Instructions are Callgrind's, Linux, per
unit of work.

| Case | Stages 1-2 | Stage 3 | Times faster | Instructions |
| --- | ---: | ---: | ---: | ---: |
| `gcds` | 341 | 169 | 2.0 | -54% |
| `eachboth` | 220 | 125 | 1.8 | |
| `fib` | 135 | 80 | 1.7 | -46% |
| `helpers` | 177 | 103 | 1.7 | -47% |
| `fold` | 205 | 121 | 1.7 | -46% |
| `each` | 172 | 115 | 1.5 | -40% |
| `collatz` | 283 | 209 | 1.4 | -34% |
| `sumsq` | 134 | 106 | 1.3 | -30% |
| `tally` | 209 | 182 | 1.1 | -11% |
| `dictionary` | 139 | 129 | 1.1 | -9% |
| `sieve` | 441 | 401 | 1.1 | -7% |
| `ticks` | 147 | 134 | 1.1 | |
| `rows` | 78 | 76 | 1.0 | -2% |
| `isort` | 370 | 388 | 1.0 | -4% |
| `newton` | 163 | 176 | 0.9 | -19% |

* `newton` took 8% longer in this run, though it executes fewer instructions. In the run below, the same build of stage
  3 took 193 ms and stage 4 169 ms, so single runs of this case differ by more than that.
* `eachboth`, `fold` and `each` call functions from adverbs, which now takes a shorter way when a function is given just
  its arguments.

### Items in place

Stage 4 (an item of a local written straight into it, and one item read without a list of arguments) against stage 3,
measured as above, in a later run: milliseconds, **one run each**.

| Case | Stage 3 | Stage 4 | Times faster |
| --- | ---: | ---: | ---: |
| `sieve` | 437 | 124 | 3.5 |
| `dictionary` | 133 | 50 | 2.7 |
| `isort` | 383 | 162 | 2.4 |

`rows` (80 to 70) and `ticks` (137 to 126) also read items one at a time. The times of the cases that do not are up to
14% apart between the two builds, which single runs do not tell from chance.

## Allocator, global reads and global writes

Measured 2026-11-30 on the [loops corpus](benchmarks.md#loops-and-calls): commit `8530baa` and this change, which acts
on the profile in the next section. The `kix` shell now uses mimalloc, as `kix-serve` does; a read of a global no longer
compares its name with those of the built-in verbs each time; a write of a global no longer interns `.z.vs` each time,
and its maps hash with the faster function. Milliseconds on Windows, mains power, **one run each**:

| Case | Before | now | Case | Before | now |
| --- | ---: | ---: | --- | ---: | ---: |
| `sumsq` | 688 | 829 | `fold` | 331 | 303 |
| `collatz` | 834 | 891 | `sieve` | 1437 | 746 |
| `newton` | 577 | 613 | `isort` | 790 | 614 |
| `fib` | 243 | 190 | `tally` | 306 | 220 |
| `gcds` | 571 | 517 | `dictionary` | 295 | 220 |
| `helpers` | 380 | 374 | `rows` | 174 | 126 |
| `each` | 266 | 217 | `ticks` | 265 | 164 |
| `eachboth` | 340 | 290 | | | |

* The three loops at the head of the left columns are no dearer. `sumsq` takes 2,954 instructions an iteration against
  2,933 (Callgrind, as below), and in longer runs of the changed code with the system's allocator and with mimalloc the
  three took the same time (`sumsq` 4835 and 4685 ms, `collatz` 4973 and 4861, `newton` 3101 and 3034).
* Instructions of a call in `fib` went from 3,616 to 3,132 (13% fewer) and in `tally` from 9,750 to 7,975 (18% fewer),
  on Linux, where the allocator differs from Windows'.

## Where loops and calls spend their time

Measured 2026-11-30 at commit `8530baa` on the [loops corpus](benchmarks.md#loops-and-calls) (not at a scale factor).

**Instructions**, counted by Valgrind's Callgrind on a Linux build (Ubuntu 24.04 under WSL, release with debug
symbols), at smaller sizes than the corpus times, start-up taken off. Counts are not times: waiting for memory is not
seen. "Per" is what the count is divided by.

| Case | Per | Instructions | Walking the tree | Finding and setting variables | Picking the operator | Copying and dropping values | Setting up calls | Allocating | Writing globals | The operation itself |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `sumsq` | iteration | 2,933 | 38% | 25% | 21% | 17% | 0% | 0% | 0% | 0% |
| `collatz` | inner step | 3,514 | 45% | 15% | 17% | 16% | 0% | 0% | 0% | 7% |
| `newton` | inner step | 2,178 | 54% | 14% | 13% | 15% | 0% | 1% | 0% | 3% |
| `fib` | call | 3,616 | 28% | 23% | 9% | 15% | 17% | 8% | 0% | 0% |
| `gcds` | call | 4,460 | 25% | 21% | 7% | 17% | 17% | 10% | 0% | 3% |
| `helpers` | call | 6,845 | 29% | 22% | 12% | 18% | 12% | 5% | 0% | 3% |
| `each` | call | 2,611 | 18% | 9% | 11% | 18% | 23% | 12% | 0% | 8% |
| `eachboth` | call | 3,274 | 20% | 14% | 8% | 22% | 22% | 10% | 0% | 4% |
| `fold` | call | 3,464 | 25% | 11% | 8% | 20% | 20% | 9% | 0% | 6% |
| `sieve` | item written | 4,399 | 21% | 11% | 7% | 13% | 2% | 20% | 0% | 26% |
| `isort` | item moved | 7,370 | 27% | 13% | 8% | 14% | 4% | 14% | 0% | 20% |
| `tally` | call | 9,750 | 14% | 33% | 7% | 10% | 6% | 8% | 20% | 2% |
| `dictionary` | update | 5,367 | 21% | 9% | 10% | 11% | 2% | 17% | 0% | 30% |
| `rows` | row | 8,053 | 25% | 14% | 9% | 13% | 5% | 15% | 0% | 19% |
| `ticks` | row | 16,575 | 12% | 14% | 5% | 13% | 7% | 24% | 6% | 20% |

* In loops over single numbers almost nothing is the arithmetic: an iteration of `sumsq` (a comparison, a product and
  two additions) takes about 2,900 instructions.
* A read of a global function first compares its name with the names of the built-in verbs and system values: about
  290 of the 3,600 instructions of a call in `fib`.
* Each write of a global interns the name `.z.vs`, qualifies the name and looks it up in maps that still use the
  slower hash function.

**Allocator.** `kix-serve` and the desktop app use mimalloc; the `kix` shell uses the system's. The corpus on Windows,
mains power, **one run each**, as it is and with mimalloc switched on for `kix` in a copy of the source (milliseconds):

| Case | System | mimalloc | Case | System | mimalloc |
| --- | ---: | ---: | --- | ---: | ---: |
| `sumsq` | 688 | 808 | `fold` | 331 | 308 |
| `collatz` | 834 | 835 | `sieve` | 1437 | 704 |
| `newton` | 577 | 582 | `isort` | 790 | 600 |
| `fib` | 243 | 202 | `tally` | 306 | 275 |
| `gcds` | 571 | 521 | `dictionary` | 295 | 240 |
| `helpers` | 380 | 371 | `rows` | 174 | 134 |
| `each` | 266 | 211 | `ticks` | 265 | 174 |
| `eachboth` | 340 | 299 | | | |

`sumsq` allocates next to nothing, so its difference shows how much single runs vary.

## Several operators in one pass

Measured 2026-11-29 on mains power: commit `56a3390` and this change, run back to back, **one run each**, on 6 cores.
`+ - * %` of large lists of floats, with one operator among the arguments of another, now go through the lists once, a
piece at a time on all threads, instead of making a list for each operator ([fuse.rs](../src/engine/fuse.rs)). The
expressions are over 10,000,000 floats unless stated, each 30 times (milliseconds for all 30):

| Expression | Before | now |
| --- | ---: | ---: |
| `x*y` (one operator, which goes the old way) | 393 | 392 |
| `x*y+z` | 900 | 502 |
| `(x*y)+z-x` | 1294 | 596 |
| `sum x*(1-y)*1+z` | 1747 | 606 |
| `x+y+z+x+y+z+x+y+z` | 3527 | 521 |
| `(a*b)+a-b` of 100,000 items, 3,000 times | 1882 | 318 |

* A list shorter than 100,000 items, or one that is not of floats, goes the old way, operator by operator.
* TPC-H (0.27 s) and TPC-DS (0.11 s) took as long as before, so their arithmetic is presumably a small part of them.
* Loops over single numbers took 3% to 5% longer where an expression has several operators (30,000,000 of `a+b+a+b`:
  4097 to 4311 ms), less than the same binary varied from run to run (about 10%).

## Loops over single numbers

Measured 2026-11-29 **on battery**, which is slower than mains power: commit `92d734f` and this section's change and
the next one's together, run back to back, **one run each**, on 6 cores. `+ - * %`, comparisons, `&`, `|`, `div` and
`mod` of two longs or floats, and `neg` and `not`, are now worked out at once ([atoms.rs](../src/engine/atoms.rs))
instead of going through the checks for every kind of value; global variables are looked up with the faster hash
function that locals already use. Milliseconds:

| Workload | Before | now |
| --- | ---: | ---: |
| `while` loop of 1,000,000 | 891 | 551 |
| `fib 25` | 357 | 251 |
| `{1+x*x} each` of 1,000,000 | 847 | 531 |

One construct at a time, a million times each (`do[1000000; ...]`):

| In the loop | Before | now |
| --- | ---: | ---: |
| nothing but a constant | 20 | 19 |
| a local variable | 33 | 34 |
| a global variable | 74 | 58 |
| `a+b` of locals | 269 | 116 |
| `a<b` of locals | 259 | 112 |
| `a+:1` of a local | 278 | 142 |
| `neg a` of a global | 207 | 109 |
| `a:b` of globals | 690 | 570 |
| a call of `{x}` | 508 | 421 |

Runs on battery vary widely (`a+b+a+b` took 269 and 357 ms in two builds that do not differ there). Calls and writes to
globals are now the dearest parts of a loop; where their time goes was not broken down, as no profiler is installed.

## Windows, scans, joins and grouping

Measured 2026-11-29 **on battery**, which is slower than mains power: commit `92d734f` and this change, run back to
back, **one run each**, on 6 cores. Milliseconds, over 10,000,000 items unless stated:

| Workload | Before | now |
| --- | ---: | ---: |
| `1000 msum`, 1,000,000 longs | 933 | 12 |
| `1000 msum`, 1,000,000 floats | 2848 | 13 |
| `1000 mavg`, 1,000,000 | 1692 | 18 |
| `5 mavg`, 1,000,000 | 20 | 21 |
| `1000 mcount`, 1,000,000 | 313 | 13 |
| `1000 mmin`, 1,000,000 | 24463 | 40 |
| `20 mmax`, 1,000,000 | 580 | 41 |
| `1000 mdev`, 1,000,000 | 7370 | 33 |
| `mins` / `maxs` | 621 / 583 | 36 / 38 |
| `fills` / `differ` | 453 / 313 | 41 / 21 |
| `prev` / `next` | 71 / 73 | 22 / 25 |
| `sums` / `deltas` | 33 / 72 | 30 / 24 |
| `5 xbar` | 54 | 21 |
| `bin`, 1,000,000 in 10,000,000 | 1387 | 163 |
| 100,000 keys looked up in a dictionary of 10,000 | 312 | 6 |
| 10,000 keys in a sorted (step) dictionary of 10,000 | 572 | 2 |
| `aj`, 1,000,000 trades, 10,000,000 quotes | 1621 | 297 |
| the same, quotes by sym and time with `` `p#sym `` | 963 | 123 |
| the same, 100 trades, ten times | 4250 | 199 |
| `wj`, 100,000 trades, `sum` and `max` | 815 | 249 |
| `select by 0D00:05 xbar time` | 132 | 96 |
| `select by 0D00:00:01 xbar time` | 123 | 77 |
| `select by sym` (100 groups) | 72 | 74 |
| `select by` 2,000 groups | 123 | 89 |
| `select by` 100,000 groups | 153 | 116 |

* Moving windows take the list in blocks as long as the window and join the end of one block to the start of the next
  ([windows.rs](../src/engine/windows.rs)), a few steps an item for any width.
* `aj` takes the rows of a `` `p# `` key column from its index. In a later run on one table sorted by sym and time, with
  and without the attribute: 126 against 219 ms for 1,000,000 trades, 247 against 1405 ms for 100 trades ten times.
* Grouping looks up a key only where it differs from the row before, so sorted and parted columns cost less without any
  special case. Aggregates stay on all threads past 512 groups, in pieces that grow with the number of groups.

## Function calls

Measured 2026-11-29 on mains power: commit `f2577d0` and the change below, run back to back, **one run each**. A call
now takes the map that holds its locals from calls that have ended ([mod.rs](../src/engine/mod.rs)) instead of making
one, and the map hashes names with the faster function used elsewhere. Milliseconds:

| Workload | Before | now |
| --- | ---: | ---: |
| 1,000,000 calls of `{x+1}` | 440 | 359 |
| 1,000,000 calls with 2 arguments and 2 locals | 762 | 642 |
| 1,000,000 calls from `each` | 367 | 293 |
| 1,000,000 calls from `/` | 416 | 319 |
| `fib 24`, three times | 308 | 280 |
| 1,000,000 calls of a function of a namespace | 450 | 409 |
| a loop that reads and writes locals 3,000,000 times | 492 | 396 |
| 1,000,000 of `1+1`, which calls nothing | 100 | 103 |

The same build before this change took 397 ms for the first row in an earlier session, so differences of about 10% are
within what runs vary by. A call still costs about 0.25 microseconds more than a primitive; where that goes was not
broken down. A `Vec` searched in turn in place of the map was a little faster still in a trial, but would slow functions
with very many locals, which was not measured.

## Typed loops for more verbs

Measured 2026-11-29 on mains power: commit `df6b6e2` and the change below, run back to back, **one run each**. `div`,
`mod`, adding and subtracting times and spans, `?[c;a;b]`, `^`, casts between numbers and reading numbers and times
from text now work through whole vectors ([typed.rs](../src/engine/typed.rs)) instead of making an atom of every item;
`inter` and `except` compare values as `in` does; `xgroup` groups as `by` does; `#`, `_`, `sublist` and `cut` copy a
range instead of listing its row numbers. Their results did not change: about 17,000 expressions gave the same answers
on both builds. Milliseconds, on 10,000,000 items unless said:

| Operation | Before | now |
| --- | ---: | ---: |
| `a div 7` / `a mod 7` | 310 / 324 | 26 / 26 |
| timestamps plus spans / plus one span / less timestamps | 350 / 279 / 345 | 13 / 11 / 10 |
| times plus a number / less times | 330 / 456 | 23 / 43 |
| `?[c;a;0]` / `?[c;f;g]` of floats | 465 / 477 | 17 / 18 |
| `0 ^ f` / `0f ^ f`, 10 floats null | 800 / 712 | 16 / 16 |
| `` `float$ `` longs / `` `long$ `` floats / `` `int$ `` longs | 277 / 1,049 / 353 | 18 / 25 / 25 |
| `"J"$` / `"F"$` 1,000,000 strings | 93 / 108 | 22 / 24 |
| `a inter b` / `a except b`, `b` half of `a` | 4,990 / 5,020 | 28 / 24 |
| `xgroup`, 1,000,000 rows of 1,000 keys | 115 | 16 |
| `5000000#a` / `10_a`, 20 times | 400 / 575 | 133 / 261 |
| `1000 cut a`, 20 times | 982 | 946 |

## Before and after the performance work

Measured 2026-11-29 on mains power, on the machine described under [Setup](#setup): commit `fcb1340`, from before the
performance work, and commit `4228195`, run back to back, **one run each**. The benchmark programs and queries are the
same in both. Query totals and load times in seconds, before to now:

| Configuration | TPC-H queries | TPC-DS queries | TPC-H load | TPC-DS load |
| --- | ---: | ---: | ---: | ---: |
| Single node | 0.43 to 0.25 | 0.13 to 0.10 | 1.94 to 1.79 | 0.17 to 0.18 |
| Cluster, 1 shard, in-process | 0.76 to 0.46 | 0.36 to 0.29 | 1.47 to 1.40 | 0.43 to 0.41 |
| Cluster, 3 shards, in-process | 0.52 to 0.42 | 0.31 to 0.29 | 1.25 to 1.21 | 0.42 to 0.41 |
| Cluster, 6 shards, in-process | 0.49 to 0.40 | 0.28 to 0.31 | 1.14 to 1.16 | 0.39 to 0.40 |
| Cluster, 12 shards, in-process | 0.52 to 0.42 | 0.33 to 0.33 | 1.14 to 1.10 | 0.43 to 0.43 |
| Cluster, 3 shard processes | 0.50 to 0.42 | 0.29 to 0.26 | 1.25 to 1.09 | 0.38 to 0.41 |
| Cluster, 6 shard processes | 0.47 to 0.40 | 0.26 to 0.32 | 1.04 to 1.03 | 0.35 to 0.36 |

* **Single node:** the largest gains were TPC-H Q5 (44 to 6 ms), Q9 (78 to 27), Q10 (33 to 11) and Q22 (15 to 5).
* **Cluster:** TPC-H took 15 to 39% less time. TPC-DS changed little: it was faster in some setups and slower in others.
* **Slower by 8 ms or more in some setups:** TPC-H Q3 (16 to 30 ms, 3 shards in-process; 15 to 32, 6 processes) and
  Q18 (49 to 63, 3 processes); TPC-DS Q6 (9 to 26, 3 in-process), Q15 (8 to 26, 6 processes), Q22 (32 to 49, 6
  processes), Q36 (21 to 45, 6 in-process), Q38 (40 to 53, 3 in-process; 35 to 51, 6 processes) and Q87 (42 to 52, 1
  shard). None was so in more than two of the six cluster setups, and with single runs the cause is not established.
* **TPC-H Q22** on the cluster took 33 to 44 ms before and 9 to 23 ms now.
* Every cluster answer matched the single node's.

### Where the cluster's time goes

With 3 shard processes, the queries took 181 ms longer than on one engine in the same process for TPC-H, and 152 ms
longer for TPC-DS. The largest differences, in milliseconds (one engine to cluster):

| Suite | Queries |
| --- | --- |
| TPC-H | Q9 37 to 104, Q18 22 to 63, Q10 10 to 25, Q3 8 to 17, Q8 5 to 14 |
| TPC-DS | Q38 16 to 41, Q87 14 to 37, Q22 5 to 27, Q19 2 to 12, Q36 6 to 16 |

* Q9 and Q18 make up 60% of the TPC-H difference (47% with the shards in-process).
* The plans of Q9 and Q38 have the shards send rows to the control node, which joins or groups them there. How the time
  divides between sending, merging and that work was not measured.
* **No query of either suite shuffles or broadcasts rows** (the plans of every statement, 3 shards), so nothing here says
  how fast those are.

#### TPC-H Q9

Measured 2026-11-29 on mains power, 3 shards in-process, each statement's median of 11 runs in one process (a temporary
program, not kept). Milliseconds, Q9 whole and the parts of it that the shards answer:

| Statement | Rows returned | One engine | Cluster |
| --- | ---: | ---: | ---: |
| Q9 | 175 | 28 | 79 |
| the keys of the green parts | 11,632 | 2.9 | 2.4 |
| their rows of `lineitem`, five columns | 349,247 | 6.3 | 32 |
| the year of every order | 450,000 | 6.2 | 24 |
| their rows of `partsupp` | 46,528 | 0.8 | 3.3 |
| suppliers' nations | 3,000 | 0.3 | 0.9 |

* **Returning rows is the cost.** The shards filter and add up the `lineitem` rows in 4 ms; returning one column of them
  takes 16 ms and five 32, rows merged in order.
* The five parts add up to 62 ms of the 79, so they appear to be asked one after another; the rest is the control node's
  joins and grouping.
* `lineitem` and `orders` are placed by order key, but the join between them runs on the control node: the planner joins
  on the shards only with a table, whose columns have the same names, and here the right side is a query that renames
  the key.
* Rewriting the query did not help: returning only the orders needed took 100 ms, as finding them costs more than it
  saves, and joining `orders` first took 78.

### Per query (milliseconds)

TPC-H:

| Query | Single node: before | now | 3 shard processes: before | now |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 40 | 27 | 44 | 27 |
| Q2 | 2 | 2 | 5 | 5 |
| Q3 | 12 | 7 | 15 | 17 |
| Q4 | 6 | 5 | 9 | 10 |
| Q5 | 44 | 6 | 13 | 14 |
| Q6 | 10 | 8 | 5 | 5 |
| Q7 | 11 | 8 | 16 | 17 |
| Q8 | 8 | 5 | 13 | 14 |
| Q9 | 78 | 27 | 118 | 104 |
| Q10 | 33 | 11 | 66 | 25 |
| Q11 | 2 | 1 | 2 | 3 |
| Q12 | 24 | 14 | 17 | 15 |
| Q13 | 21 | 16 | 22 | 20 |
| Q14 | 5 | 4 | 5 | 5 |
| Q15 | 5 | 4 | 6 | 5 |
| Q16 | 13 | 11 | 15 | 14 |
| Q17 | 3 | 2 | 4 | 4 |
| Q18 | 47 | 53 | 49 | 63 |
| Q19 | 9 | 6 | 7 | 6 |
| Q20 | 10 | 8 | 8 | 8 |
| Q21 | 26 | 23 | 28 | 28 |
| Q22 | 15 | 5 | 33 | 10 |

TPC-DS:

| Query | Single node: before | now | 3 shard processes: before | now |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 4 | 3 | 8 | 8 |
| Q3 | 1 | 1 | 3 | 3 |
| Q6 | 3 | 2 | 9 | 9 |
| Q7 | 3 | 2 | 5 | 6 |
| Q12 | 2 | 2 | 4 | 4 |
| Q15 | 3 | 2 | 8 | 8 |
| Q19 | 3 | 1 | 8 | 12 |
| Q20 | 2 | 1 | 3 | 4 |
| Q22 | 9 | 7 | 38 | 27 |
| Q26 | 1 | 2 | 4 | 4 |
| Q27 | 3 | 3 | 12 | 12 |
| Q36 | 5 | 6 | 14 | 16 |
| Q38 | 21 | 17 | 40 | 41 |
| Q42 | 1 | 1 | 2 | 3 |
| Q43 | 6 | 5 | 7 | 6 |
| Q50 | 14 | 11 | 17 | 14 |
| Q52 | 1 | 1 | 2 | 3 |
| Q55 | 1 | 1 | 2 | 2 |
| Q69 | 2 | 3 | 7 | 8 |
| Q87 | 20 | 14 | 58 | 37 |
| Q96 | 1 | 1 | 2 | 2 |
| Q98 | 4 | 3 | 6 | 5 |
| Q11 | 17 | 11 | 25 | 20 |
| Q51 | 1 | 1 | 2 | 2 |

## Bulk bytes, grouping by several columns and cluster row counts

Measured 2026-11-28 on mains power: the engine, cluster and grouping code as it was before commit `0c32dd0`, against
the code now. One run each, with each statement repeated within the run; differences under about 20% may be noise.

* **IPC** copies vectors of numbers and temporals as blocks on little-endian machines
  ([ipc/mod.rs](../src/ipc/mod.rs)). For 10,000,000 items: serialising longs 49 to 31 ms, deserialising longs 41 to 26 ms
  and floats 41 to 28 ms. Reading saved longs with `get` was no faster (78 and 84 ms).
* **Grouping** numbers two or three columns in one pass where that helps ([ops.rs](../src/engine/ops.rs)). `0c32dd0`
  did so by hashing arrays, which was slower than before for several mixes of columns. Milliseconds for
  `select count i by` on 5,000,000 rows (a *narrow* column spans few enough values to have a slot each):

| Columns | Before | `0c32dd0` | now |
| --- | ---: | ---: | ---: |
| 2 narrow | 37 | 28 | 28 |
| 2 wide | 326 | 484 | 330 |
| 1 narrow, 1 wide | 71 | 99 | 66 |
| 3 narrow, many combinations | 200 | 232 | 195 |
| 3 narrow, few combinations | 31 | | 25 |
| 3 wide | 34 | 37 | 29 |
| 2 narrow, 1 wide | 82 | 148 | 91 |
| 1 narrow, 2 wide | 64 | | 75 |

* **Cluster writes** (three shards in one process; two runs): inserting 100,000 rows took 9 to 29% less time, and
  assigning a table of 1,000 rows and then inserting one about 15% less. One-row inserts did not change beyond the
  noise. An `update` now keeps the control node's row count of its table, and a keyed `insert` with one key twice among
  its rows no longer leaves that count too high (later inserts returned wrong row numbers).
* **Keyed writes** (against the changes above, one run): a keyed `insert` now sends each shard its rows once, to be
  checked and stored together, and the shards answer an `insert` or `upsert` with the number of rows added, so the
  count need not be asked for again. One row: 0.37 to 0.21 ms; 10,000 rows: 4.2 to 3.1 ms; a one-row `upsert` and then
  an `insert`: 0.81 to 0.41 ms. An `insert` of 12 rows over all three shards did not change (0.59 ms).

## `distinct` on the shards

Measured 2026-11-27 **on battery**, where the machine is about half as fast: the build with [row-wise
verbs](#row-wise-verbs-on-the-shards) and then with this change as well, one run each, six shards in one process. Each
shard now sends only its distinct rows, where it used to send every row (and for `exec distinct c` the control node
gathered the table). Milliseconds:

| Statement (TPC-H tables) | Distinct values | Before | now |
| --- | --- | ---: | ---: |
| `distinct exec o_custkey from orders` | many | 40 | 17 |
| `select distinct l_returnflag, l_linestatus from lineitem` | a few | 88 | 9 |
| `exec distinct l_suppkey from lineitem` | some thousands | 85 | 9 |
| `distinct select l_orderkey from lineitem` | many | 118 | 63 |
| `distinct exec o_orderkey from orders` | **every row** | 42 | 47 |

Where every value is already distinct the shards' work is wasted. TPC-H Q22 went from 58 to 39 ms. The query totals
changed little (TPC-H 0.66 to 0.68 s, TPC-DS 0.53 to 0.48 s).

## Row-wise verbs on the shards

Measured 2026-11-27 **on battery**, where the machine is about half as fast: commit `2e6f1ef` and the change below, run
back to back, one run each, TPC-H on six shards in one process. Built-in verbs applied item by item, such as
`` `$2#'c_phone ``, now run on the shards ([plan.rs](../crates/parallel/control/src/plan.rs)), so TPC-H Q22 no longer
gathers `customer`. **It is no faster:** 56 ms before, 58 ms now, against 8 ms on the single node. In a separate run of
its three statements, most of the time went elsewhere:

| Q22 statement | ms |
| --- | ---: |
| average balance over a subquery | 23 |
| `distinct exec o_custkey from orders`, which brings every order's key to the control node | 42 |
| the final grouped query | 5 |

## Converting columns to and from Arrow

Measured 2026-11-27 **on battery**, where the machine is about half as fast: commit `a34cdb4` and the change below, run
back to back, one run each (the mean of 40 conversions). Numeric and temporal columns are now copied between the engine
and Arrow as blocks ([arrowconv.rs](../crates/parallel/shared-ces/src/arrowconv.rs)) instead of an item at a time, and a
validity bitmap is built only for a column of a batch that has nulls. Milliseconds for 600,000 rows of a `long`, a
`float`, a `date` and a `real` column, in batches of 65,536 rows:

| | `a34cdb4` | now |
| --- | ---: | ---: |
| to Arrow, no nulls | 11.3 | 6.0 |
| from Arrow, no nulls | 10.2 | 4.0 |
| to Arrow, 1% nulls | 16.8 | 8.0 |
| from Arrow, 1% nulls | 11.0 | 7.7 |

Byte, char and GUID columns, which each item used to be packed for on its own in kdb+ IPC form, are copied as blocks
too. Milliseconds for 600,000 rows of one column (on battery, one run each, the mean of 10 conversions):

| | before | now |
| --- | ---: | ---: |
| to Arrow, `char` / `byte` / `guid` | 74 / 70 / 87 | 1.9 / 0.4 / 3.5 |
| from Arrow, `char` / `byte` / `guid` | 39 / 35 / 34 | 1.7 / 0.2 / 2.5 |

Only the conversion was timed, not whole cluster queries.

## Finding items with `?`

Measured 2026-11-26 **on battery**, where the machine is about half as fast: commit `d507205` and the change below, run
back to back, one run each. Before, finding even one item numbered every item of the list. Now one item, or each of up
to eight, is looked for by reading as far as it; many of the list's own type are found in one reading that stops when
all are. Milliseconds a lookup:

| Lookup | `d507205` | now |
| --- | ---: | ---: |
| one float among 5,000,000 | 3,640 | 2 |
| one that is not there | 3,272 | 7 |
| three floats | 3,378 | 9 |
| 100 floats at random | 3,286 | 66 |
| one long among 5,000,000 | 3,262 | 1 |
| 100 longs at random | 3,328 | 31 |
| a string that is not among 1,000,000 | 698 | 1 |
| 100 strings | 743 | 11 |

## Copying less while filtering

Measured 2026-11-26 on mains power: commit `341ec82` and the changes below, run back to back, one run each. Provisional,
as below.

| | `341ec82` | now |
| --- | ---: | ---: |
| Queries, TPC-H / TPC-DS, single node | 0.49 / 0.16 s | 0.44 / 0.13 s |
| Queries, TPC-H / TPC-DS, 3 shards | 0.62 / 0.31 s | 0.48 / 0.26 s |
| Memory allocated by the TPC-H queries, once each | 1,646 MB | 1,249 MB |
| Memory allocated by the TPC-DS queries | 493 MB | 374 MB |
| Most memory a TPC-H query adds while it runs | 125 MB | 83 MB |
| TPC-H queries/s, 12 clients, 6 threads | 51 | 64 |
| Processor time a query then | 119 ms | 91 ms |
| TPC-H queries/s, 1 client | 45 | 54 |

What changed:

* While at least half of a table's rows are kept, a later `where` clause that looks at one row at a time is tested on
  the whole columns, instead of on a copy of the rows kept so far.
* A query that keeps at least half of the rows and groups them by columns of the table reads them where they are.
* Keys that are `long`s, timestamps or timespans are read where they are for grouping, joins and `in`, instead of being
  copied.
* `avg` of floats by group adds the values where they are.

## Threads and keyed tables

Measured 2026-11-26 on mains power (6 cores, 12 threads), one run each. Provisional, as below.

TPC-H's single-statement queries on one engine for 8 s, from 1 client and from 12 at once, with each number of threads
(`RAYON_NUM_THREADS`), on the build with packed strings:

| Threads | Queries/s, 1 client | Processor ms a query | Queries/s, 12 clients | Processor ms a query |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 29 | 34 | 54 | 80 |
| 4 | 42 | 73 | 49 | 92 |
| **6** | **45** | **93** | **51** | **118** |
| 8 | 45 | 116 | 51 | 144 |
| 12 | 43 | 156 | 51 | 171 |

All 22 TPC-H and 24 TPC-DS queries once each took 0.58 and 0.19 s with 1 thread, 0.48 and 0.16 s with 6, and 0.46 and
0.17 s with 12. kixDB's programs now use one thread a core.

A keyed table of 1,000,000 rows, before the [index of keys](storage.md#looking-up-keys) and with it, milliseconds
for all the repetitions together:

| Statement | Times | `9de4c2e` | now |
| --- | ---: | ---: | ---: |
| upsert a key that is there (the second builds the index) | 100 | 304 | 66 |
| upsert a new key | 1,000 | 3,039 | 8 |
| `k 999999` (the last key) | 100 | 4,898 | under 1 |
| `select from k where id = 999999` | 100 | 50 | under 1 |
| `x lj k`, 4 rows | 100 | 1,255 | under 1 |
| two key columns: upsert (the second builds the index) | 100 | 2,064 | 86 |
| two key columns: look up | 100 | 12,204 | under 1 |

## Packed string columns

Measured 2026-11-26 on mains power: commit `305ae9c` and [packed columns of strings](storage.md#columns-of-strings),
run back to back, one run each. Provisional, as below.

| | `305ae9c` | now |
| --- | ---: | ---: |
| TPC-H tables in memory | 460 MB | **270 MB** |
| `lineitem.l_comment`, bytes a row | 104 | 32 |
| TPC-DS tables (few strings) | 107 MB | 107 MB |
| TPC-H load, 3 shards in-process | 2.28 s | 1.12 s |
| TPC-H load, single node | 1.84 s | 2.00 s |
| Queries, TPC-H / TPC-DS, single node | 0.44 / 0.15 s | 0.47 / 0.16 s |
| Queries, TPC-H / TPC-DS, 3 shards | 0.53 / 0.28 s | 0.54 / 0.30 s |

The single node's TPC-H total includes one run of Q1 at 85 ms against 54; Q1, Q10 and Q13 run again alone, one after
the other, took the same on both. The load's peak memory (1.0 GB) is unchanged: the generator holds lists while the
tables are packed.

A table of 1,000,000 rows with two columns of strings, milliseconds a statement:

| Statement | `305ae9c` | now |
| --- | ---: | ---: |
| insert one row | 75 | 0.07 |
| `count each s` | 187 | 2 |
| `where c ~\: "alpha"` | 231 | 11 |
| `where c in ("alpha"; "delta")` | 100 | 20 |
| `distinct c` | 77 | 15 |
| `select count i by c` | 82 | 19 |
| join on a string key | 107 | 25 |
| `upper s` | 249 | 81 |
| `` `$c `` | 73 | 24 |
| `` `s xasc t `` | 88 | 34 |
| `where s like "*12*"` | 32 | 22 |
| filter that keeps the strings | 22 | 14 |
| `update ... where` setting a string | 24 | 17 |
| `-8! t` | 59 | 25 |
| save / load the splayed table | 76 / 227 | 40 / 33 |
| **slower:** `` t[`c] = t`c `` (the verb is given a list) | 399 | 650 |
| **slower:** `` t[`s] ,\: "!" `` | 497 | 608 |
| **slower:** `` {x, "!"} each t`s `` | 639 | 809 |

A string taken from a packed column is a copy, where an item of a list was shared: this is what makes the last three
slower, and some queries allocate more for it (TPC-H Q13, 37 to 67 MB).

## After the second round of changes

Measured 2026-11-26 on the machine described under [Setup](#setup), on mains power: commit `5a15686` and the changes
below, run back to back, one run each. **Treat these figures as provisional:** the machine's memory has still not been
tested. On battery the same machine runs about half as fast.

| Configuration | Queries, TPC-H / TPC-DS (s): `5a15686` | now | Load, TPC-H / TPC-DS (s): `5a15686` | now |
| --- | ---: | ---: | ---: | ---: |
| Single node | 0.49 / 0.21 | 0.42 / 0.14 | 1.92 / 0.32 | 1.71 / 0.17 |
| 3 shards, in-process | 0.61 / 0.35 | 0.56 / 0.28 | 2.34 / 0.58 | 2.23 / 0.38 |

The cluster figures are from the build before the last change to loading, which affects memory and the single node's load.

Single statements on 1,000,000 rows or items, milliseconds:

| Statement | `5a15686` | now |
| --- | ---: | ---: |
| `d[count d]: 1`, 4,000 times | 869 | 8 |
| `x,: 1`, 40,000 times | 180 | 27 |
| `a+: 1`, 1,000,000 times | 665 | 367 |
| `count each s` (strings) | 306 | 108 |
| `` `sym xasc t `` | 328 | 32 |
| `` `u insert t `` into an empty table | 102 | 2 |
| `update v: 0 from t` | 18 | 1.3 |
| `` update v: 0 from t where sym = `a `` | 17 | 2.0 |
| upsert one row of a keyed table | 11.8 | 2.1 |
| `-8! t` (3 columns, one of symbols) | 31 | 9.5 |
| `-9!` of that | 49 | 37 |

Appending 20,000 items one at a time allocates 17 MB instead of 1.5 GB, and 5,000 dictionary inserts 6 MB instead of
3 GB.

What changed:

* **Assignments change a variable where it is** ([amend.rs](../src/engine/amend.rs)): `x,: y`, `x[i]: y` and `d[k]: y`
  for one item or key, where the value keeps its type, cost the items they touch. They are logged and replicated as those
  changes. A log with a change to a dictionary cannot be replayed by an earlier version.
* **Symbol names are read without a lock or a copy** ([sym.rs](../src/sym.rs)), which speeds calls of primitives,
  sorting, and sending symbols.
* **Writes and updates work column by column:** bulk `insert` no longer makes a list for every row, and `update` builds
  columns of their types.
* **`xasc` and `xdesc`** grade one typed column at a time.
* **A faster hash function** (foldhash) for grouping, joins, `in`, indexes and the symbol table.
* **`.Q.gc` asks the allocator to give memory back.** After the TPC-H tables were dropped, the process held 909 MB, and
  72 MB after `.Q.gc[]`.

## After the performance changes

The seven [recommendations](#recommendations) below were carried out, except that new tables are still created in two
phases, so that changes stay atomic. They were measured on 2026-11-25 against the figures for `5e031c1`, on the same
machine, one run each. **Treat these figures as provisional:** the machine had stopped with
system errors several times, once during this work, and its memory had not been tested. They were measured after a clean
rebuild.

### Queries and loading

TPC-H / TPC-DS query totals in seconds, and the time to load TPC-H.

| Configuration | Queries: `5e031c1` | now | Load: `5e031c1` | now |
| --- | ---: | ---: | ---: | ---: |
| Single node | 0.85 / 0.26 | 0.47 / 0.17 | 3.08 | 1.94 |
| Single node, `RAYON_NUM_THREADS=1` | | 0.54 / 0.20 | | 1.96 |
| 1 shard process | 1.22 / 0.56 | 0.78 / 0.43 | 9.11 | 3.27 |
| 3 shard processes | 0.76 / 0.43 | 0.63 / 0.33 | 10.09 | 2.29 |
| 6 shard processes | 0.82 / 0.46 | 0.62 / 0.34 | 7.45 | 2.19 |
| 6 shards, in-process | 1.13 / 0.44 | 0.57 / 0.37 | 7.76 | 2.23 |

* **Most of the query gain on one node is not from threads:** one thread gives 0.54 / 0.20.
* **Slower queries:** the largest were TPC-DS Q38 with one shard (73 to 111 ms), TPC-H Q3 with three shards (22 to
  38 ms), TPC-H Q7 on the single node (23 to 32 ms) and TPC-DS Q19 there (6 to 16 ms). With single runs, the cause is
  not established.

### Writes

Median milliseconds a statement, `5e031c1` to now.

| Statement | Rows | Node, memory | Node, durable | 3 shards, memory | 3 shards, durable | 3 replicas |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| insert 1 row | 10,000 | 0.09 to 0.006 | 0.48 to 0.45 | 0.45 to 0.19 | 0.92 to 0.67 | 1.93 to 1.44 |
| | 1,000,000 | 5.8 to 0.005 | 8.7 to 0.46 | 5.1 to 0.19 | 7.0 to 0.68 | 14.3 to 1.47 |
| insert 1,000 rows | 10,000 | 0.26 to 0.09 | 0.84 to 0.61 | 1.37 to 0.90 | 3.9 to 3.4 | 2.9 to 2.0 |
| | 1,000,000 | 6.5 to 0.06 | 9.2 to 0.59 | 16.2 to 0.86 | 20.3 to 3.4 | 15.7 to 2.0 |
| upsert 1 keyed row | 10,000 | 2.4 to 0.12 | 3.0 to 0.56 | 1.6 to 0.22 | 1.9 to 0.73 | 6.0 to 1.55 |
| | 1,000,000 | 287 to 12 | 284 to 13 | 191 to 4.3 | 193 to 4.9 | 648 to 14 |
| update 1 column | 10,000 | 0.30 to 0.30 | 1.47 to 1.50 | 0.74 to 0.77 | 3.6 to 3.6 | 4.4 to 3.3 |
| | 1,000,000 | 4.0 to 2.7 | 16.1 to 16.3 | 9.1 to 3.8 | 20.0 to 14.7 | 72 to 58 |

* An update of a whole column still takes time in proportion to the table.
* Of 1,100 durable one-row inserts into 1,000,000 rows the median took 0.50 ms (before: 8.5) and the worst 65 ms
  (before: 47).

### Concurrent clients

Queries a second with 1, 4 and 12 clients.

| Query | Single node: `5e031c1` | now | 3 shards: `5e031c1` | now |
| --- | --- | --- | --- | --- |
| `select sum v by sym from t` | 97, 96, 96 | 105, 196, 215 | 157, 170, 165 | 160, 221, 225 |
| `exec sum v from t where sym = `a` | 955, 964, 970 | 1285, 1707, 2101 | 1135, 1616, 1626 | 1158, 2539, 3246 |
| `select from k where id = 5` | 716, 724, 724 | 1836, 2666, 2784 | 1335, 2026, 2021 | 1683, 4124, 6107 |
| `count t` | 962,000, 514,000, 503,000 | 411,000, 789,000, 855,000 | 4149, 9613, 15,387 | 3217, 9680, 16,244 |

### What got worse

* **A change made while a read is running copies the list of global variables** (see the table below).
* **The shortest requests are slower for one client:** `count t` fell from 962,000 to 411,000 a second on one node and
  from 4149 to 3217 on three shards.

### Cost of the number of variables

In the runs above, each read copied the list of global variables. The list is now shared until a write changes it; this
was measured afterwards, the other figures were not repeated. Milliseconds on one node:

| Global variables | `count t`: copying | now | An assignment | during a read |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0.0024 | 0.0028 | 0.0017 | 0.0019 |
| 100 | 0.0031 | 0.0023 | 0.0016 | 0.0026 |
| 1,000 | 0.044 | 0.0023 | 0.0016 | 0.010 |
| 10,000 | 0.19 | 0.0024 | 0.0015 | 0.083 |
| 100,000 | 3.7 | 0.0024 | 0.0015 | 2.9 |

## Evaluation of commit `5e031c1`, with writes and concurrency

Measured 2026-11-25 on the machine described under [Setup](#setup), one run each. The sections after this one are older
and cover read queries only.

### Queries and loading

TPC-H / TPC-DS query totals in seconds, and the time to load TPC-H through the control node. **Previous** is commit
`2be8fc5`, before changes across shards became atomic. **mimalloc** is `5e031c1` with that memory allocator added to the
benchmark programs and the shard in a scratch copy.

| Configuration | Queries: previous | `5e031c1` | mimalloc | Load: previous | `5e031c1` | mimalloc |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Single node | | 0.85 / 0.26 | 0.60 / 0.17 | | 3.08 | 2.20 |
| 3 shard processes | 0.72 / 0.41 | 0.76 / 0.43 | 0.62 / 0.36 | 4.84 | 10.09 | 5.66 |
| 6 shard processes | 0.73 / 0.41 | 0.82 / 0.46 | 0.65 / 0.42 | 3.96 | 7.45 | 4.62 |
| 6 shards, in-process | 1.06 / 0.39 | 1.13 / 0.44 | 0.65 / 0.43 | 4.23 | 7.76 | 4.83 |

* The single node is unchanged from the last measurements below.
* **Loading a cluster is about twice as slow** since two-phase commit: a table is sent to every shard, stored there, and
  decoded again to commit it. The same applies to tables a multi-statement query assigns: TPC-DS Q22 went from 65 to
  82 ms and Q36 from 29 to 38 ms on six shard processes. Other query differences are small enough to be run-to-run noise.
* Link-time optimisation with one code generation unit gave 0.81 / 0.25 and a 2.65 s load on the single node (about 4%
  on queries).

### Writes

Median milliseconds a statement, from one client (60 runs each). The tables hold the given number of rows in three
columns; the cluster's are spread over the shards. Durable engines force their log to disk.

| Statement | Rows | Node, memory | Node, durable | 3 shards, memory | 3 shards, durable | 3 replicas |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| insert 1 row | 10,000 | 0.09 | 0.48 | 0.45 | 0.92 | 1.93 |
| | 1,000,000 | 5.8 | 8.7 | 5.1 | 7.0 | 14.3 |
| insert 1,000 rows | 10,000 | 0.26 | 0.84 | 1.37 | 3.9 | 2.9 |
| | 1,000,000 | 6.5 | 9.2 | 16.2 | 20.3 | 15.7 |
| upsert 1 keyed row | 10,000 | 2.4 | 3.0 | 1.6 | 1.9 | 6.0 |
| | 1,000,000 | **287** | **284** | **191** | **193** | **648** |
| update 1 column | 10,000 | 0.30 | 1.47 | 0.74 | 3.6 | 4.4 |
| | 1,000,000 | 4.0 | 16.1 | 9.1 | 20.0 | 72 |

Of 1,100 durable one-row inserts into 1,000,000 rows the median took 8.5 ms and the worst 47 ms (the log is folded into
a snapshot every 1,000 records).

### Concurrent clients

Queries a second against tables of 1,000,000 rows, with 1, 4 and 12 clients asking at once.

| Query | Single node | 3 shards, in-process |
| --- | --- | --- |
| `select sum v by sym from t` | 97, 96, 96 | 157, 170, 165 |
| `exec sum v from t where sym = `a` (one shard) | 955, 964, 970 | 1135, 1616, 1626 |
| `select from k where id = 5` (one shard) | 716, 724, 724 | 1335, 2026, 2021 |
| `count t` | 962,000, 514,000, 503,000 | 4149, 9613, 15,387 |

A short request to the cluster takes about 0.2 to 0.3 ms (`count t` 0.28 ms), a query routed to one shard 0.7 to 0.9 ms,
and a grouped join with a small table 16 ms.

### Recommendations

In the order suggested. "Code" means found by reading it, not measured on its own.

| # | Where | Change | Evidence |
| --- | --- | --- | --- |
| 1 | both | Use mimalloc in `kix-shard` and `kix-cluster`, and build `kix-serve` with it by default | Measured: query time down 29-35% on one node and 2-42% on the cluster; load time down 29-44% |
| 2 | both | Make changes across shards cheaper: send row bytes without encoding them one by one, keep what prepare worked out for commit, and create tables that do not exist yet without two phases (a design change) | Measured: loading takes 1.8-2.1 times as long as before; code |
| 3 | shard, node | Keyed `upsert` and `uj`: look keys up with the typed grouping code and change columns in place, instead of rebuilding every row as separate values ([joins.rs](../src/engine/joins.rs)); the shard's own key set likewise | Measured: 190-650 ms a row at 1,000,000 rows; code |
| 4 | control | Save round trips: `insert` counts the table on every shard first (return the count with the load), the planner counts tables for each join (cache the counts), and a replicated shard is probed before each change | Measured: a one-row insert (0.45 ms) takes nearly twice a `count` (0.24 ms); code |
| 5 | shard, node | Append to columns in place when no one else holds them, instead of copying the table | Measured: a one-row insert grows from 0.09 to 5.8 ms between 10,000 and 1,000,000 rows |
| 6 | shard, node | Let reads run side by side (they take the workspace's write lock), then run `where`, grouping and aggregation on several threads. Both change the engine's design | Measured: no gain from more clients on one node; code |
| 7 | shard | Replicate single changed values, not whole columns, for sparse updates (a new log record) | Measured: updating a column of 1,000,000 rows takes 72 ms with replicas, 16 ms durable without |

Not measured: `--state` files (written after every change; code), more than one machine, TLS under load, memory use
under concurrency.

Measured 2026-11-25 with the programs described in [benchmarks.md](benchmarks.md). Six changes were measured, each
against the build before it. **Before** below is the build with the [filtering
change](#pattern-matching-and-filter-results); **after** adds the [row number and constant column
change](#row-numbers-and-constant-columns). Earlier: [join keys and
requests](#typed-join-keys-and-queries-encoded-once), [slot tables and
merges](#slot-tables-for-narrow-ranges-and-merges-by-column), [aggregates for all groups at
once](#aggregates-are-computed-for-all-groups-at-once) and [columns, operators and
casts](#first-change-columns-operators-and-casts).

## Summary

| Configuration | TPC-H before | after | TPC-DS before | after | Both suites: gain | After, against single node |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Single node | 0.84 s | **0.85 s** | 0.28 s | **0.25 s** | 1.0x | 1.00x |
| Cluster, 1 shard, in-process | 1.27 s | 1.25 s | 0.52 s | 0.48 s | 1.0x | 0.63x |
| Cluster, 3 shards, in-process | 0.96 s | 0.93 s | 0.41 s | 0.37 s | 1.1x | 0.85x |
| Cluster, 6 shards, in-process | 1.13 s | 1.08 s | 0.42 s | 0.38 s | 1.1x | 0.75x |
| Cluster, 12 shards, in-process | 1.57 s | 1.54 s | 0.50 s | 0.45 s | 1.0x | 0.55x |
| Cluster, 3 shard processes | 0.77 s | 0.71 s | 0.46 s | 0.46 s | 1.1x | 0.94x |
| Cluster, 6 shard processes | 0.78 s | **0.73 s** | 0.46 s | **0.41 s** | 1.1x | 0.96x |

Each figure in this table is from a single run.

* **DS Q38 and Q87**, which group by constant columns, went from 65 to 43 ms and from 57 to 44 ms on the single node
  (78 to 53 and 67 to 55 ms with six shard processes). Elsewhere the totals changed little.
* **Slower queries:** 15 of the 322 query and setup combinations were more than 5% (plus 1 ms) slower, the largest DS
  Q1 with one shard (20 to 31 ms) and DS Q22 with three shard processes (58 to 71 ms). The "before" runs were taken
  about an hour earlier, and the cause of these differences is not established.
* **Correctness:** every cluster answer in the 14 new runs matched the single node's, and all 46 queries returned
  identical rows on the single node. Generated comparisons agreed everywhere except where `i` is read after a filter,
  which changed on purpose.

## Setup

* AMD Ryzen 5 7430U (6 cores, 12 threads), 31 GB RAM, Windows 11, on mains power. Release build, rustc 1.95.
* In memory: no write-ahead log, no replication, no TLS. Shards and control node on one machine over loopback TCP.
* One client running one query at a time. This measures latency, not throughput under concurrency.
* The last four changes were run once per build and setup. Earlier changes report medians of five interleaved runs.
  Repetitions then mostly agreed within 5%, the worst by 12% (47% in the first session). Treat differences under about
  20% between single runs as inconclusive, and more on short cluster queries.
* Data: TPC-H 2,598,816 rows (`lineitem` 1,800,786). TPC-DS 1,310,782 rows (`store_sales` 539,498, `inventory`
  360,000, `catalog_sales` 179,761, `web_sales` 119,410).

These are **not TPC results**. The data comes from the repository's generator, and the queries are `q` rewrites. The
TPC-DS "scale factor" is 30 times the repository's 0.01 baseline: its `store_sales` is about a fifth of official SF 1,
and it covers 24 of the 99 queries.

## Load time and memory

The table is from the first change's run; peak memory was the same, within 30 MB, in the later runs. In that run
load times barely changed. Cluster load is the copy from an already generated single-node engine through the control
node; single-node load is generation plus load, so the two are not like for like. Memory is peak working set, sampled
every 50 ms. The cluster programs also hold the single-node reference engine.

| Configuration | Load H / DS (after) | Peak memory H, before to after | Peak memory DS (after) |
| --- | --- | --- | --- |
| Single node | 3.3 s / 0.29 s | 1.19 to 0.95 GB | 192 MB |
| 1 shard, in-process | 10.2 s / 1.28 s | 1.82 to 1.66 GB | 357 MB |
| 3 shards, in-process | 5.5 s / 0.84 s | 1.84 to 1.64 GB | 335 MB |
| 6 shards, in-process | 4.2 s / 0.78 s | 1.85 to 1.64 GB | 351 MB |
| 12 shards, in-process | 3.9 s / 0.78 s | 1.90 to 1.72 GB | 370 MB |
| 3 shard processes (control + shards) | 5.1 s / 0.83 s | 1.20 + 1.10 to 0.95 + 0.92 GB | 203 + 212 MB |
| 6 shard processes (control + shards) | 4.0 s / 0.74 s | 1.20 + 1.12 to 0.95 + 0.96 GB | 200 + 260 MB |

## What changed

### Row numbers and constant columns

* **`i` is now a row's number in the whole table**, as in q. Before, after a filter, `select`, `exec`, later `where`
  clauses and grouped queries numbered the rows that were left, from 0, and a grouped `update` numbered each group's rows
  from 0. Queries that relied on that give different answers now.
* **A constant column**, as in `select ok: 1b by ...`, is computed for all groups at once instead of group by group.

One timing each, on 1,800,000 rows (milliseconds; "before" here is commit `930628b`):

| Query | Before | After |
| --- | ---: | ---: |
| `select ok: 1b by k`, 440,000 groups | 375 | 148 |
| `select ok: 1b by k, d`, two keys | 2232 | 1021 |
| `select ok: 1b, sum x by k` | 572 | 206 |
| a grouped lambda reading `i` after a filter, 20,000 groups | 125 | 153 |

The last row is the price of the right numbers where a query still runs group by group (one timing).

### Pattern matching and filter results

* **`like`** ([ops.rs](../src/engine/ops.rs)) matched a fresh copy of every string or symbol name. It now matches the
  text where it lies. On text of one line it also drops a leading or trailing `*` from the pattern, so that the regular
  expression engine searches for the rest instead of running through the whole text.
* **`where`** ([qsql.rs](../src/engine/qsql.rs)) counts the rows a clause keeps and then writes their numbers without
  a branch per row.

From `930628b`, one run each:

| Configuration | TPC-H before | after | TPC-DS before | after | Both suites: gain | After, against single node |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Single node | 0.96 s | **0.84 s** | 0.31 s | **0.28 s** | 1.1x | 1.00x |
| Cluster, 1 shard, in-process | 1.41 s | 1.27 s | 0.52 s | 0.52 s | 1.1x | 0.63x |
| Cluster, 3 shards, in-process | 1.03 s | 0.96 s | 0.44 s | 0.41 s | 1.1x | 0.82x |
| Cluster, 6 shards, in-process | 1.17 s | 1.13 s | 0.46 s | 0.42 s | 1.0x | 0.72x |
| Cluster, 12 shards, in-process | 1.67 s | 1.57 s | 0.50 s | 0.50 s | 1.0x | 0.54x |
| Cluster, 3 shard processes | 0.79 s | 0.77 s | 0.45 s | 0.46 s | 1.0x | 0.91x |
| Cluster, 6 shard processes | 0.79 s | **0.78 s** | 0.49 s | **0.46 s** | 1.0x | 0.90x |

One timing each (nanoseconds per row, on 1,800,000 rows of numbers or 450,000 of text); the timer counts whole
milliseconds, about 0.5 ns per row of numbers:

| Operation | Before | After |
| --- | ---: | ---: |
| one comparison, half the rows kept | 7 | 4 |
| one comparison, 1 row in 50 kept | 1 | 2 |
| four clauses, the shape of TPC-H Q6 | 11 | 6 |
| strings `like "*special*requests*"` | 200 | 127 |
| strings `like "forest*"` | 142 | 89 |
| strings `like "*green*"` | 216 | 107 |
| symbols `like`, 150 distinct | 84 | 31 |
| symbols `like`, all distinct | 71 | 22 |

A hand-written substring search for patterns whose only wildcard is `*` was tried and dropped: it was slower than the
regular expression engine on `"*green*"`.

### Typed join keys, and queries encoded once

* **Joins** ([joins.rs](../src/engine/joins.rs)) number the keys of both sides together, with the same typed code as
  grouping, instead of building a byte key in memory for every row. A key column with an attribute is still looked up in
  its index when there are fewer than a quarter as many rows to look up as it has keys, or when it is a general list.
* **The control node** encodes a query once for all shards, and unpacks a reply of more than 16,384 cells on another
  thread ([client.rs](../crates/parallel/control/src/client.rs)).

From `2d8e4ee` to `930628b`, one run each:

| Configuration | TPC-H before | after | TPC-DS before | after | Both suites: gain | After, against single node |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Single node | 1.05 s | **0.96 s** | 0.35 s | **0.29 s** | 1.1x | 1.00x |
| Cluster, 1 shard, in-process | 1.52 s | 1.41 s | 0.60 s | 0.58 s | 1.1x | 0.63x |
| Cluster, 3 shards, in-process | 1.11 s | 1.01 s | 0.50 s | 0.45 s | 1.1x | 0.85x |
| Cluster, 6 shards, in-process | 1.28 s | 1.13 s | 0.51 s | 0.45 s | 1.1x | 0.79x |
| Cluster, 12 shards, in-process | 1.93 s | 1.69 s | 0.59 s | 0.49 s | 1.2x | 0.57x |
| Cluster, 3 shard processes | 0.92 s | 0.79 s | 0.54 s | 0.48 s | 1.2x | 0.98x |
| Cluster, 6 shard processes | 0.90 s | **0.78 s** | 0.53 s | **0.54 s** | 1.1x | 0.94x |

One timing each, on 1,800,000 rows (nanoseconds per row):

| Operation | Before | After |
| --- | ---: | ---: |
| `lj` to a 450,000-row result of `by`, keys at random | 251 | 27 |
| the same, keys in order | 70 | 27 |
| `lj` to a 450,000-row `xkey` table, keys at random | 407 | 26 |
| the same, keys in order | 218 | 23 |
| `ij` to a 450,000-row `xkey` table | 423 | 42 |
| `lj` on two key columns, 1,800,000-row table | 919 | 69 |
| `lj` to a 25-row result of `by` | 33 | 19 |
| `lj` to a 25-row `xkey` table | 110 | 23 |

Unpacking replies on other threads, against the same build unpacking them one at a time (six shards in one process,
milliseconds, averages of 40 requests in one run):

| Reply | One at a time | On other threads |
| --- | ---: | ---: |
| 600,000 rows of 4 number columns | 68.5 | 65.2 |
| 60,000 rows of 4 number columns | 7.1 | 6.1 |
| 200,000 rows with a string column | 85.9 | 70.6 |
| 20,000 rows with a string column | 5.6 | 5.5 |
| 1,000 groups from each shard | 3.7 | 3.8 |

With one shard, using other threads ranged from 13% faster to 8% slower.

### Slot tables for narrow ranges, and merges by column

* **`in`, grouping and `distinct`** now find integers, temporals, characters and symbols whose values span a narrow
  range in a table with one slot per value, instead of hashing them ([ops.rs](../src/engine/ops.rs)). The table has at
  most four slots per row (plus 256). Wider ranges, including any column containing integer nulls beside ordinary
  values, are hashed as before, as are floats.
* **The control node** groups the shards' partial results with the engine's typed grouping, aggregates them by column,
  and sorts merged keys with the typed sorts ([exec.rs](../crates/parallel/control/src/exec.rs),
  [merge.rs](../crates/parallel/control/src/merge.rs)).

From `404420b` to `2d8e4ee`, one run each:

| Configuration | TPC-H before | after | TPC-DS before | after | Both suites: gain | After, against single node |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Single node | 1.66 s | **1.07 s** | 0.60 s | **0.38 s** | 1.6x | 1.00x |
| Cluster, 1 shard, in-process | 2.19 s | 1.58 s | 0.85 s | 0.63 s | 1.4x | 0.65x |
| Cluster, 3 shards, in-process | 1.43 s | 1.17 s | 0.66 s | 0.52 s | 1.2x | 0.85x |
| Cluster, 6 shards, in-process | 1.56 s | 1.29 s | 0.66 s | 0.50 s | 1.2x | 0.81x |
| Cluster, 12 shards, in-process | 2.11 s | 1.82 s | 0.74 s | 0.58 s | 1.2x | 0.60x |
| Cluster, 3 shard processes | 1.23 s | 0.95 s | 0.67 s | 0.55 s | 1.3x | 0.97x |
| Cluster, 6 shard processes | 1.14 s | **0.91 s** | 0.68 s | **0.56 s** | 1.2x | 0.99x |

One timing each, on 1,800,000 rows (nanoseconds per row):

| Operation | Before | After |
| --- | ---: | ---: |
| long `in` 10 longs | 14 | 2 |
| long `in` 100,000 longs, narrow range | 24 | 3 |
| long `in` 100,000 longs, wide range | 24 | 24 |
| group by two symbols | 46 | 14 |
| group by long, 450,000 groups | 192 | 84 |
| group by date and symbol | 57 | 18 |
| `distinct`, 450,000 longs | 112 | 12 |

Merging on six shards in one process (milliseconds, averages of 5 requests in one run; the "after" figures also gain
from the faster grouping on the shards):

| Query | Single node before / after | Cluster before / after |
| --- | ---: | ---: |
| `sum ... by`, about 95,000 groups, two-phase | 40 / 24 | 146 / 43 |
| `sum ... by` the distribution column, 100,000 groups | 19 / 11 | 12 / 9 |

### Aggregates are computed for all groups at once

`select ... by` and `exec ... by` used to copy each group's rows and evaluate every column expression on the copy. Now a
column made of aggregates (`sum`, `count`, `avg`, `min`, `max`, `first`, `last`, `med`, `prd`, `var`, `dev`, `svar`,
`sdev`, `wsum`, `wavg`), combined with item-by-item verbs and constants, is computed for all groups together
([qsql.rs](../src/engine/qsql.rs)). Each aggregate's argument is evaluated once over all rows, and each group then
aggregates its own values. The argument must depend on its own row only (columns, `i`, temporal fields, item-by-item
verbs, `in`, `within`), possibly under `distinct`. Other columns, and any that signal an error, are still evaluated
group by group. Groups are also found and sorted faster.

From `77c9682` to `3c00f98`, medians of five runs:

| Configuration | TPC-H before | after | TPC-DS before | after | Both suites: gain | After, against single node |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Single node | 2.97 s | **1.62 s** | 1.16 s | **0.58 s** | 1.9x | 1.00x |
| Cluster, 1 shard, in-process | 3.43 s | 2.10 s | 1.43 s | 0.91 s | 1.6x | 0.73x |
| Cluster, 3 shards, in-process | 1.98 s | 1.40 s | 0.97 s | 0.63 s | 1.5x | 1.09x |
| Cluster, 6 shards, in-process | 1.79 s | 1.42 s | 0.90 s | 0.63 s | 1.3x | 1.08x |
| Cluster, 12 shards, in-process | 2.41 s | 1.97 s | 0.92 s | 0.70 s | 1.2x | 0.82x |
| Cluster, 3 shard processes | 1.74 s | 1.20 s | 0.94 s | 0.67 s | 1.4x | 1.18x |
| Cluster, 6 shard processes | 1.46 s | **1.09 s** | 0.90 s | **0.66 s** | 1.3x | 1.26x |

Milliseconds on 1,800,786 rows (median of three, five repetitions each):

| `by` query | Groups | Before | After |
| --- | ---: | ---: | ---: |
| `sum x` | 440,000 | 953 | 376 |
| `sum (x * 1 - d) - y * q` | 440,000 | 1843 | 400 |
| `sum x, avg y, min d, count i, first f` | 440,000 | 2016 | 797 |
| `(sum x * f = `A) % sum x` | 440,000 | 1470 | 471 |
| `count distinct f` | 440,000 | 1196 | 617 |
| `sum x`, two keys | 990,000 | 2500 | 904 |
| `sum x`, symbol key | 20,000 | 164 | 95 |
| `sum x, avg y, count i` | 3 | 100 | 64 |
| `sums x` (not an aggregate) | 440,000 | 1024 | 815 |

## First change: columns, operators and casts

From `a06fb4b` to `77c9682`:

| Configuration | TPC-H before | after | TPC-DS before | after | Both suites: gain | After, against single node |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Single node | 9.76 s | **3.01 s** | 2.71 s | **1.18 s** | 3.0x | 1.00x |
| Cluster, 1 shard, in-process | 10.04 s | 3.66 s | 2.95 s | 1.48 s | 2.5x | 0.82x |
| Cluster, 3 shards, in-process | 4.94 s | 1.98 s | 1.70 s | 0.95 s | 2.3x | 1.43x |
| Cluster, 6 shards, in-process | 4.15 s | 1.77 s | 1.53 s | 0.92 s | 2.1x | 1.55x |
| Cluster, 12 shards, in-process | 4.32 s | 2.46 s | 1.42 s | 0.92 s | 1.7x | 1.24x |
| Cluster, 3 shard processes | 4.64 s | 1.71 s | 1.76 s | 0.96 s | 2.4x | 1.57x |
| Cluster, 6 shard processes | 3.59 s | **1.46 s** | 1.48 s | **0.92 s** | 2.1x | 1.76x |

* **Queries copy only the columns they read.** `where` used to copy every column of the kept rows, for each clause after
  the first and again for the result, and grouping copied them again for each group. A query that can name columns at
  run time (through `value`, `get`, `eval`, `reval`, `system`, a view or a variable holding a verb) still sees them all.
* **Typed loops instead of a value per row** ([ops.rs](../src/engine/ops.rs)): comparisons, `within` and float
  arithmetic run over typed vectors; `in`, grouping and `distinct` compare fixed-width values as bits.
* **Constant casts are pushed down.** The control node computes casts such as `` `$"Brand#23" `` while planning
  ([plan.rs](../crates/parallel/control/src/plan.rs)), so such filters run on the shards and can route like literals.
  TPC-H Q8, Q16, Q17 and Q19 no longer gather any table.

Nanoseconds per row on 1,800,786 rows (median of three, ten repetitions each):

| Operation | Before | After |
| --- | ---: | ---: |
| long `<` long | 0.7 | 0.9 |
| symbol `=` symbol | 1.5 | 0.3 |
| date `>=` date | 27 | 0.9 |
| date `within` | 11 | 2.1 |
| float `<` float | 12 | 1.4 |
| float `<` long | 43 | 1.4 |
| char `=` char | 25 | 0.8 |
| symbol `in` two symbols | 60 | 4.7 |
| long `-` float | 30 | 1.9 |
| `count i` with a `where` that keeps every row | 88 | 8.9 |
| `sum ... by`, 3 groups | 206 | 36 |
| `sum ... by`, 450,000 groups | 796 | 255 |

## Per query (milliseconds)

Single runs. Cluster columns other than "6 proc before" are after the latest change. Each gain is before divided by
after.

### TPC-H

| Query | Single before | Single after | Gain | 1 in-proc | 3 in-proc | 6 in-proc | 12 in-proc | 3 proc | 6 proc before | 6 proc after | Gain |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 128 | 134 | 1.0x | 140 | 67 | 56 | 61 | 65 | 55 | 50 | 1.1x |
| Q2 | 3 | 3 | 1.0x | 7 | 7 | 9 | 13 | 6 | 6 | 7 | 0.9x |
| Q3 | 28 | 26 | 1.1x | 44 | 30 | 43 | 76 | 21 | 24 | 21 | 1.1x |
| Q4 | 14 | 14 | 1.0x | 23 | 18 | 25 | 41 | 15 | 18 | 15 | 1.2x |
| Q5 | 16 | 17 | 0.9x | 31 | 26 | 39 | 62 | 18 | 23 | 20 | 1.1x |
| Q6 | 15 | 14 | 1.1x | 16 | 7 | 7 | 11 | 7 | 6 | 6 | 1.0x |
| Q7 | 23 | 27 | 0.9x | 39 | 31 | 41 | 70 | 22 | 26 | 26 | 1.0x |
| Q8 | 16 | 16 | 1.0x | 29 | 24 | 38 | 60 | 17 | 22 | 20 | 1.1x |
| Q9 | 158 | 158 | 1.0x | 258 | 212 | 231 | 314 | 156 | 173 | 176 | 1.0x |
| Q10 | 46 | 45 | 1.0x | 126 | 98 | 130 | 182 | 79 | 89 | 86 | 1.0x |
| Q11 | 3 | 3 | 1.0x | 5 | 5 | 6 | 6 | 3 | 3 | 3 | 1.0x |
| Q12 | 39 | 39 | 1.0x | 48 | 23 | 25 | 41 | 23 | 22 | 19 | 1.2x |
| Q13 | 59 | 59 | 1.0x | 64 | 42 | 49 | 88 | 36 | 34 | 31 | 1.1x |
| Q14 | 10 | 10 | 1.0x | 13 | 10 | 13 | 16 | 6 | 6 | 6 | 1.0x |
| Q15 | 10 | 10 | 1.0x | 16 | 13 | 18 | 31 | 10 | 9 | 9 | 1.0x |
| Q16 | 18 | 19 | 0.9x | 27 | 32 | 40 | 52 | 21 | 21 | 21 | 1.0x |
| Q17 | 7 | 6 | 1.2x | 11 | 7 | 7 | 8 | 6 | 7 | 6 | 1.2x |
| Q18 | 108 | 111 | 1.0x | 162 | 103 | 111 | 134 | 74 | 102 | 76 | 1.3x |
| Q19 | 13 | 12 | 1.1x | 15 | 9 | 10 | 14 | 8 | 7 | 7 | 1.0x |
| Q20 | 21 | 21 | 1.0x | 23 | 13 | 12 | 20 | 11 | 11 | 10 | 1.1x |
| Q21 | 73 | 73 | 1.0x | 91 | 66 | 69 | 108 | 48 | 52 | 46 | 1.1x |
| Q22 | 32 | 31 | 1.0x | 61 | 83 | 96 | 133 | 58 | 67 | 68 | 1.0x |

### TPC-DS subset

| Query | Single before | Single after | Gain | 1 in-proc | 3 in-proc | 6 in-proc | 12 in-proc | 3 proc | 6 proc before | 6 proc after | Gain |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 7 | 7 | 1.0x | 31 | 13 | 14 | 15 | 14 | 15 | 16 | 0.9x |
| Q3 | 3 | 2 | 1.5x | 5 | 4 | 4 | 5 | 5 | 4 | 5 | 0.8x |
| Q6 | 6 | 7 | 0.9x | 18 | 15 | 15 | 16 | 16 | 15 | 16 | 0.9x |
| Q7 | 5 | 5 | 1.0x | 10 | 8 | 7 | 8 | 10 | 8 | 8 | 1.0x |
| Q12 | 2 | 3 | 0.7x | 7 | 6 | 6 | 7 | 6 | 6 | 6 | 1.0x |
| Q15 | 7 | 5 | 1.4x | 14 | 13 | 13 | 15 | 15 | 29 | 14 | 2.1x |
| Q19 | 6 | 5 | 1.2x | 17 | 14 | 18 | 14 | 15 | 15 | 15 | 1.0x |
| Q20 | 2 | 2 | 1.0x | 10 | 5 | 5 | 6 | 5 | 6 | 5 | 1.2x |
| Q22 | 15 | 16 | 0.9x | 47 | 47 | 55 | 83 | 71 | 65 | 65 | 1.0x |
| Q26 | 2 | 3 | 0.7x | 9 | 6 | 6 | 6 | 6 | 6 | 6 | 1.0x |
| Q27 | 6 | 6 | 1.0x | 16 | 15 | 16 | 21 | 17 | 18 | 18 | 1.0x |
| Q36 | 9 | 10 | 0.9x | 21 | 23 | 26 | 42 | 25 | 29 | 28 | 1.0x |
| Q38 | 65 | 43 | 1.5x | 68 | 53 | 51 | 52 | 81 | 78 | 53 | 1.5x |
| Q42 | 2 | 2 | 1.0x | 4 | 3 | 3 | 3 | 3 | 3 | 3 | 1.0x |
| Q43 | 9 | 9 | 1.0x | 12 | 10 | 8 | 11 | 10 | 9 | 9 | 1.0x |
| Q50 | 30 | 31 | 1.0x | 41 | 25 | 21 | 22 | 27 | 24 | 27 | 0.9x |
| Q52 | 2 | 2 | 1.0x | 3 | 3 | 3 | 3 | 3 | 3 | 3 | 1.0x |
| Q55 | 2 | 2 | 1.0x | 4 | 2 | 3 | 4 | 3 | 3 | 3 | 1.0x |
| Q69 | 4 | 5 | 0.8x | 13 | 8 | 8 | 10 | 9 | 9 | 8 | 1.1x |
| Q87 | 57 | 44 | 1.3x | 70 | 54 | 53 | 55 | 64 | 67 | 55 | 1.2x |
| Q96 | 2 | 2 | 1.0x | 3 | 3 | 2 | 2 | 3 | 2 | 3 | 0.7x |
| Q98 | 6 | 6 | 1.0x | 10 | 9 | 8 | 8 | 9 | 8 | 8 | 1.0x |
| Q11 | 30 | 32 | 0.9x | 47 | 31 | 33 | 37 | 39 | 36 | 38 | 0.9x |
| Q51 | 1 | 1 | 1.0x | 2 | 2 | 2 | 2 | 2 | 2 | 2 | 1.0x |

## Where the time goes

Temporary timers in a copy of the source, one run each. Neither profile includes the latest change.

### Single node

| Work | TPC-H, 0.84 s (0.94 s) | TPC-DS, 0.29 s (0.29 s) |
| --- | ---: | ---: |
| Other `where` work (comparisons, `like`, copying kept rows) | 23% (32%) | 8% (9%) |
| Aggregating, group by group or all at once | 21% (18%) | 26% (26%) |
| Finding groups | 16% (14%) | 15% (15%) |
| `in` | 12% (11%) | 12% (12%) |
| Joins | 6% (5%) | 7% (7%) |
| Everything else | 22% (20%) | 32% (31%) |

Figures in parentheses are from before the filtering change. On TPC-H, `like` fell from 115 to 63 ms and turning
results into row numbers from 99 to 50 ms. Copying the kept rows for the next clause takes 40 ms; a different copy loop
made no measurable difference and was not kept.

### Cluster

From the profile of the join change; the filtering change was not profiled on the cluster.

| Time (ms) | TPC-H before | after | TPC-DS before | after |
| --- | ---: | ---: | ---: | ---: |
| Single node, same run | 1106 | 1011 | 325 | 262 |
| **Cluster** | **1287** | **1180** | **502** | **439** |
| Slowest shard of each request: decoding it, running it, packing the result | 611 | 624 | 124 | 112 |
| Rest of each request: transport and unpacking; all of a load or a shuffle | 273 | 243 | 147 | 151 |
| Control node: merging shard results | 135 | 136 | 38 | 38 |
| Control node: running query parts itself (joins, grouping, `distinct`) | 206 | 110 | 152 | 94 |
| Control node: parsing, planning, redistributing assigned tables | 13 | 13 | 27 | 28 |
| Not timed | 48 | 55 | 14 | 16 |

* **Encoding requests** fell from 51 to 5 ms on TPC-H.
* **Transport and unpacking** remain the largest cost after the shards' own work.
* **Merging** takes 136 ms on TPC-H: mostly merging by key and putting rows back in order.
* **Assigned tables travel twice.** A table assigned to a variable in a multi-statement query is sent to the shards, and
  later statements fetch it back (DS Q22 and Q36).
* **TPC-H Q22** is slower on the cluster than on the single node: `` `$2#'c_phone `` is not pushed down, so `customer`
  is gathered. (It is pushed down [since](#row-wise-verbs-on-the-shards), which did not make Q22 faster.)

## Recommended next steps

None of the gains has been measured.

1. Profile aggregation, now the largest part of TPC-DS and close to `where` on TPC-H.
2. Profile the control node's merging by key and ordering of rows.

(A third step, having the shards do `distinct` themselves, has been [carried out](#distinct-on-the-shards).)

Keeping intermediate tables on the control node was considered and **decided against** on 2026-11-27: assigned tables
stay on the shards. The statements after the main aggregation took about 41 ms in TPC-DS Q22 and 12 ms in Q36 on six
shards (one run, on battery), their own computation included, so the saving would be less, and it would change where
assigned tables live.

## Cost of TLS between nodes

Measured after mutual TLS was added: six shards in one process on one machine, one run each, with everything else as above.

| | Unprotected | Mutual TLS |
| --- | ---: | ---: |
| TPC-H, load | 4.17 s | 4.20 s |
| TPC-H, 22 queries | 1.08 s | 1.07 s |
| TPC-DS, load | 0.78 s | 0.77 s |
| TPC-DS, 24 queries | 0.39 s | 0.39 s |

No difference was measurable. A network between machines was not tested.

## Not measured

Durability (`--durable`, `--data`), replicated shards, client TLS, more than one machine, concurrent load, and any comparison
with another database.

## Reproducing

```
cargo build --release --example tpc
cargo build --release -p kix-control --examples
cargo build --release -p kix-storage --bin kix-shard
target/release/examples/tpc --sf 0.3
target/release/examples/tpch_cluster --sf 0.3 --shards 6
target/release/examples/tpcds_cluster --sf 0.3 --shards 6
```

For shard processes, start `kix-shard --id N --listen 127.0.0.1:PORT --insecure` for each shard (the benchmark
programs connect without TLS), list them in a file such as
`{"shards":[{"id":0,"addr":"127.0.0.1:52050"}]}`, and pass `--config FILE` to the cluster program. Restart the shards
between runs. With `PLAN_ALL=1` set, the cluster programs print the plan of every statement.
