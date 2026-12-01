# v0.1 against v0.4: TPC-H and TPC-DS at scale factor 0.5

Measured 2026-12-01 on one machine on mains power: **one run each**, the two versions of each program back to back.

## What was compared

* **v0.1** is commit `a06fb4b` (2026-11-24). No tag has that name; it is the first commit with these benchmarks, and
  gives its version as 0.1.0. **v0.4** is the tag of that name (`4624cc4`).
* The [benchmarks](benchmarks.md) are the project's own, modeled on TPC-H (22 queries) and a TPC-DS subset (24
  queries). They are not audited TPC results. The data generators and the queries are the same in both versions. The
  programs differ only in that v0.4's use the mimalloc allocator, which counts here as part of the version (its share
  was not measured), and in one renamed call that writes values other than floating-point numbers as text.
* The machine has 12 logical processors and 31 GB. **Windows** is Windows 11 with rustc 1.95.0. **Linux** is Ubuntu
  24.04 under WSL 2 on the same machine, with 15 GB and rustc 1.99.1. Compare versions within a system: the two systems
  differ in compiler and virtualization as well.
* The setups are a single node (`tpc`) and 1, 3, 6 and 12 shard nodes (`tpch_cluster`, `tpcds_cluster`). The shards run
  in one process, talk over loopback and share the machine's processors.

## Correctness

No run of either version reported a problem. Each cluster run compares every answer with that of a single engine, and
the programs recompute selected answers from the generated rows. The whole answers of the two versions on a single node
were also compared (Windows): 43 of the 46 are identical, and TPC-H Q1 and Q9 and TPC-DS Q43 differ only in the last
digits of floating-point sums.

## Reading the numbers

* In every setup and on both systems, no query took both 5 ms and 20% longer in v0.4.
* Many v0.4 times are a few milliseconds, where one run varies much. The same TPC-H queries on a single Windows engine,
  which five of the programs run, totalled from 0.35 to 0.62 s in v0.4. Take the ratio for one query, and totals within
  a factor of about two, as rough. A time under 1 ms counts as 1 ms in a ratio.
* **Linux single-node TPC-DS is out of line in v0.4.** It took 0.61 s in `tpc`, which runs it after TPC-H in the same
  process, but 0.24 to 0.28 s on the single engine inside each of the four `tpcds_cluster` runs (v0.1: 3.04 s, and 3.08
  to 3.14 s). Its loading also took longer. The cause was not looked into. Against those four runs, v0.4 is about 12
  times as fast as v0.1 there, not 5.
* **At this scale shards on one machine no longer pay.** In every v0.4 cluster run, the single engine in the same
  program ran the queries sooner than the shards did. In v0.1, 3 or more shards beat the single engine.

## Cumulative query time

The sum of the queries, in seconds; loading is not in it.

| Setup | Queries | Windows v0.1 | Windows v0.4 | Windows times faster | Linux v0.1 | Linux v0.4 | Linux times faster |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| single node | TPC-H | 15.973 | 0.353 | 45.2× | 17.418 | 0.811 | 21.5× |
| single node | TPC-DS | 4.648 | 0.181 | 25.7× | 3.039 | 0.608 | 5.0× |
| single node | both | 20.621 | 0.534 | 38.6× | 20.457 | 1.419 | 14.4× |
| 1 shard | TPC-H | 17.338 | 0.669 | 25.9× | 14.172 | 1.076 | 13.2× |
| 1 shard | TPC-DS | 4.766 | 0.323 | 14.8× | 3.690 | 0.525 | 7.0× |
| 1 shard | both | 22.104 | 0.992 | 22.3× | 17.862 | 1.601 | 11.2× |
| 3 shards | TPC-H | 10.965 | 0.987 | 11.1× | 7.605 | 0.860 | 8.8× |
| 3 shards | TPC-DS | 3.301 | 0.357 | 9.2× | 2.017 | 0.475 | 4.2× |
| 3 shards | both | 14.266 | 1.344 | 10.6× | 9.622 | 1.335 | 7.2× |
| 6 shards | TPC-H | 8.092 | 0.907 | 8.9× | 5.758 | 0.830 | 6.9× |
| 6 shards | TPC-DS | 2.404 | 0.379 | 6.3× | 1.811 | 0.497 | 3.6× |
| 6 shards | both | 10.496 | 1.286 | 8.2× | 7.569 | 1.327 | 5.7× |
| 12 shards | TPC-H | 8.034 | 0.746 | 10.8× | 5.611 | 0.844 | 6.6× |
| 12 shards | TPC-DS | 2.184 | 0.464 | 4.7× | 1.746 | 0.549 | 3.2× |
| 12 shards | both | 10.218 | 1.210 | 8.4× | 7.357 | 1.393 | 5.3× |
| **all five** | both | **77.705** | **5.366** | **14.5×** | **62.867** | **7.075** | **8.9×** |

## A typical query

The geometric mean of each query's "times faster", so that a long query counts no more than a short one.

| Setup | Windows TPC-H | Windows TPC-DS | Windows both | Linux TPC-H | Linux TPC-DS | Linux both |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| single node | 39.7× | 29.2× | 33.8× | 18.8× | 4.8× | 9.2× |
| 1 shard | 24.2× | 13.7× | 17.9× | 11.7× | 5.7× | 8.0× |
| 3 shards | 11.2× | 8.4× | 9.6× | 8.1× | 3.6× | 5.3× |
| 6 shards | 9.1× | 5.7× | 7.2× | 6.9× | 3.1× | 4.6× |
| 12 shards | 12.0× | 4.3× | 7.0× | 6.8× | 2.9× | 4.3× |

## Loading

Seconds to generate and load the data (single node), or to copy it to the shards through the control node.

| Setup | Queries | Windows v0.1 | Windows v0.4 | Windows times faster | Linux v0.1 | Linux v0.4 | Linux times faster |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| single node | TPC-H | 5.32 | 3.17 | 1.68× | 6.26 | 3.82 | 1.64× |
| single node | TPC-DS | 0.49 | 0.33 | 1.48× | 0.39 | 0.85 | 0.46× |
| 1 shard | TPC-H | 24.66 | 1.94 | 12.7× | 22.66 | 2.16 | 10.5× |
| 1 shard | TPC-DS | 2.17 | 0.53 | 4.1× | 1.86 | 0.82 | 2.3× |
| 3 shards | TPC-H | 13.07 | 1.81 | 7.2× | 10.14 | 2.05 | 4.9× |
| 3 shards | TPC-DS | 1.60 | 0.54 | 3.0× | 1.36 | 0.78 | 1.74× |
| 6 shards | TPC-H | 10.08 | 1.77 | 5.7× | 7.19 | 2.06 | 3.5× |
| 6 shards | TPC-DS | 1.46 | 0.51 | 2.9× | 0.96 | 0.81 | 1.19× |
| 12 shards | TPC-H | 9.01 | 1.73 | 5.2× | 6.55 | 1.83 | 3.6× |
| 12 shards | TPC-DS | 1.23 | 0.61 | 2.0× | 1.06 | 1.03 | 1.03× |

## Queries slower in v0.4

Those that take at least 5 ms and 20% longer.

None.

## Each query on a single node

Milliseconds.

### TPC-H, single node

| Query | Rows | Windows v0.1 | Windows v0.4 | Windows times faster | Linux v0.1 | Linux v0.4 | Linux times faster |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 pricing summary | 4 | 1488 | 46 | 32.3× | 2536 | 88 | 28.8× |
| Q2 minimum cost supplier | 100 | 42 | 3 | 14.0× | 30 | 7 | 4.3× |
| Q3 shipping priority | 10 | 728 | 12 | 60.7× | 1032 | 27 | 38.2× |
| Q4 order priority checking | 5 | 394 | 7 | 56.3× | 380 | 17 | 22.4× |
| Q5 local supplier volume | 5 | 469 | 10 | 46.9× | 398 | 20 | 19.9× |
| Q6 forecasting revenue change | 1 | 454 | 12 | 37.8× | 768 | 21 | 36.6× |
| Q7 volume shipping | 4 | 494 | 14 | 35.3× | 581 | 32 | 18.2× |
| Q8 national market share | 2 | 414 | 8 | 51.8× | 375 | 19 | 19.7× |
| Q9 product type profit | 175 | 2692 | 45 | 59.8× | 2732 | 87 | 31.4× |
| Q10 returned item reporting | 20 | 788 | 17 | 46.4× | 813 | 30 | 27.1× |
| Q11 important stock | 425 | 51 | 2 | 25.5× | 58 | 4 | 14.5× |
| Q12 shipping modes | 2 | 943 | 23 | 41.0× | 770 | 55 | 14.0× |
| Q13 customer distribution | 33 | 668 | 27 | 24.7× | 726 | 31 | 23.4× |
| Q14 promotion effect | 1 | 306 | 6 | 51.0× | 423 | 12 | 35.2× |
| Q15 top supplier | 1 | 334 | 7 | 47.7× | 453 | 13 | 34.8× |
| Q16 parts/supplier relationship | 11524 | 180 | 18 | 10.0× | 154 | 24 | 6.4× |
| Q17 small-quantity-order revenue | 1 | 184 | 2 | 92.0× | 125 | 4 | 31.2× |
| Q18 large volume customer | 38 | 2989 | 37 | 80.8× | 2502 | 53 | 47.2× |
| Q19 discounted revenue | 1 | 296 | 9 | 32.9× | 218 | 66 | 3.3× |
| Q20 potential part promotion | 175 | 485 | 11 | 44.1× | 885 | 43 | 20.6× |
| Q21 suppliers who kept orders waiting | 100 | 1288 | 29 | 44.4× | 1096 | 132 | 8.3× |
| Q22 global sales opportunity | 7 | 286 | 8 | 35.8× | 363 | 26 | 14.0× |

### TPC-DS, single node

| Query | Rows | Windows v0.1 | Windows v0.4 | Windows times faster | Linux v0.1 | Linux v0.4 | Linux times faster |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 customers returning more than average | 100 | 117 | 4 | 29.2× | 74 | 7 | 10.6× |
| Q3 brand sales for a manufacturer | 100 | 63 | 2 | 31.5× | 43 | 11 | 3.9× |
| Q6 states with expensive items | 12 | 148 | 3 | 49.3× | 92 | 46 | 2.0× |
| Q7 promotion averages | 100 | 118 | 3 | 39.3× | 77 | 19 | 4.1× |
| Q12 web revenue ratio per class | 100 | 35 | 2 | 17.5× | 22 | 8 | 2.8× |
| Q15 catalog sales by zip | 100 | 259 | 4 | 64.8× | 73 | 14 | 5.2× |
| Q19 brand sales outside the zip | 90 | 141 | 2 | 70.5× | 89 | 9 | 9.9× |
| Q20 catalog revenue ratio per class | 100 | 40 | 2 | 20.0× | 27 | 8 | 3.4× |
| Q22 inventory rollup | 100 | 209 | 10 | 20.9× | 124 | 43 | 2.9× |
| Q26 catalog promotion averages | 100 | 58 | 2 | 29.0× | 36 | 8 | 4.5× |
| Q27 state rollup with grouping | 100 | 121 | 5 | 24.2× | 81 | 17 | 4.8× |
| Q36 gross margin rank within parent | 61 | 217 | 8 | 27.1× | 150 | 19 | 7.9× |
| Q38 customers buying on all channels | 1 | 653 | 56 | 11.7× | 418 | 89 | 4.7× |
| Q42 category sales for a manager | 10 | 57 | 2 | 28.5× | 40 | 8 | 5.0× |
| Q43 store sales by weekday | 12 | 159 | 5 | 31.8× | 135 | 35 | 3.9× |
| Q50 return latency buckets | 12 | 519 | 21 | 24.7× | 374 | 109 | 3.4× |
| Q52 brand sales for a manager | 90 | 59 | 2 | 29.5× | 39 | 5 | 7.8× |
| Q55 brand sales for manager 28 | 90 | 58 | 1 | 58.0× | 38 | 7 | 5.4× |
| Q69 store-only customers | 70 | 123 | 4 | 30.8× | 89 | 22 | 4.0× |
| Q87 store-only buyers (EXCEPT) | 1 | 621 | 21 | 29.6× | 410 | 63 | 6.5× |
| Q96 evening shoppers with 7 dependents | 1 | 63 | 1 | 63.0× | 41 | 4 | 10.2× |
| Q98 store revenue ratio per class | 2851 | 90 | 4 | 22.5× | 60 | 10 | 6.0× |
| Q11 year-over-year growth by channel | 100 | 715 | 16 | 44.7× | 503 | 43 | 11.7× |
| Q51 cumulative sales window | 100 | 5 | 1 | 5.0× | 4 | 4 | 1.00× |

## Each query on a cluster

Milliseconds, v0.1 → v0.4.

### TPC-H, Windows

| Query | 1 shard | 3 shards | 6 shards | 12 shards |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 1596 → 51 | 835 → 48 | 536 → 44 | 510 → 42 |
| Q2 | 42 → 6 | 34 → 6 | 26 → 6 | 28 → 7 |
| Q3 | 737 → 32 | 472 → 26 | 352 → 26 | 387 → 50 |
| Q4 | 416 → 15 | 273 → 20 | 201 → 21 | 212 → 15 |
| Q5 | 503 → 22 | 302 → 28 | 234 → 22 | 264 → 23 |
| Q6 | 466 → 13 | 255 → 16 | 182 → 8 | 191 → 7 |
| Q7 | 524 → 28 | 356 → 35 | 259 → 30 | 272 → 54 |
| Q8 | 489 → 20 | 355 → 21 | 240 → 38 | 255 → 24 |
| Q9 | 3231 → 146 | 1935 → 128 | 1516 → 144 | 1367 → 179 |
| Q10 | 974 → 49 | 635 → 62 | 498 → 45 | 532 → 50 |
| Q11 | 59 → 3 | 33 → 4 | 27 → 3 | 23 → 4 |
| Q12 | 1005 → 28 | 568 → 27 | 380 → 23 | 383 → 26 |
| Q13 | 664 → 34 | 540 → 137 | 465 → 65 | 498 → 34 |
| Q14 | 286 → 16 | 166 → 16 | 131 → 19 | 130 → 8 |
| Q15 | 355 → 10 | 217 → 16 | 168 → 14 | 204 → 9 |
| Q16 | 209 → 22 | 188 → 59 | 197 → 53 | 214 → 26 |
| Q17 | 255 → 7 | 160 → 8 | 101 → 8 | 84 → 5 |
| Q18 | 2954 → 81 | 1848 → 125 | 1040 → 136 | 762 → 74 |
| Q19 | 524 → 11 | 423 → 21 | 389 → 22 | 555 → 9 |
| Q20 | 488 → 14 | 261 → 24 | 196 → 45 | 193 → 12 |
| Q21 | 1290 → 50 | 766 → 118 | 563 → 83 | 546 → 53 |
| Q22 | 271 → 11 | 343 → 42 | 391 → 52 | 424 → 35 |
| **total** | **17338 → 669** | **10965 → 987** | **8092 → 907** | **8034 → 746** |

### TPC-H, Linux

| Query | 1 shard | 3 shards | 6 shards | 12 shards |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 1531 → 92 | 645 → 72 | 375 → 77 | 328 → 52 |
| Q2 | 34 → 12 | 19 → 8 | 18 → 8 | 20 → 9 |
| Q3 | 611 → 54 | 313 → 35 | 214 → 38 | 232 → 42 |
| Q4 | 295 → 29 | 182 → 26 | 185 → 18 | 133 → 18 |
| Q5 | 327 → 51 | 170 → 35 | 146 → 29 | 132 → 30 |
| Q6 | 547 → 32 | 200 → 17 | 155 → 9 | 128 → 11 |
| Q7 | 396 → 57 | 199 → 46 | 155 → 44 | 175 → 41 |
| Q8 | 333 → 41 | 175 → 29 | 134 → 42 | 137 → 30 |
| Q9 | 2295 → 191 | 1481 → 181 | 1217 → 190 | 1070 → 219 |
| Q10 | 850 → 66 | 629 → 56 | 415 → 51 | 430 → 55 |
| Q11 | 38 → 7 | 19 → 6 | 13 → 4 | 13 → 5 |
| Q12 | 736 → 55 | 391 → 45 | 258 → 33 | 231 → 29 |
| Q13 | 542 → 36 | 361 → 34 | 356 → 36 | 397 → 38 |
| Q14 | 346 → 16 | 146 → 10 | 101 → 10 | 103 → 8 |
| Q15 | 388 → 17 | 177 → 18 | 121 → 11 | 129 → 10 |
| Q16 | 153 → 32 | 112 → 26 | 108 → 24 | 112 → 23 |
| Q17 | 155 → 9 | 79 → 7 | 60 → 6 | 58 → 8 |
| Q18 | 2228 → 126 | 1031 → 90 | 661 → 80 | 631 → 85 |
| Q19 | 312 → 32 | 233 → 15 | 205 → 18 | 215 → 11 |
| Q20 | 713 → 32 | 207 → 21 | 158 → 14 | 136 → 15 |
| Q21 | 930 → 74 | 401 → 63 | 294 → 60 | 338 → 66 |
| Q22 | 412 → 15 | 435 → 20 | 409 → 28 | 463 → 39 |
| **total** | **14172 → 1076** | **7605 → 860** | **5758 → 830** | **5611 → 844** |

### TPC-DS, Windows

| Query | 1 shard | 3 shards | 6 shards | 12 shards |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 151 → 10 | 69 → 11 | 65 → 14 | 51 → 13 |
| Q3 | 64 → 4 | 28 → 4 | 25 → 4 | 16 → 4 |
| Q6 | 187 → 10 | 91 → 11 | 82 → 13 | 60 → 16 |
| Q7 | 127 → 9 | 60 → 7 | 39 → 8 | 36 → 8 |
| Q12 | 39 → 6 | 20 → 5 | 17 → 5 | 17 → 6 |
| Q15 | 138 → 10 | 100 → 11 | 67 → 13 | 73 → 13 |
| Q19 | 155 → 9 | 122 → 10 | 67 → 12 | 49 → 11 |
| Q20 | 44 → 5 | 32 → 5 | 22 → 5 | 17 → 5 |
| Q22 | 229 → 42 | 205 → 50 | 164 → 58 | 194 → 97 |
| Q26 | 64 → 6 | 31 → 5 | 26 → 6 | 20 → 6 |
| Q27 | 133 → 13 | 89 → 15 | 64 → 17 | 53 → 23 |
| Q36 | 235 → 15 | 126 → 22 | 104 → 29 | 103 → 50 |
| Q38 | 695 → 45 | 548 → 47 | 427 → 54 | 387 → 56 |
| Q42 | 59 → 3 | 39 → 3 | 21 → 3 | 16 → 4 |
| Q43 | 160 → 8 | 122 → 7 | 88 → 7 | 89 → 9 |
| Q50 | 491 → 29 | 298 → 44 | 149 → 21 | 134 → 22 |
| Q52 | 60 → 3 | 38 → 4 | 22 → 3 | 14 → 4 |
| Q55 | 59 → 3 | 40 → 3 | 22 → 3 | 15 → 3 |
| Q69 | 133 → 11 | 89 → 10 | 54 → 11 | 55 → 13 |
| Q87 | 645 → 40 | 472 → 43 | 387 → 50 | 361 → 52 |
| Q96 | 60 → 2 | 38 → 2 | 23 → 2 | 15 → 2 |
| Q98 | 91 → 7 | 56 → 7 | 40 → 7 | 32 → 9 |
| Q11 | 741 → 31 | 582 → 29 | 423 → 32 | 371 → 36 |
| Q51 | 6 → 2 | 6 → 2 | 6 → 2 | 6 → 2 |
| **total** | **4766 → 323** | **3301 → 357** | **2404 → 379** | **2184 → 464** |

### TPC-DS, Linux

| Query | 1 shard | 3 shards | 6 shards | 12 shards |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 87 → 17 | 52 → 19 | 48 → 15 | 41 → 14 |
| Q3 | 47 → 8 | 22 → 7 | 19 → 7 | 15 → 7 |
| Q6 | 120 → 22 | 64 → 24 | 61 → 16 | 49 → 15 |
| Q7 | 91 → 20 | 54 → 10 | 38 → 11 | 31 → 10 |
| Q12 | 32 → 9 | 21 → 6 | 18 → 6 | 16 → 8 |
| Q15 | 99 → 21 | 78 → 21 | 55 → 18 | 54 → 19 |
| Q19 | 105 → 14 | 66 → 15 | 53 → 15 | 42 → 14 |
| Q20 | 33 → 8 | 24 → 7 | 18 → 6 | 16 → 7 |
| Q22 | 173 → 54 | 114 → 62 | 129 → 73 | 151 → 106 |
| Q26 | 44 → 9 | 23 → 8 | 22 → 7 | 18 → 8 |
| Q27 | 111 → 29 | 56 → 26 | 58 → 25 | 48 → 34 |
| Q36 | 190 → 25 | 86 → 30 | 80 → 39 | 88 → 55 |
| Q38 | 503 → 61 | 311 → 63 | 298 → 67 | 289 → 73 |
| Q42 | 43 → 8 | 21 → 5 | 15 → 5 | 11 → 5 |
| Q43 | 126 → 16 | 70 → 10 | 62 → 9 | 68 → 10 |
| Q50 | 443 → 36 | 190 → 28 | 120 → 24 | 118 → 24 |
| Q52 | 40 → 6 | 19 → 6 | 13 → 5 | 15 → 5 |
| Q55 | 42 → 6 | 20 → 6 | 14 → 5 | 14 → 4 |
| Q69 | 98 → 23 | 60 → 14 | 44 → 13 | 45 → 14 |
| Q87 | 427 → 66 | 286 → 56 | 270 → 65 | 282 → 64 |
| Q96 | 43 → 5 | 19 → 5 | 16 → 5 | 11 → 3 |
| Q98 | 64 → 10 | 32 → 9 | 29 → 11 | 25 → 9 |
| Q11 | 722 → 48 | 324 → 34 | 325 → 42 | 294 → 38 |
| Q51 | 7 → 4 | 5 → 4 | 6 → 8 | 5 → 3 |
| **total** | **3690 → 525** | **2017 → 475** | **1811 → 497** | **1746 → 549** |

## The q code

What each query sends to the engine in both versions at scale factor 0.5, as made by [h.rs](../examples/tpc/h.rs) and [ds.rs](../examples/tpc/ds.rs). The queries are written by hand there; the one value worked out from the scale factor is the fraction in TPC-H Q11. A line break stands here where a `;` ends a statement in what is sent; the last statement's result is the answer.

### TPC-H

#### TPC-H Q1 pricing summary

```q
select sum_qty: sum l_quantity, sum_base_price: sum l_extendedprice, sum_disc_price: sum l_extendedprice * 1 - l_discount, sum_charge: sum (l_extendedprice * 1 - l_discount) * 1 + l_tax, avg_qty: avg l_quantity, avg_price: avg l_extendedprice, avg_disc: avg l_discount, count_order: count i by l_returnflag, l_linestatus from lineitem where l_shipdate <= 1998.12.01 - 90
```

#### TPC-H Q2 minimum cost supplier

```q
q2_en: exec n_nationkey from nation where n_regionkey in (exec r_regionkey from region where r_name = `EUROPE)
q2_sk: exec s_suppkey from supplier where s_nationkey in q2_en
q2_pk: exec p_partkey from part where p_size = 15, p_type like "*BRASS"
100 sublist `s_acctbal xdesc `n_name`s_name`p_partkey xasc select s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment from (((select p_partkey: ps_partkey, s_suppkey: ps_suppkey from partsupp where ps_partkey in q2_pk, ps_suppkey in q2_sk, ps_supplycost = (min; ps_supplycost) fby ps_partkey) lj (select first p_mfgr by p_partkey from part where p_partkey in q2_pk)) lj (select first s_name, first s_address, first s_phone, first s_acctbal, first s_comment, n_nationkey: first s_nationkey by s_suppkey from supplier where s_suppkey in q2_sk)) lj nation
```

#### TPC-H Q3 shipping priority

```q
q3_ok: exec o_orderkey from orders where o_orderdate < 1995.03.15, o_custkey in (exec c_custkey from customer where c_mktsegment = `BUILDING)
10 sublist `revenue xdesc `o_orderdate xasc select l_orderkey, revenue, o_orderdate, o_shippriority from (0! (select revenue: sum l_extendedprice * 1 - l_discount by l_orderkey from lineitem where l_shipdate > 1995.03.15, l_orderkey in q3_ok) ij (select first o_orderdate, first o_shippriority by l_orderkey: o_orderkey from orders where o_orderkey in q3_ok))
```

#### TPC-H Q4 order priority checking

```q
q4_ok: exec o_orderkey from orders where o_orderdate >= 1993.07.01, o_orderdate < 1993.10.01
q4_late: distinct exec l_orderkey from lineitem where l_orderkey in q4_ok, l_commitdate < l_receiptdate
select order_count: count i by o_orderpriority from orders where o_orderkey in q4_late
```

#### TPC-H Q5 local supplier volume

```q
q5_an: exec n_nationkey from nation where n_regionkey in (exec r_regionkey from region where r_name = `ASIA)
q5_ck: exec c_custkey from customer where c_nationkey in q5_an
q5_ok: exec o_orderkey from orders where o_orderdate >= 1994.01.01, o_orderdate < 1995.01.01, o_custkey in q5_ck
q5_sk: exec s_suppkey from supplier where s_nationkey in q5_an
`revenue xdesc 0! select revenue: sum rev by n_name from (select rev, n_nationkey: s_nationkey from (((select l_orderkey, l_suppkey, rev: l_extendedprice * 1 - l_discount from lineitem where l_orderkey in q5_ok, l_suppkey in q5_sk) lj ((select first o_custkey by l_orderkey: o_orderkey from orders where o_orderkey in q5_ok) lj (select first c_nationkey by o_custkey: c_custkey from customer where c_custkey in q5_ck))) lj (select first s_nationkey by l_suppkey: s_suppkey from supplier where s_suppkey in q5_sk)) where c_nationkey = s_nationkey) lj nation
```

#### TPC-H Q6 forecasting revenue change

```q
select revenue: sum l_extendedprice * l_discount from lineitem where l_shipdate >= 1994.01.01, l_shipdate < 1995.01.01, l_discount within 0.05 0.07, l_quantity < 24
```

#### TPC-H Q7 volume shipping

```q
q7_fn: exec n_nationkey from nation where n_name in `FRANCE`GERMANY
q7_sk: exec s_suppkey from supplier where s_nationkey in q7_fn
q7_ck: exec c_custkey from customer where c_nationkey in q7_fn
q7_ok: exec o_orderkey from orders where o_custkey in q7_ck
select revenue: sum volume by supp_nation, cust_nation, l_year from (((select l_orderkey, l_suppkey, l_year: l_shipdate.year, volume: l_extendedprice * 1 - l_discount from lineitem where l_shipdate within 1995.01.01 1996.12.31, l_suppkey in q7_sk, l_orderkey in q7_ok) lj ((select n_nationkey: first s_nationkey by l_suppkey: s_suppkey from supplier where s_suppkey in q7_sk) lj (select supp_nation: first n_name by n_nationkey from nation))) lj ((select first o_custkey by l_orderkey: o_orderkey from orders where o_orderkey in q7_ok) lj ((select n_nationkey: first c_nationkey by o_custkey: c_custkey from customer where c_custkey in q7_ck) lj (select cust_nation: first n_name by n_nationkey from nation)))) where supp_nation <> cust_nation
```

#### TPC-H Q8 national market share

```q
q8_pk: exec p_partkey from part where p_type = `$"ECONOMY ANODIZED STEEL"
q8_an: exec n_nationkey from nation where n_regionkey in (exec r_regionkey from region where r_name = `AMERICA)
q8_ck: exec c_custkey from customer where c_nationkey in q8_an
q8_ok: exec o_orderkey from orders where o_orderdate within 1995.01.01 1996.12.31, o_custkey in q8_ck
q8_br: exec s_suppkey from supplier where s_nationkey in (exec n_nationkey from nation where n_name = `BRAZIL)
select mkt_share: (sum volume * l_suppkey in q8_br) % sum volume by o_year from (select l_orderkey, l_suppkey, volume: l_extendedprice * 1 - l_discount from lineitem where l_partkey in q8_pk, l_orderkey in q8_ok) lj (select o_year: first o_orderdate.year by l_orderkey: o_orderkey from orders where o_orderkey in q8_ok)
```

#### TPC-H Q9 product type profit

```q
q9_pk: exec p_partkey from part where p_name like "*green*"
`nat xasc `o_year xdesc 0! select sum_profit: sum rev - ps_supplycost * l_quantity by nat: n_name, o_year from ((((select l_orderkey, l_partkey, l_suppkey, l_quantity, rev: l_extendedprice * 1 - l_discount from lineitem where l_partkey in q9_pk) lj (`l_partkey`l_suppkey xkey select l_partkey: ps_partkey, l_suppkey: ps_suppkey, ps_supplycost from partsupp where ps_partkey in q9_pk)) lj (select o_year: first o_orderdate.year by l_orderkey: o_orderkey from orders)) lj ((select n_nationkey: first s_nationkey by l_suppkey: s_suppkey from supplier) lj nation))
```

#### TPC-H Q10 returned item reporting

```q
q10_ok: exec o_orderkey from orders where o_orderdate >= 1993.10.01, o_orderdate < 1994.01.01
20 sublist `revenue xdesc select c_custkey, c_name, revenue, c_acctbal, n_name, c_address, c_phone, c_comment from ((0! select revenue: sum rev by c_custkey from (0! (select rev: sum l_extendedprice * 1 - l_discount by l_orderkey from lineitem where l_returnflag = "R", l_orderkey in q10_ok) ij (select c_custkey: first o_custkey by l_orderkey: o_orderkey from orders where o_orderkey in q10_ok))) lj (select first c_name, first c_acctbal, first c_address, first c_phone, first c_comment, n_nationkey: first c_nationkey by c_custkey from customer)) lj nation
```

#### TPC-H Q11 important stock

```q
q11_sk: exec s_suppkey from supplier where s_nationkey in (exec n_nationkey from nation where n_name = `GERMANY)
`stock_val xdesc select ps_partkey, stock_val from (0! select stock_val: sum ps_supplycost * ps_availqty by ps_partkey from partsupp where ps_suppkey in q11_sk) where stock_val > 0.0002 * sum stock_val
```

#### TPC-H Q12 shipping modes

```q
q12_ok: distinct exec l_orderkey from lineitem where l_shipmode in `MAIL`SHIP, l_commitdate < l_receiptdate, l_shipdate < l_commitdate, l_receiptdate >= 1994.01.01, l_receiptdate < 1995.01.01
q12_hi: exec o_orderkey from orders where o_orderkey in q12_ok, o_orderpriority in (`$"1-URGENT"; `$"2-HIGH")
select high_line_count: sum l_orderkey in q12_hi, low_line_count: sum not l_orderkey in q12_hi by l_shipmode from lineitem where l_shipmode in `MAIL`SHIP, l_commitdate < l_receiptdate, l_shipdate < l_commitdate, l_receiptdate >= 1994.01.01, l_receiptdate < 1995.01.01
```

#### TPC-H Q13 customer distribution

```q
`custdist`c_count xdesc 0! select custdist: count i by c_count from (select c_custkey, c_count: 0 from customer) pj (select c_count: count i by c_custkey: o_custkey from orders where not o_comment like "*special*requests*")
```

#### TPC-H Q14 promotion effect

```q
q14_pp: exec p_partkey from part where p_type like "PROMO*"
select promo_revenue: (100.0 * sum (l_extendedprice * 1 - l_discount) * l_partkey in q14_pp) % sum l_extendedprice * 1 - l_discount from lineitem where l_shipdate >= 1995.09.01, l_shipdate < 1995.10.01
```

#### TPC-H Q15 top supplier

```q
`s_suppkey xasc select s_suppkey, s_name, s_address, s_phone, total_revenue from (select s_suppkey, total_revenue from (0! select total_revenue: sum l_extendedprice * 1 - l_discount by s_suppkey: l_suppkey from lineitem where l_shipdate >= 1996.01.01, l_shipdate < 1996.04.01) where total_revenue = max total_revenue) lj supplier
```

#### TPC-H Q16 parts/supplier relationship

```q
q16_bad: exec s_suppkey from supplier where s_comment like "*Customer*Complaints*"
q16_pk: exec p_partkey from part where p_brand <> `$"Brand#45", not p_type like "MEDIUM POLISHED*", p_size in 49 14 23 45 19 3 36 9
`supplier_cnt xdesc `p_brand`p_type`p_size xasc 0! select supplier_cnt: count distinct ps_suppkey by p_brand, p_type, p_size from (select p_partkey: ps_partkey, ps_suppkey from partsupp where ps_partkey in q16_pk, not ps_suppkey in q16_bad) lj (select first p_brand, first p_type, first p_size by p_partkey from part where p_partkey in q16_pk)
```

#### TPC-H Q17 small-quantity-order revenue

```q
q17_pk: exec p_partkey from part where p_brand = `$"Brand#23", p_container = `$"MED BOX"
select avg_yearly: (sum l_extendedprice) % 7.0 from (select l_partkey, l_quantity, l_extendedprice from lineitem where l_partkey in q17_pk) where l_quantity < 0.2 * (avg; l_quantity) fby l_partkey
```

#### TPC-H Q18 large volume customer

```q
q18_big: exec o_orderkey from (0! select sq: sum l_quantity by o_orderkey: l_orderkey from lineitem) where sq > 300
100 sublist `o_totalprice xdesc `o_orderdate xasc select c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, sum_qty from ((0! (select sum_qty: sum l_quantity by o_orderkey: l_orderkey from lineitem where l_orderkey in q18_big) ij (select c_custkey: first o_custkey, first o_orderdate, first o_totalprice by o_orderkey from orders where o_orderkey in q18_big)) lj (select first c_name by c_custkey from customer))
```

#### TPC-H Q19 discounted revenue

```q
q19_p1: exec p_partkey from part where p_brand = `$"Brand#12", p_container in (`$"SM CASE";`$"SM BOX";`$"SM PACK";`$"SM PKG"), p_size within 1 5
q19_p2: exec p_partkey from part where p_brand = `$"Brand#23", p_container in (`$"MED BAG";`$"MED BOX";`$"MED PKG";`$"MED PACK"), p_size within 1 10
q19_p3: exec p_partkey from part where p_brand = `$"Brand#34", p_container in (`$"LG CASE";`$"LG BOX";`$"LG PACK";`$"LG PKG"), p_size within 1 15
select revenue: sum l_extendedprice * 1 - l_discount from lineitem where l_shipmode in (`AIR;`$"AIR REG"), l_shipinstruct = `$"DELIVER IN PERSON", ((l_partkey in q19_p1) & l_quantity within 1 11) | ((l_partkey in q19_p2) & l_quantity within 10 20) | ((l_partkey in q19_p3) & l_quantity within 20 30)
```

#### TPC-H Q20 potential part promotion

```q
q20_fp: exec p_partkey from part where p_name like "forest*"
q20_cs: exec s_suppkey from supplier where s_nationkey in (exec n_nationkey from nation where n_name = `CANADA)
q20_sk: exec ps_suppkey from ((select ps_partkey, ps_suppkey, ps_availqty from partsupp where ps_partkey in q20_fp, ps_suppkey in q20_cs) ij (select half_q: 0.5 * sum l_quantity by ps_partkey: l_partkey, ps_suppkey: l_suppkey from lineitem where l_shipdate >= 1994.01.01, l_shipdate < 1995.01.01, l_partkey in q20_fp, l_suppkey in q20_cs)) where ps_availqty > half_q
`s_name xasc select s_name, s_address from supplier where s_suppkey in q20_sk
```

#### TPC-H Q21 suppliers who kept orders waiting

```q
q21_sa: exec s_suppkey from supplier where s_nationkey in (exec n_nationkey from nation where n_name = `$"SAUDI ARABIA")
q21_fok: exec o_orderkey from orders where o_orderstatus = "F", o_orderkey in (distinct exec l_orderkey from lineitem where l_suppkey in q21_sa, l_receiptdate > l_commitdate)
q21_m: exec l_orderkey from (0! select ns: count distinct l_suppkey by l_orderkey from lineitem where l_orderkey in q21_fok) where ns > 1
q21_ok: exec l_orderkey from (0! select nls: count distinct l_suppkey by l_orderkey from lineitem where l_orderkey in q21_m, l_receiptdate > l_commitdate) where nls = 1
100 sublist `numwait xdesc `s_name xasc 0! select numwait: count i by s_name from (select s_suppkey: l_suppkey from lineitem where l_orderkey in q21_ok, l_suppkey in q21_sa, l_receiptdate > l_commitdate) lj (select first s_name by s_suppkey from supplier where s_suppkey in q21_sa)
```

#### TPC-H Q22 global sales opportunity

```q
q22_avg: exec avg c_acctbal from (select c_acctbal, cc: `$2#'c_phone from customer where c_acctbal > 0) where cc in `13`31`23`29`30`18`17
q22_ord: distinct exec o_custkey from orders
select numcust: count i, totacctbal: sum c_acctbal by cntrycode from (select c_custkey, c_acctbal, cntrycode: `$2#'c_phone from customer where c_acctbal > q22_avg, not c_custkey in q22_ord) where cntrycode in `13`31`23`29`30`18`17
```

### TPC-DS

#### TPC-DS Q1 customers returning more than average

```q
q1_d: exec d_date_sk from date_dim where d_year = 2000
q1_tn: exec s_store_sk from store where s_state = `TN
100 sublist `c_customer_id xasc select c_customer_id from ((select c_customer_sk, s_store_sk, ctr: ctr_total_return from (0! select ctr_total_return: sum sr_return_amt by c_customer_sk: sr_customer_sk, s_store_sk: sr_store_sk from store_returns where sr_returned_date_sk in q1_d) where s_store_sk in q1_tn, ctr_total_return > 1.2 * (avg; ctr_total_return) fby s_store_sk) ij (select first c_customer_id by c_customer_sk from customer))
```

#### TPC-DS Q3 brand sales for a manufacturer

```q
q3_i: exec i_item_sk from item where i_manufact_id = 128
q3_d: exec d_date_sk from date_dim where d_moy = 11
100 sublist `d_year xasc `sum_agg xdesc `brand_id xasc 0! select sum_agg: sum s_ext by d_year, brand_id: i_brand_id, brand: i_brand from ((0! select s_ext: sum ss_ext_sales_price by d_date_sk: ss_sold_date_sk, i_item_sk: ss_item_sk from store_sales where ss_item_sk in q3_i, ss_sold_date_sk in q3_d) lj (select first i_brand_id, first i_brand by i_item_sk from item where i_item_sk in q3_i)) lj date_dim
```

#### TPC-DS Q6 states with expensive items

```q
q6_d: exec d_date_sk from date_dim where d_month_seq in (distinct exec d_month_seq from date_dim where d_year = 2001, d_moy = 1)
q6_i: exec i_item_sk from (select i_item_sk, i_current_price, i_category from item) where i_current_price > 1.2 * (avg; i_current_price) fby i_category
100 sublist `cnt`state xasc select state, cnt from (0! select cnt: sum n by state: ca_state from ((0! select n: count i by c_customer_sk: ss_customer_sk from store_sales where ss_sold_date_sk in q6_d, ss_item_sk in q6_i, not null ss_customer_sk) ij (select ca_address_sk: first c_current_addr_sk by c_customer_sk from customer)) lj customer_address) where cnt >= 1
```

#### TPC-DS Q7 promotion averages

```q
q7_d: exec d_date_sk from date_dim where d_year = 2000
q7_cd: exec cd_demo_sk from customer_demographics where cd_gender = "M", cd_marital_status = "S", cd_education_status = `College
q7_p: exec p_promo_sk from promotion where (p_channel_email = "N") | (p_channel_event = "N")
100 sublist select agg1: avg ss_quantity, agg2: avg ss_list_price, agg3: avg ss_coupon_amt, agg4: avg ss_sales_price by i_item_id from (select i_item_sk: ss_item_sk, ss_quantity, ss_list_price, ss_coupon_amt, ss_sales_price from store_sales where ss_sold_date_sk in q7_d, ss_cdemo_sk in q7_cd, ss_promo_sk in q7_p) lj (select first i_item_id by i_item_sk from item)
```

#### TPC-DS Q12 web revenue ratio per class

```q
q12_d: exec d_date_sk from date_dim where d_date within 1999.02.22 1999.03.24
q12_i: exec i_item_sk from item where i_category in `Sports`Books`Home
100 sublist `i_category`i_class`i_item_id`i_item_desc`revenueratio xasc update revenueratio: 100.0 * itemrevenue % (sum; itemrevenue) fby i_class from 0! select itemrevenue: sum rev by i_item_id, i_item_desc, i_category, i_class, i_current_price from (0! select rev: sum ws_ext_sales_price by i_item_sk: ws_item_sk from web_sales where ws_sold_date_sk in q12_d, ws_item_sk in q12_i) lj (select first i_item_id, first i_item_desc, first i_category, first i_class, first i_current_price by i_item_sk from item where i_item_sk in q12_i)
```

#### TPC-DS Q15 catalog sales by zip

```q
q15_d: exec d_date_sk from date_dim where d_qoy = 2, d_year = 2001
q15_a: exec ca_address_sk from customer_address where (ca_zip in `85669`86197`88274`83405`86475`85392`85460`80348`81792) | ca_state in `CA`WA`GA
q15_c: exec c_customer_sk from customer where c_current_addr_sk in q15_a
100 sublist select sum_sales: sum s_price by ca_zip from ((0! select s_price: sum cs_sales_price by c_customer_sk: cs_bill_customer_sk from catalog_sales where cs_sold_date_sk in q15_d, (cs_bill_customer_sk in q15_c) | cs_sales_price > 500) ij (select ca_address_sk: first c_current_addr_sk by c_customer_sk from customer)) lj customer_address
```

#### TPC-DS Q19 brand sales outside the zip

```q
q19_d: exec d_date_sk from date_dim where d_moy = 11, d_year = 1998
q19_i: exec i_item_sk from item where i_manager_id = 8
100 sublist `ext_price xdesc `brand`brand_id`i_manufact_id xasc `brand_id`brand`i_manufact_id`ext_price xcols 0! select ext_price: sum ss_ext_sales_price by brand_id: i_brand_id, brand: i_brand, i_manufact_id from ((((select i_item_sk: ss_item_sk, c_customer_sk: ss_customer_sk, s_store_sk: ss_store_sk, ss_ext_sales_price from store_sales where ss_sold_date_sk in q19_d, ss_item_sk in q19_i, not null ss_customer_sk) ij (select ca_address_sk: first c_current_addr_sk by c_customer_sk from customer)) lj customer_address) lj store) lj (select first i_brand_id, first i_brand, first i_manufact_id by i_item_sk from item where i_item_sk in q19_i) where ca_zip <> s_zip
```

#### TPC-DS Q20 catalog revenue ratio per class

```q
q20_d: exec d_date_sk from date_dim where d_date within 1999.02.22 1999.03.24
q20_i: exec i_item_sk from item where i_category in `Sports`Books`Home
100 sublist `i_category`i_class`i_item_id`revenueratio xasc update revenueratio: 100.0 * itemrevenue % (sum; itemrevenue) fby i_class from 0! select itemrevenue: sum rev by i_item_id, i_category, i_class, i_current_price from (0! select rev: sum cs_ext_sales_price by i_item_sk: cs_item_sk from catalog_sales where cs_sold_date_sk in q20_d, cs_item_sk in q20_i) lj (select first i_item_id, first i_category, first i_class, first i_current_price by i_item_sk from item where i_item_sk in q20_i)
```

#### TPC-DS Q22 inventory rollup

```q
q22_d: exec d_date_sk from date_dim where d_month_seq within 1200 1211
q22_b: (0! select s: sum inv_quantity_on_hand, n: count i by i_item_sk: inv_item_sk from inventory where inv_date_sk in q22_d) lj (select first i_item_id, first i_category by i_item_sk from item)
q22_0: 0! select qoh: (sum s) % sum n by i_item_id, i_category from q22_b
q22_1: select i_item_id: `, i_category, qoh from 0! select qoh: (sum s) % sum n by i_category from q22_b
q22_2: $[count q22_b; select i_item_id: `, i_category: `, qoh: (sum s) % sum n from q22_b; 0#q22_0]
100 sublist `qoh`i_category`i_item_id xasc q22_0, q22_1, q22_2
```

#### TPC-DS Q26 catalog promotion averages

```q
q26_d: exec d_date_sk from date_dim where d_year = 2000
q26_cd: exec cd_demo_sk from customer_demographics where cd_gender = "M", cd_marital_status = "S", cd_education_status = `College
q26_p: exec p_promo_sk from promotion where (p_channel_email = "N") | (p_channel_event = "N")
100 sublist select agg1: avg cs_quantity, agg2: avg cs_list_price, agg3: avg cs_coupon_amt, agg4: avg cs_sales_price by i_item_id from (select i_item_sk: cs_item_sk, cs_quantity, cs_list_price, cs_coupon_amt, cs_sales_price from catalog_sales where cs_sold_date_sk in q26_d, cs_bill_cdemo_sk in q26_cd, cs_promo_sk in q26_p) lj (select first i_item_id by i_item_sk from item)
```

#### TPC-DS Q27 state rollup with grouping

```q
q27_d: exec d_date_sk from date_dim where d_year = 2002
q27_cd: exec cd_demo_sk from customer_demographics where cd_gender = "M", cd_marital_status = "S", cd_education_status = `College
q27_s: exec s_store_sk from store where s_state in `TN`SD`AL`GA
q27_b: ((select i_item_sk: ss_item_sk, s_store_sk: ss_store_sk, ss_quantity, ss_list_price, ss_coupon_amt, ss_sales_price from store_sales where ss_sold_date_sk in q27_d, ss_cdemo_sk in q27_cd, ss_store_sk in q27_s) lj (select first i_item_id by i_item_sk from item)) lj (select first s_state by s_store_sk from store)
q27_0: select i_item_id, s_state, g_state: 0, agg1, agg2, agg3, agg4 from 0! select agg1: avg ss_quantity, agg2: avg ss_list_price, agg3: avg ss_coupon_amt, agg4: avg ss_sales_price by i_item_id, s_state from q27_b
q27_1: select i_item_id, s_state: `, g_state: 1, agg1, agg2, agg3, agg4 from 0! select agg1: avg ss_quantity, agg2: avg ss_list_price, agg3: avg ss_coupon_amt, agg4: avg ss_sales_price by i_item_id from q27_b
q27_2: $[count q27_b; select i_item_id: `, s_state: `, g_state: 1, agg1: avg ss_quantity, agg2: avg ss_list_price, agg3: avg ss_coupon_amt, agg4: avg ss_sales_price from q27_b; 0#q27_0]
100 sublist `i_item_id`s_state xasc q27_0, q27_1, q27_2
```

#### TPC-DS Q36 gross margin rank within parent

```q
q36_d: exec d_date_sk from date_dim where d_year = 2001
q36_s: exec s_store_sk from store where s_state in `TN`SD`AL`GA
q36_b: (0! select np: sum ss_net_profit, ext: sum ss_ext_sales_price by i_item_sk: ss_item_sk from store_sales where ss_sold_date_sk in q36_d, ss_store_sk in q36_s) lj (select first i_category, first i_class by i_item_sk from item)
q36_0: `i_category`rank_within_parent xasc update rank_within_parent: ({1 + (asc x) ? x}; gross_margin) fby i_category from select gross_margin, i_category, i_class, lochierarchy: 0 from 0! select gross_margin: (sum np) % sum ext by i_category, i_class from q36_b
q36_1: `rank_within_parent xasc update rank_within_parent: 1 + (asc gross_margin) ? gross_margin from select gross_margin, i_category, i_class: `, lochierarchy: 1 from 0! select gross_margin: (sum np) % sum ext by i_category from q36_b
q36_2: $[count q36_b; select gross_margin: (sum np) % sum ext, i_category: `, i_class: `, lochierarchy: 2, rank_within_parent: 1 from q36_b; 0#q36_0]
100 sublist q36_2, q36_1, q36_0
```

#### TPC-DS Q38 customers buying on all channels

```q
q38_d: exec d_date_sk from date_dim where d_month_seq within 1200 1211
select cnt: count i from (((select ok: 1b by c_last_name, c_first_name, d_date from ((select distinct c_customer_sk: ss_customer_sk, d_date_sk: ss_sold_date_sk from store_sales where ss_sold_date_sk in q38_d, not null ss_customer_sk) ij (select first c_last_name, first c_first_name by c_customer_sk from customer)) lj (select first d_date by d_date_sk from date_dim)) ij (select ok: 1b by c_last_name, c_first_name, d_date from ((select distinct c_customer_sk: cs_bill_customer_sk, d_date_sk: cs_sold_date_sk from catalog_sales where cs_sold_date_sk in q38_d) ij (select first c_last_name, first c_first_name by c_customer_sk from customer)) lj (select first d_date by d_date_sk from date_dim))) ij (select ok: 1b by c_last_name, c_first_name, d_date from ((select distinct c_customer_sk: ws_bill_customer_sk, d_date_sk: ws_sold_date_sk from web_sales where ws_sold_date_sk in q38_d) ij (select first c_last_name, first c_first_name by c_customer_sk from customer)) lj (select first d_date by d_date_sk from date_dim)))
```

#### TPC-DS Q42 category sales for a manager

```q
q42_d: exec d_date_sk from date_dim where d_moy = 11, d_year = 2000
q42_i: exec i_item_sk from item where i_manager_id = 1
100 sublist `sum_ext xdesc `d_year`i_category_id`i_category xasc 0! select sum_ext: sum s_ext by d_year: 2000, i_category_id, i_category from (0! select s_ext: sum ss_ext_sales_price by i_item_sk: ss_item_sk from store_sales where ss_sold_date_sk in q42_d, ss_item_sk in q42_i) lj (select first i_category_id, first i_category by i_item_sk from item where i_item_sk in q42_i)
```

#### TPC-DS Q43 store sales by weekday

```q
q43_d: exec d_date_sk from date_dim where d_year = 2000
100 sublist `s_store_name`s_store_id`sun_sales`mon_sales xasc 0! select sun_sales: $[sum n * d_day_name = `Sunday; sum sp * d_day_name = `Sunday; 0n], mon_sales: $[sum n * d_day_name = `Monday; sum sp * d_day_name = `Monday; 0n], tue_sales: $[sum n * d_day_name = `Tuesday; sum sp * d_day_name = `Tuesday; 0n], wed_sales: $[sum n * d_day_name = `Wednesday; sum sp * d_day_name = `Wednesday; 0n], thu_sales: $[sum n * d_day_name = `Thursday; sum sp * d_day_name = `Thursday; 0n], fri_sales: $[sum n * d_day_name = `Friday; sum sp * d_day_name = `Friday; 0n], sat_sales: $[sum n * d_day_name = `Saturday; sum sp * d_day_name = `Saturday; 0n] by s_store_name, s_store_id from ((0! select sp: sum ss_sales_price, n: count i by s_store_sk: ss_store_sk, d_date_sk: ss_sold_date_sk from store_sales where ss_sold_date_sk in q43_d) lj (select first d_day_name by d_date_sk from date_dim)) lj store
```

#### TPC-DS Q50 return latency buckets

```q
q50_d2: exec d_date_sk from date_dim where d_year = 2001
q50_tk: distinct exec sr_ticket_number from store_returns where sr_returned_date_sk in q50_d2, not null sr_customer_sk
100 sublist select d30: sum diff <= 30, d31_60: sum (diff > 30) & diff <= 60, d60_plus: sum diff > 60 by s_store_name, s_state from ((select item_sk, ticket, s_store_sk, diff: sr_returned_date_sk - ss_sold_date_sk from (0! (select first sr_returned_date_sk, first sr_customer_sk by item_sk: sr_item_sk, ticket: sr_ticket_number from store_returns where sr_returned_date_sk in q50_d2, not null sr_customer_sk) ij (select first ss_sold_date_sk, first ss_customer_sk, s_store_sk: first ss_store_sk by item_sk: ss_item_sk, ticket: ss_ticket_number from store_sales where ss_ticket_number in q50_tk, not null ss_customer_sk)) where ss_customer_sk = sr_customer_sk) lj store)
```

#### TPC-DS Q52 brand sales for a manager

```q
q52_d: exec d_date_sk from date_dim where d_moy = 11, d_year = 2000
q52_i: exec i_item_sk from item where i_manager_id = 1
100 sublist `d_year xasc `ext_price xdesc `brand_id xasc 0! select ext_price: sum s_ext by d_year: 2000, brand_id: i_brand_id, brand: i_brand from (0! select s_ext: sum ss_ext_sales_price by i_item_sk: ss_item_sk from store_sales where ss_sold_date_sk in q52_d, ss_item_sk in q52_i) lj (select first i_brand_id, first i_brand by i_item_sk from item where i_item_sk in q52_i)
```

#### TPC-DS Q55 brand sales for manager 28

```q
q55_d: exec d_date_sk from date_dim where d_moy = 11, d_year = 1999
q55_i: exec i_item_sk from item where i_manager_id = 28
100 sublist `ext_price xdesc `brand_id xasc 0! select ext_price: sum s_ext by brand_id: i_brand_id, brand: i_brand from (0! select s_ext: sum ss_ext_sales_price by i_item_sk: ss_item_sk from store_sales where ss_sold_date_sk in q55_d, ss_item_sk in q55_i) lj (select first i_brand_id, first i_brand by i_item_sk from item where i_item_sk in q55_i)
```

#### TPC-DS Q69 store-only customers

```q
q69_d: exec d_date_sk from date_dim where d_year = 2001, d_moy within 4 6
q69_a: exec ca_address_sk from customer_address where ca_state in `KY`GA`NM`TN`AL
q69_ss: distinct exec ss_customer_sk from store_sales where ss_sold_date_sk in q69_d, not null ss_customer_sk
q69_ws: distinct exec ws_bill_customer_sk from web_sales where ws_sold_date_sk in q69_d
q69_cs: distinct exec cs_bill_customer_sk from catalog_sales where cs_sold_date_sk in q69_d
100 sublist select cnt1: count i by cd_gender, cd_marital_status, cd_education_status from (select cd_demo_sk: c_current_cdemo_sk from customer where c_current_addr_sk in q69_a, c_customer_sk in q69_ss, not c_customer_sk in q69_ws, not c_customer_sk in q69_cs) lj customer_demographics
```

#### TPC-DS Q87 store-only buyers (EXCEPT)

```q
q87_d: exec d_date_sk from date_dim where d_month_seq within 1200 1211
select cnt: count i from ((select distinct c_last_name, c_first_name, d_date from ((select distinct c_customer_sk: ss_customer_sk, d_date_sk: ss_sold_date_sk from store_sales where ss_sold_date_sk in q87_d, not null ss_customer_sk) ij (select first c_last_name, first c_first_name by c_customer_sk from customer)) lj (select first d_date by d_date_sk from date_dim)) lj ((select ok: 1b by c_last_name, c_first_name, d_date from ((select distinct c_customer_sk: cs_bill_customer_sk, d_date_sk: cs_sold_date_sk from catalog_sales where cs_sold_date_sk in q87_d) ij (select first c_last_name, first c_first_name by c_customer_sk from customer)) lj (select first d_date by d_date_sk from date_dim)) uj (select ok: 1b by c_last_name, c_first_name, d_date from ((select distinct c_customer_sk: ws_bill_customer_sk, d_date_sk: ws_sold_date_sk from web_sales where ws_sold_date_sk in q87_d) ij (select first c_last_name, first c_first_name by c_customer_sk from customer)) lj (select first d_date by d_date_sk from date_dim)))) where not ok
```

#### TPC-DS Q96 evening shoppers with 7 dependents

```q
select cnt: count i from store_sales where ss_sold_time_sk in (exec t_time_sk from time_dim where t_hour = 20, t_minute >= 30), ss_hdemo_sk in (exec hd_demo_sk from household_demographics where hd_dep_count = 7), ss_store_sk in (exec s_store_sk from store where s_store_name = `ese)
```

#### TPC-DS Q98 store revenue ratio per class

```q
q98_d: exec d_date_sk from date_dim where d_date within 1999.02.22 1999.03.24
q98_i: exec i_item_sk from item where i_category in `Sports`Books`Home
`i_category`i_class`i_item_id`revenueratio xasc update revenueratio: 100.0 * itemrevenue % (sum; itemrevenue) fby i_class from 0! select itemrevenue: sum rev by i_item_id, i_category, i_class, i_current_price from (0! select rev: sum ss_ext_sales_price by i_item_sk: ss_item_sk from store_sales where ss_sold_date_sk in q98_d, ss_item_sk in q98_i) lj (select first i_item_id, first i_category, first i_class, first i_current_price by i_item_sk from item where i_item_sk in q98_i)
```

#### TPC-DS Q11 year-over-year growth by channel

```q
q11_d1: exec d_date_sk from date_dim where d_year = 2001
q11_d2: exec d_date_sk from date_dim where d_year = 2002
100 sublist `c_customer_id xasc select c_customer_id from ((0! ((((select s1: sum ss_ext_sales_price by c_customer_sk: ss_customer_sk from store_sales where ss_sold_date_sk in q11_d1, not null ss_customer_sk) ij (select s2: sum ss_ext_sales_price by c_customer_sk: ss_customer_sk from store_sales where ss_sold_date_sk in q11_d2, not null ss_customer_sk)) ij (select w1: sum ws_ext_sales_price by c_customer_sk: ws_bill_customer_sk from web_sales where ws_sold_date_sk in q11_d1)) ij (select w2: sum ws_ext_sales_price by c_customer_sk: ws_bill_customer_sk from web_sales where ws_sold_date_sk in q11_d2))) ij (select first c_customer_id by c_customer_sk from customer)) where s1 > 0, w1 > 0, (w2 % w1) > s2 % s1
```

#### TPC-DS Q51 cumulative sales window

```q
q51_d: exec d_date_sk from date_dim where d_month_seq within 1200 1211
100 sublist update cume_sales: sums daily by item_sk from 0! select daily: sum s_daily by item_sk, d_date from (0! select s_daily: sum ss_sales_price by item_sk: ss_item_sk, d_date_sk: ss_sold_date_sk from store_sales where ss_item_sk <= 20, ss_sold_date_sk in q51_d) lj (select first d_date by d_date_sk from date_dim)
```
