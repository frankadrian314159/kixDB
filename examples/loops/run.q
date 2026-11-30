/ Check and time the cases of corpus.q (from the root of the repository):
/   kix examples/loops/run.q               every case
/   kix examples/loops/run.q -- fib 24     one case at a size of your own
/ (at a terminal, kix stays at its prompt afterwards: \\ leaves it)
\l examples/loops/corpus.q
$[count .z.x; time1[`$.z.x 0; "J"$.z.x 1]; [show check[]; timeall[]]]
\\
