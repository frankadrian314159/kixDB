/ q that spends its time in the interpreter: loops over single values and many small calls. Much of it would be better
/ written with vector operations; it is here to measure the interpreter, and to check that a change to the way q is run
/ leaves the answers alone. Each case is a function of a size n.
/   kix examples/loops/run.q              time every case (from the root of the repository)
/   kix examples/loops/run.q -- fib 24     time one case at a size of your own

/ the cases: a name, the function, a small size with the answer it must give, and a size to time
cases:()
case:{[name;fn;small;answer;big] cases,:enlist (name;fn;small;answer;big)}

/ ---- loops over single values ----

/ a while loop that adds up
sumsq:{[n]
 s:0; i:0;
 while[i<n; s+:i*i; i+:1];
 s}
case[`sumsq; sumsq; 1000; 332833500; 3000000]

/ nested loops with a branch: the longest Collatz chain from a start below n
collatz:{[n]
 best:0; i:1;
 while[i<n;
  x:i; len:1;
  while[x>1; x:$[x mod 2; 1+3*x; x div 2]; len+:1];
  if[len>best; best:len];
  i+:1];
 best}
case[`collatz; collatz; 1000; 179; 30000]

/ floating point in a do loop: square roots by Newton's method, added up
newton:{[n]
 s:0f; i:1;
 while[i<=n;
  g:"f"$i;
  do[20; g:0.5*g+i%g];
  s+:g; i+:1];
 floor 1000*s}
case[`newton; newton; 100; 671462; 150000]

/ ---- calls ----

/ recursion with one argument
fib:{$[x<2; x; fib[x-1]+fib x-2]}
case[`fib; fib; 15; 610; 27]

/ recursion with two arguments
euclid:{[a;b] $[b=0; a; euclid[b; a mod b]]}
gcds:{[n]
 s:0; i:0;
 while[i<n; s+:euclid[i;360]; i+:1];
 s}
case[`gcds; gcds; 1000; 10638; 200000]

/ small functions with a few arguments and locals
clamp:{[x;low;high] low|x&high}
fee:{[price;size]
 value1:price*size;
 rate:$[value1>10000; 1; 2];
 rate*clamp[value1 div 100; 1; 50]}
helpers:{[n]
 s:0; i:0;
 while[i<n; s+:fee[i mod 500; i mod 97]; i+:1];
 s}
case[`helpers; helpers; 1000; 57100; 300000]

/ a function applied to each item
each1:{[n] sum {(x*x) mod 7} each til n}
case[`each; each1; 1000; 2001; 1000000]

/ a function applied to the items of two lists in pairs
eachboth:{[n] sum {[a;b] $[a>b; a-b; b-a]}'[til n; reverse til n]}
case[`eachboth; eachboth; 1000; 500000; 1000000]

/ a fold
fold:{[n] {[acc;x] (acc+x*x) mod 1000003}/[0; til n]}
case[`fold; fold; 1000; 832504; 1000000]

/ ---- lists, dictionaries, globals and tables an item at a time ----

/ items of a list changed one by one: a sieve for the number of primes below n
sieve:{[n]
 p:n#1b; p[0 1]:0b; i:2;
 while[(i*i)<n;
  if[p i; j:i*i; while[j<n; p[j]:0b; j+:i]];
  i+:1];
 sum p}
case[`sieve; sieve; 1000; 168; 1000000]

/ items read and moved: an insertion sort
isort:{[n]
 v:(7919*til n) mod 1009; i:1;
 while[i<n;
  x:v i; j:i-1;
  while[$[j>=0; v[j]>x; 0b]; v[j+1]:v j; j-:1];
  v[j+1]:x; i+:1];
 sum v*til n}
case[`isort; isort; 200; 13467511; 2000]

/ globals written by a function
seen:0
total:0
tally1:{seen+:1; total+:x}
tally:{[n]
 seen::0; total::0; i:0;
 while[i<n; tally1 i; i+:1];
 (seen; total)}
case[`tally; tally; 1000; 1000 499500; 300000]

/ a dictionary updated key by key
dictionary:{[n]
 d:(til 100)!100#0; i:0;
 while[i<n; d[i mod 100]+:i; i+:1];
 max d}
case[`dictionary; dictionary; 1000; 5490; 500000]

/ a table read row by row
rows:{[n]
 t:([] price:1+(til n) mod 50; size:1+(7*til n) mod 20);
 s:0; i:0;
 while[i<n; r:t i; s+:r[`price]*r`size; i+:1];
 s}
case[`rows; rows; 1000; 270000; 200000]

/ rows added to a global table one call at a time, as a feed handler does
upd:{[s;p] `trade insert (s;p)}
ticks:{[n]
 trade::([] sym:`symbol$(); price:`long$());
 i:0;
 while[i<n; upd[`a`b`c i mod 3; i]; i+:1];
 sum trade`price}
case[`ticks; ticks; 1000; 499500; 100000]

/ ---- running them ----

/ the names of the cases whose answers are wrong at their small sizes, with what each gave
check:{[]
 wrong:{[c] got:@[c 1; c 2; {`$"'",x}]; $[got~c 3; (); (c 0; got)]} each cases;
 wrong where 0<count each wrong}

/ time one case at a size n: its name, the milliseconds it took and its answer
time1:{[name;n]
 fn:(cases first where name=cases[;0]) 1;
 start:.z.p;
 answer:fn n;
 ms:("j"$.z.p-start) div 1000000;
 -1 (12$string name),(-8$string ms)," ms  ",.Q.s1 answer;}

timeall:{[] {time1[x 0; x 4]} each cases;}
