//! Functions run as compiled code do what they do where their syntax trees are walked: the same answers, the same
//! signals, and the same globals left behind.
use kixdb::{Connection, Server};

/// A session that compiles its functions, or (`interpret`) one that walks them.
fn session(interpret: bool) -> Connection {
    let server = Server::new();
    server.interpret_only(interpret);
    server.connect()
}

fn shown(c: &mut Connection, code: &str) -> String {
    c.eval(code).map(|k| k.to_string()).unwrap_or_else(|e| format!("'{}: {}", e.signal, e.detail))
}

/// Run each of `cases` both ways, one after another in one session of each kind.
fn agree(setup: &str, cases: &[String]) {
    let (mut compiled, mut walked) = (session(false), session(true));
    for c in [&mut compiled, &mut walked] {
        c.eval(setup).unwrap();
    }
    for code in cases {
        assert_eq!(shown(&mut compiled, code), shown(&mut walked, code), "{code}");
        assert_eq!(shown(&mut compiled, "(g; h; v)"), shown(&mut walked, "(g; h; v)"), "globals after {code}");
    }
}

#[test]
fn what_the_compiler_must_keep_is_kept() {
    let cases = [
        // right to left, and a local read before the left side assigns it
        "{[a] (a:5)+a}[1]", "{[a] a+(a:5)}[1]", "{[a] (a;a:5;a)}[1]", "{[a] a+value \"a:5\"}[1]", "{[a;b] (a:b)-(b:a)}[1;2]",
        "{a:1; (a+:1)*a}[]", "{[a] a[1]+(a:10 20)[0]}[1 2 3]", "{[a] {x+y}[a;a:7]}[1]",
        // a local that is not set means the global
        "{[c] if[c; g:50]; g+:1; g} 1b", "{[c] if[c; g:50]; g+:1; g} 0b", "{r:g; g:2; (r;g)}[]", "{[c] if[c; fresh:1]; fresh} 0b",
        "{h+:1; h}[]", "{g::g+1; g}[]", "{[c] if[c; w:1]; w::7; w} 1b", "{[c] if[c; w:1]; w::7; w} 0b", "{v[0]:99; first v}[]",
        "{[c] if[c; v:1 2 3]; v[0]:42; v} 1b", "{[c] if[c; v:1 2 3]; v[0]:42; v} 0b", "{[c] $[c; k:1; k:2]; k} 0b",
        "{[c] $[c; k:1; 0]; k} 0b", "{[c] do[c; k:1]; k} 0", "{[c] while[c; k:1; c:0b]; k} 0b", "{if[1b; k:2]; k}[]",
        // names made and read as the function runs
        "{value \"made:1\"; made+1}[]", "{a:7; value \"a+1\"}[]", "{[lim] exec p from t where p>lim}[1]",
        "{[lim] r: exec p from t where p>lim; count r}[1]", "{lim:2; t2: update q:p+lim from t; exec q from t2}[]",
        "{a:1; {a}[]}[]", "{neg:5; neg}[]", "{neg 5}[]", "{f: neg; f 5}[]", "{[x] count x}[1 2 3]", "{count v}[]",
        // namespaces
        ".ns.g[]", "{system \"d .ns\"; k}[]", "system \"d\"", ".ns.make[][]",
        // control flow
        "{[n] s:0; i:0; while[i<n; s+:i*i; i+:1]; s} 100", "{[n] r:(); do[n; r,:count r]; r} 4", "{[n] do[n; if[n>1; :`early]]; `late} 3",
        "{$[x>0; $[x>1; `big; `one]; x<0; `neg; `zero]} each -1 0 1 2", "{[a] if[a; :a+1; 'never]; 'nothing} 1",
        "{[a] if[a; :a+1; 'never]; 'nothing} 0", "{`a`b $[x;0;1]}'[01b]", "{x;}[1]", "{}[]", "{[a] a;;} 1", "{[a;b] a+b}[1] 2", "{x+y}[1;2]",
        "{[a;b;c] c}[1;;3] 2", "{$[x<2; x; .z.s[x-1]+.z.s x-2]} 12", "{while[x; x-:1; if[x=3; :x]]; x} 10",
        // trapped signals and returns inside what is handed back
        "{@[{'oh}; 0; {x}]}[]", "{@[{x+`a}; x; {x}]} 1", "{a:1; @[{[e] e}; a; 0]}[]", "{.[{x+y}; (x;2); {x}]} 1", "{'`custom}[]", "{'\"text\"}[]",
        "{[a] select from t where p>a, p<3} 0", "{([] a: x; b: x*2)} 1 2", "{d:`a`b!1 2; d.a+d`b}[]",
        // verbs, lists, adverbs and functions made inside
        "{(x+1; x*2; x%0; x-0N)} 5", "{x+y*z-1}[1;2;3]", "{(x<3)&x>1} each til 5", "{[v] v+v*2} 1.5 2.5", "{+/[x]} til 5",
        "{{x*x} each x} til 4", "{f:{x+1}; f f x} 1", "{x {x+y}/: 1 2} 10 20", "{a:x; {x*2} each a} til 3", "{sum {x}'[x]} til 4",
        "{0N!x; x} 1", "{k:2 sublist `a xdesc ([] a: x); k`a} 3 1 2", "{x[1]} 1 2 3", "{x[;0]} (1 2;3 4)", "{[d] d[`a]+:1; d} `a`b!1 2",
        "{[l] l[0],:9; l} (1 2; 3)", "{[l] l,:4; l} 1 2 3", "{l:til 5; l[2 3]:0; l}[]", "{m:3 3#til 9; m[1;1]:100; m}[]",
        "{[a] a%:2; a} 5", "{[a] a,:`x; a} 1 2", "{x+y}'[1 2;3 4]", "{x`price} `price!5",
        // errors
        "{x+`a} 1", "{nothing}[]", "{x[0]+y}[1 2;`a]", "{[a] a:a+1; a} `s", "{if[`a; 1]}[]", "{do[`a; 1]}[]", "{[a;b;c] 1}[1;2;3;4]",
        "{x/1} 2", "{[a] a[5]:1; a} 1 2",
    ];
    let setup = "g: 10; h: 20; v: 1 2 3; t: ([] p: 1 2 3)\n\\d .ns\nk: 3\ng: {k+1}\nmake: {{k*2}}\n\\d .";
    agree(setup, &cases.map(String::from));
}

#[test]
fn calls_between_functions_do_what_they_did() {
    let cases = [
        // recursion, also too deep
        "{fib x} 12", "{euclid[x;360]} 84", "{down x} 100", "{down x} 5000", "{down x} 100",
        // arguments left out, `::` and too many or too few of them
        "{two[x;::]} 1", "{two[;x] 2} 1", "{two[x] 2} 1", "{two[x;x;x]} 1", "{none[]} 1", "{none x} 1", "{one ::} 1", "{one[]} 1",
        // arguments that are locals, assigned or used more than once
        "{two[x;x]} 1 2 3", "{[a] two[a; a:a+1]} 1", "{[a] r:two[a;a]; a,:9; (r;a)} 1 2", "{two[two[x;1]; two[2;x]]} 0",
        "{[c] if[c; k:1]; two[k;k]} 0b",
        // callees elsewhere, redefined as they run, or not functions
        "{(.ns.g x; g)} 0", "{(swap x; swap x)} 1", "{v x} 1", "{two:{x}; two x} 5", "{missing x} 1",
        // comparisons that are not of two longs, and signals from callees
        "{$[x<y; 1; 2]}[1.5; 2.5]", "{$[x<y; 1; 2]}[1 2; 3]", "{if[x<y; :1]; 0}[0N; 1]", "{while[x>0.5; x%:2]; x} 8",
        "{one `a+x} 1", "{two[x; bad x]} 1", "{@[bad; x; {x}]} 1",
    ];
    let setup = "g: 10; h: 20; v: 1 2 3\nfib: {$[x<2; x; fib[x-1]+fib x-2]}\neuclid: {[a;b] $[b=0; a; euclid[b; a mod b]]}\n\
        down: {$[x=0; 0; down x-1]}\ntwo: {[a;b] (a;b)}\nnone: {[] 7}\none: {x}\nbad: {x+`a}\nswap: {swap::{x*100}; x+1}\n\
        \\d .ns\nk: 3\ng: {k+x}\n\\d .";
    agree(setup, &cases.map(String::from));
}

#[test]
fn items_are_read_and_set_as_they_were() {
    // each of these as the value of a local `v`, changed or read at `i` with `y`
    let held = [
        "10 20 30", "1.5 2.5 3.5", "101b", "`a`b`c", "2026.01.01 2026.01.02", "\"abc\"", "`s#1 2 3", "(1;`a;\"x\")",
        "(\"ab\";\"cd\")", "1 2 3i", "`a`b!1 2", "`a`b!1.5 2.5", "`a`b!10b", "`a`b!(1 2;`x)", "10 20!`x`y", "`s#1 5!7 8",
        "([] a:1 2)", "([k:1 2] a:3 4)", "()", "5",
    ];
    let given = [("0", "7"), ("1", "2.5"), ("2", "0b"), ("0", "`z"), ("5", "1"), ("-1", "1"), ("0N", "1"), ("1i", "4"), ("0 1", "9"),
        ("`a", "7"), ("`a", "7.5"), ("`z", "1"), ("10", "`w"), ("5", "9"), ("0", "v"), ("::", "1"), ("0", "0N")];
    let mut cases = vec![];
    for v in held {
        for (i, y) in given {
            for change in [":", "+:", "-:", "&:", "%:", ",:"] {
                cases.push(format!("{{[i] v:{v}; w:v; v[i]{change}{y}; (v; w; attr v)}} {i}"));
            }
            cases.push(format!("{{[i] v:{v}; (v i; v[i])}} {i}"));
        }
    }
    cases.extend([
        // the list itself as the index or the value, a local that may not be set, and globals
        "{v:2 0 1; v[v 0]:v 1; v}[]", "{v:1 2 3; v[v 0]+:v[1]; v}[]", "{[c] if[c; v:1 2]; v[0]:9; v} 1b", "{[c] if[c; v:1 2]; v[0]:9; v} 0b",
        "{v[1]:7; v 1}[]", "{w:v; w[0]:100; (w;v)}[]", "{[i] v i} 1", "{v:1 2; v[(v:3 4 5)2]:0; v}[]", "{v:1 2; v[0]:(v:3 4 5) 2; v}[]",
        "{p:5#1b; p[0 1]:0b; i:2; while[i<5; p[i]:0b; i+:2]; p}[]", "{d:`a`b!1 2; do[3; d[`a]+:10]; (d; d`a; d`q)}[]",
    ].map(String::from));
    agree("g: 0; h: 0; v: 1 2 3", &cases);
}

#[test]
fn large_lists_of_floats_are_still_gone_through_once() {
    let cases = [
        "{[x;y] sum (x*y)+x-y}[f; f]", "{[x] r: x*2*x+1; (sum r; type r)} f", "{[x;k] sum x+x*k+x} [f; 3]", "{[x] x:x+x*x; sum x} f",
        "{[x] (x*x)+(a:x*2)*a} f", "{[x] sum (x*x)+{x*1+x} x} f", "{[x] @[{sum (x*x)+x+`a}; x; {x}]} f", "{[x;y] (x*y)+x-y}[f; 1 2f]",
        "{[x] y:x; r: (y[0]:100f; first y)+y*2; r} f", "{[x] sum x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x*x} f",
    ];
    agree("g: 0; h: 0; v: 0; f: 0.5 * til 100003", &cases.map(String::from));
}

/// Numbers that follow from a seed.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % sides
    }

    fn pick<'a>(&mut self, from: &[&'a str]) -> &'a str {
        from[self.roll(from.len() as u64) as usize]
    }

    /// An expression, of globals and locals that may or may not be set.
    fn expression(&mut self, depth: u32) -> String {
        if depth == 0 || self.roll(3) == 0 {
            // (mostly numbers, so that most programs get to their ends)
            if self.roll(20) == 0 {
                return self.pick(&["`s", "(x;y)", "1 2 3", "v", "missing"]).to_string();
            }
            return self.pick(&["0", "1", "2", "7", "x", "y", "a", "b", "c", "g", "h", "0N", "2.5"]).to_string();
        }
        let d = depth - 1;
        match self.roll(14) {
            0..=3 => {
                let verb = self.pick(&["+", "-", "*", "%", "<", "=", "&", "|", ",", "^"]);
                format!("({}){verb}{}", self.expression(d), self.expression(d))
            }
            4 => format!("({}:{})", self.pick(&["a", "b", "c", "x"]), self.expression(d)),
            5 => format!("({}{}:{})", self.pick(&["a", "b", "g", "x"]), self.pick(&["+", "*", ","]), self.expression(d)),
            6 => format!("$[{}>0; {}; {}]", self.expression(d), self.expression(d), self.expression(d)),
            7 => format!("({}; {})", self.expression(d), self.expression(d)),
            8 => format!("{} {}", self.pick(&["count", "neg", "first", "sum", "null", "type"]), self.expression(d)),
            9 => format!("twice[{}]", self.expression(d)),
            10 => format!("pair[{}; {}]", self.expression(d), self.expression(d)),
            11 => format!("v[{}]", self.expression(d)),
            12 => format!("{{x+1}} each {}", self.expression(d)),
            _ => format!("value \"{}{}1\"", self.pick(&["a", "b", "g"]), self.pick(&["+", ":", "-"])),
        }
    }

    fn statement(&mut self, depth: u32) -> String {
        if depth == 0 {
            return format!("{}:{}", self.pick(&["a", "b", "c"]), self.expression(2));
        }
        let d = depth - 1;
        match self.roll(12) {
            0 => format!("if[{}>0; {}; {}]", self.expression(1), self.statement(d), self.statement(d)),
            1 => format!("do[{}; {}]", self.roll(4), self.statement(d)),
            2 => format!("i{depth}:0; while[i{depth}<{}; i{depth}+:1; {}]", self.roll(4), self.statement(d)),
            3 => format!("if[{}>1; :{}]", self.expression(1), self.expression(1)),
            4 => format!("{}::{}", self.pick(&["a", "g", "h"]), self.expression(2)),
            5 => format!("v[{}]{}:{}", self.roll(4), self.pick(&["", "+"]), self.expression(1)),
            6 => format!("{}{}:{}", self.pick(&["a", "b", "g", "h", "v"]), self.pick(&["+", "-", "*", ",", "&"]), self.expression(2)),
            7 => format!("$[{}>0; {}; {}]", self.expression(1), self.statement(d), self.statement(d)),
            _ => format!("{}:{}", self.pick(&["a", "b", "c", "v"]), self.expression(3)),
        }
    }
}

#[test]
fn generated_functions_do_the_same_both_ways() {
    let (mut compiled, mut walked) = (session(false), session(true));
    let setup = "twice: {x*2}; pair: {[p;q] (q;p)}";
    for c in [&mut compiled, &mut walked] {
        c.eval(setup).unwrap();
    }
    let mut dice = Dice(20261130);
    let mut answered = 0;
    for _ in 0..4000 {
        let statements: Vec<String> = (0..1 + dice.roll(5)).map(|_| dice.statement(2)).collect();
        let result = dice.pick(&["(a;b;c;g)", "a", "x", "v", "(x;y;g;h)", "c"]);
        let code = format!("{{[x;y] {}; {result}}}[{}; {}]", statements.join("; "), dice.roll(5), dice.pick(&["3", "4", "1", "0N", "2.5"]));
        // (globals of the names that functions make locals, which those mean until they are set)
        for c in [&mut compiled, &mut walked] {
            c.eval("a: 100; b: 200; c: 300; g: 10; h: 20; v: 1 2 3 4").unwrap();
        }
        let answer = shown(&mut compiled, &code);
        answered += usize::from(!answer.starts_with('\''));
        assert_eq!(answer, shown(&mut walked, &code), "{code}");
        assert_eq!(shown(&mut compiled, "(a; b; c; g; h; v)"), shown(&mut walked, "(a; b; c; g; h; v)"), "globals after {code}");
    }
    // (the comparison says little if most of them signal at once)
    assert!(answered > 1600, "{answered} of 4000 answered");
}

#[test]
fn a_function_shows_its_instructions() {
    let mut c = session(false);
    c.eval("f: {[n] s:0; i:0; while[i<n; s+:i*i; i+:1]; s}").unwrap();
    let listing = c.eval(".kix.code f").unwrap().to_string();
    for part in ["r0 n, r1 s, r2 i", "Some(Multiply)", "Unless { verb: Less", "Loop", "Return { value: Reg(1) }"] {
        assert!(listing.contains(part), "{part} in {listing}");
    }
    assert!(!listing.contains("Interpret"), "{listing}");
    assert_eq!(shown(&mut c, "f 100"), "328350");
    assert!(shown(&mut c, ".kix.code {[a;a] a}").starts_with("'nyi"));
    assert!(shown(&mut c, ".kix.code 1").starts_with("'type"));
}

#[test]
fn nothing_runs_after_exit_even_where_a_trap_caught_it() {
    // whatever called the function that trapped it: a verb, an assignment that `.z.vs` hears of, or a call
    let functions = [
        "{{@[exit; x; 1]} each til 2; g::99}", "{r: {[a;b] @[exit; a; b]} over til 3; g::99}", "{r: (@[exit; ; 1]) @ 0; g::99}",
        "{r: first {@[exit; x; 1]} each enlist 0; g::99}", "{.z.vs: {[n; i] @[exit; 0; 1]}; h::1; .z.vs: {[n; i] }; g::99}",
        "{t:: 1; @[exit; 0; 1]; g::99}",
    ];
    for f in functions {
        for interpret in [false, true] {
            let server = Server::new();
            server.interpret_only(interpret);
            server.when_asked_to_quit(|_, _| {});
            let mut console = server.connect().at_console();
            console.eval("g: 0").unwrap();
            let _ = console.eval(&format!("{f}[]"));
            assert_eq!(console.quit_asked(), Some(0), "{f} interpreted: {interpret}");
            assert_eq!(shown(&mut console, "g"), "0", "{f} interpreted: {interpret}");
        }
    }
}

#[test]
fn a_cancelled_request_stops_a_compiled_loop() {
    let mut c = session(false);
    let cancel = c.cancel_flag();
    let stopper = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(100));
        cancel.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    assert_eq!(c.eval("{while[1b; ]}[]").unwrap_err().signal, "stop");
    stopper.join().unwrap();
}
