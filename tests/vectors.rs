//! The typed loops over whole vectors give what applying the verb atom by atom gives, aggregates computed for all groups
//! at once give what each group gives alone, and `where` reads only the columns a query names without changing what it
//! can see.
use kixdb::{Connection, Server};
use std::io::Write;
use std::process::{Command, Stdio};

fn eval(c: &mut Connection, code: &str) -> String {
    c.eval(code).map(|k| k.to_string()).unwrap_or_else(|e| format!("'{}", e.signal))
}

/// Numbers and temporals of each width, with nulls.
const NUMBERS: [&str; 8] = [
    "1 2 0N 4 5",
    "5 2 3 0N 1i",
    "1 0N 3 7 5h",
    "1 0n 3.5 -0.0 5",
    "0n 2 3.5 0 4e",
    "10101b",
    "2000.01.02 0Nd 2000.01.04 2000.01.05 2000.01.03",
    "00:00:00.001 00:00:00.002 0Nt 00:00:00.005 00:00:00.004",
];
const OTHERS: [&str; 4] = ["\"abc d\"", "\"dcb a\"", "`b``a`c`b", "`c`b`a``b"];

fn agree(c: &mut Connection, whole: &str, by_atom: &str) {
    assert_eq!(eval(c, &format!("({whole}) ~ {by_atom}")), "1b", "{whole}  against  {by_atom}");
}

#[test]
fn comparisons_and_arithmetic_match_the_atom_by_atom_results() {
    let mut c = Server::new().connect();
    let numbers = NUMBERS.iter().flat_map(|a| NUMBERS.iter().map(move |b| (a, b)));
    let others = [(0, 0), (0, 1), (2, 2), (2, 3)].map(|(a, b)| (&OTHERS[a], &OTHERS[b]));
    for (a, b) in numbers.clone().chain(others) {
        c.eval(&format!("a: {a}; b: {b}")).unwrap();
        for op in ["=", "<>", "<", "<=", ">", ">="] {
            agree(&mut c, &format!("a {op} b"), &format!("a {op}' b"));
            agree(&mut c, &format!("a {op} b 1"), &format!("a {op}\\: b 1"));
            agree(&mut c, &format!("(a 2) {op} b"), &format!("(a 2) {op}/: b"));
        }
    }
    // arithmetic with a float on either side, and long with long
    let floats = |s: &str| s.contains('.') && !s.contains(':') && !s.starts_with("2000") || s.ends_with('e');
    for (a, b) in numbers.filter(|(a, b)| floats(a) || floats(b) || (**a == NUMBERS[0] && **b == NUMBERS[0])) {
        c.eval(&format!("a: {a}; b: {b}")).unwrap();
        for op in ["+", "-", "*", "%"] {
            agree(&mut c, &format!("a {op} b"), &format!("a {op}' b"));
            agree(&mut c, &format!("a {op} b 3"), &format!("a {op}\\: b 3"));
            agree(&mut c, &format!("(a 3) {op} b"), &format!("(a 3) {op}/: b"));
        }
    }
    assert_eq!(eval(&mut c, "1 2 3 = 1 2"), "'length");
    assert_eq!(eval(&mut c, "1 2 3f + 1 2f"), "'length");
    assert_eq!(eval(&mut c, "type each ((`float$()) = 1; 1 - `float$(); (`long$()) + `long$())"), "1 9 7h");
}

#[test]
fn in_and_within_match_the_atom_by_atom_results() {
    let mut c = Server::new().connect();
    for a in NUMBERS.iter().chain(&OTHERS) {
        c.eval(&format!("a: {a}")).unwrap();
        // short and long lists take different paths; so does a list of another type
        for list in ["2#a", "1_a", "12#reverse a", "a 1", "1 4", "`a`zz", "(1;`a;2.5)"] {
            agree(&mut c, &format!("a in {list}"), &format!("{{x in {list}}} each a"));
        }
        for range in ["(a 0; a 3)", "(a 3; a 0)", "(a 1; a 4)", "1 4", "0.5 4.5"] {
            if !(a.starts_with(['"', '`']) && range.contains('.')) {
                agree(&mut c, &format!("a within {range}"), &format!("{{x within {range}}} each a"));
            }
        }
    }
}

#[test]
fn grouping_and_distinct_keep_the_order_of_first_appearance() {
    let mut c = Server::new().connect();
    for (code, expected) in [
        ("distinct 3 1 3 0N 1 0N", "3 1 0N"),
        ("count distinct 0n 0n -0.0 0.0", "2"),
        ("distinct `b`a``b`", "`b`a`"),
        ("count distinct (\"ab\";\"cd\";\"ab\")", "2"),
        ("count distinct (1;1i;1)", "2"),
        ("g: group \"abab\"; (key g; value g) ~ (\"ab\"; (0 2; 1 3))", "1b"),
        ("t: ([] a: 1 1 2 2 1; b: `x`y`x`x`x; v: 1 2 3 4 5); exec v from 0!select sum v by a, b from t", "6 2 7"),
        ("count distinct select a, b from t", "3"),
        ("exec m from update m: sum v by a, b from t", "6 2 7 7 6"),
        ("exec v from t where v = (max; v) fby ([] a; b)", "2 4 5"),
    ] {
        assert_eq!(eval(&mut c, code), expected, "{code}");
    }
}

#[test]
fn narrow_and_wide_ranges_of_values_look_up_and_group_alike() {
    let mut c = Server::new().connect();
    // `a` spans few values (found in a table with a slot for each), `w` the same ones spread far apart (hashed)
    c.eval("a: -3 + 2000?7; b: 2000?`x`y`z; d: 1999.12.29 + a; w: a * 1000000000000").unwrap();
    c.eval("t: ([] a; b; d; w); p: 2000?100000; q: 2000?100000").unwrap();
    // long lists, with values below, between and above theirs, and nulls and infinities on either side
    for list in ["-3 -1 1 2 3 5 7 9 11 13", "til 100", "-100 + til 98", "0N 0W -0W 1 2 3 4 5 6 7", "(til 10), 1000000000000"] {
        for values in ["a", "a, 0N 0W -0W"] {
            agree(&mut c, &format!("({values}) in {list}"), &format!("{{x in {list}}} each ({values})"));
        }
    }
    agree(&mut c, "d in 1999.12.29 + til 10", "a in til 10");
    for (narrow, wide) in [
        ("value group a", "value group w"),
        ("value group d", "value group w"),
        ("1000000000000 * distinct a", "distinct w"),
        ("value select i by a, b from t", "value select i by w, b from t"),
        ("value select i by b, a from t", "value select i by b, w from t"),
        // three columns: all spanning few values, some, none, and too many combinations for a table
        ("value select i by a, b, d from t", "value select i by w, b, d from t"),
        ("value select i by a, b, d from t", "value select i by w, w, w, b from t"),
        ("value select i by a, a, a from t", "value select i by w, w, w from t"),
        ("count distinct ([] p; q; a)", "count distinct flip (p; q; a)"),
        // two columns whose pairs are too many for a table
        ("count distinct ([] p; q)", "count distinct flip (p; q)"),
    ] {
        agree(&mut c, narrow, wide);
    }
    assert_eq!(eval(&mut c, "(count distinct `long$(); count select by a, b from 0#t; (`long$()) in til 20)"), "(0;0;`boolean$())");
}

#[test]
fn aggregates_over_all_groups_at_once_match_the_group_by_group_results() {
    let mut c = Server::new().connect();
    c.eval(
        "t: ([] k: 2 1 2 1 3 2; j: 1 0N 3 4 5 6; f: 1.5 2 0n 4 5 6; s: `a`b`a``b`a; d: 2000.01.01 + 5 0N 3 1 2 4; \
         w: (\"p\"; \"qq\"; \"\"; \"r\"; \"s\"; \"t\"))",
    )
    .unwrap();
    c.eval("some: 1 3 5").unwrap();
    let aggregates = ["sum", "count", "avg", "min", "max", "first", "last", "med", "prd", "var", "dev", "svar", "sdev"];
    let mut exprs: Vec<String> = aggregates.iter().flat_map(|a| ["j", "f", "s", "d", "w", "i"].map(|x| format!("{a} {x}"))).collect();
    exprs.extend(
        [
            "count distinct s", "last distinct j", "sum f * 1 - j", "sum j in some", "sum not s in `a`c", "sum j within 2 5",
            "(sum j * s = `a) % sum j", "100.0 * (sum f) % count i", "0 ^ min j", "neg max f", "(first d) + count i",
            "j wsum f", "j wavg f", "not min d", "null first w", "count first w", "sum 1", "first some", "sum j + some",
            // the same for every group
            "1b", "2 + 3", "neg 2.5", "`x", "0n",
        ]
        .map(String::from),
    );
    for e in &exprs {
        for tail in ["by k from t", "by s, k from t where i <> 2", "by k: 2 xbar k from t"] {
            // a lambda around the expression has it evaluated group by group
            let (whole, each) = (format!("select r: {e} {tail}"), format!("select r: {{x}} {e} {tail}"));
            match eval(&mut c, &whole) {
                error if error.starts_with('\'') => assert_eq!(error, eval(&mut c, &each), "{whole}"),
                _ => agree(&mut c, &whole, &each),
            }
        }
    }
    for (code, expected) in [
        ("value exec sum j by k from t", "4 10 5"),
        ("(select ok: 1b, n: count i by k from t) ~ ([k: 1 2 3] ok: 111b; n: 2 3 1)", "1b"),
        // keys sort by every column, the first one first
        ("(key select count i by s, k from t) ~ ([] s: ``a`b`b; k: 1 2 1 3)", "1b"),
        ("exec r from select r: (sum j) % count i, q: sums j by k from t", "2 3.333333 5"),
    ] {
        assert_eq!(eval(&mut c, code), expected, "{code}");
    }
}

#[test]
fn patterns_and_filters_match_what_they_should() {
    let mut c = Server::new().connect();
    // a `*` does not cross lines, so the fourth text, of two lines, matches none of these
    c.eval("s: (\"ab\"; \"abc\"; \"cab\"; \"a\nb\"; \"\"; \"ba\")").unwrap();
    for (pattern, expected) in [
        ("a*", "110000b"),
        ("*b", "101000b"),
        ("*b*", "111001b"),
        ("a*c", "010000b"),
        ("*", "111011b"),
        ("**", "111011b"),
        ("", "000010b"),
        ("?b", "100000b"),
        ("[bc]a*", "001001b"),
    ] {
        for text in ["s", "(`$s)"] {
            assert_eq!(eval(&mut c, &format!("{text} like \"{pattern}\"")), expected, "{text} like {pattern}");
        }
    }
    // characters that mean something to a regular expression stand for themselves
    assert_eq!(eval(&mut c, "(\"a.b\"; \"axb\"; \"a+(b\"; \"a$\") like \"a.*\""), "1000b");
    assert_eq!(eval(&mut c, "(\"a+(b\" like \"*+(*\"; \"a$\" like \"*$\"; `ab like \"*b\")"), "111b");
    // clause by clause, keeping many rows, few, all or none, gives the rows that all the conditions together give
    c.eval("t: ([] id: til 997; a: (til 997) mod 10; b: (til 997) mod 7)").unwrap();
    for (a, b) in [(-1, 7), (4, 3), (8, 1), (9, 7), (-1, 0)] {
        agree(&mut c, &format!("exec id from t where a > {a}, b < {b}"), &format!("where (t[`a] > {a}) & t[`b] < {b}"));
    }
}

#[test]
fn queries_see_the_columns_they_name_however_they_name_them() {
    let mut c = Server::new().connect();
    c.eval("t: ([] a: 1 2 3 4; b: 10 20 30 40; c: `w`x`y`z; s: (\"p\"; \"qq\"; \"r\"; \"ss\"))").unwrap();
    c.eval("alias: value").unwrap();
    for (code, expected) in [
        ("exec c from t where a > 1, b < 40", "`x`y"),
        ("exec alias \"a + b\" from t where a > 3", ",44"),
        ("count select i from t where a > 1, b < 40", "2"),
        ("exec count i from t where a > 1, i > 0", "3"),
        ("cols select from t where a > 1, b < 40", "`a`b`c`s"),
        ("exec s from t where c in `x`z, a > 2", ",\"ss\""),
        // names reached at run time
        ("exec value \"a + b\" from t where a > 1, value \"b < 40\"", "22 33"),
        ("exec get `b from t where a > 3", ",40"),
        ("exec eval (+;`a;`b) from t where a > 3", ",44"),
        ("exec d from update d: a + b from t where b > 10, c <> `z", "0N 22 33 0N"),
        ("exec m from update m: sum b by c from t where a > 2", "0N 0N 30 40"),
    ] {
        assert_eq!(eval(&mut c, code), expected, "{code}");
    }
}

#[test]
fn large_vectors_split_across_threads_give_the_same_answers_in_the_same_order() {
    // (long enough for every filter, aggregate and grouping to be shared out)
    let mut c = kixdb::Server::new().connect();
    c.eval("n: 300000; t: ([] g: (til n) mod 7; h: (til n) mod 100003; s: `a`bb`c ((til n) mod 3); x: til n; f: 0.5 * til n)").unwrap();
    let n = 300_000i64;
    let by_group: Vec<i64> = (0..7).map(|g| (0..n).filter(|x| x % 7 == g).sum()).collect();
    let by_group = by_group.iter().map(i64::to_string).collect::<Vec<_>>().join(" ");
    for (code, expected) in [
        ("exec (sum x; sum x + x; min x; max x) from t", format!("({}; {}; 0; {})", n * (n - 1) / 2, n * (n - 1), n - 1)),
        ("exec (sum f; avg f; min f; max f) from t", format!("({:?}; {:?}; 0.0; {:?})", (n * (n - 1) / 2) as f64 / 2.0, (n - 1) as f64 / 4.0, (n - 1) as f64 / 2.0)),
        ("(max 0n , 0.5 * til n; min 0N , 5 + til n)", format!("({:?}; 5)", (n - 1) as f64 / 2.0)),
        ("exec x from t where 5 = x mod 100000", "5 100005 200005".into()),
        ("count select from t where x >= 1000, x < 201000, s like \"b*\"", "66667".into()),
        ("exec sum x by g from t", format!("(til 7)!{by_group}")),
        ("(distinct exec h from t) ~ til 100003", "1b".into()),
        ("exec (count i; first x; last x) from t where h = 100002", "2 100002 200005".into()),
        ("count select count i by h from t", "100003".into()),
        ("exec count i by s from t", "`a`bb`c!100000 100000 100000".into()),
        ("count select count i by g, s from t", "21".into()),
        ("(t[`x] iasc exec g from t) 0 1 2", "0 7 14".into()),
    ] {
        let got = c.eval(code).unwrap_or_else(|e| panic!("{code}: {e}"));
        assert_eq!(got, c.eval(&expected).unwrap(), "{code}: {got}");
    }
}

/// Times of day, points in time and spans, with nulls and infinities.
const TIMES: [&str; 8] = [
    "2026.01.01D12 0Np 2000.01.01D 0Wp 1999.01.01D",
    "0D01 0Nn -0D00:00:01 0Wn 2D",
    "2026.01 0N 1999.12 0W 2000.01m",
    "12:00 0N 00:01 0W 23:59u",
    "12:00:00 0N 00:00:01 0W 23:59:59v",
    "12:00:00.000 0Nt 00:00:00.001 0Wt 23:59:59.999",
    "1 0N -7 0W 3",
    "5 0N 0 2 -3i",
];

#[test]
fn division_time_arithmetic_choosing_filling_and_casts_match_the_atom_by_atom_results() {
    let mut c = Server::new().connect();
    let all = || NUMBERS.iter().chain(&TIMES);
    // (also on lists long enough to be worked through on several threads)
    let pairs = all().flat_map(|a| all().map(move |b| (a, b, 5))).chain([(&NUMBERS[0], &NUMBERS[3], 100_001), (&TIMES[0], &TIMES[1], 100_001)]);
    for (a, b, n) in pairs {
        c.eval(&format!("a: {n}#({a}); b: {n}#reverse {b}; k: {n}#10110b")).unwrap();
        for op in ["div", "mod", "+", "-", "^"] {
            for (whole, by_atom) in [(format!("a {op} b"), format!("a {op}' b")), (format!("a {op} b 0"), format!("a {op}\\: b 0")), (format!("(a 0) {op} b"), format!("(a 0) {op}/: b"))] {
                // (pairs of types that a verb does not take must signal the same either way)
                if eval(&mut c, &by_atom).starts_with('\'') {
                    assert_eq!(eval(&mut c, &whole), eval(&mut c, &by_atom), "{a} {op} {b}");
                } else {
                    agree(&mut c, &whole, &by_atom);
                }
            }
        }
        agree(&mut c, "?[k; a; b]", "{$[k x; a x; b x]} each til count k");
        agree(&mut c, "?[k; a; a 1]", "{$[k x; a x; a 1]} each til count k");
    }
    for a in NUMBERS.iter().take(6) {
        c.eval(&format!("a: {a}")).unwrap();
        for to in ["boolean", "short", "int", "long", "real", "float"] {
            agree(&mut c, &format!("`{to}$a"), &format!("{{`{to}$x}} each a"));
        }
    }
}

#[test]
fn text_is_read_and_lists_are_cut_grouped_and_compared_as_item_by_item() {
    let mut c = Server::new().connect();
    c.eval("s: 100001#(\"1\"; \" -7 \"; \"3.5\"; \"\"; \"x\"; \"2026.01.02\"; \"12:34:56.789\"); t: ([] s: s)").unwrap();
    for to in "BHIJEFSPDMNTUVZ".chars() {
        agree(&mut c, &format!("\"{to}\"$s"), &format!("{{\"{to}\"$x}} each s"));
        agree(&mut c, &format!("\"{to}\"$t`s"), &format!("\"{to}\"$s"));
    }
    for a in NUMBERS.iter().chain(&TIMES).chain(&OTHERS) {
        c.eval(&format!("a: {a}; w: (\"ab\"; \"c\"; \"\"; \"de\"; \"f\"); g: ([] a: a; w: w)")).unwrap();
        for list in ["a", "g`w", "(1; `a; \"bc\"; 2.5; 0N)"] {
            c.eval(&format!("l: {list}")).unwrap();
            agree(&mut c, "3#l", "l til 3");
            agree(&mut c, "-2#l", "l 3 4");
            agree(&mut c, "2_l", "l 2 3 4");
            agree(&mut c, "-2_l", "l 0 1 2");
            agree(&mut c, "1 3 sublist l", "l 1 2 3");
            agree(&mut c, "0 2 2 cut l", "(l 0 1; 0#l; l 2 3 4)");
        }
        agree(&mut c, "3#g", "g til 3");
        agree(&mut c, "a inter 2#a", "a where a in 2#a");
        agree(&mut c, "a except 2#a", "a where not {any x~/:y}[; 2#a] each a");
        agree(&mut c, "`k xasc 0!`k xgroup ([] k: a,a; v: til 10)", "0!select v by k from ([] k: a,a; v: til 10)");
    }
}

#[test]
fn moving_windows_give_what_each_window_gives_alone() {
    let mut c = Server::new().connect();
    // (floats that add exactly, so that the order of the additions does not show)
    for a in ["1 2 0N 4 5 -7 0N 0N 0N 3 9", "5 0N 2 -3 0N 1 1i", "1.5 0n 2 -0.5 4 4 0n 8", "0N 0N 0N", "2000.01.05 0Nd 2000.01.02 2000.01.09"] {
        c.eval(&format!("a: {a}")).unwrap();
        for w in [1, 2, 3, 4, 7, 100] {
            // the items of each window
            c.eval(&format!("s: {{[i] a (0 | i + 1 - {w}) + til {w} & i + 1}} each til count a")).unwrap();
            agree(&mut c, &format!("`float${w} mmin a"), "{$[all null x; 0n; `float$min x where not null x]} each s");
            agree(&mut c, &format!("`float${w} mmax a"), "{$[all null x; 0n; `float$max x where not null x]} each s");
            agree(&mut c, &format!("`long${w} mcount a"), "`long${sum not null x} each s");
            if !a.contains("2000") {
                agree(&mut c, &format!("`float${w} msum a"), "`float${sum x where not null x} each s");
                agree(&mut c, &format!("{w} mavg a"), "{(sum x) % count x: `float$x where not null x} each s");
                agree(&mut c, &format!("all (null d) | 1e-9 > abs d: ({w} mdev a) - {{dev x where not null x}} each s"), "1b");
                agree(&mut c, &format!("null {w} mdev a"), "{all null x} each s");
            }
        }
    }
    for (code, expected) in [
        // an infinity that has left a window leaves no trace, and a large number no error
        ("3 msum 1 0w 1 1 1 1f", "1 0w 0w 0w 3 3"),
        ("2 mavg 0w -0w 2 4f", "0w 0n -0w 3"),
        ("2 mdev 1 0w 3 5f", "0 0n 0n 1"),
        ("last 2 msum 1e17 1 1 1", "2f"),
        ("2 mmin `s#1 3 5", "1 1 3"),
        ("type each (3 msum `long$(); 3 mavg `long$(); 3 mcount `long$())", "7 9 6h"),
    ] {
        assert_eq!(eval(&mut c, code), expected, "{code}");
    }
}

#[test]
fn reading_along_a_list_and_searching_one_match_the_item_by_item_results() {
    let mut c = Server::new().connect();
    for a in NUMBERS.iter().filter(|a| !a.ends_with('b')).chain(&TIMES).chain(&OTHERS) {
        c.eval(&format!("a: {a}")).unwrap();
        agree(&mut c, "prev a", "a -1 + til count a");
        agree(&mut c, "next a", "a 1 + til count a");
        agree(&mut c, "differ a", "{(x = 0) or not a[x] ~ a x - 1} each til count a");
        agree(&mut c, "fills a", "{$[null y; x; y]}\\[a]");
        agree(&mut c, "mins a", "{$[null y; x; null x; y; y < x; y; x]}\\[a]");
        agree(&mut c, "maxs a", "{$[null y; x; null x; y; y > x; y; x]}\\[a]");
        c.eval("s: asc a; p: a, reverse a").unwrap();
        agree(&mut c, "s bin p", "{-1 + sum not s > x} each p");
        agree(&mut c, "s binr p", "{sum s < x} each p");
        agree(&mut c, "s bin a 0", "-1 + sum not s > a 0");
    }
    for (code, expected) in [
        ("deltas 5 7 0N 4 10", "5 2 0N 0N 6"),
        ("sums 1.5 0n 2", "1.5 1.5 3.5"),
        ("0 10 20 bin -5 0 15 99", "-1 0 1 2"),
        ("1 3 5 bin 2.5 3.0 7.0", "0 1 2"),
        ("5 xbar 12 0N -3", "10 0N -5"),
    ] {
        assert_eq!(eval(&mut c, code), expected, "{code}");
    }
}

#[test]
fn dictionaries_look_up_many_keys_as_they_do_one() {
    let mut c = Server::new().connect();
    for d in [
        "`a`b`c`b!1 2 3 4",
        "(`u#10 20 30)!`x`y`z",
        "`s#10 20 30!1.5 2 3",
        "`s#`b`d`f!(\"one\"; \"two\"; \"three\")",
        "(`g#3 1 3 2)!(1 2; 3 4; 5 6; 7 8)",
    ] {
        c.eval(&format!("d: {d}")).unwrap();
        let keys = if d.contains('`') && d.contains("!1 2 3 4") || d.contains("`b`d`f") { "`a`b`c`d`e`g`zz``f`b`b" } else { "5 10 15 20 30 35 1 3 0N 2 10" };
        agree(&mut c, &format!("d {keys}"), &format!("{{d x}} each {keys}"));
        // (a few keys, as against more than are looked for one at a time)
        agree(&mut c, &format!("d 3#{keys}"), &format!("{{d x}} each 3#{keys}"));
    }
    for (code, expected) in [
        ("d: `s#10 20 30!1 2 3; d 5 10 15 30 99", "0N 1 1 3 3"),
        ("d 25", "2"),
        ("d 5", "0N"),
    ] {
        assert_eq!(eval(&mut c, code), expected, "{code}");
    }
}

#[test]
fn as_of_and_window_joins_agree_however_the_quotes_are_stored() {
    let mut c = Server::new().connect();
    c.eval("n: 200; q: ([] s: `a`b`c ((7 * til n) mod 11) mod 3; t: (13 * til n) mod 101; v: til n)").unwrap();
    c.eval("r: ([] s: `a`b`c`d (til 60) mod 4; t: -3 + (17 * til 60) mod 110)").unwrap();
    // by sym and time, and by sym alone, so that times within a sym are out of order
    c.eval("p: `s`t xasc q; update `p#s from `p; u: `s xasc q; update `p#s from `u").unwrap();
    // the last of the quotes, by time, that is not after each trade
    c.eval("at: {[q; s; t] i: where (q[`s] = s) & q[`t] <= t; $[count i; q[`v] last i iasc q[`t] i; 0N]}").unwrap();
    for quotes in ["q", "p", "u"] {
        agree(&mut c, &format!("exec v from aj[`s`t; r; {quotes}]"), &format!("at[{quotes}]'[r`s; r`t]"));
    }
    c.eval("w: (r[`t] - 10; r[`t] + 5)").unwrap();
    for quotes in ["q", "p"] {
        for join in ["wj", "wj1"] {
            // built-in aggregates, and the same as functions of the user's
            let built_in = format!("{join}[w; `s`t; r; ({quotes}; (sum; `v); (max; `t))]");
            let own = format!("{join}[w; `s`t; r; ({quotes}; ({{sum x}}; `v); ({{max x}}; `t))]");
            agree(&mut c, &built_in, &own);
        }
    }
    let empty = "exec v from wj1[(200 300; 201 301); `s`t; ([] s: `a`z; t: 200 300); (q; (first; `v))]";
    assert_eq!(eval(&mut c, empty), "0N 0N");
}

#[test]
fn many_groups_and_runs_of_one_key_give_the_same_totals() {
    let mut c = Server::new().connect();
    // (long enough to be shared out, with more groups than fit in a small table and keys in runs and out of them)
    c.eval("n: 400000; t: ([] g: (til n) mod 3000; r: (til n) div 100; w: 1000000000000 * (til n) div 100; x: til n)").unwrap();
    for (code, expected) in [
        ("exec (sum v; sum m) from select v: sum x, m: max x by g from t", "79999800000 1195498500"),
        ("exec v 0 1 2999 from select v: sum x by g from t", "26733000 26733134 26732867"),
        ("(value select v: sum x by r from t) ~ value select v: sum x by w from t", "1b"),
        ("exec (count v; sum v; last v) from select v: sum x by w from t", "4000 79999800000 39994950"),
    ] {
        assert_eq!(eval(&mut c, code), expected, "{code}");
    }
}

#[test]
fn verbs_of_two_numbers_give_what_the_loops_over_lists_give() {
    let mut c = Server::new().connect();
    // (applied to atoms, many verbs take a short way of their own)
    let numbers = ["0", "1", "-7", "3", "0N", "0W", "-0W", "9223372036854775806", "0f", "-0f", "2.5", "-4f", "0n", "0w", "-0w"];
    for a in numbers {
        for b in numbers {
            for op in ["+", "-", "*", "%", "=", "<>", "<", "<=", ">", ">=", "&", "|", "div", "mod"] {
                // (a number and a list of one take the long way)
                let (atoms, listed) = (format!("({a}) {op} ({b})"), format!("first ({a}) {op} enlist {b}"));
                match eval(&mut c, &listed) {
                    error if error.starts_with('\'') => assert_eq!(eval(&mut c, &atoms), error, "{atoms}"),
                    _ => agree(&mut c, &atoms, &listed),
                }
            }
        }
        agree(&mut c, &format!("neg ({a})"), &format!("first neg enlist {a}"));
    }
    assert_eq!(eval(&mut c, "(not 1b; not 0b; neg 5; neg 0N)"), "(0b;1b;-5;0N)");
    // in a function, a global and a local change where they are
    assert_eq!(eval(&mut c, "g: 1; f: {[n] s: 0; i: 0; while[i < n; s+: i; i+: 1; g+: 1]; s}; (g; f 100)"), "101 4950");
}

#[test]
fn several_operators_in_one_pass_give_what_they_give_one_at_a_time() {
    let mut c = Server::new().connect();
    // (lists long enough to be taken together, with nulls and infinities; `j` is longs, which are not)
    c.eval("n: 100003; x: n#1.5 0n -2 0w 0 -0w 4; y: n#3 -0.5 0n 0 7.25; z: n#2 2 0n 5; j: n#1 0N 3; s: 10#1 2.5; k: 3; m: 0N; f: 0.5").unwrap();
    // each verb applied alone, by a function
    c.eval("g: {[v; a; b] $[v = \"+\"; a + b; v = \"-\"; a - b; v = \"*\"; a * b; a % b]}").unwrap();
    for e in [
        "(x*y)+z-x", "x%y%z", "(x-y)*(z-x)", "x+y+z+x+y", "((x*y)+z)*(x-y)+z*z", "1-x*2.5", "f*x+k", "(x+m)-y", "x*1-f", "(k+k)*x",
        // a part that is not floats is worked out where it stands, long arithmetic as longs
        "x*9223372036854775806+5", "(j*j)+x", "x+j*k", "(x*y)+j", "(s*s)+s", "(x*y)+5i", "(x*y)+2000.01.01",
        // more verbs than are left pending at once, a single verb, and parts that are not arithmetic
        "x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x*y",
        "x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x+x*y", "x*y", "(reverse x)+y*sums z",
    ] {
        let parts = one_at_a_time(e);
        agree(&mut c, e, &parts);
        assert_eq!(eval(&mut c, &format!("type {e}")), eval(&mut c, &format!("type {parts}")), "{e}");
    }
    // what signals, signals as it would one verb at a time
    for code in ["(x*y)+s", "(x*s)+y", "x+y*`a", "(x*y)+nothing", "nothing+x*y", "nothing+x*`a", "(x*`a)+nothing"] {
        let expected = eval(&mut c, &one_at_a_time(code));
        assert!(expected.starts_with('\''), "{code}: {expected}");
        assert_eq!(eval(&mut c, code), expected, "{code}");
    }
    assert_eq!(eval(&mut c, "{[a; b] (a * b) + a - 1}[x; y] ~ (x * y) + x - 1"), "1b");
    assert_eq!(eval(&mut c, "t: ([] p: x; d: y); (exec sum p * (1 - d) * 1 + d from t) ~ sum t[`p] * {x} (1 - t`d) * {x} 1 + t`d"), "1b");
    assert_eq!(eval(&mut c, "(2+3*4; {x + y * 2}[1; 0N]; 1 2 + 3 * 4)"), "(14;0N;13 14)");
    // what an argument changes, a verb that was noted before it does not see
    assert_eq!(eval(&mut c, "g: 100003#1 2f; r: {g[0]: 100f; first g}[] + g * 2; (r 0 1; first g)"), "(102 104f;100f)");
}

#[test]
fn a_chain_of_verbs_too_long_to_leave_pending_as_a_whole_is_worked_out_in_parts() {
    // (in a shell of its own, where the threads that share the work have the stacks that a program gives them, and not
    // the large ones that tests are given)
    let mut shell = Command::new(env!("CARGO_BIN_EXE_kix")).env_remove("RUST_MIN_STACK").stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
    let script = b"one: 100003#1f\nt: {(+; `one; x)}/[20000; `one]\n(first; last)@\\: eval t\n\\\\\n";
    shell.stdin.take().unwrap().write_all(script).unwrap();
    let ran = shell.wait_with_output().unwrap();
    assert_eq!(String::from_utf8_lossy(&ran.stdout).trim(), "20001 20001f", "{}", ran.status);
}

/// `e` with every verb applied by the function `g`, which keeps them apart.
fn one_at_a_time(e: &str) -> String {
    // the verbs of q group from the right: the first one outside brackets is applied last
    let mut depth = 0;
    for (at, ch) in e.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth -= 1,
            '+' | '-' | '*' | '%' if depth == 0 => {
                return format!("g[\"{ch}\"; {}; {}]", one_at_a_time(&e[..at]), one_at_a_time(&e[at + 1..]));
            }
            _ => {}
        }
    }
    e.strip_prefix('(').and_then(|inner| inner.strip_suffix(')')).map_or_else(|| e.to_string(), one_at_a_time)
}

#[test]
fn a_sum_of_arithmetic_is_the_sum_of_the_list_it_would_make() {
    let mut c = kixdb::Server::new().connect();
    c.eval("n: 300007; x: n?1000f; y: n?1000f; x[n?n]: 0n; y[n?n]: 0n; same: {(-8!x)~-8!y}").unwrap();
    for code in [
        "same[sum x*y; {sum x} x*y]", "same[sum x+y*2; {sum x} x+y*2]", "same[sum (x-y)%x; {sum x} (x-y)%x]", "same[sum x*0n; {sum x} x*0n]",
        "same[sum 3#x*y; {sum x} 3#x*y]", "same[{[x;y] sum x*y}[x;y]; {sum x} x*y]", "same[{[x] a:sum (x*x)+x; a} x; {sum x} (x*x)+x]",
        "same[exec sum a*b from ([] a: x; b: y); {sum x} x*y]", "sum[1 2*3]=9", "(sum (1 2;3 4)*2) ~ 8 12",
        // weighted sums are the sums of the products
        "same[x wsum y; sum x*y]", "1e-9>abs (x wavg y)-(x wsum y)%sum x where not null y", "(3 4 wsum 1 2) = 11f",
    ] {
        assert_eq!(c.eval(code).unwrap().to_string(), "1b", "{code}");
    }
    for failing in ["sum x*1 2", "sum x+`a", "{sum x*y}[1 2 3f; 1 2f]"] {
        assert!(c.eval(failing).is_err(), "{failing}");
    }
}
