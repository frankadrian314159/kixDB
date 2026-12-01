//! Databases on disk: enumerating symbols, splayed tables, and partitioned and segmented databases.
use kixdb::{Connection, Server};

/// A connection to a durable workspace in a new directory, so that relative paths stay inside it.
fn workspace() -> (tempfile::TempDir, Connection) {
    let dir = tempfile::tempdir().unwrap();
    let connection = Server::open(dir.path()).unwrap().connect();
    (dir, connection)
}

fn check(c: &mut Connection, cases: &[(&str, &str)]) {
    for (code, expected) in cases {
        let got = c.eval(code).map(|k| k.to_string()).unwrap_or_else(|e| format!("'{}", e.signal));
        assert_eq!(&got, expected, "{code}");
    }
}

/// The names in the directory of a table that has one version: `.current`, `.lock` and that of the version.
fn one_version(table: &std::path::Path) -> String {
    let names = entries(table);
    assert_eq!(names.len(), 3, "{names:?}");
    assert!(names[0] == ".current" && names[1] == ".lock", "{names:?}");
    assert_eq!(names[2], format!(".v{}", std::fs::read_to_string(table.join(".current")).unwrap()));
    names[2].clone()
}

/// The names in a directory, in order.
fn entries(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
    names.sort();
    names
}

#[test]
fn symbols_are_enumerated() {
    let (_dir, mut c) = workspace();
    check(&mut c, &[
        ("t: .Q.en[`:db] ([] s:`a`b`a; v:1 2 3; u:`x`y`z); type t`s", "20h"),
        ("(sym; get `:db/sym; t[`v] where t[`s]=`a)", "(`a`b`x`y`z;`a`b`x`y`z;1 3)"),
        // a symbol that the domain lacks goes in only through `.Q.en`, which adds it
        ("`t insert (`c; 4; `x)", "'cast"),
        ("`t insert .Q.en[`:db] ([] s:enlist `c; v:enlist 4; u:enlist `x); (count t; last sym)", "(4;`c)"),
        ("e: .Q.ens[`:db; ([] s:`q`r); `other]; (other; type e`s; count sym)", "(`q`r;20h;6)"),
        ("`:db/t/ set t", "`:db/t/"),
        // `\l` of a directory loads the domains and tables in it; of a splayed table, that table
        ("system \"x t\"; system \"x sym\"; system \"l db\"; (exec s from t; sym 0 1)", "(`sym$`a`b`a`c;`a`b)"),
        ("system \"x t\"; system \"l db/t\"", "`t"),
        ("(count t; iasc `:db/t/v)", "(4;0 1 2 3)"),
        ("count () , t", "4"),
    ]);
}

#[test]
fn partitions_are_viewed_and_filled() {
    let (_dir, mut c) = workspace();
    check(&mut c, &[
        ("t: ([] sym:`b`a; v:1 2); q: ([] sym:enlist `a; b:enlist 9.5)", "+`sym`b!(,`a;,9.5)"),
        (".Q.dpft[`:db; 2026.01.01; `sym; `t]; .Q.dpft[`:db; 2026.01.02; `sym; `t]; .Q.dpft[`:db; 2026.01.02; `sym; `q]", "`q"),
        ("system \"x t\"; system \"x q\"; system \"l db\"; (.Q.pf; .Q.pt; date)", "(`date;`q`t;2026.01.01 2026.01.02)"),
        ("exec v from t where date=last date, sym=`a", ",2"),
        ("type exec sym from t", "20h"),
        // the first partition lacks `q` until it is filled
        ("count select from q", "1"),
        ("r: .Q.chk `:db; count each r", "1 0"),
        ("(key `:db/2026.01.01; system \"l db\"; count select from q)", "(`q`t;::;1)"),
        ("count select from q where date=2026.01.01", "0"),
        (".Q.view 2026.01.02; (.Q.pv; .Q.PV; date; count select from t)", "(,2026.01.02;2026.01.01 2026.01.02;,2026.01.02;2)"),
        (".Q.view[]; count select from t", "4"),
        ("exec v from .Q.ind[t; 1 2]", "1 2"),
    ]);
}

#[test]
fn columns_of_symbols_and_strings_are_read_in_part() {
    let (_dir, mut c) = workspace();
    // one partition with strings packed, one with them as a list, which then has rows added to the ends of its files
    c.eval("full: ([] sym: 60?`b`a`c; note: {x#\"abcdefg\"} each 60?8; n: til 60)").unwrap();
    c.eval("t: full; .Q.dpft[`:db; 2026.01.01; `n; `t]").unwrap();
    c.eval("`:db/2026.01.02/t/ set .Q.en[`:db] 40#full; `:db/2026.01.02/t/ upsert .Q.en[`:db] 40_full; delete t from `.").unwrap();
    c.eval("`:db/2026.01.03/other/ set .Q.en[`:db] ([] s: `x`y; v: (\"u\";\"vw\"); l: (1 2; `float$()); f: 1 2f)").unwrap();
    // the partitions that lack a table are given it with no rows and the columns' types
    check(&mut c, &[("r: .Q.chk `:db; count each r", "1 1 0"), ("system \"l db\"; count each (select from other; select from t)", "2 120")]);
    check(&mut c, &[("(exec t from meta select from other where date=2026.01.01) ~ exec t from meta select from other", "1b")]);
    for day in ["2026.01.01", "2026.01.02"] {
        for wanted in ["n=0", "n=59", "n in 0 1 2 41 42 59", "n>20, n<30", "n>100", "sym=`a", "n>=0"] {
            let same = format!("(`n xasc select sym: value sym, note, n from t where date={day}, {wanted}) ~ `n xasc select from full where {wanted}");
            assert_eq!(c.eval(&same).unwrap().to_string(), "1b", "{day} {wanted}");
        }
    }
}

#[test]
fn a_variable_and_a_mounted_table_replace_each_other() {
    let (_dir, mut c) = workspace();
    check(&mut c, &[
        ("`:db/2026.01.01/t/ set ([] v:1 2); system \"l db\"; exec v from t", "1 2"),
        // a value assigned to the table's name is what queries then see, until the database is mounted again
        ("t: ([] v:enlist 7); exec v from t", ",7"),
        ("{[t] exec v from t} ([] v:enlist 8)", ",8"),
        ("system \"l db\"; exec v from t", "1 2"),
    ]);
}

#[test]
fn segments_and_columns_that_differ() {
    let (_dir, mut c) = workspace();
    check(&mut c, &[
        ("`:seg/a/2026.01.01/t/ set ([] v:1 2); `:seg/b/2026.01.02/t/ set ([] v:3 4; w:5 6)", "`:seg/b/2026.01.02/t/"),
        ("`:root/par.txt 0: (\"seg/a\"; \"seg/b\"); system \"l root\"; date", "2026.01.01 2026.01.02"),
        // the last partition says which columns there are
        ("exec w from t where date=2026.01.02", "5 6"),
        ("select from t", "'mismatch"),
        ("exec v from t", "1 2 3 4"),
    ]);
}

#[test]
fn mapped_partitions_schema_evolution_and_qp() {
    let (_dir, mut c) = workspace();
    check(&mut c, &[
        // Day 1 has `t` (without `w` and `tag`) and splayed `sp`; Day 2 adds columns `w` and `tag` to `t` and adds table `q`
        ("sym: `$(); `:db/sp/ set .Q.en[`:db] ([] s:`x`y; a:10 20)", "`:db/sp/"),
        ("t: ([] sym:`b`a`b; v:10 20 30; px:1.5 2.5 3.5); .Q.dpft[`:db; 2026.01.01; `sym; `t]", "`t"),
        ("t: ([] sym:`a`c; v:40 50; px:4.5 5.5; w:7 8; tag:(\"hi\";\"yo\")); .Q.dpft[`:db; 2026.01.02; `sym; `t]", "`t"),
        ("q: ([] sym:enlist `a; b:enlist 9.5); .Q.dpft[`:db; 2026.01.02; `sym; `q]", "`q"),
        ("mem: ([] k: 1 2); system \"l db\"", "::"),
        // `.Q.qp` distinguishes partitioned (1b), splayed (0b), and in-memory / non-table values (0) without loading partitions
        ("(.Q.qp t; .Q.qp[q]; .Q.qp sp; .Q.qp get `:db/sp; .Q.qp mem; .Q.qp `t; .Q.qp 42)", "(1b;1b;0b;0b;0;0;0)"),
        // Header-only `cols`, `count`, `meta`, `.Q.cn`, `.Q.pn`, and `select count i by date`
        ("(cols t; count t; .Q.cn t; .Q.pn`t)", "(`date`sym`v`px`w`tag;5;3 2;3 2)"),
        ("(exec t from meta t; exec a from meta t)", "(\"dsjfjC\";`s`p````)"),
        ("exec x from select count i by date from t", "3 2"),
        // `.Q.MAP[]` maps partition files and reports mapped bytes in `.Q.w[]`, while still allowing partition overwrites on Windows
        ("[a: .Q.w[][`mmap]; .Q.MAP[]; (a = 0; .Q.w[][`mmap] > 0)]", "11b"),
        // Per-partition `p#sym` filtering + mapped row subset extraction across multiple partitions
        ("exec v from t where sym = `a", "20 40"),
        ("exec px from t where sym = `b, v > 15", ",3.5"),
        // Missing columns signal `'mismatch` until `.Q.bv[]` builds `.Q.vp`
        ("select from t", "'mismatch"),
        (".Q.bv[]; key .Q.vp", ",`t"),
        ("exec w from t", "0N 0N 0N 7 8"),
        ("exec tag from t", "(\"\";\"\";\"\";\"hi\";\"yo\")"),
        ("exec w from t where sym = `b", "0N 0N"),
        // `.Q.bv[`]` also adds virtual empty slices for tables absent in older partitions (`q` on 2026.01.01)
        (".Q.bv[`]; (.Q.cn q; count select from q where date = 2026.01.01)", "(0 1;0)"),
        // Overwriting an already-mapped partition succeeds cleanly
        ("t: ([] sym:enlist `z; v:enlist 99; px:enlist 9.9; w:enlist 1; tag:enlist \"ok\"); .Q.dpft[`:db; 2026.01.01; `sym; `t]", "`t"),
        ("system \"l db\"; .Q.MAP[]; (count t; exec v from t)", "(3;99 40 50)"),
    ]);
}

#[test]
fn rewriting_a_mapped_file_leaves_its_readers_alone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("column");
    std::fs::write(&path, vec![1u8; 100_000]).unwrap();
    let held = kixdb::mmap::Mmap::open(&path).unwrap();
    kixdb::mmap::write_file_replacing(&path, b"short", true).unwrap();
    assert!(held.len() == 100_000 && held.iter().all(|&b| b == 1));
    assert_eq!(std::fs::read(&path).unwrap(), b"short");
    drop(held);
    // nothing is left beside it
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn a_query_sees_a_partition_as_one_write_left_it() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::open(dir.path()).unwrap();
    let mut writer = server.connect();
    // each write gives the table `n` rows that all hold `n`
    check(&mut writer, &[
        ("w: {[n] `:db/2026.01.01/t/ set ([] x: n#n; y: n#n)}; w 1000", "`:db/2026.01.01/t/"),
        ("system \"l db\"; count t", "1000"),
    ]);
    for mapped in [false, true] {
        if mapped {
            writer.eval(".Q.MAP[]").unwrap();
        }
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            let reading = s.spawn(|| {
                let mut c = server.connect();
                while !done.load(std::sync::atomic::Ordering::SeqCst) {
                    let whole = "(exec all (x = y) & x = count x from t; (count t) in 1000 1500)";
                    check(&mut c, &[(whole, "11b"), ("exec all x = y from t where x > 0", "1b")]);
                }
            });
            for i in 0..300 {
                if reading.is_finished() {
                    break;
                }
                writer.eval(&format!("w {}", 1000 + 500 * (i % 2))).unwrap();
            }
            done.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        // what `.Q.MAP[]` holds does not outlive the files it was made from
        check(&mut writer, &[("w 7; (count t; exec distinct x from t)", "(7;,7)"), ("w 1000; count t", "1000")]);
    }
    one_version(&dir.path().join("db/2026.01.01/t"));
}

#[test]
fn tables_are_kept_as_versions_that_their_files_are_named_in() {
    let (dir, mut c) = workspace();
    let table = dir.path().join("db/t");
    check(&mut c, &[("`:db/t/ set ([] x: 1 2 3; y: 4 5 6)", "`:db/t/")]);
    let first = one_version(&table);
    check(&mut c, &[("`x xdesc `:db/t; exec x from get `:db/t", "3 2 1")]);
    assert_ne!(one_version(&table), first);
    // a column, and the list of them, are named by their place in the table's directory
    check(&mut c, &[
        ("(key `:db/t; get `:db/t/y; get `:db/t/.d; hcount[`:db/t/y] > 0)", "(`.d`x`y;6 5 4;`x`y;1b)"),
        ("`:db/t/z set 7 8 9; `:db/t/.d set `x`y`z; cols get `:db/t", "`x`y`z"),
        ("`:db/t/x set 30 20 10; exec x from get `:db/t", "30 20 10"),
        // removing the files, and then the directory, removes the table
        ("hdel each ` sv' `:db/t ,' key `:db/t; hdel `:db/t; key `:db/t", "()"),
    ]);
    assert!(!table.exists());
    // a table removed and made anew is not taken for the one that `.Q.MAP[]` holds
    check(&mut c, &[
        ("`:hdb/2026.01.01/t/ set ([] v: 1 2); system \"l hdb\"; .Q.MAP[]; exec v from t", "1 2"),
        ("d: `:hdb/2026.01.01/t; hdel each ` sv' d ,' key d; hdel d; `:hdb/2026.01.01/t/ set ([] v: 8 9); exec v from t", "8 9"),
    ]);
}

#[test]
fn tables_written_without_versions_are_read_and_then_kept_as_versions() {
    let (dir, mut c) = workspace();
    // the files of a table in its directory, as earlier versions of kixdb wrote them
    check(&mut c, &[
        ("`:db/2026.01.01/t/.d set `x`y; `:db/2026.01.01/t/x set 1 2; `:db/2026.01.01/t/y set 3 4", "`:db/2026.01.01/t/y"),
        ("system \"l db\"; (exec sum x + y from t; .Q.qp t)", "(10;1b)"),
    ]);
    let table = dir.path().join("db/2026.01.01/t");
    assert_eq!(entries(&table), [".d", "x", "y"]);
    // adding rows to one writes it whole, as a version
    check(&mut c, &[("`:db/2026.01.01/t/ upsert (0; 0); exec x from t", "1 2 0")]);
    one_version(&table);
    check(&mut c, &[("`:db/2026.01.01/t/ set ([] x: 5 6 7; y: 8 9 10); (exec x from t; count t)", "(5 6 7;3)")]);
    one_version(&table);
}

#[test]
fn a_write_that_stops_part_way_leaves_the_table_as_it_was() {
    let (dir, mut c) = workspace();
    check(&mut c, &[("`:db/2026.01.01/t/ set ([] x: 1 2; y: 3 4); system \"l db\"; exec x from t", "1 2")]);
    // part of a next version, and a `.current` not yet in place (also as earlier versions of kixdb named it)
    let table = dir.path().join("db/2026.01.01/t");
    std::fs::create_dir(table.join(".v7")).unwrap();
    std::fs::write(table.join(".v7/x"), b"half").unwrap();
    std::fs::write(table.join(".current.new"), b"7").unwrap();
    std::fs::write(table.join(".current.next"), b"7").unwrap();
    check(&mut c, &[("(exec x from t; count t)", "(1 2;2)")]);
    check(&mut c, &[("`:db/2026.01.01/t/ set ([] x: enlist 9; y: enlist 9); exec x from t", ",9")]);
    assert_eq!(entries(&table.join(one_version(&table))), [".d", "x", "y"]);
}

#[test]
fn other_processes_see_whole_versions_also_when_a_writer_is_killed() {
    use std::io::Write;
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant};
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db").display().to_string().replace('\\', "/");
    // each write gives the table `n` rows that all hold `n`
    let write = format!("w: {{[n] (`$\":{db}/2026.01.01/t/\") set ([] x: n#n; y: n#n; z: n#n)}}");
    let process = |statement: &str| -> Child {
        let mut shell = Command::new(env!("CARGO_BIN_EXE_kix")).stdin(Stdio::piped()).stdout(Stdio::null()).spawn().unwrap();
        shell.stdin.take().unwrap().write_all(format!("{write}\n{statement};\n").as_bytes()).unwrap();
        shell
    };
    assert!(process("w 1000").wait().unwrap().success());
    let whole = "(exec all (x = y) & (y = z) & x = count x from t; (count t) in 1000 1500)";
    for mapped in [false, true] {
        let mut c = Server::new().connect();
        c.eval(&format!("system \"l {db}\"")).unwrap();
        if mapped {
            c.eval(".Q.MAP[]").unwrap();
        }
        for round in 0..4 {
            let mut writer = process("{w 1000 + 500 * x mod 2} each til 1000000");
            // both sizes are seen, so what is read is what the writer wrote since the table was mounted
            let (mut seen, start) = (std::collections::HashSet::new(), Instant::now());
            while seen.len() < 2 || start.elapsed() < Duration::from_millis(100 * round) {
                check(&mut c, &[(whole, "11b")]);
                seen.insert(c.eval("count t").unwrap().to_string());
                assert!(start.elapsed() < Duration::from_secs(60), "{seen:?}");
            }
            writer.kill().unwrap();
            writer.wait().unwrap();
            check(&mut c, &[(whole, "11b")]);
            // the next writer is not held up, and what it writes is seen without mounting again
            assert!(process("w 7").wait().unwrap().success());
            check(&mut c, &[("(count t; exec distinct x from t)", "(7;,7)")]);
            assert!(process("w 1000").wait().unwrap().success());
        }
    }
    // when no reader holds an old version any more, a write leaves only its own
    assert!(process("w 1000").wait().unwrap().success());
    one_version(&dir.path().join("db/2026.01.01/t"));
}

/// What `.current` of a table says: its version and, after rows have been added to it, its rows and the bytes of each
/// column's file that hold them.
fn current(table: &std::path::Path) -> Vec<u64> {
    std::fs::read_to_string(table.join(".current")).unwrap().split(' ').map(|n| n.parse().unwrap()).collect()
}

#[test]
fn rows_are_added_to_the_ends_of_the_column_files() {
    let (dir, mut c) = workspace();
    let table = dir.path().join("db/t");
    // a row of symbols that are enumerated, longs, mixed items, a grouped column and booleans
    c.eval("row: {[s;x;m;g;b] .Q.en[`:db] ([] s: enlist s; x: enlist x; m: enlist m; g: enlist g; b: enlist b)}").unwrap();
    check(&mut c, &[("`:db/t/ set .Q.en[`:db] ([] s:`a`b; x:1 2; m:(1;`q); g:`g#5 6; b:10b)", "`:db/t/")]);
    let written = current(&table);
    assert_eq!(written.len(), 1);
    check(&mut c, &[
        ("`:db/t/ upsert row[`c; 3; 2.5; 5; 1b]", "`:db/t/"),
        ("`:db/t insert .Q.en[`:db] ([] s:`a`d; x:4 5; m:(\"hi\"; 7 8); g:6 7; b:01b)", "3 4"),
        (".[`:db/t/; (); ,; row[`b; 6; `z; 5; 0b]]", "`:db/t/"),
        ("r: get `:db/t; (value r`s; r`x; r`g; r`b)", "(`a`b`c`a`d`b;1 2 3 4 5 6;`g#5 6 5 6 7 5;101010b)"),
        ("r`m", "(1;`q;2.5;\"hi\";7 8;`sym$`z)"),
        // a column by itself, and a query of the file, are of the same rows
        ("(get `:db/t/x; count get `:db/t/s; exec x from `:db/t where g=5)", "(1 2 3 4 5 6;6;1 3 6)"),
    ]);
    let added = current(&table);
    assert_eq!((added[0], added[1], added.len()), (written[0], 6, 7));
    // what an addition that stopped part way left past the end is not read, and is written over
    let column = kixdb::storage::table_files(&table).join("x");
    std::io::Write::write_all(&mut std::fs::OpenOptions::new().append(true).open(&column).unwrap(), &[0xff; 100]).unwrap();
    check(&mut c, &[
        ("(count get `:db/t; get `:db/t/x)", "(6;1 2 3 4 5 6)"),
        ("`:db/t/ upsert row[`a; 7; 1; 5; 1b]; get `:db/t/x", "1 2 3 4 5 6 7"),
        // rows that cannot be added are refused as before
        ("`:db/t/ upsert row[`a; 8.5; 1; 5; 1b]", "'type"),
        ("`:db/t insert (`nowhere; 8; 1; 5; 1b)", "'cast"),
        ("count get `:db/t", "7"),
    ]);
    // setting or amending one column of a table that has been added to writes the table whole first
    check(&mut c, &[("`:db/t/x set 10 * get `:db/t/x; (get `:db/t/x; count get `:db/t)", "(10 20 30 40 50 60 70;7)")]);
    one_version(&table);
    check(&mut c, &[("`:db/t/ upsert row[`a; 80; 1; 5; 1b]; @[`:db/t/x; 0; :; 99]; get `:db/t/x", "99 20 30 40 50 60 70 80")]);
    one_version(&table);
    // as does removing a file of it, so that it can be removed file by file
    check(&mut c, &[("`:db/t/ upsert row[`a; 90; 1; 5; 1b]; hdel each ` sv' `:db/t ,' key `:db/t; hdel `:db/t; key `:db/t", "()")]);
}

#[test]
fn some_rows_are_added_by_writing_the_table_whole() {
    let (dir, mut c) = workspace();
    let table = dir.path().join("db/t");
    // an attribute that an addition drops: the table is written whole once, and added to from then on
    check(&mut c, &[("`:db/t/ set ([] a: `s#1 2 3; b: \"abc\"); `:db/t/ upsert ([] a: enlist 4; b: \"d\"); exec a from meta `:db/t", "``")]);
    one_version(&table);
    check(&mut c, &[
        ("`:db/t/ upsert ([] a: enlist 0; b: \"e\"); `:db/t/ upsert (5; \"f\"); `:db/t/ upsert `a`b!(6; \"g\")", "`:db/t/"),
        // a column that the rows leave out is given nulls
        ("`:db/t/ upsert ([] b: \"h\"; other: enlist 1); get `:db/t", "+`a`b!(1 2 3 4 0 5 6 0N;\"abcdefgh\")"),
    ]);
    assert_eq!(current(&table)[1], 8);
    // a column of strings has the lengths of all of them before their text, so each addition writes the table
    check(&mut c, &[("w: ([] w: (\"ab\"; \"cd\")); `:db/w/ set w; `:db/w/ upsert w; exec w from `:db/w", "(\"ab\";\"cd\";\"ab\";\"cd\")")]);
    one_version(&dir.path().join("db/w"));
    // a missing item of a mixed column is what the rest of it says it is
    check(&mut c, &[("`:db/m/ set ([] x: 1 2; m: (1 2; enlist 3)); `:db/m/ upsert enlist[`x]!enlist 3; (get `:db/m)`m", "(1 2;,3;`long$())")]);
    one_version(&dir.path().join("db/m"));
}

#[test]
fn rows_added_to_a_table_that_cannot_be_read_do_not_replace_it() {
    let (dir, mut c) = workspace();
    check(&mut c, &[("`:db/t/ set ([] x: 1 2; y: 3 4); `:db/f set ([] x: 1 2)", "`:db/f")]);
    let table = dir.path().join("db/t");
    let named = current(&table);
    std::fs::remove_file(kixdb::storage::table_files(&table).join("y")).unwrap();
    std::fs::write(dir.path().join("db/f"), b"damaged").unwrap();
    check(&mut c, &[
        ("`:db/t/ upsert ([] x: enlist 9; y: enlist 9)", "'os"),
        ("`:db/f upsert ([] x: enlist 9)", "'os"),
        ("get `:db/t/x", "1 2"),
    ]);
    assert_eq!(current(&table), named);
    assert_eq!(std::fs::read(dir.path().join("db/f")).unwrap(), b"damaged");
}

#[test]
fn earlier_versions_cannot_write_a_table_that_rows_have_been_added_to() {
    let (dir, mut c) = workspace();
    let table = dir.path().join("db/t");
    // the file that earlier versions write and then rename to `.current`
    let theirs = table.join(".current.new");
    check(&mut c, &[("`:db/t/ set ([] x: 1 2); `:db/t/ upsert ([] x: enlist 3); get `:db/t/x", "1 2 3")]);
    // it cannot be written, also after the directory in its place has been lost and rows are added again
    for rows in ["1 2 3 4", "1 2 3 4 5"] {
        assert!(theirs.is_dir() && std::fs::write(&theirs, b"7").is_err());
        std::fs::remove_dir(&theirs).unwrap();
        check(&mut c, &[(&format!("`:db/t/ upsert ([] x: enlist 1 + count get `:db/t); get `:db/t/x"), rows)]);
    }
    // a table written whole is theirs to write again
    check(&mut c, &[("`:db/t/ set ([] x: 1 2)", "`:db/t/")]);
    one_version(&table);
    // a file there already may be about to be renamed: the rows are added by writing the table whole, which removes it
    std::fs::write(&theirs, b"7").unwrap();
    check(&mut c, &[("`:db/t/ upsert ([] x: enlist 3); get `:db/t/x", "1 2 3")]);
    one_version(&table);
    check(&mut c, &[("`:db/t/ upsert ([] x: enlist 4); get `:db/t/x", "1 2 3 4")]);
    assert!(theirs.is_dir() && current(&table)[1] == 4);
}

#[test]
fn mounted_partitions_see_rows_added_to_them() {
    let (dir, mut c) = workspace();
    let table = dir.path().join("db/2026.01.01/t");
    c.eval("add: {[s;v] `:db/2026.01.01/t/ upsert .Q.en[`:db] ([] sym: enlist s; v: enlist v)}").unwrap();
    // the first addition drops the `p#` that `.Q.dpft` gave `sym`
    check(&mut c, &[("t: ([] sym: `b`a; v: 1 2); .Q.dpft[`:db; 2026.01.01; `sym; `t]; add[`c; 3]; system \"x t\"; system \"l db\"; count t", "3")]);
    for (mapped, rows) in [(false, 4), (true, 6)] {
        if mapped {
            c.eval(".Q.MAP[]").unwrap();
        }
        check(&mut c, &[("exec sum v from t where sym in `a`c, v < 4", "5")]);
        for v in rows..rows + 2 {
            c.eval(&format!("add[`d; {v}]")).unwrap();
            check(&mut c, &[(&format!("(count t; .Q.cn t; exec last v from t where sym = `d; exec last sym from t)"), &format!("({v};,{v};{v};`sym$`d)"))]);
        }
    }
    assert_eq!(current(&table)[1], 7);
}

#[test]
fn others_see_added_rows_whole_also_when_the_writer_is_killed() {
    use std::io::Write;
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant};
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db").display().to_string().replace('\\', "/");
    // every row holds its number, as numbers and as a symbol, and rows come ten at a time
    let add = format!("t: `$\":{db}/2026.01.01/t/\"\nadd: {{[] n: count get t; v: n + til 10; t upsert ([] x: v; s: `$string v; y: v)}}");
    let process = |statement: &str| -> Child {
        let mut shell = Command::new(env!("CARGO_BIN_EXE_kix")).stdin(Stdio::piped()).stdout(Stdio::null()).spawn().unwrap();
        shell.stdin.take().unwrap().write_all(format!("{add}\n{statement};\n").as_bytes()).unwrap();
        shell
    };
    assert!(process("t set ([] x: til 10; s: `$string til 10; y: til 10)").wait().unwrap().success());
    let whole = "(exec all (x = i) & (y = i) & s = `$string i from t; 0 = (count t) mod 10)";
    for mapped in [false, true] {
        let mut c = Server::new().connect();
        c.eval(&format!("system \"l {db}\"")).unwrap();
        if mapped {
            c.eval(".Q.MAP[]").unwrap();
        }
        let rows = |c: &mut Connection| c.eval("count t").unwrap().to_string().parse::<usize>().unwrap();
        for _ in 0..3 {
            let (before, start) = (rows(&mut c), Instant::now());
            let mut writer = process("{add[]} each til 1000000");
            while rows(&mut c) < before + 100 {
                check(&mut c, &[(whole, "11b")]);
                assert!(start.elapsed() < Duration::from_secs(60));
            }
            writer.kill().unwrap();
            writer.wait().unwrap();
            let left = rows(&mut c);
            check(&mut c, &[(whole, "11b")]);
            assert!(process("add[]").wait().unwrap().success());
            check(&mut c, &[(whole, "11b")]);
            assert_eq!(rows(&mut c), left + 10);
        }
    }
    // all but the first of the additions were to the ends of the files
    assert_eq!(current(&dir.path().join("db/2026.01.01/t")).len(), 5);
}

#[test]
fn processes_that_change_the_same_files_lose_nothing() {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db").display().to_string().replace('\\', "/");
    let mut c = Server::new().connect();
    c.eval(&format!("`:{db}/t/ set ([] x: 0#0); `:{db}/dot set 0#0; `:{db}/handle set 0#0; `:{db}/amended set 0 0")).unwrap();
    // two writers that each add 100 times to a table, to two lists, to a count and to the symbols
    let writers: Vec<_> = (0..2)
        .map(|w| {
            let script = format!(
                "t: `$\":{db}/t/\"; d: `$\":{db}/dot\"; h: hopen `$\":{db}/handle\"; a: `$\":{db}/amended\"; root: `$\":{db}\"\n\
                 {{t upsert ([] x: enlist x); .[d; (); ,; enlist x]; h enlist x}} each til 100;\n\
                 {{@[a; {w}; +; 1]}} each til 100;\n\
                 {{.Q.en[root] ([] s: enlist `$\"w{w}_\", string x)}} each til 100;\n"
            );
            let mut shell = Command::new(env!("CARGO_BIN_EXE_kix")).stdin(Stdio::piped()).stdout(Stdio::null()).spawn().unwrap();
            shell.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
            shell
        })
        .collect();
    for mut writer in writers {
        assert!(writer.wait().unwrap().success());
    }
    let counts = format!("(count get `$\":{db}/t/\"; count get `$\":{db}/dot\"; count get `$\":{db}/handle\"; get `$\":{db}/amended\"; count get `$\":{db}/sym\")");
    check(&mut c, &[(&counts, "(200;200;200;100 100;200)")]);
    // the lock is not listed, and does not keep a directory from being removed
    check(&mut c, &[(&format!("key `$\":{db}\""), "`amended`dot`handle`sym`t")]);
    check(&mut c, &[(&format!("d: `$\":{db}/new\"; p: ` sv d, `f; p set 1 2; .[p; (); ,; 3]; hdel p; hdel d; key d"), "()")]);
}
