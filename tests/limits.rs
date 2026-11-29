//! Calls, text and lists beyond what the process has room for give q errors, and it carries on.
use kixdb::ipc::{IpcClient, IpcConfig, Listener};
use kixdb::{Connection, Server};

fn check(c: &mut Connection, code: &str, expected: &str) {
    let got = c.eval(code).map(|k| k.to_string()).unwrap_or_else(|e| format!("'{}", e.signal));
    assert_eq!(got, expected, "{}", &code[..code.len().min(80)]);
}

#[test]
fn calls_nested_too_deeply_signal_stack() {
    let mut c = Server::new().connect();
    for code in [
        "f:{f x+1}; f 1",
        "{.z.s x} 1",
        "g:{h x}; h:{g x}; g 1",
        "x:\"value x\"; value x",
        "f:{.z.s each enlist x}; f 1",
        "{.z.s x} peach 1 2 3",
    ] {
        check(&mut c, code, "'stack");
    }
    // nearly as deep as the limit works, also on a thread with little stack, and the error can be trapped
    check(&mut c, "f:{$[x>0; f x-1; 7]}; f 1900", "7");
    check(&mut c, "@[f; 5000; {`caught}]", "`caught");
}

#[test]
fn text_nested_too_deeply_signals_stack() {
    let mut c = Server::new().connect();
    c.eval("f:{x}").unwrap();
    for (open, close) in [("(", ")"), ("{", "}"), ("f[", "]"), ("f {", "}"), ("1+", "")] {
        let nested = |n: usize| format!("y: {}1{}", open.repeat(n), close.repeat(n));
        check(&mut c, &nested(100_000), "'stack");
        // (brackets that nest are not read twice at every level, which would take for ever)
        c.eval(&nested(200)).unwrap();
    }
    check(&mut c, &format!("{}1", "1+".repeat(1900)), "1901");
    // what follows the brackets still says how they are read
    check(&mut c, "a: 1 2 3; a[a 0]: 9; a[0]+: 5; a", "6 9 3");
    check(&mut c, "(10 {x+y}/ 1 2 3; {x}[2] {x*y}' 3)", "16 6");
}

#[test]
fn lists_too_large_for_memory_signal_wsfull() {
    let mut c = Server::new().connect();
    for code in [
        "til 0W",
        "til 100000000000",
        "100000000000#0",
        "-0W#1 2",
        "100000000000#([] a: 1 2)",
        "100000000000?10",
        "-5?100000000000",
        "100000 100000#0",
        "100000000000$\"a\"",
        "where 100000000000 1",
        "(til 100000) cross til 100000",
    ] {
        check(&mut c, code, "'wsfull");
    }
    check(&mut c, "count til 3", "3");
}

#[test]
fn a_server_outlives_what_a_client_runs_away_with() {
    let listener = Listener::bind(Server::new(), "127.0.0.1:0", IpcConfig::default()).unwrap();
    let mut client = IpcClient::connect_addr(&listener.local_addr().to_string(), "me", "").unwrap();
    client.query_str("kept: til 10").unwrap();
    for (code, signal) in [("{.z.s x} 1", "stack"), ("til 0W", "wsfull")] {
        assert_eq!(client.query_str(code).unwrap_err().signal, signal, "{code}");
    }
    // a value nested far more deeply than an ordinary thread has room for is used, sent and dropped
    client.query_str("x: (); do[5000; x: enlist x]; y: -9!-8!x; x ~ y").unwrap();
    client.query_str("x: y: 0").unwrap();
    assert_eq!(client.query_str("count kept").unwrap().to_string(), "10");
}
