//! `exit` and `\\`: they end the shell, from what its owner runs and nothing else, and leave a program that does not
//! let q end it to go on.
use kixdb::ipc::{IpcClient, IpcConfig, Listener};
use kixdb::Server;
use std::io::{Read, Write};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Run `kix` with `args` and `input`: its exit code and what it printed.
fn shell(args: &[&str], input: &str) -> (Option<i32>, String) {
    let mut kix = Command::new(env!("CARGO_BIN_EXE_kix")).args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
    // (a shell that has ended may not take all of it)
    let _ = kix.stdin.take().unwrap().write_all(input.as_bytes());
    let began = Instant::now();
    while kix.try_wait().unwrap().is_none() {
        if began.elapsed() > Duration::from_secs(60) {
            kix.kill().unwrap();
            panic!("{args:?} {input:?} did not end");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let mut printed = String::new();
    kix.stdout.take().unwrap().read_to_string(&mut printed).unwrap();
    (kix.wait().unwrap().code(), printed.replace('\r', ""))
}

#[test]
fn the_shell_ends_with_the_code_that_is_asked_for() {
    let left = ".z.exit: {-1 \"leaving \", string x;}\n";
    // not even a trap goes on, nor what follows
    let trapped = "f: {@[{exit x}; x; {-1 \"handled\"; 0}]; -1 \"after\";}\n-1 \"before\";\nf 3\n-1 \"never\";\n";
    assert_eq!(shell(&[], &format!("{left}{trapped}")), (Some(3), "before\nleaving 3\n".into()));
    assert_eq!(shell(&["-Q", "-1 \"job\";", "-Q", "exit 5", "-Q", "-1 \"next\";"], ""), (Some(5), "job\n".into()));
    assert_eq!(shell(&[], ".z.pi: {exit 8}\nanything\n-1 \"never\";\n"), (Some(8), "".into()));
    assert_eq!(shell(&[], &format!("{left}.z.ts: {{exit 7}}\n\\t 20\n")), (Some(7), "leaving 7\n".into()));
    // one that ends the process again, from `.z.exit`, changes nothing
    assert_eq!(shell(&[], ".z.exit: {exit 1}\nexit 9\n"), (Some(9), "".into()));
}

#[test]
fn two_backslashes_in_a_script_end_the_shell_and_a_saved_workspace_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("ends.q");
    std::fs::write(&script, "kept: 41 + 1\n-1 \"in the script\";\n\\\\\n-1 \"never\";\n").unwrap();
    let data = dir.path().join("data");
    let (script, data) = (script.to_str().unwrap(), data.to_str().unwrap());
    assert_eq!(shell(&["-D", data, script], "-1 \"nor the input\";\n"), (Some(0), "in the script\n".into()));
    assert_eq!(shell(&["-D", data], "-1 string kept;\nexit 0\n"), (Some(0), "42\n".into()));
}

#[test]
fn clients_and_what_runs_while_they_can_reach_the_process_cannot_end_it() {
    let server = Server::new();
    server.when_asked_to_quit(|_, code| panic!("asked to end with {code}"));
    let listener = Listener::bind(server.clone(), "127.0.0.1:0", IpcConfig::default()).unwrap();
    let mut client = IpcClient::connect_addr(&listener.local_addr().to_string(), "u", "").unwrap();
    for code in ["exit 0", "\\\\", "{exit 0}[]"] {
        assert_eq!(client.query_str(code).map_err(|e| e.signal), Err("access".into()), "{code}");
    }
    // (the refusal is an error like another, which a trap may catch)
    assert_eq!(client.query_str("@[exit; 0; {7}]").unwrap().to_string(), "7");
    assert_eq!(client.query_str("1 + 1").unwrap().to_string(), "2");
    assert_eq!(server.connect().eval("exit 0").unwrap_err().signal, "access");
    // what is typed at the console may, port or no port, and the program is told
    let mut console = server.connect().at_console();
    assert_eq!(console.eval("exit 2; 1").unwrap_err().signal, "exit");
    assert_eq!((console.quit_asked(), console.quit_asked()), (Some(2), None));
    assert_eq!(console.eval("1 + 1").unwrap().to_string(), "2");
}

#[test]
fn a_program_that_does_not_let_q_end_it_goes_on() {
    let mut console = Server::new().connect().at_console();
    assert_eq!(console.eval("exit 0").unwrap_err().signal, "nyi");
    assert_eq!(console.eval("a: 1\n\\\\\na + 1").unwrap().to_string(), "2");
    assert_eq!(console.quit_asked(), None);
}
