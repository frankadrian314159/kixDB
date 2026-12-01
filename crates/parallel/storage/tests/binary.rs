//! The `kix-shard` binary refuses to start unprotected unless told to, or to join a group it cannot answer; and it
//! takes no processor time for connections that it has no files for.
use std::process::Command;

/// (Linux only: the shell limits the node's files, and `/proc` tells how much processor time it takes.)
#[cfg(target_os = "linux")]
#[test]
fn a_node_out_of_file_descriptors_waits_without_using_the_processor() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let (script, address) = ("ulimit -n 32; exec \"$0\" --id 0 --insecure --listen \"$1\"", format!("127.0.0.1:{port}"));
    let mut node = Command::new("sh").args(["-c", script, env!("CARGO_BIN_EXE_kix-shard"), &address]).spawn().unwrap();
    let connect = || std::net::TcpStream::connect(&address);
    let pause = || std::thread::sleep(std::time::Duration::from_millis(20));
    (0..500).find(|_| connect().map_err(|_| pause()).is_ok()).expect("a node that listens");
    // more connections than it has files for: the rest wait to be accepted
    let held: Vec<_> = (0..60).map(|_| connect().unwrap()).collect();
    let ticks = || {
        let stat = std::fs::read_to_string(format!("/proc/{}/stat", node.id())).unwrap();
        // (the 14th and 15th fields, in hundredths of a second; the 2nd, a name in brackets, may hold spaces)
        stat.rsplit_once(") ").unwrap().1.split(' ').skip(11).take(2).map(|t| t.parse::<u64>().unwrap()).sum::<u64>()
    };
    std::thread::sleep(std::time::Duration::from_millis(500));
    let before = ticks();
    std::thread::sleep(std::time::Duration::from_secs(2));
    let used = ticks() - before;
    drop(held);
    node.kill().unwrap();
    node.wait().unwrap();
    assert!(used < 50, "{used} hundredths of a second of processor time in 2 seconds");
}

#[test]
fn kix_shard_insists_on_certificates() {
    let refused = |flags: &[&str], why: &str| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_kix-shard"));
        let out = cmd.args(["--id", "0", "--listen", "127.0.0.1:0"]).args(flags).output().unwrap();
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success() && said.contains(why), "{flags:?}: {said}");
    };
    refused(&[], "--insecure");
    // a replica that joins must know the others
    refused(&["--join", "--insecure"], "--join needs --replica and --peers");
    refused(&["--join", "--insecure", "--data", "d", "--replica", "4"], "--join needs --replica and --peers");
    refused(&["--join", "--insecure", "--peers", "1=127.0.0.1:1"], "--join needs --replica and --peers");
    refused(&["--node-ca", "ca.pem"], "go together");
    refused(&["--insecure", "--node-key", "node.key"], "cannot be combined");
    refused(&["--node-ca", "none.pem", "--node-cert", "none.pem", "--node-key", "none.key"], "cannot read none.pem");
}
