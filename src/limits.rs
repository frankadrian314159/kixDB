//! What turns a runaway into a q error where it would otherwise end the process: calls or text nested too deeply
//! (`'stack`) and lists too large for memory (`'wsfull`). Also the room on the stack that deeply nested values need,
//! and the pause a server takes when it can accept no more connections.
use crate::error::{KError, KResult};
use std::cell::Cell;
use std::io;
use std::thread::{Builder, JoinHandle};
use std::time::Duration;

/// The most calls that may be running inside one another, and the most levels that source text may nest.
pub const MAX_DEPTH: usize = 2000;

/// The stack of a thread that runs q: address space, of which memory is used only as deep as the thread goes.
const THREAD_STACK: usize = 256 << 20;

/// The `'stack` error.
pub fn too_deep(what: &str) -> KError {
    KError::new("stack", format!("{what} nested more than {MAX_DEPTH} deep"))
}

/// Run `f` with room on the stack, whatever thread this is: a new piece of stack is made when little is left.
pub fn with_stack<T>(f: impl FnOnce() -> T) -> T {
    stacker::maybe_grow(1 << 20, 32 << 20, f)
}

/// Run a call (of a function, or of source text), unless `MAX_DEPTH` of them are running on this thread already.
pub fn nested<T>(f: impl FnOnce() -> KResult<T>) -> KResult<T> {
    thread_local!(static DEPTH: Cell<usize> = const { Cell::new(0) });
    struct Leave;
    impl Drop for Leave {
        fn drop(&mut self) {
            DEPTH.set(DEPTH.get() - 1);
        }
    }
    if DEPTH.get() >= MAX_DEPTH {
        return Err(too_deep("calls"));
    }
    DEPTH.set(DEPTH.get() + 1);
    let _leave = Leave;
    with_stack(f)
}

/// Start a thread that has room for deeply nested values.
pub fn spawn<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> JoinHandle<T> {
    Builder::new().stack_size(THREAD_STACK).spawn(f).expect("failed to start a thread")
}

/// Let a program open as many files as the system allows it (up to 10,240): each client of a server takes three, and
/// macOS starts a process with room for 256.
#[cfg(target_os = "macos")]
pub fn raise_open_files() {
    #[repr(C)]
    struct Rlimit {
        soft: u64,
        hard: u64,
    }
    extern "C" {
        fn getrlimit(resource: i32, limit: *mut Rlimit) -> i32;
        fn setrlimit(resource: i32, limit: *const Rlimit) -> i32;
    }
    const RLIMIT_NOFILE: i32 = 8;
    let mut limit = Rlimit { soft: 0, hard: 0 };
    // SAFETY: `limit` is what the calls read and write; a refusal leaves the limit as it was
    unsafe {
        if getrlimit(RLIMIT_NOFILE, &mut limit) == 0 && limit.soft < limit.hard.min(10_240) {
            limit.soft = limit.hard.min(10_240);
            setrlimit(RLIMIT_NOFILE, &limit);
        }
    }
}

/// Elsewhere the limit is the user's to set (`ulimit -n`).
#[cfg(not(target_os = "macos"))]
pub fn raise_open_files() {}

/// Run a program's `main` on such a thread, with the open-file limit raised.
pub fn run_main<T: Send + 'static>(main: impl FnOnce() -> T + Send + 'static) -> T {
    raise_open_files();
    spawn(main).join().unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

/// How long a server waits before it accepts again after `error`. When the process is out of file descriptors (or the
/// system of memory) the connection stays waiting, and asking again at once would take a whole core until another one
/// closed. An error that concerns only the connection that was to be accepted needs no wait.
pub fn accept_pause(error: &io::Error) -> Duration {
    use io::ErrorKind::{ConnectionAborted, ConnectionReset, Interrupted};
    Duration::from_millis(if matches!(error.kind(), ConnectionAborted | ConnectionReset | Interrupted) { 0 } else { 50 })
}

/// The most bytes that one list may take. A Mac grants requests for far more memory than it has and ends the process
/// when that memory is used, so asking says too little there and the machine's memory is the limit.
#[cfg(target_os = "macos")]
fn most_bytes() -> usize {
    extern "C" {
        fn sysctlbyname(name: *const u8, old: *mut u64, old_len: *mut usize, new: *const u8, new_len: usize) -> i32;
    }
    let (mut bytes, mut len) = (0u64, std::mem::size_of::<u64>());
    // SAFETY: the name ends in a zero byte, `bytes` has room for the `len` bytes that may be written, and nothing is set
    let failed = unsafe { sysctlbyname(b"hw.memsize\0".as_ptr(), &mut bytes, &mut len, std::ptr::null(), 0) } != 0;
    if failed { usize::MAX } else { bytes as usize }
}

/// Elsewhere a request for more than can be had is refused.
#[cfg(not(target_os = "macos"))]
fn most_bytes() -> usize {
    usize::MAX
}

/// `'wsfull` if there is no memory for `items` items of `size` bytes: asking for more than there is would end the
/// process. To be called before making a list whose length is given by a number.
pub fn fits(items: usize, size: usize) -> KResult<()> {
    let bytes = items.saturating_mul(size);
    // (a modest request is not tried first)
    if bytes > 1 << 28 {
        let mut trial = Vec::<u8>::new();
        let given = bytes <= most_bytes() && trial.try_reserve_exact(bytes).is_ok();
        // (or the compiler may leave the request out, and take it to have succeeded)
        std::hint::black_box(&trial);
        if !given {
            return Err(KError::new("wsfull", format!("no memory for {items} items")));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_server_waits_only_after_an_error_that_would_come_straight_back() {
        let pause = |kind: io::ErrorKind| accept_pause(&kind.into());
        assert!(pause(io::ErrorKind::ConnectionAborted).is_zero());
        // as for too many open files, which has no kind of its own
        assert!(!pause(io::ErrorKind::Other).is_zero());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_mac_program_raises_its_limit_of_open_files() {
        raise_open_files();
        // (a shell started now inherits the limit)
        let out = std::process::Command::new("sh").args(["-c", "ulimit -S -n"]).output().unwrap();
        let soft: u64 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap();
        assert!(soft >= 4096, "{soft}");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_mac_refuses_a_list_larger_than_its_memory() {
        let memory = most_bytes();
        assert!((1 << 30..usize::MAX).contains(&memory), "{memory}");
        assert_eq!(fits(memory + 1, 1).unwrap_err().signal, "wsfull");
    }
}
