//! What turns a runaway into a q error where it would otherwise end the process: calls or text nested too deeply
//! (`'stack`) and lists too large for memory (`'wsfull`). Also the room on the stack that deeply nested values need.
use crate::error::{KError, KResult};
use std::cell::Cell;
use std::thread::{Builder, JoinHandle};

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

/// Run a program's `main` on such a thread.
pub fn run_main<T: Send + 'static>(main: impl FnOnce() -> T + Send + 'static) -> T {
    spawn(main).join().unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

/// `'wsfull` if there is no memory for `items` items of `size` bytes: asking for more than there is would end the
/// process. To be called before making a list whose length is given by a number.
pub fn fits(items: usize, size: usize) -> KResult<()> {
    let bytes = items.saturating_mul(size);
    // (a modest request is not tried first)
    if bytes > 1 << 28 {
        let mut trial = Vec::<u8>::new();
        let given = trial.try_reserve_exact(bytes).is_ok();
        // (or the compiler may leave the request out, and take it to have succeeded)
        std::hint::black_box(&trial);
        if !given {
            return Err(KError::new("wsfull", format!("no memory for {items} items")));
        }
    }
    Ok(())
}
