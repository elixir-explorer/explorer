//! Run Polars work on a thread with a large stack.
//!
//! NIFs run on BEAM scheduler threads, and the dirty schedulers have small
//! stacks: 40 kilowords (320 KiB on 64-bit systems) unless the VM is started
//! with `+sssdcpu`/`+sssdio`.
//!
//! When Polars resolves or executes a plan that reads from or writes to cloud
//! storage, it drives the async object store client with `block_on` on the
//! *calling* thread. The futures involved are large and deeply nested (even
//! more so in debug builds), and they can overflow a dirty scheduler stack,
//! which crashes the whole VM with a segmentation fault.
//!
//! The functions in this module move that work to a short-lived thread with a
//! large stack and block the calling (dirty scheduler) thread until it is done.

use polars::prelude::{DataFrame, LazyFrame};

use crate::ExplorerError;

/// The stack size used for threads that run Polars work. It is the usual
/// main thread stack size on Linux, which is what Polars typically runs with.
const STACK_SIZE: usize = 8 * 1024 * 1024;

/// Runs `f` on a new thread with a large stack and returns its result.
///
/// The current thread is blocked until `f` returns. If `f` panics, the
/// panic is propagated to the current thread.
pub fn with_large_stack<F, T>(f: F) -> Result<T, ExplorerError>
where
    F: FnOnce() -> T + Send,
    T: Send,
{
    std::thread::scope(|scope| {
        let handle = std::thread::Builder::new()
            .name("explorer-polars".to_string())
            .stack_size(STACK_SIZE)
            .spawn_scoped(scope, f)?;

        match handle.join() {
            Ok(result) => Ok(result),
            Err(payload) => std::panic::resume_unwind(payload),
        }
    })
}

/// Same as [`LazyFrame::collect`], but runs on a thread with a large stack.
pub fn collect(lf: LazyFrame) -> Result<DataFrame, ExplorerError> {
    Ok(with_large_stack(move || lf.collect())??)
}
