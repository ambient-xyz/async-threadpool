//! A threadpool specifically for expensive, CPU-bound tasks. Notably, this is
//! different from tokio's blocking threadpool which, with it's high number of
//! threads, is optimized for IO-bound blocking operations like reading and
//! writing files. The number of threads is important as CPU-bound tasks run
//! most efficiently when the number of threads is equal to the number of cpu
//! cores. Having separate threadpools for IO and CPU tasks allows us to achieve
//! optimal performance for both.
//!
//! References:
//! [Tokio documentation](https://docs.rs/tokio/latest/tokio/index.html#cpu-bound-tasks-and-blocking-code)
//! [An article on this topic by a core tokio contributor](https://ryhl.io/blog/async-what-is-blocking/)
use rayon::{ThreadPool, ThreadPoolBuilder};
use std::sync::LazyLock;

/// Number of worker threads to use when the pool has to be rebuilt with defaults.
const FALLBACK_THREAD_COUNT: usize = 8;

fn build_threadpool(num_threads: usize) -> Result<ThreadPool, rayon::ThreadPoolBuildError> {
    ThreadPoolBuilder::new()
        .num_threads(num_threads)
        // By default, panics in rayon tasks will *abort* the entire process. This is undesirable
        // in our situation, thus we specify an empty handler to prevent this behavior.
        // Standard Rust backtraces from the panic will be printed regardless.
        .panic_handler(move |error| {
            tracing::error!(?error, "Panic in async threadpool");
        })
        .build()
}

/// The shared CPU-bound thread pool.
///
/// KNOWN LIMITATIONS, deliberately documented rather than silently accepted:
///
/// * The injector queue is unbounded. `run` never applies back-pressure, so a caller that submits
///   faster than the pool drains grows the queue without limit. Admission control belongs to the
///   callers that know their own request budget (for example a semaphore around `run`).
/// * Cancellation does not propagate. Dropping the future returned by `run` drops the receiver, but
///   the closure has already been handed to rayon and still runs to completion; only its result is
///   discarded. Long CPU tasks therefore keep occupying a worker after the caller has given up.
/// * There is no shutdown or join. The pool lives for the process lifetime.
///
/// The builder is not `unwrap`ed: a panic inside a `LazyLock` initializer poisons the cell, so every
/// later access panics as well and the process can never recover. `ThreadPoolBuilder::build` fails on
/// transient conditions such as the OS refusing to spawn a thread, which is exactly the situation in
/// which permanently disabling all CPU work is the worst possible response. Fall back to a
/// single-threaded pool and, failing that, record the error so callers see a normal `Err`.
static THREADPOOL: LazyLock<Result<ThreadPool, String>> = LazyLock::new(|| {
    let num_threads = std::thread::available_parallelism()
        .map(|n| usize::from(n) / 2)
        // fallback if available_parallelism() fails
        .unwrap_or(FALLBACK_THREAD_COUNT)
        // minimum one thread
        .max(1);

    match build_threadpool(num_threads) {
        Ok(pool) => Ok(pool),
        Err(error) => {
            tracing::error!(
                ?error,
                num_threads,
                "Failed to build the CPU threadpool; retrying with a single thread"
            );
            build_threadpool(1).map_err(|error| error.to_string())
        }
    }
});

fn threadpool() -> Result<&'static ThreadPool, Error> {
    THREADPOOL
        .as_ref()
        .map_err(|error| Error::Initialization(error.clone()))
}

/// Spawn a cpu-intensive task on a thread pool.
///
/// See [`THREADPOOL`] for the queueing and cancellation semantics: the returned future can be
/// dropped, but that does not stop `func` from running.
#[inline]
pub async fn run<F, R>(func: F) -> Result<R, Error>
where
    R: Send + 'static,
    F: FnOnce() -> R + Send + 'static,
{
    let (send, recv) = tokio::sync::oneshot::channel();

    threadpool()?.spawn(move || {
        // An error occurs only if the receiver above has been dropped.
        let _r = send.send(func());
    });
    // A receive error means the sender was dropped without sending, which happens when `func`
    // panicked: rayon's panic handler logs it, unwinds the worker, and drops the closure (and the
    // sender with it). Report that as a distinct variant instead of conflating it with a pool that
    // could not be built.
    recv.await.map_err(|_| Error::ThreadpoolError)
}

/// Initialize the threadpool.
///
/// Returns an error if the pool could not be built, so a caller can fail fast at startup rather than
/// discovering it on the first request.
pub fn initialize() -> Result<(), Error> {
    let pool = threadpool()?;
    tracing::info!(
        "Threadpool initialized with {} threads",
        pool.current_num_threads()
    );
    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The task did not produce a result, which in practice means it panicked.
    #[error("Threadpool error")]
    ThreadpoolError,
    /// The shared thread pool could not be constructed.
    #[error("Failed to initialize the threadpool: {0}")]
    Initialization(String),
}

#[cfg(test)]
mod tests {
    use super::{Error, initialize, run};

    // Verifies the builder is configured correctly
    #[test]
    fn init() {
        initialize().expect("the threadpool must build");
    }

    #[tokio::test]
    async fn basic_spawn() {
        assert_eq!(
            run(|| {
                std::thread::sleep(std::time::Duration::from_millis(100));
                123
            })
            .await
            .unwrap(),
            123
        );
    }

    #[expect(clippy::panic)]
    #[tokio::test]
    // Should not panic
    async fn dont_panic() {
        let _r = run(|| panic!("Test")).await;
    }

    #[expect(clippy::panic)]
    #[tokio::test]
    async fn panic_is_reported_as_an_error_and_the_pool_keeps_working() {
        // A panicking task must not take the pool with it: previously the only assertion was that
        // the call itself did not panic, so a poisoned pool would have gone unnoticed.
        let result = run(|| panic!("Test")).await;
        assert!(matches!(result, Err(Error::ThreadpoolError)));

        assert_eq!(run(|| 7).await.expect("pool still usable"), 7);
    }
}
