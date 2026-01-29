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

static THREADPOOL: LazyLock<ThreadPool> = LazyLock::new(|| {
    ThreadPoolBuilder::new()
        .num_threads(
            std::thread::available_parallelism()
                .map(|n| usize::from(n) / 2)
                // fallback if available_parallelism() fails
                .unwrap_or(8)
                // minimum one thread
                .max(1),
        )
        // By default, panics in rayon tasks will *abort* the entire process. This is undeseriable
        // in our situation, thus we specify an empty handler to prevent this behavior.
        // Standard Rust backtraces from the panic will be printed regardless.
        .panic_handler(move |error| {
            tracing::error!(?error, "Panic in async threadpool");
        })
        .build()
        // Verified correct by a unit test.
        .unwrap()
});

/// Spawn a cpu-intensive task on a thread pool.
#[inline]
pub async fn run<F, R>(func: F) -> Result<R, Error>
where
    R: Send + 'static,
    F: FnOnce() -> R + Send + 'static,
{
    let (send, recv) = tokio::sync::oneshot::channel();

    THREADPOOL.spawn(move || {
        // An error occurs only if the receiver above has been dropped.
        let _r = send.send(func());
    });
    recv.await.map_err(|_| Error::ThreadpoolError)
}

/// Initialize the threadpool.
pub fn initialize() {
    std::sync::LazyLock::force(&THREADPOOL);
    tracing::info!(
        "Threadpool initialized with {} threads",
        THREADPOOL.current_num_threads()
    );
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Threadpool error")]
    ThreadpoolError,
}

#[cfg(test)]
mod tests {
    use super::{initialize, run};

    // Verifies the builder is configured correctly
    #[test]
    fn init() {
        initialize();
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
}
