# async-threadpool

A dedicated threadpool for expensive, CPU-bound work with an `async` interface for Tokio-based applications.

This crate uses a **process-wide Rayon threadpool** sized for CPU-heavy workloads (rather than Tokio’s large blocking pool, which is typically tuned for I/O-style blocking). Separating CPU-bound work from I/O/blocking work helps reduce contention and improves throughput and tail latency.  
See Tokio’s guidance on CPU-bound/blocking code and cooperative scheduling for background.

---

## Why this exists

Tokio can run blocking work via `spawn_blocking`, but that pool is designed to tolerate many threads (useful for blocking I/O) and can be a poor fit for sustained CPU-bound workloads due to oversubscription and context switching. Tokio explicitly calls out the CPU-bound vs blocking distinction and why long non-`.await` sections are problematic.

`async-threadpool` provides:

- A small, CPU-oriented Rayon pool (by default: `available_parallelism()/2`, min 1; fallback 8)
- A simple `run(|| ...)` API that returns an `async` `Result<T, Error>`
- Non-fatal panic handling for pool tasks (panics get logged; process should not abort)

---

## Installation

```toml
[dependencies]
async-threadpool = "0.2.6"
````

Minimum Tokio features used by this crate are typically:

```toml
tokio = { version = "1", features = ["sync"] }
```

If you use the test macro pattern in your own code/examples, you’ll also want:

```toml
tokio = { version = "1", features = ["sync", "macros", "rt"] }
```

(Your application may already enable a broader set of Tokio features.)

---

## Quick start

### Eager initialization (optional)

The pool is initialized lazily on first use. If you want to initialize at startup and log thread count:

```rust
async_threadpool::initialize();
```

### Offload CPU-heavy work

```rust
use async_threadpool::run;

pub async fn hash_large_buffer(input: Vec<u8>) -> Result<[u8; 32], async_threadpool::Error> {
    run(move || {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(&input);
        hasher.finalize().into()
    })
    .await
}
```

---

## API

### `run`

```rust
pub async fn run<F, R>(func: F) -> Result<R, Error>
where
    R: Send + 'static,
    F: FnOnce() -> R + Send + 'static,
```

* Schedules `func` onto the global Rayon threadpool.
* Returns the output via a Tokio `oneshot` channel.
* Returns `Error::ThreadpoolError` only if the receiver was dropped before the result could be delivered.

### `initialize`

```rust
pub fn initialize()
```

* Forces `LazyLock` initialization.
* Emits a `tracing::info!` log including the configured number of threads.

### Errors

```rust
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Threadpool error")]
    ThreadpoolError,
}
```

---

## Thread count behavior

The pool is created once (process-wide) with:

* `num_threads = available_parallelism()/2`
* fallback if `available_parallelism()` fails: `8`
* minimum: `1`

This is intentionally conservative to reduce CPU oversubscription when the process also runs Tokio runtime worker threads and other executors.

---

## Panic behavior

Rayon supports a `panic_handler` on the pool builder. This crate installs a handler that logs the panic with `tracing::error!` so a panic in a spawned task does not abort the entire process. ([Docs.rs][1])

Notes:

* A panic still produces standard Rust panic output/backtraces.
* `run()` does not currently propagate the panic to the caller as an `Err`; the closure will unwind on the worker thread and the `oneshot` sender will be dropped, resulting in `Error::ThreadpoolError` at the await point.

---

## Cancellation semantics

Dropping the future returned by `run()` drops the `oneshot` receiver. The Rayon task may continue executing, but its result will be discarded.

---

## Observability

This crate uses `tracing` for:

* pool initialization logs (`initialize`)
* panic logs from worker threads

Configure a `tracing` subscriber in your application to capture these logs (e.g., `tracing_subscriber`).

---

## Safety

* No `unsafe` code.
* Single global pool guarded by `std::sync::LazyLock`.
* Threadpool operations use safe Rayon APIs.

---

## Testing

```bash
cargo test
```

The test suite covers:

* initialization correctness
* basic task execution
* panic handling (should not crash the process)

---

## Credits / References

* Tokio docs: CPU-bound tasks and blocking code ([Docs.rs][2])
* “Async: What is blocking?” by Alice Ryhl ([ryhl.io][3])
* Rayon `ThreadPoolBuilder` / `ThreadPool` docs ([Docs.rs][1])

[1]: https://docs.rs/rayon/latest/rayon/struct.ThreadPoolBuilder.html?utm_source=chatgpt.com "ThreadPoolBuilder in rayon - Rust"
[2]: https://docs.rs/tokio?utm_source=chatgpt.com "tokio - Rust"
[3]: https://ryhl.io/blog/async-what-is-blocking/?utm_source=chatgpt.com "Async: What is blocking?"
