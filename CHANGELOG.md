# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.1] — 2026-12-17

### Added

- `AsyncProducer::try_send_slice(&self, src: &[T]) -> usize` (`T: Copy`, feature `async`) — non-blocking slice push that wakes a parked consumer once per batch
- `AsyncConsumer::try_recv_batch(&self, dst: &mut Vec<T>, max: usize) -> Result<usize, TryRecvError>` (feature `async`) — exposed as `pub` for zero-future fast-path batch draining
- `loom` model test `push_slice_and_pop_batch_all_interleavings`
- `async_spsc_1M_slice_batch64` Criterion benchmark in `benches/async_throughput.rs`

### Changed

- Hoisted `head`/`tail` cursor updates and `closed` checks out of the inner loops in `Producer::push_slice`, `Consumer::pop_batch`, and `Consumer::pop_into_slice`
- Aligned `WakerSlot` to 128 bytes (`#[cfg_attr(not(loom), repr(align(128)))]`) to eliminate false sharing between `rx_waker` and `tx_waker`
- Hoisted `ThreadWaker` allocation out of `block_on` in `benches/async_throughput.rs` so measurements reflect ring/waker overhead rather than per-item `Arc::new`

## [0.2.0] — 2026-12-17

### Added

- `Consumer::pop_batch(&self, dst: &mut Vec<T>, max: usize) -> usize` — non-`Copy` batch drain for owned types such as `Vec<u8>`, `String`, or `Arc<[u8]>`
- Opt-in zero-dependency `async` feature (`default = []` remains zero-dependency):
  - `async_ring<T: Send>(capacity) -> Result<(AsyncProducer<T>, AsyncConsumer<T>), InvalidCapacity>`
  - `AsyncProducer<T>` with `send(&mut self, T).await` and `try_send(&self, T)`
  - `AsyncConsumer<T>` with `recv(&mut self).await`, `try_recv(&self)`, and `recv_batch(&mut self, &mut Vec<T>, usize).await`
  - Lost-wakeup-free `WakerSlot` (`SeqCst` fence handshake) and automatic peer wake on `Drop`
- `[package.metadata.docs.rs] all-features = true` in `Cargo.toml`
- `loom` model test `producer_drop_while_item_in_flight` for disconnect-drain interleavings
- Dependabot auto-merge workflow (`.github/workflows/dependabot.yml`)

### Changed

- Strict `[lints.clippy]` enforcement in `Cargo.toml`: `pedantic`, `undocumented_unsafe_blocks = "deny"`, and `cognitive_complexity`
- Parallelized CI and Release workflows (`.github/workflows/ci.yml`, `.github/workflows/release.yml`) with rustdoc (`-D warnings`), `--no-default-features` zero-dependency assertion, `--all-features` test matrix, PR Miri checks, `cargo publish --dry-run`, and pre-release tag gating

### Fixed

- Added `mod sync` shim switching between `std` and `loom` (`Arc`, `AtomicBool`, `AtomicUsize`, `UnsafeCell`, `Mutex`, `fence`) under `#[cfg(loom)]` so `loom::model` genuinely intercepts atomic reorderings in `RingBuffer`
- Switched cursor and sequence arithmetic across `try_push`, `try_pop`, and `Drop` to `.wrapping_add(...)`

## [0.1.0] — 2026-07-29

### Added

- `ring<T>(capacity) -> Result<(Producer<T>, Consumer<T>), InvalidCapacity>` — create SPSC ring buffer; capacity must be power of 2
- `Producer<T>` — write half; `len`, `is_empty`, `is_full`, `capacity`, `is_disconnected`
- `Consumer<T>` — read half; `len`, `is_empty`, `capacity`, `is_disconnected`
- `Producer::try_push(T) -> Result<(), TrySendError<T>>` — non-blocking push; `Full(T)` if full, `Disconnected(T)` if consumer dropped
- `Consumer::try_pop() -> Result<T, TryRecvError>` — non-blocking pop; `Empty` if empty, `Disconnected` if producer dropped
- `Producer::push(T, &WaitStrategy) -> Result<(), SendError<T>>` — blocking push; returns `Err` if consumer dropped
- `Consumer::pop(&WaitStrategy) -> Result<T, RecvError>` — blocking pop; returns `Err` if producer dropped and buffer empty
- `Producer::push_slice(&[T]) -> usize` — bulk push, requires `T: Copy`
- `Consumer::pop_into_slice(&mut [T]) -> usize` — bulk drain, requires `T: Copy`
- `WaitStrategy` enum (`Copy`) — `SpinLoop`, `Yield`, `Sleep(Duration)` — controls blocking behavior
- Disconnect detection via `AtomicBool` closed flag; set on `Drop` of either half
- Sequence-number protocol with Acquire/Release ordering (no SeqCst)
- Cache-line padding (64 bytes) on producer/consumer cursors to prevent false sharing
- SPSC contract enforced at compile time: each half is `Send` but not `Clone`
- Criterion benchmark: 1M events SPSC throughput
- Loom concurrency tests for core push/pop protocol

