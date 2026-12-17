# spsc-ring — Agent Context

Lock-free SPSC ring buffer. Sequence-number protocol, cache-line padded, zero dependencies.

Single crate — no workspace. Core implementation in `src/lib.rs`, opt-in async wrapper in `src/async_ring.rs`.

## Working Rules

- **Verify empirically:** Never assume memory-ordering, macro, or runtime behavior — always run `miri`, `loom` (through the `mod sync` shim), `clippy`, `rustdoc`, and tests rather than guessing.
- **Escalate blockers:** When hitting a test failure, design conflict, unexpected dependency, or architectural ambiguity, **stop and escalate** before altering public API or memory-ordering invariants. Report:
  1. **Context** — what happened and what failed
  2. **Impact** — what this blocks and which components are affected
  3. **Alternatives** — 2–3 options with pros, cons, and risks
  4. **Recommendation** — suggested option, clearly marked as a suggestion

## Layout

```
src/
  lib.rs              # core ring buffer, mod sync loom shim, public API, unit tests, loom tests
  async_ring.rs       # opt-in `async` feature: AsyncProducer, AsyncConsumer, async_ring
benches/
  throughput.rs       # Criterion: 1M event throughput, slice chunk sizes
examples/
  basic.rs            # try_push / try_pop single-item loop
  bulk.rs             # push_slice / pop_into_slice batch throughput
  pop_batch.rs        # pop_batch non-Copy batch drain
  wait_strategy.rs    # blocking push / pop with WaitStrategy
  disconnect.rs       # producer drops early; consumer drains then exits
  async_ring.rs       # opt-in async_ring send / recv_batch (--features async)
.claude/
  plans/              # implementation plans (YYYY-MM-DD-<feature-name>.md)
```

## Public API

Read `src/lib.rs` and `src/async_ring.rs` for authoritative signatures. Do not duplicate them here.

Key entry points:
- `pub fn ring<T: Send>(capacity: usize) -> Result<(Producer<T>, Consumer<T>), InvalidCapacity>`
- `#[cfg(feature = "async")] pub fn async_ring<T: Send>(capacity: usize) -> Result<(AsyncProducer<T>, AsyncConsumer<T>), InvalidCapacity>`

Capacity must be a non-zero power of two. Returns one producer and one consumer — each `Send`, not `Clone`, not `Sync`.

## Design invariants — do not change without understanding these

- **Sequence-number protocol**: slot stamp written by producer *after* storing value; consumer checks *before* reading. `Acquire`/`Release` only on the ring hot path (`try_push`/`try_pop`) — no `SeqCst`. Changing ordering breaks the protocol.
- **`MaybeUninit<T>` slots**: `Slot<T>` uses `sync::UnsafeCell<MaybeUninit<T>>`. Sequence number encodes occupancy — no `Option` discriminant write on pop. `assume_init_read` on pop, `assume_init_drop` in `RingBuffer::drop`. Never replace with `Option<T>`.
- **`#[repr(align(32))]` on `Slot<T>`**: 2 slots per cache line. Halves false-sharing vs unpadded 16B slots while keeping 1024-slot ring (32KB) within L1D. `align(64)` blows past L1 and regresses ~37%. Do not remove or increase.
- **Cache-line padding on cursors**: `PaddedAtomicUsize` pads `head` and `tail` to 64 bytes each (omitted only under `#[cfg(loom)]`). Prevents false sharing. Do not remove `_pad`.
- **`closed` field placement**: `AtomicBool closed` sits before `head`/`tail` in `RingBuffer`, grouped with write-once `mask`. Keeps hot head/tail cache lines uncontaminated by the disconnect write.
- **SPSC contract**: `PhantomData<Cell<()>>` on both halves enforces `!Sync`. Never add `Clone` or remove the `PhantomData`. Async `send`/`recv`/`recv_batch` take `&mut self` so futures remain `Send` and concurrent polls cannot clobber the single `WakerSlot`.
- **Power-of-two capacity**: mask trick `tail & rb.mask` requires power of two. `Err(InvalidCapacity)` in `ring()` is load-bearing.
- **Wrapping cursor arithmetic**: `head`/`tail` are unbounded monotonically-advancing counters using `.wrapping_add(...)` consistently across `try_push`, `try_pop`, and `Drop`, and `.wrapping_sub(...)` in `len()`. Only slot indexing masks with `& rb.mask`.
- **`mod sync` loom shim**: All `RingBuffer` and `async_ring` concurrency primitives (`Arc`, `AtomicBool`, `AtomicUsize`, `UnsafeCell`, `Mutex`, `fence`) go through `crate::sync`, which switches between `std` and `loom` under `#[cfg(loom)]` with zero overhead (`#[repr(transparent)]` + `#[inline]`) in normal builds. Never bypass `crate::sync` with direct `std::sync::atomic` or `std::cell::UnsafeCell` in core paths.
- **Documented `unsafe` only**: `clippy::undocumented_unsafe_blocks = "deny"` is enforced in `Cargo.toml`. Every `unsafe` block and `unsafe impl` must carry a clear `// SAFETY:` justification.
- **Zero-dep default feature contract**: `default = []` must remain strictly zero runtime dependencies (verified with `cargo tree --no-default-features -e normal`).

## Toolchain

- Rust 1.95, edition 2024
- `rustfmt.toml` max_width=100
- `clippy.toml` `avoid-breaking-exported-api = false`
- `[lints.clippy]` `pedantic = "warn"`, `undocumented_unsafe_blocks = "deny"`, `cognitive_complexity = "warn"`

## Commands

```bash
cargo test --no-default-features                    # unit + doc tests (default 0-dep)
cargo test --all-features                           # unit + doc tests (including async)
cargo test <name>                                   # single test by name
RUSTFLAGS="--cfg loom" cargo test --lib loom_tests  # loom model-checker
cargo fmt --all -- --check                          # must pass clean
cargo clippy --no-default-features --all-targets -- -D warnings
cargo clippy --all-features --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
cargo tree --no-default-features -e normal          # verify 0 runtime deps
cargo run --example basic                           # smoke-test examples
cargo run --example bulk
cargo run --example wait_strategy
cargo run --example disconnect
cargo bench --no-run                                # verify bench compiles
cargo bench                                         # run Criterion throughput
cargo publish --dry-run                             # final gate before release
```

## Writing plans

When asked to write a plan:
1. Read `src/lib.rs` — derive exact signatures and test patterns from the live code
2. Save to `.claude/plans/YYYY-MM-DD-<feature-name>.md`
3. Self-review: every requirement has a task; every task shows exact code, not placeholders; tasks compile independently in sequence

## Executing plans

When asked to execute a plan:
1. Read `AGENTS.md` (this file) first
2. Execute tasks in order
3. After all tasks complete, run full verification: `cargo test`, `cargo fmt --check`, `cargo clippy`, `cargo doc`, `loom`, `cargo publish --dry-run`

## Commit convention

Conventional commits, single line: `type(scope): short description`
Types: `feat`, `fix`, `docs`, `style`, `refactor`, `test`, `bench`, `ci`, `chore`, `perf`
Scope: `spsc-ring` (or omit for trivial changes)
One commit per plan task.
