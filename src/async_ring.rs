use std::future::poll_fn;
use std::task::{Poll, Waker};

use crate::sync::{Arc, AtomicBool, Mutex, Ordering, fence};
use crate::{
    Consumer, InvalidCapacity, Producer, RecvError, SendError, TryRecvError, TrySendError, ring,
};

struct WakerSlot {
    waiting: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl WakerSlot {
    fn new() -> Self {
        Self {
            waiting: AtomicBool::new(false),
            waker: Mutex::new(None),
        }
    }

    fn register(&self, waker: &Waker) {
        {
            let mut guard = self
                .waker
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match guard.as_mut() {
                Some(existing) if existing.will_wake(waker) => {}
                Some(existing) => existing.clone_from(waker),
                None => *guard = Some(waker.clone()),
            }
            self.waiting.store(true, Ordering::Relaxed);
        }
        // Pairs with the SeqCst fence in `wake()`: ensures `waiting = true`
        // is globally visible before the caller re-checks the ring buffer.
        fence(Ordering::SeqCst);
    }

    fn wake(&self) {
        // Pairs with the SeqCst fence in `register()`: ensures the preceding
        // ring push/pop/close is globally visible before we observe `waiting`.
        fence(Ordering::SeqCst);
        if self.waiting.load(Ordering::Relaxed) {
            let waker = {
                let mut guard = self
                    .waker
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                self.waiting.store(false, Ordering::Relaxed);
                guard.take()
            };
            if let Some(w) = waker {
                w.wake();
            }
        }
    }
}

struct AsyncNotify {
    rx_waker: WakerSlot,
    tx_waker: WakerSlot,
}

/// Async write half of the SPSC ring. `Send`, not `Clone`, not `Sync`.
pub struct AsyncProducer<T> {
    tx: Option<Producer<T>>,
    notify: Arc<AsyncNotify>,
}

/// Async read half of the SPSC ring. `Send`, not `Clone`, not `Sync`.
pub struct AsyncConsumer<T> {
    rx: Option<Consumer<T>>,
    notify: Arc<AsyncNotify>,
}

impl<T> AsyncProducer<T> {
    #[inline]
    fn tx(&self) -> &Producer<T> {
        self.tx.as_ref().expect("Producer is present until Drop")
    }

    /// Returns `true` if the consumer has been dropped.
    #[must_use]
    pub fn is_disconnected(&self) -> bool {
        self.tx().is_disconnected()
    }

    /// Approximate number of items currently in the buffer.
    #[must_use]
    pub fn len(&self) -> usize {
        self.tx().len()
    }

    /// Returns `true` if the buffer appears empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tx().is_empty()
    }

    /// Returns `true` if the buffer appears full.
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.tx().is_full()
    }

    /// Buffer capacity.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.tx().capacity()
    }

    /// Attempts to push a value without awaiting, waking a parked consumer if needed.
    ///
    /// # Errors
    ///
    /// - [`TrySendError::Full`] — buffer is full; value is returned unchanged.
    /// - [`TrySendError::Disconnected`] — consumer has been dropped; value is returned unchanged.
    #[inline]
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        self.tx().try_push(value)?;
        self.notify.rx_waker.wake();
        Ok(())
    }

    /// Pushes a value, awaiting until a slot becomes free or the consumer drops.
    ///
    /// # Errors
    ///
    /// Returns [`SendError`] containing the value if the consumer has been dropped.
    pub async fn send(&mut self, value: T) -> Result<(), SendError<T>> {
        let mut value = Some(value);
        poll_fn(move |cx| {
            let Some(item) = value.take() else {
                unreachable!("send future polled after completion");
            };
            match self.try_send(item) {
                Ok(()) => Poll::Ready(Ok(())),
                Err(TrySendError::Disconnected(returned)) => Poll::Ready(Err(SendError(returned))),
                Err(TrySendError::Full(returned)) => {
                    self.notify.tx_waker.register(cx.waker());
                    match self.try_send(returned) {
                        Ok(()) => Poll::Ready(Ok(())),
                        Err(TrySendError::Disconnected(ret)) => Poll::Ready(Err(SendError(ret))),
                        Err(TrySendError::Full(ret)) => {
                            value = Some(ret);
                            Poll::Pending
                        }
                    }
                }
            }
        })
        .await
    }
}

impl<T> Drop for AsyncProducer<T> {
    fn drop(&mut self) {
        // Drop the inner Producer first so `closed = true` is visible before waking the consumer.
        drop(self.tx.take());
        self.notify.rx_waker.wake();
    }
}

impl<T> AsyncConsumer<T> {
    #[inline]
    fn rx(&self) -> &Consumer<T> {
        self.rx.as_ref().expect("Consumer is present until Drop")
    }

    /// Returns `true` if the producer has been dropped.
    #[must_use]
    pub fn is_disconnected(&self) -> bool {
        self.rx().is_disconnected()
    }

    /// Approximate number of items currently in the buffer.
    #[must_use]
    pub fn len(&self) -> usize {
        self.rx().len()
    }

    /// Returns `true` if the buffer appears empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rx().is_empty()
    }

    /// Buffer capacity.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.rx().capacity()
    }

    /// Attempts to pop a value without awaiting, waking a parked producer if needed.
    ///
    /// # Errors
    ///
    /// - [`TryRecvError::Empty`] — buffer is empty; try again later.
    /// - [`TryRecvError::Disconnected`] — producer has been dropped and buffer is empty.
    #[inline]
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        let value = self.rx().try_pop()?;
        self.notify.tx_waker.wake();
        Ok(value)
    }

    #[inline]
    fn try_recv_batch(&self, dst: &mut Vec<T>, max: usize) -> Result<usize, TryRecvError> {
        let first = self.rx().try_pop()?;
        dst.push(first);
        let rest = self.rx().pop_batch(dst, max - 1);
        self.notify.tx_waker.wake();
        Ok(1 + rest)
    }

    /// Receives a value, awaiting until one is available or the producer drops.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError`] if the producer has been dropped and the buffer is empty.
    pub async fn recv(&mut self) -> Result<T, RecvError> {
        poll_fn(move |cx| match self.try_recv() {
            Ok(v) => Poll::Ready(Ok(v)),
            Err(TryRecvError::Disconnected) => Poll::Ready(Err(RecvError)),
            Err(TryRecvError::Empty) => {
                self.notify.rx_waker.register(cx.waker());
                match self.try_recv() {
                    Ok(v) => Poll::Ready(Ok(v)),
                    Err(TryRecvError::Disconnected) => Poll::Ready(Err(RecvError)),
                    Err(TryRecvError::Empty) => Poll::Pending,
                }
            }
        })
        .await
    }

    /// Awaits until at least one item is available and drains up to `max` items into `dst`.
    ///
    /// Returns `Ok(0)` immediately if `max == 0`.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError`] if the producer has been dropped and the buffer is empty.
    pub async fn recv_batch(&mut self, dst: &mut Vec<T>, max: usize) -> Result<usize, RecvError> {
        if max == 0 {
            return Ok(0);
        }
        poll_fn(move |cx| match self.try_recv_batch(dst, max) {
            Ok(n) => Poll::Ready(Ok(n)),
            Err(TryRecvError::Disconnected) => Poll::Ready(Err(RecvError)),
            Err(TryRecvError::Empty) => {
                self.notify.rx_waker.register(cx.waker());
                match self.try_recv_batch(dst, max) {
                    Ok(n) => Poll::Ready(Ok(n)),
                    Err(TryRecvError::Disconnected) => Poll::Ready(Err(RecvError)),
                    Err(TryRecvError::Empty) => Poll::Pending,
                }
            }
        })
        .await
    }
}

impl<T> Drop for AsyncConsumer<T> {
    fn drop(&mut self) {
        // Drop the inner Consumer first so `closed = true` is visible before waking the producer.
        drop(self.rx.take());
        self.notify.tx_waker.wake();
    }
}

/// Creates an async SPSC ring buffer with the given capacity (must be a power of 2).
///
/// Returns `(AsyncProducer, AsyncConsumer)` — send each half to its own task or thread.
///
/// # Errors
///
/// Returns [`InvalidCapacity`] if `capacity` is zero or not a power of two.
pub fn async_ring<T: Send>(
    capacity: usize,
) -> Result<(AsyncProducer<T>, AsyncConsumer<T>), InvalidCapacity> {
    let (tx, rx) = ring(capacity)?;
    let notify = Arc::new(AsyncNotify {
        rx_waker: WakerSlot::new(),
        tx_waker: WakerSlot::new(),
    });
    Ok((
        AsyncProducer {
            tx: Some(tx),
            notify: Arc::clone(&notify),
        },
        AsyncConsumer {
            rx: Some(rx),
            notify,
        },
    ))
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::future::Future;
    use std::pin::pin;
    use std::sync::Arc as StdArc;
    use std::task::{Context, Wake};
    use std::thread::{self, Thread};

    struct ThreadWaker(Thread);

    impl Wake for ThreadWaker {
        fn wake(self: StdArc<Self>) {
            self.0.unpark();
        }

        fn wake_by_ref(self: &StdArc<Self>) {
            self.0.unpark();
        }
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = Waker::from(StdArc::new(ThreadWaker(thread::current())));
        let mut cx = Context::from_waker(&waker);
        let mut future = pin!(future);
        loop {
            match future.as_mut().poll(&mut cx) {
                Poll::Ready(output) => return output,
                Poll::Pending => thread::park(),
            }
        }
    }

    #[test]
    fn async_halves_and_futures_are_send() {
        fn assert_send<T: Send>(_: &T) {}

        let (mut tx, mut rx) = async_ring::<String>(4).unwrap();
        assert_send(&tx);
        assert_send(&rx);
        {
            let fut = tx.send(String::from("hi"));
            assert_send(&fut);
        }
        {
            let fut = rx.recv();
            assert_send(&fut);
        }
        {
            let mut buf = Vec::new();
            let fut = rx.recv_batch(&mut buf, 4);
            assert_send(&fut);
        }
    }

    #[test]
    fn async_single_item_send_recv() {
        let (mut tx, mut rx) = async_ring::<String>(4).unwrap();
        block_on(tx.send(String::from("hello"))).unwrap();
        assert_eq!(block_on(rx.recv()), Ok(String::from("hello")));
    }

    #[test]
    fn async_try_send_and_try_recv() {
        let (tx, rx) = async_ring::<u32>(2).unwrap();
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
        assert!(tx.try_send(1).is_ok());
        assert!(tx.try_send(2).is_ok());
        assert_eq!(tx.try_send(3), Err(TrySendError::Full(3)));
        assert_eq!(rx.try_recv(), Ok(1));
        assert_eq!(rx.try_recv(), Ok(2));
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    }

    #[test]
    fn async_recv_batch_basic_and_zero_max() {
        let (tx, mut rx) = async_ring::<String>(8).unwrap();
        tx.try_send(String::from("a")).unwrap();
        tx.try_send(String::from("b")).unwrap();
        tx.try_send(String::from("c")).unwrap();

        let mut dst = Vec::new();
        assert_eq!(block_on(rx.recv_batch(&mut dst, 0)), Ok(0));
        assert!(dst.is_empty());

        assert_eq!(block_on(rx.recv_batch(&mut dst, 2)), Ok(2));
        assert_eq!(dst, vec!["a", "b"]);

        assert_eq!(block_on(rx.recv_batch(&mut dst, 8)), Ok(1));
        assert_eq!(dst, vec!["a", "b", "c"]);
    }

    #[test]
    fn async_backpressure_when_full() {
        let (mut tx, mut rx) = async_ring::<u32>(2).unwrap();
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();

        let producer = thread::spawn(move || {
            block_on(tx.send(3)).unwrap();
            block_on(tx.send(4)).unwrap();
        });

        let mut received = Vec::new();
        for _ in 0..4 {
            received.push(block_on(rx.recv()).unwrap());
        }

        producer.join().unwrap();
        assert_eq!(received, vec![1, 2, 3, 4]);
    }

    #[test]
    fn async_producer_drop_drains_then_errors() {
        let (tx, mut rx) = async_ring::<String>(4).unwrap();
        tx.try_send(String::from("one")).unwrap();
        tx.try_send(String::from("two")).unwrap();
        drop(tx);

        let mut dst = Vec::new();
        assert_eq!(block_on(rx.recv_batch(&mut dst, 8)), Ok(2));
        assert_eq!(dst, vec!["one", "two"]);
        assert_eq!(block_on(rx.recv_batch(&mut dst, 8)), Err(RecvError));
        assert_eq!(block_on(rx.recv()), Err(RecvError));
    }

    #[test]
    fn async_producer_drop_wakes_parked_receiver() {
        let (tx, mut rx) = async_ring::<u32>(4).unwrap();

        let consumer = thread::spawn(move || block_on(rx.recv()));
        thread::yield_now();
        drop(tx);

        assert_eq!(consumer.join().unwrap(), Err(RecvError));
    }

    #[test]
    fn async_consumer_drop_wakes_parked_sender() {
        let (mut tx, rx) = async_ring::<u32>(2).unwrap();
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();

        let producer = thread::spawn(move || block_on(tx.send(3)));
        thread::yield_now();
        drop(rx);

        assert_eq!(producer.join().unwrap(), Err(SendError(3)));
    }

    #[test]
    fn async_multi_threaded_stress() {
        let count: usize = if cfg!(miri) { 128 } else { 10_000 };

        for capacity in [2, 4, 64] {
            // Single-item send / recv stress
            let (mut tx, mut rx) = async_ring::<usize>(capacity).unwrap();
            let producer = thread::spawn(move || {
                for i in 0..count {
                    block_on(tx.send(i)).unwrap();
                }
            });
            let consumer = thread::spawn(move || {
                let mut received = Vec::with_capacity(count);
                while let Ok(v) = block_on(rx.recv()) {
                    received.push(v);
                }
                received
            });
            producer.join().unwrap();
            let received = consumer.join().unwrap();
            assert_eq!(received.len(), count);
            assert!(received.into_iter().eq(0..count));

            // Batch recv_batch stress
            let (mut tx, mut rx) = async_ring::<usize>(capacity).unwrap();
            let producer = thread::spawn(move || {
                for i in 0..count {
                    block_on(tx.send(i)).unwrap();
                }
            });
            let consumer = thread::spawn(move || {
                let mut received = Vec::with_capacity(count);
                while let Ok(n) = block_on(rx.recv_batch(&mut received, 16)) {
                    assert!(n > 0);
                }
                received
            });
            producer.join().unwrap();
            let received = consumer.join().unwrap();
            assert_eq!(received.len(), count);
            assert!(received.into_iter().eq(0..count));
        }
    }
}
