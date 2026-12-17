//! Demonstrates the opt-in zero-dependency `async` feature (`cargo run --example async_ring --features async`).

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};

use spsc_ring::async_ring;

struct ThreadWaker(Thread);

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(output) => return output,
            Poll::Pending => thread::park(),
        }
    }
}

fn main() {
    let (mut tx, mut rx) = async_ring::<String>(16).unwrap();
    let total = 200usize;

    let producer = thread::spawn(move || {
        for i in 0..total {
            block_on(tx.send(format!("frame-{i}"))).unwrap();
        }
        // tx dropped here — wakes rx and signals disconnect after draining.
    });

    let consumer = thread::spawn(move || {
        let mut received = Vec::with_capacity(total);
        while block_on(rx.recv_batch(&mut received, 32)).is_ok() {}
        received
    });

    producer.join().unwrap();
    let received = consumer.join().unwrap();

    assert_eq!(received.len(), total);
    println!(
        "async_ring received {} frames via recv_batch",
        received.len()
    );
}
