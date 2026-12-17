use std::future::Future;
use std::hint::black_box;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};

use criterion::{Criterion, criterion_group, criterion_main};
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

fn make_thread_waker() -> Waker {
    Waker::from(Arc::new(ThreadWaker(thread::current())))
}

fn block_on<F: Future>(waker: &Waker, future: F) -> F::Output {
    let mut cx = Context::from_waker(waker);
    let mut future = pin!(future);
    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(output) => return output,
            Poll::Pending => thread::park(),
        }
    }
}

fn async_throughput_1m(c: &mut Criterion) {
    const COUNT: usize = 1_000_000;

    c.bench_function("async_spsc_1M_send_recv", |b| {
        b.iter(|| {
            let (mut tx, mut rx) = async_ring::<usize>(1024).unwrap();

            let producer = thread::spawn(move || {
                let waker = make_thread_waker();
                for i in 0..COUNT {
                    block_on(&waker, tx.send(black_box(i))).unwrap();
                }
            });

            let consumer = thread::spawn(move || {
                let waker = make_thread_waker();
                let mut n = 0usize;
                while let Ok(v) = block_on(&waker, rx.recv()) {
                    black_box(v);
                    n += 1;
                }
                n
            });

            producer.join().unwrap();
            let received = consumer.join().unwrap();
            assert_eq!(received, COUNT);
        });
    });
}

fn async_recv_batch_1m(c: &mut Criterion) {
    const COUNT: usize = 1_000_000;
    const BATCH: usize = 64;

    c.bench_function("async_spsc_1M_recv_batch64", |b| {
        b.iter(|| {
            let (mut tx, mut rx) = async_ring::<usize>(1024).unwrap();

            let producer = thread::spawn(move || {
                let waker = make_thread_waker();
                for i in 0..COUNT {
                    block_on(&waker, tx.send(black_box(i))).unwrap();
                }
            });

            let consumer = thread::spawn(move || {
                let waker = make_thread_waker();
                let mut buf = Vec::with_capacity(BATCH);
                let mut received = 0usize;
                while let Ok(n) = block_on(&waker, rx.recv_batch(&mut buf, BATCH)) {
                    black_box(&buf);
                    buf.clear();
                    received += n;
                }
                received
            });

            producer.join().unwrap();
            let received = consumer.join().unwrap();
            assert_eq!(received, COUNT);
        });
    });
}

fn async_slice_batch_1m(c: &mut Criterion) {
    const COUNT: usize = 1_000_000;
    const BATCH: usize = 64;

    c.bench_function("async_spsc_1M_slice_batch64", |b| {
        b.iter(|| {
            let (tx, mut rx) = async_ring::<usize>(1024).unwrap();

            let producer = thread::spawn(move || {
                let mut sent = 0usize;
                let mut chunk = [0usize; BATCH];
                while sent < COUNT {
                    let take = (COUNT - sent).min(BATCH);
                    for (idx, slot) in chunk[..take].iter_mut().enumerate() {
                        *slot = black_box(sent + idx);
                    }
                    let mut offset = 0;
                    while offset < take {
                        let pushed = tx.try_send_slice(&chunk[offset..take]);
                        if pushed == 0 {
                            std::hint::spin_loop();
                        } else {
                            offset += pushed;
                        }
                    }
                    sent += take;
                }
            });

            let consumer = thread::spawn(move || {
                let waker = make_thread_waker();
                let mut buf = Vec::with_capacity(BATCH);
                let mut received = 0usize;
                while let Ok(n) = block_on(&waker, rx.recv_batch(&mut buf, BATCH)) {
                    black_box(&buf);
                    buf.clear();
                    received += n;
                }
                received
            });

            producer.join().unwrap();
            let received = consumer.join().unwrap();
            assert_eq!(received, COUNT);
        });
    });
}

criterion_group!(
    benches,
    async_throughput_1m,
    async_recv_batch_1m,
    async_slice_batch_1m
);
criterion_main!(benches);
