//! Demonstrates `Consumer::pop_batch` with non-`Copy` owned `String` messages.

use spsc_ring::{TrySendError, ring};
use std::thread;

fn main() {
    let (tx, rx) = ring::<String>(32).unwrap();
    let total = 100usize;

    let producer = thread::spawn(move || {
        for i in 0..total {
            let mut msg = format!("event-{i}");
            loop {
                match tx.try_push(msg) {
                    Ok(()) => break,
                    Err(TrySendError::Full(returned)) => {
                        msg = returned;
                        std::hint::spin_loop();
                    }
                    Err(TrySendError::Disconnected(_)) => return,
                }
            }
        }
        // tx dropped here — consumer drains remaining buffered items then exits.
    });

    let consumer = thread::spawn(move || {
        let mut received = Vec::with_capacity(total);
        let mut batch = Vec::with_capacity(16);

        loop {
            let popped = rx.pop_batch(&mut batch, 16);
            if popped > 0 {
                received.append(&mut batch);
            } else if rx.is_disconnected() {
                break;
            } else {
                std::hint::spin_loop();
            }
        }
        received
    });

    producer.join().unwrap();
    let received = consumer.join().unwrap();

    assert_eq!(received.len(), total);
    println!("pop_batch drained {} String messages", received.len());
}
