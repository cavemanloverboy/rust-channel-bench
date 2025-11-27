use std::time::Instant;

use que::{
    lossless::{consumer::Consumer, producer::Producer},
    page_size::PageSize,
};

fn main() {
    const N: usize = 16 * 1024 * 1024;
    const CAP: usize = 2 * N;

    // QUE
    let mut producer = unsafe {
        Producer::<usize, CAP>::join_or_create_shmem("que_bench", PageSize::Huge).unwrap()
    };
    let mut consumer =
        unsafe { Consumer::<usize, CAP>::join_shmem("que_bench", PageSize::Huge).unwrap() };
    let que_timer = Instant::now();
    for value in 0..N {
        producer.push(&value).unwrap();
    }
    producer.sync();
    for _ in 0..N {
        std::hint::black_box(consumer.pop().unwrap( /* this checks for nonempty */));
    }
    println!("que done in {} millis", que_timer.elapsed().as_millis());

    // RTRB
    let (mut sender, mut receiver) = rtrb::RingBuffer::<usize>::new(CAP);
    let rtrb_timer = Instant::now();
    for value in 0..N {
        sender.push(value).unwrap();
    }
    for _ in 0..N {
        std::hint::black_box(receiver.pop().unwrap( /* this checks for nonempty */));
    }
    println!("rtrb done in {} millis", rtrb_timer.elapsed().as_millis());

    // std
    let (sender, receiver) = std::sync::mpsc::sync_channel(N);
    let std_timer = Instant::now();
    for value in 0..N {
        sender.send(value).unwrap();
    }
    for _ in 0..N {
        std::hint::black_box(receiver.recv().unwrap( /* this checks for nonempty */));
    }
    println!("std done in {} millis", std_timer.elapsed().as_millis());
}
