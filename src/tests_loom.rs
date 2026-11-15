#![cfg(all(test, loom))]

use crate::fixed_spsc_ring::{FixedSpscRing, FixedSpscTryGetClaim, FixedSpscTryPutClaim};
use crate::layout::Header;
use crate::ring::{SharedRing, TryGetClaim, TryGetFixedInto, TryGetInto, TryPut};
use crate::shared_memory::SharedMemory;
use crate::spsc_ring::{SpscRing, SpscTryGetClaim, SpscTryPutClaim};
use crate::sync::{fence, thread, AtomicUsize, Ordering};
use crate::wait::{close_header, notify_consumers, notify_producers};
use loom::sync::Arc;
use std::sync::atomic::{AtomicBool as StdAtomicBool, Ordering as StdOrdering};

fn assert_buf_exact(buf: &[u8], len: usize, expected: &[u8], sentinel: u8) {
    assert_eq!(len, expected.len(), "unexpected payload length");
    assert_eq!(&buf[..len], expected, "payload byte mismatch");
    assert!(
        buf[len..].iter().all(|&b| b == sentinel),
        "trailing buffer bytes overwritten past payload length"
    );
}

fn finish_var_drain<F>(
    expected: &[&[u8]],
    sent: usize,
    mut received: usize,
    saw_closed: bool,
    sentinel: u8,
    mut try_get: F,
) -> usize
where
    F: FnMut(&mut [u8]) -> TryGetInto,
{
    if saw_closed {
        assert_eq!(received, sent, "observed Closed before draining all items");
        return received;
    }
    while received < sent {
        let mut buf = [sentinel; 8];
        match try_get(&mut buf) {
            TryGetInto::Loaded(len) => {
                assert_buf_exact(&buf, len, expected[received], sentinel);
                received += 1;
            }
            other => panic!("expected remaining item {received}, got {other:?}"),
        }
    }
    let mut buf = [0u8; 8];
    assert_eq!(try_get(&mut buf), TryGetInto::Closed);
    received
}

fn finish_fixed_drain<const N: usize, F>(
    expected: &[[u8; N]],
    sent: usize,
    mut received: usize,
    saw_closed: bool,
    mut try_get: F,
) -> usize
where
    F: FnMut(&mut [u8; N]) -> TryGetFixedInto,
{
    if saw_closed {
        assert_eq!(
            received, sent,
            "observed Closed before draining all records"
        );
        return received;
    }
    while received < sent {
        let mut buf = [0u8; N];
        match try_get(&mut buf) {
            TryGetFixedInto::Loaded(len) => {
                assert_eq!(len, N);
                assert_eq!(buf, expected[received]);
                received += 1;
            }
            other => panic!("expected remaining record {received}, got {other:?}"),
        }
    }
    let mut buf = [0u8; N];
    assert_eq!(try_get(&mut buf), TryGetFixedInto::Closed);
    received
}

fn run_waiter_fence_model(is_consumer_waiter: bool) {
    loom::model(move || {
        let shm = Arc::new(
            SharedMemory::create(std::mem::size_of::<Header>().max(4096)).expect("create shm"),
        );
        unsafe {
            (shm.base_ptr() as *mut Header).write(Header::new(2, 8, 0));
        }

        let shm_notifier = Arc::clone(&shm);
        let notifier = thread::spawn(move || unsafe {
            let header = &*(shm_notifier.base_ptr() as *const Header);
            if is_consumer_waiter {
                header.enqueue_pos.value.store(1, Ordering::Release);
                notify_consumers(header);
            } else {
                header.dequeue_pos.value.store(1, Ordering::Release);
                notify_producers(header);
            }
        });

        let shm_waiter = Arc::clone(&shm);
        let waiter = thread::spawn(move || {
            let header = unsafe { &*(shm_waiter.base_ptr() as *const Header) };
            let (waiters, wake_seq, predicate) = if is_consumer_waiter {
                (
                    &header.consumer_waiters,
                    &header.consumer_wake_seq,
                    &header.enqueue_pos.value,
                )
            } else {
                (
                    &header.producer_waiters,
                    &header.producer_wake_seq,
                    &header.dequeue_pos.value,
                )
            };
            // Mirrors `WaiterRegistration::new` + `run_wait_slice` in `src/wait.rs`.
            waiters.fetch_add(1, Ordering::SeqCst);
            fence(Ordering::SeqCst);
            let seq_before = wake_seq.load(Ordering::Acquire);
            let pred = predicate.load(Ordering::Acquire);
            if pred != 0 {
                waiters.fetch_sub(1, Ordering::Relaxed);
            }
            (seq_before, pred)
        });

        notifier.join().expect("notifier join");
        let (seq_before, pred) = waiter.join().expect("waiter join");

        let header = unsafe { &*(shm.base_ptr() as *const Header) };
        let (waiters, wake_seq) = if is_consumer_waiter {
            (&header.consumer_waiters, &header.consumer_wake_seq)
        } else {
            (&header.producer_waiters, &header.producer_wake_seq)
        };
        if pred == 0 {
            let seq_after = wake_seq.load(Ordering::Acquire);
            assert!(
                seq_after > seq_before,
                "missed wakeup (is_consumer={is_consumer_waiter}): pred=0, seq_before={seq_before}, seq_after={seq_after}"
            );
            waiters.fetch_sub(1, Ordering::Relaxed);
        } else {
            assert_eq!(pred, 1);
        }
        assert_eq!(waiters.load(Ordering::Acquire), 0);
    });
}

#[test]
fn loom_wait_seqcst_notification_fence() {
    run_waiter_fence_model(true);
    run_waiter_fence_model(false);

    // `close_header` must never allow a registered waiter to miss both `closed` and `wake_seq`.
    loom::model(|| {
        let shm = Arc::new(
            SharedMemory::create(std::mem::size_of::<Header>().max(4096)).expect("create shm"),
        );
        unsafe {
            (shm.base_ptr() as *mut Header).write(Header::new(2, 8, 0));
        }

        let shm_closer = Arc::clone(&shm);
        let closer = thread::spawn(move || unsafe {
            close_header(shm_closer.base_ptr() as *const Header);
        });

        let shm_waiter = Arc::clone(&shm);
        let waiter = thread::spawn(move || {
            let header = unsafe { &*(shm_waiter.base_ptr() as *const Header) };
            header.consumer_waiters.fetch_add(1, Ordering::SeqCst);
            fence(Ordering::SeqCst);
            let seq_before = header.consumer_wake_seq.load(Ordering::Acquire);
            let closed = header.closed.load(Ordering::Acquire);
            if closed != 0 {
                header.consumer_waiters.fetch_sub(1, Ordering::Relaxed);
            }
            (seq_before, closed)
        });

        closer.join().expect("closer join");
        let (seq_before, closed) = waiter.join().expect("waiter join");

        let header = unsafe { &*(shm.base_ptr() as *const Header) };
        if closed == 0 {
            let seq_after = header.consumer_wake_seq.load(Ordering::Acquire);
            assert!(
                seq_after > seq_before,
                "missed close wakeup: closed=0, seq_before={seq_before}, seq_after={seq_after}"
            );
            header.consumer_waiters.fetch_sub(1, Ordering::Relaxed);
        } else {
            assert_eq!(closed, 1);
        }
        assert_eq!(header.consumer_waiters.load(Ordering::Acquire), 0);
    });
}

#[test]
fn loom_mpmc_slot_handoff_cap1() {
    static SAW_CONSUMER_CLOSE: StdAtomicBool = StdAtomicBool::new(false);
    SAW_CONSUMER_CLOSE.store(false, StdOrdering::Relaxed);

    loom::model(|| {
        // `SharedRing` (`Layout::new`) enforces `capacity >= 2`. Use minimum capacity 2 and
        // advance both cursors by 1 before spawning so the 2 concurrent handoffs cover slot 1
        // and wrap around into slot 0 (overwriting a previously 8-byte payload).
        let ring = Arc::new(SharedRing::create(2, 8).expect("create mpmc ring"));
        let (name, cap, slot_size) = ring.descriptor();
        assert_eq!(cap, 2);
        assert_eq!(slot_size, 8);
        let c_name = name.to_owned();

        assert_eq!(
            unsafe { ring.try_put_from_ptr([0xFFu8; 8].as_ptr(), 8) },
            TryPut::Stored
        );
        let mut warmup_buf = [0u8; 8];
        assert_eq!(
            unsafe { ring.try_get_into_ptr(warmup_buf.as_mut_ptr(), warmup_buf.len(), false) },
            TryGetInto::Loaded(8)
        );

        const EXPECTED: [&[u8]; 2] = [&[0xA1, 0xA2, 0xA3], &[0xB1, 0xB2]];

        let p_ring = Arc::clone(&ring);
        let producer = thread::spawn(move || {
            for payload in EXPECTED {
                assert_eq!(
                    unsafe { p_ring.try_put_from_ptr(payload.as_ptr(), payload.len()) },
                    TryPut::Stored
                );
            }
            p_ring.close();
        });

        let consumer = thread::spawn(move || {
            let c_ring = SharedRing::open(&c_name, 2, 8).expect("open mpmc ring");
            let mut received = 0usize;
            let mut empty_yields = 0u8;
            let mut saw_closed = false;

            loop {
                let mut buf = [0x5Au8; 8];
                match unsafe { c_ring.try_get_into_ptr(buf.as_mut_ptr(), buf.len(), false) } {
                    TryGetInto::Loaded(len) => {
                        assert!(received < EXPECTED.len(), "received extra message");
                        assert_buf_exact(&buf, len, EXPECTED[received], 0x5A);
                        received += 1;
                    }
                    TryGetInto::Empty => {
                        if empty_yields < 2 {
                            empty_yields += 1;
                            thread::yield_now();
                        } else {
                            break;
                        }
                    }
                    TryGetInto::Closed => {
                        saw_closed = true;
                        break;
                    }
                    TryGetInto::PayloadTooLarge(_) => unreachable!(),
                }
            }

            (received, saw_closed, c_ring)
        });

        producer.join().expect("producer join");
        let (received, saw_closed, c_ring) = consumer.join().expect("consumer join");

        if saw_closed {
            SAW_CONSUMER_CLOSE.store(true, StdOrdering::Relaxed);
        }
        let total = finish_var_drain(
            &EXPECTED,
            EXPECTED.len(),
            received,
            saw_closed,
            0x5A,
            |buf| unsafe { c_ring.try_get_into_ptr(buf.as_mut_ptr(), buf.len(), false) },
        );

        assert_eq!(total, EXPECTED.len());
        assert_eq!(ring.qsize(), 0);
        assert!(ring.is_closed());
        drop(c_ring);
        drop(ring);
    });

    assert!(SAW_CONSUMER_CLOSE.load(StdOrdering::Relaxed));
}

#[test]
fn loom_mpmc_two_producers_contend_and_close() {
    static SAW_P1_FIRST: StdAtomicBool = StdAtomicBool::new(false);
    static SAW_P2_FIRST: StdAtomicBool = StdAtomicBool::new(false);
    static SAW_CONSUMER_CLOSE: StdAtomicBool = StdAtomicBool::new(false);
    SAW_P1_FIRST.store(false, StdOrdering::Relaxed);
    SAW_P2_FIRST.store(false, StdOrdering::Relaxed);
    SAW_CONSUMER_CLOSE.store(false, StdOrdering::Relaxed);

    let mut builder = loom::model::Builder::new();
    if builder.preemption_bound.is_none() {
        builder.preemption_bound = Some(3);
    }

    builder.check(|| {
        let ring = Arc::new(SharedRing::create(2, 8).expect("create mpmc ring"));
        let c_name = ring.descriptor().0.to_owned();
        let remaining = Arc::new(AtomicUsize::new(2));

        const MSG_P1: &[u8] = &[0x11, 0x12];
        const MSG_P2: &[u8] = &[0x21, 0x22, 0x23];

        let p1_ring = Arc::clone(&ring);
        let p1_rem = Arc::clone(&remaining);
        let p1 = thread::spawn(move || {
            assert_eq!(
                unsafe { p1_ring.try_put_from_ptr(MSG_P1.as_ptr(), MSG_P1.len()) },
                TryPut::Stored
            );
            if p1_rem.fetch_sub(1, Ordering::AcqRel) == 1 {
                p1_ring.close();
            }
        });

        let p2_ring = Arc::clone(&ring);
        let p2_rem = Arc::clone(&remaining);
        let p2 = thread::spawn(move || {
            assert_eq!(
                unsafe { p2_ring.try_put_from_ptr(MSG_P2.as_ptr(), MSG_P2.len()) },
                TryPut::Stored
            );
            if p2_rem.fetch_sub(1, Ordering::AcqRel) == 1 {
                p2_ring.close();
            }
        });

        let consumer = thread::spawn(move || {
            let c_ring = SharedRing::open(&c_name, 2, 8).expect("open mpmc ring");
            let header = c_ring.header();
            header.consumer_waiters.fetch_add(1, Ordering::SeqCst);
            fence(Ordering::SeqCst);
            let _wake_seq_0 = header.consumer_wake_seq.load(Ordering::Acquire);

            let mut received = Vec::new();
            let mut empty_yields = 0u8;
            let mut saw_closed = false;

            loop {
                let mut buf = [0x3Cu8; 8];
                match unsafe { c_ring.try_get_into_ptr(buf.as_mut_ptr(), buf.len(), false) } {
                    TryGetInto::Loaded(len) => {
                        let msg = buf[..len].to_vec();
                        assert!(
                            msg.as_slice() == MSG_P1 || msg.as_slice() == MSG_P2,
                            "corrupted message observed: {msg:?}"
                        );
                        assert!(buf[len..].iter().all(|&b| b == 0x3C));
                        received.push(msg);
                    }
                    TryGetInto::Empty => {
                        if empty_yields < 1 {
                            empty_yields += 1;
                            thread::yield_now();
                        } else {
                            break;
                        }
                    }
                    TryGetInto::Closed => {
                        assert_eq!(
                            received.len(),
                            2,
                            "observed Closed before both producers' messages were drained"
                        );
                        saw_closed = true;
                        break;
                    }
                    TryGetInto::PayloadTooLarge(_) => unreachable!(),
                }
            }

            header.consumer_waiters.fetch_sub(1, Ordering::Relaxed);
            (received, saw_closed, c_ring)
        });

        p1.join().expect("producer 1 join");
        p2.join().expect("producer 2 join");
        let (mut received, saw_closed, c_ring) = consumer.join().expect("consumer join");

        if saw_closed {
            SAW_CONSUMER_CLOSE.store(true, StdOrdering::Relaxed);
        } else {
            while received.len() < 2 {
                let mut buf = [0x3Cu8; 8];
                match unsafe { c_ring.try_get_into_ptr(buf.as_mut_ptr(), buf.len(), false) } {
                    TryGetInto::Loaded(len) => {
                        assert!(buf[len..].iter().all(|&b| b == 0x3C));
                        received.push(buf[..len].to_vec());
                    }
                    other => panic!("expected remaining item, got {other:?}"),
                }
            }
            let mut buf = [0u8; 8];
            assert_eq!(
                unsafe { c_ring.try_get_into_ptr(buf.as_mut_ptr(), buf.len(), false) },
                TryGetInto::Closed
            );
        }

        assert_eq!(received.len(), 2);
        if received[0].as_slice() == MSG_P1 && received[1].as_slice() == MSG_P2 {
            SAW_P1_FIRST.store(true, StdOrdering::Relaxed);
        } else if received[0].as_slice() == MSG_P2 && received[1].as_slice() == MSG_P1 {
            SAW_P2_FIRST.store(true, StdOrdering::Relaxed);
        } else {
            panic!("unexpected message sequence: {received:?}");
        }

        let header = ring.header();
        assert!(ring.is_closed());
        assert_eq!(ring.qsize(), 0);
        assert_eq!(header.consumer_waiters.load(Ordering::Acquire), 0);
        assert!(header.consumer_wake_seq.load(Ordering::Acquire) >= 1);
        assert!(header.producer_wake_seq.load(Ordering::Acquire) >= 1);
        assert_eq!(
            unsafe { ring.try_put_from_ptr(MSG_P1.as_ptr(), MSG_P1.len()) },
            TryPut::Closed
        );

        drop(c_ring);
        drop(ring);
    });

    assert!(SAW_P1_FIRST.load(StdOrdering::Relaxed));
    assert!(SAW_P2_FIRST.load(StdOrdering::Relaxed));
    assert!(SAW_CONSUMER_CLOSE.load(StdOrdering::Relaxed));
}

#[test]
fn loom_spsc_cached_cursors_and_wrap() {
    static SAW_WRAPAROUND: StdAtomicBool = StdAtomicBool::new(false);
    SAW_WRAPAROUND.store(false, StdOrdering::Relaxed);

    loom::model(|| {
        let prod_ring = Arc::new(SpscRing::create(2, 8).expect("create spsc ring"));
        let (name, cap, slot_size) = prod_ring.descriptor();
        assert_eq!(cap, 2);
        assert_eq!(slot_size, 8);
        let c_name = name.to_owned();

        const ITEMS: [&[u8]; 3] = [b"AAAA", b"BB", b"C"];

        let p_ring = Arc::clone(&prod_ring);
        let producer = thread::spawn(move || {
            let mut sent = 0usize;
            for item in ITEMS {
                let mut full_yields = 0u8;
                loop {
                    match unsafe { p_ring.try_put_from_ptr(item.as_ptr(), item.len()) } {
                        TryPut::Stored => {
                            sent += 1;
                            break;
                        }
                        TryPut::Full if full_yields < 1 => {
                            full_yields += 1;
                            thread::yield_now();
                        }
                        TryPut::Full => {
                            p_ring.close();
                            return sent;
                        }
                        TryPut::Closed => unreachable!(),
                    }
                }
            }
            p_ring.close();
            sent
        });

        let consumer = thread::spawn(move || {
            let c_ring = SpscRing::open(&c_name, 2, 8).expect("open spsc ring");
            let mut received = 0usize;
            let mut empty_yields = 0u8;
            let mut saw_closed = false;

            loop {
                let mut buf = [0x5Au8; 8];
                match unsafe { c_ring.try_get_into_ptr(buf.as_mut_ptr(), buf.len()) } {
                    TryGetInto::Loaded(len) => {
                        assert!(received < ITEMS.len(), "received extra item");
                        assert_buf_exact(&buf, len, ITEMS[received], 0x5A);
                        received += 1;
                    }
                    TryGetInto::Empty => {
                        if empty_yields < 2 {
                            empty_yields += 1;
                            thread::yield_now();
                        } else {
                            break;
                        }
                    }
                    TryGetInto::Closed => {
                        saw_closed = true;
                        break;
                    }
                    TryGetInto::PayloadTooLarge(_) => unreachable!(),
                }
            }

            (received, saw_closed, c_ring)
        });

        let sent = producer.join().expect("producer join");
        let (received, saw_closed, c_ring) = consumer.join().expect("consumer join");

        assert!(sent >= 2);
        let total = finish_var_drain(&ITEMS, sent, received, saw_closed, 0x5A, |buf| unsafe {
            c_ring.try_get_into_ptr(buf.as_mut_ptr(), buf.len())
        });

        if sent == 3 && total == 3 {
            SAW_WRAPAROUND.store(true, StdOrdering::Relaxed);
        }
        assert_eq!(prod_ring.qsize(), 0);
        assert!(prod_ring.is_closed());
        drop(c_ring);
        drop(prod_ring);
    });

    assert!(SAW_WRAPAROUND.load(StdOrdering::Relaxed));
}

#[test]
fn loom_fixed_spsc_handoff_and_close() {
    static SAW_WRAPAROUND: StdAtomicBool = StdAtomicBool::new(false);
    SAW_WRAPAROUND.store(false, StdOrdering::Relaxed);

    loom::model(|| {
        let prod_ring = Arc::new(FixedSpscRing::create(2, 4).expect("create fixed spsc ring"));
        let (name, cap, rec_size) = prod_ring.descriptor();
        assert_eq!(cap, 2);
        assert_eq!(rec_size, 4);
        let c_name = name.to_owned();

        const RECORDS: [[u8; 4]; 3] = [*b"R000", *b"R111", *b"R222"];

        let p_ring = Arc::clone(&prod_ring);
        let producer = thread::spawn(move || {
            let mut sent = 0usize;
            for rec in &RECORDS {
                let mut full_yields = 0u8;
                loop {
                    match unsafe { p_ring.try_put_from_ptr(rec.as_ptr()) } {
                        TryPut::Stored => {
                            sent += 1;
                            break;
                        }
                        TryPut::Full if full_yields < 1 => {
                            full_yields += 1;
                            thread::yield_now();
                        }
                        TryPut::Full => {
                            p_ring.close();
                            return sent;
                        }
                        TryPut::Closed => unreachable!(),
                    }
                }
            }
            p_ring.close();
            sent
        });

        let consumer = thread::spawn(move || {
            let c_ring = FixedSpscRing::open(&c_name, 2, 4).expect("open fixed spsc ring");
            let header = c_ring.header();
            header.consumer_waiters.fetch_add(1, Ordering::SeqCst);
            fence(Ordering::SeqCst);
            let _wake_seq_0 = header.consumer_wake_seq.load(Ordering::Acquire);

            let mut received = 0usize;
            let mut empty_yields = 0u8;
            let mut saw_closed = false;

            loop {
                let mut buf = [0u8; 4];
                match unsafe { c_ring.try_get_into_ptr(buf.as_mut_ptr()) } {
                    TryGetFixedInto::Loaded(len) => {
                        assert_eq!(len, 4);
                        assert!(received < RECORDS.len(), "received extra record");
                        assert_eq!(buf, RECORDS[received]);
                        received += 1;
                    }
                    TryGetFixedInto::Empty => {
                        if empty_yields < 2 {
                            empty_yields += 1;
                            thread::yield_now();
                        } else {
                            break;
                        }
                    }
                    TryGetFixedInto::Closed => {
                        saw_closed = true;
                        break;
                    }
                }
            }

            header.consumer_waiters.fetch_sub(1, Ordering::Relaxed);
            (received, saw_closed, c_ring)
        });

        let sent = producer.join().expect("producer join");
        let (received, saw_closed, c_ring) = consumer.join().expect("consumer join");

        assert!(sent >= 2);
        let total = finish_fixed_drain(&RECORDS, sent, received, saw_closed, |buf| unsafe {
            c_ring.try_get_into_ptr(buf.as_mut_ptr())
        });

        if sent == 3 && total == 3 {
            SAW_WRAPAROUND.store(true, StdOrdering::Relaxed);
        }
        let header = prod_ring.header();
        assert!(prod_ring.is_closed());
        assert_eq!(prod_ring.qsize(), 0);
        assert_eq!(header.consumer_waiters.load(Ordering::Acquire), 0);
        assert!(header.consumer_wake_seq.load(Ordering::Acquire) >= 1);
        assert!(header.producer_wake_seq.load(Ordering::Acquire) >= 1);
        assert_eq!(
            unsafe { prod_ring.try_put_from_ptr(b"R333".as_ptr()) },
            TryPut::Closed
        );

        drop(c_ring);
        drop(prod_ring);
    });

    assert!(SAW_WRAPAROUND.load(StdOrdering::Relaxed));
}

#[test]
fn loom_claim_cancel_then_commit_visibility() {
    static SAW_SPSC_WRAP: StdAtomicBool = StdAtomicBool::new(false);
    static SAW_MPMC_WRAP: StdAtomicBool = StdAtomicBool::new(false);
    static SAW_FIXED_WRAP: StdAtomicBool = StdAtomicBool::new(false);
    SAW_SPSC_WRAP.store(false, StdOrdering::Relaxed);
    SAW_MPMC_WRAP.store(false, StdOrdering::Relaxed);
    SAW_FIXED_WRAP.store(false, StdOrdering::Relaxed);

    // 1. `SpscRing`: canceled `claim_put` with dirty bytes vs subsequent shorter `put` and
    //    subsequent committed `claim_put`, plus `claim_get` released by `Drop` across wraparound.
    loom::model(|| {
        let prod_ring = Arc::new(SpscRing::create(1, 8).expect("create spsc ring"));
        let c_name = prod_ring.descriptor().0.to_owned();
        const EXPECTED: [&[u8]; 2] = [b"ok", b"z"];

        let p_ring = Arc::clone(&prod_ring);
        let producer = thread::spawn(move || {
            assert!(p_ring.try_begin_producer_claim());
            match p_ring.try_claim_put() {
                SpscTryPutClaim::Claimed(mut slot) => {
                    slot.as_mut_slice()
                        .copy_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE, 0xBA, 0xBE]);
                    // Cancel by dropping without calling `publish()`.
                }
                other => panic!(
                    "expected first claim on empty ring, got {:?}",
                    std::mem::discriminant(&other)
                ),
            }
            p_ring.end_producer_claim();
            assert!(!p_ring.has_active_producer_claim());

            assert_eq!(
                unsafe { p_ring.try_put_from_ptr(b"ok".as_ptr(), 2) },
                TryPut::Stored
            );

            // Second item wraps around into slot 0 after consumer drops/releases item 0.
            let mut sent = 1usize;
            let mut full_yields = 0u8;
            loop {
                assert!(p_ring.try_begin_producer_claim());
                match p_ring.try_claim_put() {
                    SpscTryPutClaim::Claimed(mut canceled) => {
                        canceled.as_mut_slice().copy_from_slice(&[0x99u8; 8]);
                        drop(canceled);
                        match p_ring.try_claim_put() {
                            SpscTryPutClaim::Claimed(mut committed) => {
                                committed.as_mut_slice()[0] = b'z';
                                committed.publish(1);
                                p_ring.end_producer_claim();
                                sent += 1;
                                break;
                            }
                            _ => panic!("expected immediate reclaim after aborted claim_put"),
                        }
                    }
                    SpscTryPutClaim::Full if full_yields < 1 => {
                        p_ring.end_producer_claim();
                        full_yields += 1;
                        thread::yield_now();
                    }
                    SpscTryPutClaim::Full => {
                        p_ring.end_producer_claim();
                        break;
                    }
                    SpscTryPutClaim::Closed => unreachable!(),
                }
            }
            p_ring.close();
            sent
        });

        let consumer = thread::spawn(move || {
            let c_ring = SpscRing::open(&c_name, 1, 8).expect("open spsc ring");
            let mut received = 0usize;
            let mut saw_closed = false;

            // Read item 0 via `try_claim_get` and rely on `Drop` to release the slot.
            let mut empty_yields = 0u8;
            loop {
                assert!(c_ring.try_begin_consumer_claim());
                match c_ring.try_claim_get() {
                    SpscTryGetClaim::Loaded(msg) => {
                        assert_eq!(msg.as_slice(), EXPECTED[0]);
                        drop(msg);
                        c_ring.end_consumer_claim();
                        assert!(!c_ring.has_active_consumer_claim());
                        received += 1;
                        break;
                    }
                    SpscTryGetClaim::Empty if empty_yields < 1 => {
                        c_ring.end_consumer_claim();
                        empty_yields += 1;
                        thread::yield_now();
                    }
                    SpscTryGetClaim::Empty => {
                        c_ring.end_consumer_claim();
                        break;
                    }
                    SpscTryGetClaim::Closed => {
                        c_ring.end_consumer_claim();
                        saw_closed = true;
                        break;
                    }
                }
            }

            if received == 1 && !saw_closed {
                let mut empty_yields_2 = 0u8;
                loop {
                    let mut buf = [0x5Au8; 8];
                    match unsafe { c_ring.try_get_into_ptr(buf.as_mut_ptr(), buf.len()) } {
                        TryGetInto::Loaded(len) => {
                            assert_buf_exact(&buf, len, EXPECTED[1], 0x5A);
                            received += 1;
                            break;
                        }
                        TryGetInto::Empty if empty_yields_2 < 1 => {
                            empty_yields_2 += 1;
                            thread::yield_now();
                        }
                        TryGetInto::Empty => break,
                        TryGetInto::Closed => {
                            saw_closed = true;
                            break;
                        }
                        TryGetInto::PayloadTooLarge(_) => unreachable!(),
                    }
                }
            }

            (received, saw_closed, c_ring)
        });

        let sent = producer.join().expect("producer join");
        let (received, saw_closed, c_ring) = consumer.join().expect("consumer join");

        let total = finish_var_drain(&EXPECTED, sent, received, saw_closed, 0x5A, |buf| unsafe {
            c_ring.try_get_into_ptr(buf.as_mut_ptr(), buf.len())
        });
        assert_eq!(total, sent);
        if sent == 2 {
            SAW_SPSC_WRAP.store(true, StdOrdering::Relaxed);
        }

        drop(c_ring);
        drop(prod_ring);
    });

    // 2. `SharedRing`: `try_claim_get` released by `Drop` vs explicit `release()` across wraparound.
    loom::model(|| {
        let ring = Arc::new(SharedRing::create(2, 8).expect("create mpmc ring"));
        let c_name = ring.descriptor().0.to_owned();
        const EXPECTED: [&[u8]; 3] = [b"12345678", b"abcd", b"x"];

        let p_ring = Arc::clone(&ring);
        let producer = thread::spawn(move || {
            let mut sent = 0usize;
            for item in EXPECTED {
                let mut full_yields = 0u8;
                loop {
                    match unsafe { p_ring.try_put_from_ptr(item.as_ptr(), item.len()) } {
                        TryPut::Stored => {
                            sent += 1;
                            break;
                        }
                        TryPut::Full if full_yields < 1 => {
                            full_yields += 1;
                            thread::yield_now();
                        }
                        TryPut::Full => {
                            p_ring.close();
                            return sent;
                        }
                        TryPut::Closed => unreachable!(),
                    }
                }
            }
            p_ring.close();
            sent
        });

        let consumer = thread::spawn(move || {
            let c_ring = SharedRing::open(&c_name, 2, 8).expect("open mpmc ring");
            let mut received = 0usize;
            let mut empty_yields = 0u8;
            let mut saw_closed = false;

            while received < 2 {
                match c_ring.try_claim_get(false) {
                    TryGetClaim::Loaded(mut claim) => {
                        assert_eq!(claim.as_slice(), EXPECTED[received]);
                        if received == 0 {
                            drop(claim);
                        } else {
                            claim.release();
                        }
                        received += 1;
                    }
                    TryGetClaim::Empty if empty_yields < 2 => {
                        empty_yields += 1;
                        thread::yield_now();
                    }
                    TryGetClaim::Empty => break,
                    TryGetClaim::Closed => {
                        saw_closed = true;
                        break;
                    }
                }
            }

            if received == 2 && !saw_closed {
                let mut buf = [0x33u8; 8];
                match unsafe { c_ring.try_get_into_ptr(buf.as_mut_ptr(), buf.len(), false) } {
                    TryGetInto::Loaded(len) => {
                        assert_buf_exact(&buf, len, EXPECTED[2], 0x33);
                        received += 1;
                    }
                    TryGetInto::Empty => {}
                    TryGetInto::Closed => {
                        saw_closed = true;
                    }
                    TryGetInto::PayloadTooLarge(_) => unreachable!(),
                }
            }

            (received, saw_closed, c_ring)
        });

        let sent = producer.join().expect("producer join");
        let (received, saw_closed, c_ring) = consumer.join().expect("consumer join");

        let total = finish_var_drain(&EXPECTED, sent, received, saw_closed, 0x33, |buf| unsafe {
            c_ring.try_get_into_ptr(buf.as_mut_ptr(), buf.len(), false)
        });
        assert_eq!(total, sent);
        if sent == 3 {
            SAW_MPMC_WRAP.store(true, StdOrdering::Relaxed);
        }

        drop(c_ring);
        drop(ring);
    });

    // 3. `FixedSpscRing`: canceled `claim_put` vs subsequent `put` and committed `claim_put`,
    //    plus `claim_get` released via `Drop`.
    loom::model(|| {
        let prod_ring = Arc::new(FixedSpscRing::create(1, 4).expect("create fixed spsc ring"));
        let c_name = prod_ring.descriptor().0.to_owned();
        const EXPECTED: [[u8; 4]; 2] = [*b"LIVE", *b"NEXT"];

        let p_ring = Arc::clone(&prod_ring);
        let producer = thread::spawn(move || {
            match p_ring.try_claim_put() {
                FixedSpscTryPutClaim::Claimed(mut slot) => {
                    slot.as_mut_slice().copy_from_slice(b"CANC");
                }
                _ => panic!("expected fixed claim_put on empty ring"),
            }
            assert_eq!(
                unsafe { p_ring.try_put_from_ptr(EXPECTED[0].as_ptr()) },
                TryPut::Stored
            );

            let mut sent = 1usize;
            let mut full_yields = 0u8;
            loop {
                match p_ring.try_claim_put() {
                    FixedSpscTryPutClaim::Claimed(mut canceled) => {
                        canceled.as_mut_slice().copy_from_slice(b"NOPE");
                        drop(canceled);
                        match p_ring.try_claim_put() {
                            FixedSpscTryPutClaim::Claimed(mut committed) => {
                                committed.as_mut_slice().copy_from_slice(&EXPECTED[1]);
                                committed.publish();
                                sent += 1;
                                break;
                            }
                            _ => panic!("expected immediate fixed reclaim after abort"),
                        }
                    }
                    FixedSpscTryPutClaim::Full if full_yields < 1 => {
                        full_yields += 1;
                        thread::yield_now();
                    }
                    FixedSpscTryPutClaim::Full => break,
                    FixedSpscTryPutClaim::Closed => unreachable!(),
                }
            }
            p_ring.close();
            sent
        });

        let consumer = thread::spawn(move || {
            let c_ring = FixedSpscRing::open(&c_name, 1, 4).expect("open fixed spsc ring");
            let mut received = 0usize;
            let mut saw_closed = false;
            let mut empty_yields = 0u8;

            loop {
                match c_ring.try_claim_get() {
                    FixedSpscTryGetClaim::Loaded(rec) => {
                        assert_eq!(rec.as_slice(), &EXPECTED[received]);
                        received += 1;
                        drop(rec);
                    }
                    FixedSpscTryGetClaim::Empty if empty_yields < 1 => {
                        empty_yields += 1;
                        thread::yield_now();
                    }
                    FixedSpscTryGetClaim::Empty => break,
                    FixedSpscTryGetClaim::Closed => {
                        saw_closed = true;
                        break;
                    }
                }
            }

            (received, saw_closed, c_ring)
        });

        let sent = producer.join().expect("producer join");
        let (received, saw_closed, c_ring) = consumer.join().expect("consumer join");

        let total = finish_fixed_drain(&EXPECTED, sent, received, saw_closed, |buf| unsafe {
            c_ring.try_get_into_ptr(buf.as_mut_ptr())
        });
        assert_eq!(total, sent);
        if sent == 2 {
            SAW_FIXED_WRAP.store(true, StdOrdering::Relaxed);
        }

        drop(c_ring);
        drop(prod_ring);
    });

    assert!(SAW_SPSC_WRAP.load(StdOrdering::Relaxed));
    assert!(SAW_MPMC_WRAP.load(StdOrdering::Relaxed));
    assert!(SAW_FIXED_WRAP.load(StdOrdering::Relaxed));
}
