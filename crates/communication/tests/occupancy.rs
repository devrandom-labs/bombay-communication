use communication::{
    Channel, Config, Mailbox, Received, TrySendError, UserPriority, channel, mailbox_channel,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

#[tokio::test]
async fn user_channel_occupancy_tracks_effective_capacity_depth_and_dequeued() {
    // Minimum requested capacity 3 rounds up to effective power-of-two capacity 4.
    let Channel {
        control: ctl,
        user: usr,
        consumer: mut rx,
    } = channel::<u32, u32>(Config::new(3));
    let anchor = usr.anchor();

    let empty = usr.occupancy();
    assert_eq!(
        (empty.depth(), empty.capacity(), empty.dequeued()),
        (0, 4, 0)
    );
    assert_eq!(anchor.occupancy(), Some(empty));
    assert_eq!(rx.occupancy().normal, empty);

    // Control messages do not affect user-lane occupancy.
    ctl.send(99).unwrap();
    assert_eq!(usr.occupancy(), empty);
    assert_eq!(rx.recv().await, Some(Received::Control(99)));
    assert_eq!(usr.occupancy(), empty);

    // Fill the ring to effective capacity 4.
    for value in 0..4 {
        usr.try_send(value).unwrap();
    }
    assert!(matches!(usr.try_send(4), Err(TrySendError::Full(4))));
    let full = usr.occupancy();
    assert_eq!((full.depth(), full.capacity(), full.dequeued()), (4, 4, 0));
    assert_eq!(anchor.occupancy(), Some(full));
    assert_eq!(rx.occupancy().normal, full);

    // Pop two messages and verify depth drops while dequeued rises.
    assert_eq!(
        rx.recv().await,
        Some(Received::User {
            priority: UserPriority::Normal,
            item: 0
        })
    );
    assert_eq!(
        rx.recv().await,
        Some(Received::User {
            priority: UserPriority::Normal,
            item: 1
        })
    );
    let half = usr.occupancy();
    assert_eq!((half.depth(), half.capacity(), half.dequeued()), (2, 4, 2));
    assert_eq!(anchor.occupancy(), Some(half));
    assert_eq!(rx.occupancy().normal, half);

    // Draining the consumer clears remaining depth and advances dequeued to cut.
    let drained = rx.drain();
    assert_eq!(drained.normal, vec![2, 3]);
    let after_drain = usr.occupancy();
    assert_eq!(
        (
            after_drain.depth(),
            after_drain.capacity(),
            after_drain.dequeued()
        ),
        (0, 4, 4)
    );
    assert_eq!(anchor.occupancy(), Some(after_drain));

    // Dropping the last sender reclaims the lane so anchor reports None.
    drop(usr);
    assert_eq!(anchor.occupancy(), None);
}

#[test]
fn minimum_capacity_floor_rounds_up_to_two() {
    for requested in [0usize, 1usize, 2usize] {
        let Channel {
            control: _ctl,
            user: usr,
            consumer: rx,
        } = channel::<(), u32>(Config::new(requested));
        assert_eq!(usr.occupancy().capacity(), 2);
        assert_eq!(rx.occupancy().normal.capacity(), 2);
    }
}

#[tokio::test]
async fn anchor_occupancy_observes_draining_lane_without_preventing_user_lane_closed() {
    let Channel {
        control: _ctl,
        user: usr,
        consumer: mut rx,
    } = channel::<(), u32>(Config::new(4));
    let anchor = usr.anchor();
    usr.try_send(7).unwrap();

    // Drop the sole live UserSender while anchor and consumer remain alive.
    drop(usr);
    assert!(anchor.upgrade().is_none());

    // Anchor still observes the live lane without extending sender liveness.
    let while_draining = anchor.occupancy().expect("consumer keeps lane alive");
    assert_eq!(
        (
            while_draining.depth(),
            while_draining.capacity(),
            while_draining.dequeued()
        ),
        (1, 4, 0)
    );

    assert_eq!(
        rx.recv().await,
        Some(Received::User {
            priority: UserPriority::Normal,
            item: 7
        })
    );
    assert_eq!(rx.recv().await, Some(Received::UserLaneClosed));
    let drained = anchor.occupancy().expect("consumer still alive");
    assert_eq!(
        (drained.depth(), drained.capacity(), drained.dequeued()),
        (0, 4, 1)
    );

    drop(rx);
    assert_eq!(anchor.occupancy(), None);
}

#[tokio::test]
async fn mailbox_occupancy_tracks_open_admission_and_returns_none_after_close() {
    let Mailbox {
        control: _ctl,
        owner,
        actor_ref: mailbox,
        consumer: mut rx,
    } = mailbox_channel::<u32, u32>(Config::new(2));

    let empty = owner.occupancy();
    assert_eq!(
        (empty.depth(), empty.capacity(), empty.dequeued()),
        (0, 2, 0)
    );
    assert_eq!(mailbox.occupancy(), Some(empty));

    mailbox.try_send(10).unwrap();
    mailbox.try_send(20).unwrap();
    let full = owner.occupancy();
    assert_eq!((full.depth(), full.capacity(), full.dequeued()), (2, 2, 0));
    assert_eq!(mailbox.occupancy(), Some(full));
    assert_eq!(rx.occupancy().normal, full);

    assert_eq!(
        rx.recv().await,
        Some(Received::User {
            priority: UserPriority::Normal,
            item: 10
        })
    );
    let one_left = owner.occupancy();
    assert_eq!(
        (one_left.depth(), one_left.capacity(), one_left.dequeued()),
        (1, 2, 1)
    );
    assert_eq!(mailbox.occupancy(), Some(one_left));

    // Closing admission turns MailboxRef::occupancy into None while consumer still observes remaining depth.
    owner.close_admission();
    assert_eq!(mailbox.occupancy(), None);
    assert_eq!(rx.occupancy().normal, one_left);

    assert_eq!(
        rx.recv().await,
        Some(Received::User {
            priority: UserPriority::Normal,
            item: 20
        })
    );
    let after_pop = rx.occupancy().normal;
    assert_eq!(
        (
            after_pop.depth(),
            after_pop.capacity(),
            after_pop.dequeued()
        ),
        (0, 2, 2)
    );
    assert_eq!(rx.recv().await, Some(Received::UserLaneClosed));
    assert_eq!(mailbox.occupancy(), None);
}

#[test]
fn consumer_drop_with_sealed_tail_keeps_depth_bounded_and_masks_tail_closed_bit() {
    let Channel {
        control: _ctl,
        user: usr,
        consumer: rx,
    } = channel::<(), u32>(Config::new(4));
    usr.try_send(1).unwrap();
    usr.try_send(2).unwrap();

    // Consumer::drop sets TAIL_CLOSED (bit 63) on Ring::tail without draining.
    drop(rx);
    let snapshot = usr.occupancy();
    assert_eq!(snapshot.capacity(), 4);
    assert_eq!(snapshot.depth(), 2);
    assert_eq!(snapshot.dequeued(), 0);
}

#[test]
fn concurrent_occupancy_across_active_traffic_and_drain_stays_bounded_and_monotonic() {
    const TOTAL: u64 = 4_000;
    let Mailbox {
        control: _ctl,
        owner,
        actor_ref: mailbox,
        consumer: mut rx,
    } = mailbox_channel::<(), u64>(Config::new(16));
    let done = Arc::new(AtomicBool::new(false));

    let observer_ref = mailbox.clone();
    let observer_done = Arc::clone(&done);
    let observer = thread::spawn(move || {
        let mut prev_dequeued = 0u64;
        while !observer_done.load(Ordering::Acquire) {
            if let Some(occ) = observer_ref.occupancy() {
                assert_eq!(occ.capacity(), 16);
                assert!(
                    occ.depth() <= occ.capacity(),
                    "depth {} exceeded capacity {}",
                    occ.depth(),
                    occ.capacity()
                );
                assert!(
                    occ.dequeued() >= prev_dequeued,
                    "dequeued went backwards: {} < {}",
                    occ.dequeued(),
                    prev_dequeued
                );
                prev_dequeued = occ.dequeued();
            }
            thread::yield_now();
        }
    });

    let producer = thread::spawn(move || {
        for i in 0..TOTAL {
            loop {
                match mailbox.try_send(i) {
                    Ok(()) => break,
                    Err(TrySendError::Full(_)) => thread::yield_now(),
                    Err(TrySendError::Closed(_)) => return,
                }
            }
        }
    });

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut received = 0u64;
        while received < TOTAL - 8 {
            assert_eq!(
                rx.recv().await,
                Some(Received::User {
                    priority: UserPriority::Normal,
                    item: received
                })
            );
            received += 1;
        }
    });

    // Drain the tail concurrently with the active observer and producer.
    let drained = rx.drain();
    producer.join().unwrap();
    let post_drain = owner.occupancy();
    assert_eq!(post_drain.depth(), 0);
    assert_eq!(post_drain.capacity(), 16);
    assert!(post_drain.dequeued() >= TOTAL - 8 + drained.normal.len() as u64);

    owner.close_admission();
    done.store(true, Ordering::Release);
    observer.join().unwrap();
}
