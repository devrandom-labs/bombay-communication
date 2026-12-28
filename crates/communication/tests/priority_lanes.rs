//! Two user lanes behind the mailbox surface, and the parts of the ring
//! protocol the shared suite cannot reach from both implementations: the
//! per-ring retained slot across a waker panic, the producer wake stride, and
//! per-lane occupancy. Policy, fairness and lifecycle tests live in
//! `communication_testkit::property_suite!`.

use communication::{
    Capacity, Channel, Config, Consumer, Drained, HighLane, Mailbox, MailboxRef, Received,
    TrySendError, UserPriority, channel, mailbox_channel,
};
use std::future::Future;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};

const TWO: NonZeroUsize = NonZeroUsize::new(2).expect("2 is not zero");

/// Both rings of length 2; one normal item is forced through after each high.
const ALTERNATING: Config =
    Config::new(2).with_high_lane(HighLane::new(TWO).with_aging(NonZeroUsize::MIN));

#[derive(Default)]
struct CountedWakes(AtomicUsize);

impl Wake for CountedWakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

struct PanickingWake;

impl Wake for PanickingWake {
    fn wake(self: Arc<Self>) {
        panic!("capacity observer waker failed");
    }
}

/// Poll `recv` once with a waker that does nothing.
fn poll_recv<C>(consumer: &mut Consumer<C, u32>) -> Poll<Option<Received<C, u32>>> {
    pin!(consumer.recv())
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
}

/// A mailbox whose last high-ring pop unwound out of a panicking waker. High
/// item 20 is retained, 21 is still queued, and the next user slot belongs to
/// normal item 10, which was sent after the unwind.
fn mailbox_after_high_wake_panic() -> Mailbox<(), u32> {
    let mut mailbox = mailbox_channel::<(), u32>(ALTERNATING);
    let high = mailbox
        .actor_ref
        .high()
        .expect("the high lane is provisioned");
    high.try_send(19).unwrap();
    high.try_send(20).unwrap();
    // Spend the high aging cap, so the next user slot is normal's.
    assert_eq!(
        poll_recv(&mut mailbox.consumer),
        Poll::Ready(Some(Received::User {
            priority: UserPriority::High,
            item: 19
        }))
    );
    high.try_send(21).unwrap();
    {
        let mut capacity = pin!(high.wait_for_capacity());
        let waker = Waker::from(Arc::new(PanickingWake));
        assert_eq!(
            capacity.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Pending
        );
        // The normal ring is empty, so the forced slot falls through to a high pop.
        let unwound = catch_unwind(AssertUnwindSafe(|| poll_recv(&mut mailbox.consumer)));
        assert!(unwound.is_err(), "the capacity waker must have been called");
    }
    mailbox.actor_ref.try_send(10).unwrap();
    mailbox
}

#[test]
fn wake_panic_keeps_the_item_on_its_own_lane() {
    let mut mailbox = mailbox_after_high_wake_panic();
    let expected = [
        (UserPriority::Normal, 10),
        (UserPriority::High, 20),
        (UserPriority::High, 21),
    ];
    for (priority, item) in expected {
        assert_eq!(
            poll_recv(&mut mailbox.consumer),
            Poll::Ready(Some(Received::User { priority, item }))
        );
    }
    assert_eq!(poll_recv(&mut mailbox.consumer), Poll::Pending);
}

#[test]
fn drain_after_a_wake_panic_returns_the_retained_item_first_in_its_own_lane() {
    let Mailbox {
        control: _control,
        owner: _owner,
        actor_ref: _actor_ref,
        consumer,
    } = mailbox_after_high_wake_panic();
    let Drained {
        control,
        high,
        normal,
    } = consumer.drain();
    assert_eq!(control, []);
    assert_eq!(high, [20, 21]);
    assert_eq!(normal, [10]);
}

#[test]
fn mailbox_high_is_none_without_a_high_lane() {
    let Mailbox {
        control: _control,
        owner,
        actor_ref,
        consumer: _consumer,
    } = mailbox_channel::<(), u32>(Config::new(2));
    assert!(actor_ref.high().is_none());
    assert!(owner.actor_ref().high().is_none());
    assert_eq!(actor_ref.priority(), UserPriority::Normal);
}

#[test]
fn closing_admission_closes_both_lanes() {
    let Mailbox {
        control,
        owner,
        actor_ref: normal,
        mut consumer,
    } = mailbox_channel::<(), Box<u32>>(ALTERNATING);
    let high = normal.high().expect("the high lane is provisioned");
    assert_eq!(high.priority(), UserPriority::High);
    normal.try_send(Box::new(1)).unwrap();
    high.try_send(Box::new(2)).unwrap();
    owner.close_admission();

    for (mailbox, value) in [(&normal, 3), (&high, 4)] {
        let original = Box::new(value);
        let allocation = std::ptr::from_ref(original.as_ref());
        let Err(TrySendError::Closed(returned)) = mailbox.try_send(original) else {
            panic!("closed admission must refuse {value}");
        };
        assert_eq!(*returned, value);
        assert_eq!(std::ptr::from_ref(returned.as_ref()), allocation);
        assert_eq!(mailbox.occupancy(), None);
    }
    // The layout is still answerable after closure.
    let stale = normal.high().expect("the layout never changes");
    assert!(matches!(
        stale.try_send(Box::new(5)),
        Err(TrySendError::Closed(item)) if *item == 5
    ));

    drop(control);
    let mut context = Context::from_waker(Waker::noop());
    let mut trace = Vec::new();
    while let Poll::Ready(Some(received)) = pin!(consumer.recv()).as_mut().poll(&mut context) {
        trace.push(received);
    }
    assert_eq!(
        trace,
        [
            Received::User {
                priority: UserPriority::High,
                item: Box::new(2)
            },
            Received::User {
                priority: UserPriority::Normal,
                item: Box::new(1)
            },
            Received::UserLaneClosed,
        ]
    );
}

/// Fill the ring `mailbox` is bound to.
fn fill(mailbox: &MailboxRef<u32>) {
    mailbox.try_send(0).unwrap();
    mailbox.try_send(1).unwrap();
    assert!(matches!(mailbox.try_send(2), Err(TrySendError::Full(2))));
}

#[test]
fn capacity_is_observed_on_the_lane_the_address_is_bound_to() {
    let Mailbox {
        control: _control,
        owner,
        actor_ref: normal,
        mut consumer,
    } = mailbox_channel::<(), u32>(ALTERNATING);
    let high = normal.high().expect("the high lane is provisioned");
    fill(&normal);
    fill(&high);
    let normal_wakes = Arc::new(CountedWakes::default());
    let high_wakes = Arc::new(CountedWakes::default());
    let normal_waker = Waker::from(normal_wakes.clone());
    let high_waker = Waker::from(high_wakes.clone());
    let mut normal_capacity = pin!(normal.wait_for_capacity());
    let mut high_capacity = pin!(high.wait_for_capacity());
    let mut normal_context = Context::from_waker(&normal_waker);
    let mut high_context = Context::from_waker(&high_waker);
    assert_eq!(
        normal_capacity.as_mut().poll(&mut normal_context),
        Poll::Pending
    );
    assert_eq!(
        high_capacity.as_mut().poll(&mut high_context),
        Poll::Pending
    );

    // The first user slot frees one high slot and nothing on the normal ring.
    assert_eq!(
        poll_recv(&mut consumer),
        Poll::Ready(Some(Received::User {
            priority: UserPriority::High,
            item: 0
        }))
    );
    assert_eq!(high_wakes.0.load(Ordering::Relaxed), 1);
    assert_eq!(normal_wakes.0.load(Ordering::Relaxed), 0);
    assert_eq!(
        high_capacity.as_mut().poll(&mut high_context),
        Poll::Ready(Capacity::Available)
    );

    owner.close_admission();
    assert_eq!(normal_wakes.0.load(Ordering::Relaxed), 1);
    assert_eq!(
        normal_capacity.as_mut().poll(&mut normal_context),
        Poll::Ready(Capacity::Closed)
    );
}

/// A panicking observer on one lane cannot hide closure from the other lane.
#[test]
fn closing_admission_wakes_high_observers_past_a_panicking_normal_observer() {
    let Mailbox {
        control: _control,
        owner,
        actor_ref: normal,
        consumer: _consumer,
    } = mailbox_channel::<(), u32>(ALTERNATING);
    let high = normal.high().expect("the high lane is provisioned");
    fill(&normal);
    fill(&high);
    let panicking = Waker::from(Arc::new(PanickingWake));
    let wakes = Arc::new(CountedWakes::default());
    let counting = Waker::from(wakes.clone());
    let mut normal_capacity = pin!(normal.wait_for_capacity());
    let mut high_capacity = pin!(high.wait_for_capacity());
    assert_eq!(
        normal_capacity
            .as_mut()
            .poll(&mut Context::from_waker(&panicking)),
        Poll::Pending
    );
    assert_eq!(
        high_capacity
            .as_mut()
            .poll(&mut Context::from_waker(&counting)),
        Poll::Pending
    );

    let unwound = catch_unwind(AssertUnwindSafe(|| owner.close_admission()));
    assert!(unwound.is_err(), "the normal observer's panic propagates");
    assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
    assert_eq!(
        high_capacity
            .as_mut()
            .poll(&mut Context::from_waker(&counting)),
        Poll::Ready(Capacity::Closed)
    );
}

#[tokio::test]
async fn consumer_occupancy_reports_each_lane_and_the_control_depth() {
    let four = NonZeroUsize::new(4).unwrap();
    let Channel {
        control,
        user,
        mut consumer,
    } = channel::<u32, u32>(Config::new(2).with_high_lane(HighLane::new(four)));
    let high = user.high().expect("the high lane is provisioned");
    for item in 0..3 {
        control.send(item).unwrap();
        high.try_send(item).unwrap();
    }
    user.try_send(9).unwrap();

    let full = consumer.occupancy();
    let high_lane = full.high.expect("the high lane is provisioned");
    assert_eq!(full.control_depth, 3);
    assert_eq!((high_lane.depth(), high_lane.capacity()), (3, 4));
    assert_eq!((full.normal.depth(), full.normal.capacity()), (1, 2));
    // Each handle reports the ring it is bound to.
    assert_eq!(high.occupancy(), high_lane);
    assert_eq!(high.anchor().occupancy(), Some(high_lane));
    assert_eq!(user.occupancy(), full.normal);

    for item in 0..3 {
        assert_eq!(consumer.recv().await, Some(Received::Control(item)));
    }
    assert_eq!(
        consumer.recv().await,
        Some(Received::User {
            priority: UserPriority::High,
            item: 0
        })
    );
    let after = consumer.occupancy();
    let high_lane = after.high.expect("the high lane is provisioned");
    assert_eq!(after.control_depth, 0);
    assert_eq!((high_lane.depth(), high_lane.dequeued()), (2, 1));
    assert_eq!(after.normal, full.normal);
}

/// Each lane wakes one parked producer on every pop while `parked_senders > 0`,
/// and emits zero producer wakes when no sender is parked on that ring.
#[test]
fn a_parked_producer_is_woken_on_every_pop_of_its_ring() {
    let sixteen = NonZeroUsize::new(16).unwrap();
    for priority in [UserPriority::Normal, UserPriority::High] {
        let Channel {
            control: _control,
            user,
            mut consumer,
        } = channel::<(), u32>(Config::new(16).with_high_lane(HighLane::new(sixteen)));
        let lane = match priority {
            UserPriority::Normal => user.clone(),
            UserPriority::High => user.high().expect("the high lane is provisioned"),
        };
        for item in 0..16 {
            lane.try_send(item).unwrap();
        }
        let wakes = Arc::new(CountedWakes::default());
        let waker = Waker::from(wakes.clone());
        let mut context = Context::from_waker(&waker);
        let mut pop = |ticket: u32| {
            assert_eq!(
                poll_recv(&mut consumer),
                Poll::Ready(Some(Received::User {
                    priority,
                    item: ticket
                }))
            );
        };

        let mut first = pin!(lane.send(16));
        assert!(first.as_mut().poll(&mut context).is_pending());
        pop(0);
        assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
        assert!(matches!(
            first.as_mut().poll(&mut context),
            Poll::Ready(Ok(()))
        ));

        let mut second = pin!(lane.send(17));
        assert!(second.as_mut().poll(&mut context).is_pending());
        pop(1);
        assert_eq!(wakes.0.load(Ordering::Relaxed), 2);
        assert!(matches!(
            second.as_mut().poll(&mut context),
            Poll::Ready(Ok(()))
        ));

        // With zero parked senders remaining, subsequent pops emit zero wakes.
        for ticket in 2..9 {
            pop(ticket);
            assert_eq!(wakes.0.load(Ordering::Relaxed), 2, "ticket {ticket}");
        }
    }
}

#[test]
fn module_doc_states_the_parked_producer_wake_rule() {
    let doc = include_str!("../src/lib.rs")
        .lines()
        .map_while(|line| line.strip_prefix("//!"))
        .map(str::trim)
        .collect::<Vec<_>>()
        .join(" ");
    let stated = "Every pop that finds the count nonzero wakes one parked producer, \
                  so each freed slot is offered to a waiter whether or not the consumer pops again.";
    assert_eq!(doc.matches(stated).count(), 1);
    assert_eq!(doc.matches("every eighth pop").count(), 0);
}
