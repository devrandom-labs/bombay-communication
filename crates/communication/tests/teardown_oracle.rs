//! Frozen correctness oracle: blocked-producer teardown payload recovery.
//!
//! When a user send is blocked on a FULL ring and the consumer is dropped,
//! the send must resolve `Err(UserClosed(payload))` with its EXACT move-only
//! payload — never `Ok(())` with the payload discarded (the historical
//! "pinned teardown seam" this oracle replaces). Every test here uses
//! barriers, yields, and protocol state — never sleeps or timing guesses.
//!
//! # The linearization rule (the reference model)
//!
//! A send's linearization point is the ring-slot publish: the `Release`
//! store of the slot ticket inside `Ring::try_push_option`.
//!
//! - **Enqueued** — the publish completed before the send observed
//!   teardown: the send resolves `Ok(())` and ownership of the payload
//!   transfers to the mailbox. Teardown either returns it from
//!   [`Consumer::drain`] or drops it with the lane. It is never returned
//!   to the sender, never leaked, never double-dropped.
//! - **Returned** — no publish happened: the send must resolve
//!   `Err(UserClosed(payload))` with its exact payload, exactly once,
//!   whether the consumer was already gone when the send started, the
//!   teardown raced the waiter-registration seam, released a parked
//!   waiter, or landed immediately after a wakeup.
//!
//! [`teardown_model`] encodes this rule for the deterministic scenario each
//! test drives; every assertion compares the SUT against the model. The
//! interleaving-heavy race windows (registration/recheck seam, post-wakeup)
//! are model-checked exhaustively in `loom.rs`; ownership, drop counts, and
//! reclamation are additionally interpreted under Miri.

use communication::{
    Channel, Config, ControlClosed, Mailbox, Received, RetainedSend, TrySendError, UserClosed,
    UserPriority, channel, mailbox_channel,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Barrier;
use tokio::task::yield_now;
use tokio::time::timeout;

const GUARD: Duration = Duration::from_secs(5);

/// Shared drop accounting for the move-only probe payloads.
#[derive(Debug, Default)]
struct Drops {
    /// Constructed minus dropped: must return to 0 after full shutdown.
    live: AtomicUsize,
    /// Dropped, ever: proves exactly-once drop when it equals constructions.
    total: AtomicUsize,
}

/// A move-only, drop-counted payload: deliberately not `Clone`/`Copy`, so
/// every ownership transfer is exact and every construction/drop is counted.
#[derive(Debug)]
struct Probe {
    id: u64,
    drops: Arc<Drops>,
}

impl Probe {
    fn new(id: u64, drops: &Arc<Drops>) -> Self {
        drops.live.fetch_add(1, Ordering::SeqCst);
        Self {
            id,
            drops: drops.clone(),
        }
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.drops.live.fetch_sub(1, Ordering::SeqCst);
        self.drops.total.fetch_add(1, Ordering::SeqCst);
    }
}

/// How a send racing consumer teardown must resolve (the reference model's
/// per-send classification — see the module docs for the rule).
#[derive(Debug, PartialEq, Eq)]
enum Fate {
    /// Linearized into the ring before teardown: resolves `Ok(())`; the
    /// mailbox owns the payload (drained or dropped with the lane).
    Enqueued(u64),
    /// Never linearized: must resolve `Err(UserClosed(payload))` with this
    /// exact payload id, exactly once.
    Returned(u64),
}

/// The teardown reference model for a ring pre-filled to capacity with no
/// consumer pops: every pre-filled send is `Enqueued`, every blocked send is
/// `Returned` — no blocked send can publish without a pop freeing a slot.
fn teardown_model(prefilled: &[u64], blocked: &[u64]) -> Vec<Fate> {
    prefilled
        .iter()
        .map(|&id| Fate::Enqueued(id))
        .chain(blocked.iter().map(|&id| Fate::Returned(id)))
        .collect()
}

/// Drive a current-thread runtime until every spawned send has run to its
/// park point. One yield per scheduled wakeup: the sends have no pending
/// external event, so a bounded yield count is deterministic — not a sleep.
async fn settle(tasks: &[tokio::task::JoinHandle<Result<(), UserClosed<Probe>>>]) {
    for _ in 0..8 {
        yield_now().await;
    }
    assert!(
        tasks.iter().all(|t| !t.is_finished()),
        "a send resolved before teardown — the scenario is not the blocked race it pins"
    );
}

/// 1+2. A producer blocked by a full user ring receives
/// `Err(UserClosed(payload))` when the consumer drops; the exact move-only
/// payload is returned once — neither leaked nor double-dropped.
#[tokio::test]
async fn blocked_send_on_full_ring_recovers_exact_payload_on_consumer_drop() {
    let drops = Arc::new(Drops::default());
    let Channel {
        control: ctl,
        user: usr,
        consumer: rx,
    } = channel::<u32, Probe>(Config::new(2));
    usr.try_send(Probe::new(1, &drops)).expect("ring empty");
    usr.try_send(Probe::new(2, &drops)).expect("capacity 2");

    let barrier = Arc::new(Barrier::new(2));
    let blocked = tokio::spawn({
        let usr = usr.clone();
        let barrier = barrier.clone();
        let drops = drops.clone();
        async move {
            barrier.wait().await;
            usr.send(Probe::new(3, &drops)).await
        }
    });
    barrier.wait().await;
    settle(std::slice::from_ref(&blocked)).await;

    drop(rx); // consumer teardown: releases the parked producer
    let err = timeout(GUARD, blocked)
        .await
        .expect("blocked sender never released — lost wakeup at teardown")
        .expect("producer task panicked")
        .expect_err("teardown must reject the blocked send, not report Ok");
    assert_eq!(
        teardown_model(&[1, 2], &[3]),
        vec![
            Fate::Enqueued(1),
            Fate::Enqueued(2),
            Fate::Returned(err.0.id)
        ],
        "send fates diverge from the teardown model"
    );
    drop(err); // the returned payload, dropped exactly once here

    drop((ctl, usr)); // full shutdown: the lane drops the two enqueued payloads
    assert_eq!(
        drops.total.load(Ordering::SeqCst),
        3,
        "payload dropped more or fewer than once"
    );
    assert_eq!(
        drops.live.load(Ordering::SeqCst),
        0,
        "payload leaked across shutdown"
    );
}

/// 3. A send that linearized into the ring before teardown resolves `Ok(())`
/// and teardown owns the payload: `drain()` returns it, or the lane drops it.
#[tokio::test]
async fn enqueued_before_teardown_stays_ok_and_teardown_owns_the_payload() {
    let drops = Arc::new(Drops::default());

    // Drain path: the queued payload is RETURNED by drain.
    let Channel {
        control: _ctl,
        user: usr,
        consumer: rx,
    } = channel::<u32, Probe>(Config::new(2));
    usr.send(Probe::new(1, &drops))
        .await
        .expect("consumer alive");
    let mut drained = rx.drain();
    assert_eq!(drained.normal.len(), 1, "drain lost the enqueued payload");
    assert_eq!(drained.normal.pop().expect("len checked").id, 1);
    drop((drained, usr));

    // Drop path: the queued payload is dropped with the lane, exactly once.
    let Channel {
        control: _ctl,
        user: usr,
        consumer: rx,
    } = channel::<u32, Probe>(Config::new(2));
    usr.send(Probe::new(2, &drops))
        .await
        .expect("consumer alive");
    drop((rx, usr)); // no drain: the lane's Drop reclaims the queued payload

    assert_eq!(drops.total.load(Ordering::SeqCst), 2);
    assert_eq!(drops.live.load(Ordering::SeqCst), 0);
}

/// 4. A send that starts after teardown (or before waiter registration can
/// matter) never linearizes and returns its payload — synchronously for
/// `try_send`, on the first poll for `send`.
#[tokio::test]
async fn send_starting_after_teardown_returns_its_payload() {
    let drops = Arc::new(Drops::default());
    let Channel {
        control: _ctl,
        user: usr,
        consumer: rx,
    } = channel::<u32, Probe>(Config::new(2));
    drop(rx);

    let err = usr
        .send(Probe::new(1, &drops))
        .await
        .expect_err("consumer is gone");
    assert_eq!(err.0.id, 1);
    match usr.try_send(Probe::new(2, &drops)) {
        Err(TrySendError::Closed(p)) => assert_eq!(p.id, 2),
        other => panic!("expected Closed with the payload, got {other:?}"),
    }
    drop((err, usr));

    assert_eq!(drops.total.load(Ordering::SeqCst), 2);
    assert_eq!(drops.live.load(Ordering::SeqCst), 0);
}

/// 5+9. Multiple producers blocked on the same full ring are ALL released by
/// teardown, each with its own exact payload — no lost wakeup, no producer
/// left parked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_blocked_producer_recovers_its_own_payload() {
    const PRODUCERS: u64 = 4;
    let drops = Arc::new(Drops::default());
    let Channel {
        control: _ctl,
        user: usr,
        consumer: rx,
    } = channel::<u32, Probe>(Config::new(2));
    usr.try_send(Probe::new(1, &drops)).expect("ring empty");
    usr.try_send(Probe::new(2, &drops)).expect("capacity 2");

    let barrier = Arc::new(Barrier::new(usize::try_from(PRODUCERS).expect("small") + 1));
    let mut tasks = Vec::new();
    for id in 10..10 + PRODUCERS {
        let usr = usr.clone();
        let barrier = barrier.clone();
        let drops = drops.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            (id, usr.send(Probe::new(id, &drops)).await)
        }));
    }
    barrier.wait().await;
    // All four must reach the park before teardown — a settled (finished)
    // task here would mean the ring admitted a fifth item or the send
    // resolved spuriously, both contract violations.
    for _ in 0..8 {
        yield_now().await;
    }
    assert!(
        tasks.iter().all(|t| !t.is_finished()),
        "a producer resolved before teardown"
    );

    drop(rx);
    let mut returned = Vec::new();
    for task in tasks {
        let (id, result) = timeout(GUARD, task)
            .await
            .expect("a producer stayed parked past teardown — lost wakeup")
            .expect("producer task panicked");
        let err = result.expect_err("teardown must reject every blocked send");
        assert_eq!(err.0.id, id, "a producer got another producer's payload");
        returned.push(err.0.id);
    }
    returned.sort_unstable();
    let expected: Vec<Fate> = teardown_model(&[1, 2], &[10, 11, 12, 13])
        .into_iter()
        .filter(|f| matches!(f, Fate::Returned(_)))
        .collect();
    assert_eq!(
        returned,
        expected
            .iter()
            .map(|f| match f {
                Fate::Returned(id) => *id,
                Fate::Enqueued(_) => unreachable!("filtered above"),
            })
            .collect::<Vec<_>>(),
        "returned payload ids diverge from the teardown model"
    );

    drop(usr);
    assert_eq!(
        drops.total.load(Ordering::SeqCst),
        2 + usize::try_from(PRODUCERS).expect("small")
    );
    assert_eq!(drops.live.load(Ordering::SeqCst), 0);
}

/// 6. `UserAnchor::send` — through its temporary liveness upgrade — has the
/// same blocked-teardown behavior: released with its exact payload while the
/// upgrade is held, and the temporary liveness is released afterwards.
#[tokio::test]
async fn blocked_anchor_send_recovers_payload_on_consumer_drop() {
    let drops = Arc::new(Drops::default());
    let Channel {
        control: _ctl,
        user: usr,
        consumer: rx,
    } = channel::<u32, Probe>(Config::new(2));
    let anchor = usr.anchor();
    usr.try_send(Probe::new(1, &drops)).expect("ring empty");
    usr.try_send(Probe::new(2, &drops)).expect("capacity 2");

    let barrier = Arc::new(Barrier::new(2));
    let blocked = tokio::spawn({
        let anchor = anchor.clone();
        let barrier = barrier.clone();
        let drops = drops.clone();
        async move {
            barrier.wait().await;
            anchor.send(Probe::new(3, &drops)).await
        }
    });
    barrier.wait().await;
    settle(std::slice::from_ref(&blocked)).await;

    drop(rx);
    let err = timeout(GUARD, blocked)
        .await
        .expect("blocked anchor send never released")
        .expect("producer task panicked")
        .expect_err("teardown must reject the blocked anchor send");
    assert_eq!(err.0.id, 3);
    drop(err);

    // The temporary upgrade was released: once the last counting sender is
    // gone, the anchor can never upgrade again.
    drop(usr);
    assert!(
        anchor.upgrade().is_none(),
        "the blocked send leaked its temporary liveness"
    );
    drop(anchor);
    assert_eq!(drops.total.load(Ordering::SeqCst), 3);
    assert_eq!(drops.live.load(Ordering::SeqCst), 0);
}

/// 8 (cancellation safety). Cancelling a blocked send drops its payload
/// exactly once — the new teardown path changes nothing about futures dropped
/// mid-park.
#[tokio::test]
async fn cancelled_blocked_send_drops_payload_exactly_once() {
    let drops = Arc::new(Drops::default());
    let Channel {
        control: _ctl,
        user: usr,
        consumer: rx,
    } = channel::<u32, Probe>(Config::new(2));
    usr.try_send(Probe::new(1, &drops)).expect("ring empty");
    usr.try_send(Probe::new(2, &drops)).expect("capacity 2");

    let barrier = Arc::new(Barrier::new(2));
    let blocked = tokio::spawn({
        let usr = usr.clone();
        let barrier = barrier.clone();
        let drops = drops.clone();
        async move {
            barrier.wait().await;
            usr.send(Probe::new(3, &drops)).await
        }
    });
    barrier.wait().await;
    settle(std::slice::from_ref(&blocked)).await;

    blocked.abort();
    assert!(
        blocked.await.unwrap_err().is_cancelled(),
        "abort must cancel the parked send"
    );
    // The parked future owned the payload; cancelling drops it in place.
    assert_eq!(drops.total.load(Ordering::SeqCst), 1, "cancel dropped it");
    assert_eq!(drops.live.load(Ordering::SeqCst), 2);

    drop((rx, usr));
    assert_eq!(drops.total.load(Ordering::SeqCst), 3);
    assert_eq!(drops.live.load(Ordering::SeqCst), 0);
}

/// 7. Last-sender closure and the `UserLaneClosed` end-marker are unchanged:
/// a consumer left alive still drains the ring, delivers the marker exactly
/// once, and only then reports `None` with both lanes closed.
#[tokio::test]
async fn last_sender_closure_and_user_lane_closed_marker_unchanged() {
    let Channel {
        control: ctl,
        user: usr,
        consumer: mut rx,
    } = channel::<u32, u32>(Config::new(4));
    usr.send(1).await.expect("consumer alive");
    usr.send(2).await.expect("consumer alive");
    drop(usr); // last counting sender: the lane closes terminally

    assert_eq!(
        timeout(GUARD, rx.recv()).await.expect("recv hung"),
        Some(Received::User {
            priority: UserPriority::Normal,
            item: 1
        })
    );
    assert_eq!(
        timeout(GUARD, rx.recv()).await.expect("recv hung"),
        Some(Received::User {
            priority: UserPriority::Normal,
            item: 2
        })
    );
    assert_eq!(
        timeout(GUARD, rx.recv()).await.expect("recv hung"),
        Some(Received::UserLaneClosed),
        "the end-marker must follow the last user item exactly once"
    );
    // Control still flows after the marker.
    ctl.send(9).expect("consumer alive");
    assert_eq!(
        timeout(GUARD, rx.recv()).await.expect("recv hung"),
        Some(Received::Control(9))
    );
    drop(ctl);
    assert_eq!(timeout(GUARD, rx.recv()).await.expect("recv hung"), None);
}

/// 8 (ordering/priority/capacity at teardown). Draining with a producer
/// blocked on the full ring: queued control stays FIFO and ahead of nothing
/// it shouldn't be, queued users stay FIFO, and the blocked producer is
/// released with its payload. Capacity accounting is exact: the drained
/// items plus the returned payload are everything the channel ever accepted.
#[tokio::test]
async fn drain_with_blocked_producer_preserves_ordering_and_releases_payload() {
    let drops = Arc::new(Drops::default());
    let Channel {
        control: ctl,
        user: usr,
        consumer: rx,
    } = channel::<u32, Probe>(Config::new(2));
    usr.try_send(Probe::new(1, &drops)).expect("ring empty");
    usr.try_send(Probe::new(2, &drops)).expect("capacity 2");
    assert!(
        matches!(usr.try_send(Probe::new(99, &drops)), Err(TrySendError::Full(p)) if p.id == 99),
        "capacity accounting: a full ring must report Full with the payload"
    );

    let barrier = Arc::new(Barrier::new(2));
    let blocked = tokio::spawn({
        let usr = usr.clone();
        let barrier = barrier.clone();
        let drops = drops.clone();
        async move {
            barrier.wait().await;
            usr.send(Probe::new(3, &drops)).await
        }
    });
    barrier.wait().await;
    settle(std::slice::from_ref(&blocked)).await;

    ctl.send(7).expect("consumer alive");
    ctl.send(8).expect("consumer alive");

    let drained = rx.drain();
    let user_ids: Vec<u64> = drained.normal.iter().map(|p| p.id).collect();
    assert_eq!(user_ids, vec![1, 2], "drained users must be FIFO");
    assert_eq!(drained.control, vec![7, 8], "drained control must be FIFO");

    let err = timeout(GUARD, blocked)
        .await
        .expect("blocked sender never released")
        .expect("producer task panicked")
        .expect_err("teardown must reject the blocked send");
    assert_eq!(err.0.id, 3);
    drop((drained, err, ctl, usr));

    assert_eq!(drops.total.load(Ordering::SeqCst), 4);
    assert_eq!(drops.live.load(Ordering::SeqCst), 0);
}

/// Parked sends (`UserSender::send`, `MailboxRef::send`, `MailboxRef::send_retained`)
/// retain/return their exact original allocations when `Consumer::drain` cuts the
/// channel, requiring NO arbitrary future polls by send callers:
/// - `drain()` completes immediately without polling any parked send future;
/// - dropping an unpolled-after-drain `send_retained` future leaves its original
///   `Box<Probe>` intact in the caller's slot and releases its held permit;
/// - polling a woken send future ONCE resolves immediately to `Closed` with its
///   exact original `Box<Probe>`.
#[test]
fn parked_sends_and_retained_sends_recover_inputs_without_arbitrary_polls_on_drain() {
    use std::collections::BTreeSet;
    use std::future::Future;
    use std::pin::pin;
    use std::ptr;
    use std::task::{Context, Poll, Wake, Waker};

    #[derive(Default)]
    struct WakeCounter(AtomicUsize);
    impl Wake for WakeCounter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let drops = Arc::new(Drops::default());
    let Mailbox {
        control: ctl,
        owner,
        actor_ref: mailbox,
        consumer: rx,
    } = mailbox_channel::<Box<Probe>, Box<Probe>>(Config::new(2));

    let u1 = Box::new(Probe::new(1, &drops));
    let u2 = Box::new(Probe::new(2, &drops));
    let u1_addr = ptr::from_ref(u1.as_ref()) as usize;
    let u2_addr = ptr::from_ref(u2.as_ref()) as usize;
    mailbox.try_send(u1).expect("slot 0");
    mailbox.try_send(u2).expect("slot 1");

    let c1 = Box::new(Probe::new(101, &drops));
    let c1_addr = ptr::from_ref(c1.as_ref()) as usize;
    ctl.send(c1).expect("control open");

    let w_owned = Arc::new(WakeCounter::default());
    let w_retained_polled = Arc::new(WakeCounter::default());
    let w_retained_dropped = Arc::new(WakeCounter::default());
    let waker_owned = Waker::from(w_owned.clone());
    let waker_polled = Waker::from(w_retained_polled.clone());
    let waker_dropped = Waker::from(w_retained_dropped.clone());
    let mut cx_owned = Context::from_waker(&waker_owned);
    let mut cx_polled = Context::from_waker(&waker_polled);
    let mut cx_dropped = Context::from_waker(&waker_dropped);

    let p_owned = Box::new(Probe::new(3, &drops));
    let p_owned_addr = ptr::from_ref(p_owned.as_ref()) as usize;
    let mut fut_owned = Box::pin(mailbox.send(p_owned));
    assert!(fut_owned.as_mut().poll(&mut cx_owned).is_pending());

    let p_polled = Box::new(Probe::new(4, &drops));
    let p_polled_addr = ptr::from_ref(p_polled.as_ref()) as usize;
    let mut slot_polled = Some(p_polled);

    let p_dropped = Box::new(Probe::new(5, &drops));
    let p_dropped_addr = ptr::from_ref(p_dropped.as_ref()) as usize;
    let mut slot_dropped = Some(p_dropped);

    {
        let mut fut_polled = pin!(mailbox.send_retained(&mut slot_polled));
        let mut fut_dropped = pin!(mailbox.send_retained(&mut slot_dropped));
        assert!(fut_polled.as_mut().poll(&mut cx_polled).is_pending());
        assert!(fut_dropped.as_mut().poll(&mut cx_dropped).is_pending());

        // Drain synchronously with ZERO polls of any send future!
        let drained = rx.drain();
        assert_eq!(
            drained
                .control
                .iter()
                .map(|b| (b.id, ptr::from_ref(b.as_ref()) as usize))
                .collect::<Vec<_>>(),
            [(101, c1_addr)]
        );
        assert_eq!(
            drained
                .normal
                .iter()
                .map(|b| (b.id, ptr::from_ref(b.as_ref()) as usize))
                .collect::<Vec<_>>(),
            [(1, u1_addr), (2, u2_addr)]
        );

        // Every parked send future was woken by teardown.
        assert_eq!(w_owned.0.load(Ordering::Relaxed), 1);
        assert_eq!(w_retained_polled.0.load(Ordering::Relaxed), 1);
        assert_eq!(w_retained_dropped.0.load(Ordering::Relaxed), 1);

        // `fut_polled` resolves on a SINGLE poll (`RetainedSend::Closed`), while
        // `fut_dropped` is dropped at scope exit WITHOUT ever being polled again!
        assert_eq!(
            fut_polled.as_mut().poll(&mut cx_polled),
            Poll::Ready(RetainedSend::Closed)
        );
        drop(drained);
    }

    // `fut_owned` also resolves on a SINGLE poll with its exact Box<Probe>.
    let Poll::Ready(Err(UserClosed(ret_owned))) = fut_owned.as_mut().poll(&mut cx_owned) else {
        panic!("woken owned send must resolve Closed on its very first poll after drain");
    };
    drop(fut_owned);
    assert_eq!(
        (ret_owned.id, ptr::from_ref(ret_owned.as_ref()) as usize),
        (3, p_owned_addr)
    );

    let ret_polled = slot_polled.expect("polled send_retained retains exact original");
    assert_eq!(
        (ret_polled.id, ptr::from_ref(ret_polled.as_ref()) as usize),
        (4, p_polled_addr)
    );

    let ret_dropped = slot_dropped.expect("dropped send_retained retains exact original");
    assert_eq!(
        (ret_dropped.id, ptr::from_ref(ret_dropped.as_ref()) as usize),
        (5, p_dropped_addr)
    );

    let recovered_ids: BTreeSet<u64> = [ret_owned.id, ret_polled.id, ret_dropped.id]
        .into_iter()
        .collect();
    assert_eq!(recovered_ids, BTreeSet::from([3, 4, 5]));

    owner.close_admission();
    drop((ret_owned, ret_polled, ret_dropped, ctl, mailbox));
    assert_eq!(drops.total.load(Ordering::SeqCst), 6);
    assert_eq!(drops.live.load(Ordering::SeqCst), 0);
}

/// Multi-threaded race test across the publication path on BOTH user and control
/// lanes (spanning multiple 64-slot control blocks per round): every message is
/// conserved with its exact allocation either in `Drained` (in per-producer FIFO
/// order, iff acknowledged) or returned to its sender as `Closed` (iff rejected).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_user_and_control_sends_racing_drain_conserve_every_original_across_blocks() {
    use std::collections::BTreeMap;
    use std::ptr;

    // Deterministic phase: prove both accepted (spanning >1 64-slot control block)
    // and rejected outcomes with exact pointer identity and drop conservation
    // without relying on OS thread scheduling.
    {
        let drops = Arc::new(Drops::default());
        let Mailbox {
            control: ctl,
            owner,
            actor_ref: mailbox,
            consumer: rx,
        } = mailbox_channel::<Box<Probe>, Box<Probe>>(Config::new(4));
        let mut expected_ctl = Vec::with_capacity(96);
        for seq in 0..96u64 {
            let b = Box::new(Probe::new(50_000 + seq, &drops));
            expected_ctl.push((50_000 + seq, ptr::from_ref(b.as_ref()) as usize));
            ctl.send(b).expect("control open before drain");
        }
        let mut expected_usr = Vec::with_capacity(4);
        for seq in 0..4u64 {
            let b = Box::new(Probe::new(60_000 + seq, &drops));
            let addr = ptr::from_ref(b.as_ref()) as usize;
            let mut slot = Some(b);
            assert_eq!(
                mailbox.send_retained(&mut slot).await,
                RetainedSend::Admitted
            );
            assert!(slot.is_none());
            expected_usr.push((60_000 + seq, addr));
        }

        let drained = rx.drain();

        let post_ctl = Box::new(Probe::new(70_001, &drops));
        let post_ctl_addr = ptr::from_ref(post_ctl.as_ref()) as usize;
        let Err(ControlClosed(ret_ctl)) = ctl.send(post_ctl) else {
            panic!("post-drain control send must return ControlClosed");
        };
        assert_eq!(
            (ret_ctl.id, ptr::from_ref(ret_ctl.as_ref()) as usize),
            (70_001, post_ctl_addr)
        );

        let post_usr = Box::new(Probe::new(70_002, &drops));
        let post_usr_addr = ptr::from_ref(post_usr.as_ref()) as usize;
        let mut post_usr_slot = Some(post_usr);
        assert_eq!(
            mailbox.send_retained(&mut post_usr_slot).await,
            RetainedSend::Closed
        );
        let ret_usr = post_usr_slot.expect("post-drain send_retained retains payload");
        assert_eq!(
            (ret_usr.id, ptr::from_ref(ret_usr.as_ref()) as usize),
            (70_002, post_usr_addr)
        );

        assert_eq!(
            drained
                .control
                .iter()
                .map(|b| (b.id, ptr::from_ref(b.as_ref()) as usize))
                .collect::<Vec<_>>(),
            expected_ctl
        );
        assert_eq!(
            drained
                .normal
                .iter()
                .map(|b| (b.id, ptr::from_ref(b.as_ref()) as usize))
                .collect::<Vec<_>>(),
            expected_usr
        );
        owner.close_admission();
        drop((ret_ctl, ret_usr, drained, ctl, mailbox));
        assert_eq!(drops.total.load(Ordering::SeqCst), 96 + 4 + 2);
        assert_eq!(drops.live.load(Ordering::SeqCst), 0);
    }

    for round in 0..120usize {
        let drops = Arc::new(Drops::default());
        let Mailbox {
            control: ctl,
            owner,
            actor_ref: mailbox,
            consumer: rx,
        } = mailbox_channel::<Box<Probe>, Box<Probe>>(Config::new(8));
        let barrier = Arc::new(Barrier::new(5));

        // Two control producers sending 96 items each (192 total -> crosses multiple 64-slot blocks).
        let mut ctl_tasks = Vec::new();
        for p in 0..2u64 {
            let ctl = ctl.clone();
            let barrier = barrier.clone();
            let drops = drops.clone();
            ctl_tasks.push(tokio::spawn(async move {
                let mut expected_addrs = BTreeMap::new();
                let mut items = Vec::with_capacity(96);
                for seq in 0..96u64 {
                    let id = 10_000 + p * 1_000 + seq;
                    let b = Box::new(Probe::new(id, &drops));
                    expected_addrs.insert(id, ptr::from_ref(b.as_ref()) as usize);
                    items.push((id, b));
                }
                barrier.wait().await;
                let mut accepted = Vec::new();
                let mut rejected = Vec::new();
                for (id, b) in items {
                    match ctl.send(b) {
                        Ok(()) => accepted.push(id),
                        Err(ControlClosed(ret)) => {
                            assert_eq!(ret.id, id);
                            assert_eq!(ptr::from_ref(ret.as_ref()) as usize, expected_addrs[&id]);
                            rejected.push(id);
                        }
                    }
                }
                (expected_addrs, accepted, rejected)
            }));
        }

        // Two user producers using `send_retained` (16 items each across capacity 8).
        let mut usr_tasks = Vec::new();
        for p in 0..2u64 {
            let mailbox = mailbox.clone();
            let barrier = barrier.clone();
            let drops = drops.clone();
            usr_tasks.push(tokio::spawn(async move {
                let mut expected_addrs = BTreeMap::new();
                let mut items = Vec::with_capacity(16);
                for seq in 0..16u64 {
                    let id = 1_000 + p * 100 + seq;
                    let b = Box::new(Probe::new(id, &drops));
                    expected_addrs.insert(id, ptr::from_ref(b.as_ref()) as usize);
                    items.push((id, b));
                }
                barrier.wait().await;
                let mut accepted = Vec::new();
                let mut rejected = Vec::new();
                for (id, b) in items {
                    let mut slot = Some(b);
                    match mailbox.send_retained(&mut slot).await {
                        RetainedSend::Admitted => {
                            assert!(slot.is_none());
                            accepted.push(id);
                        }
                        RetainedSend::Closed => {
                            let ret = slot.expect("closed send_retained retains payload");
                            assert_eq!(ret.id, id);
                            assert_eq!(ptr::from_ref(ret.as_ref()) as usize, expected_addrs[&id]);
                            rejected.push(id);
                        }
                        RetainedSend::Empty => unreachable!("initialized with Some"),
                    }
                }
                (expected_addrs, accepted, rejected)
            }));
        }

        let drainer = tokio::task::spawn_blocking(move || {
            tokio::runtime::Handle::current().block_on(barrier.wait());
            for _ in 0..(round % 4) {
                std::thread::yield_now();
            }
            rx.drain()
        });

        let drained = drainer.await.unwrap();

        let mut all_ctl_addrs = BTreeMap::new();
        let mut all_ctl_accepted = Vec::new();
        for t in ctl_tasks {
            let (addrs, accepted, rejected) = timeout(GUARD, t).await.unwrap().unwrap();
            assert_eq!(accepted.len() + rejected.len(), 96);
            // Once a producer observes closure, every subsequent send on that producer must also reject.
            if !rejected.is_empty() {
                assert!(accepted.iter().all(|a| a < &rejected[0]));
            }
            // Verify per-producer FIFO order inside `drained.control`.
            let drained_for_producer: Vec<u64> = drained
                .control
                .iter()
                .map(|b| b.id)
                .filter(|id| addrs.contains_key(id))
                .collect();
            assert_eq!(
                drained_for_producer, accepted,
                "control drain missed or reordered an acknowledged item"
            );
            all_ctl_addrs.extend(addrs);
            all_ctl_accepted.extend(accepted);
        }
        assert_eq!(drained.control.len(), all_ctl_accepted.len());
        for b in &drained.control {
            assert_eq!(
                ptr::from_ref(b.as_ref()) as usize,
                all_ctl_addrs[&b.id],
                "control drain altered Box allocation"
            );
        }

        let mut all_usr_addrs = BTreeMap::new();
        let mut all_usr_accepted = Vec::new();
        for t in usr_tasks {
            let (addrs, accepted, rejected) = timeout(GUARD, t).await.unwrap().unwrap();
            assert_eq!(accepted.len() + rejected.len(), 16);
            if !rejected.is_empty() {
                assert!(accepted.iter().all(|a| a < &rejected[0]));
            }
            let drained_for_producer: Vec<u64> = drained
                .normal
                .iter()
                .map(|b| b.id)
                .filter(|id| addrs.contains_key(id))
                .collect();
            assert_eq!(
                drained_for_producer, accepted,
                "user drain missed or reordered an acknowledged item"
            );
            all_usr_addrs.extend(addrs);
            all_usr_accepted.extend(accepted);
        }
        assert_eq!(drained.normal.len(), all_usr_accepted.len());
        for b in &drained.normal {
            assert_eq!(
                ptr::from_ref(b.as_ref()) as usize,
                all_usr_addrs[&b.id],
                "user drain altered Box allocation"
            );
        }

        owner.close_admission();
        drop((drained, ctl, mailbox));
        assert_eq!(drops.total.load(Ordering::SeqCst), 2 * 96 + 2 * 16);
        assert_eq!(drops.live.load(Ordering::SeqCst), 0);
    }
}
