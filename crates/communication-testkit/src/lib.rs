//! Shared property suite for the control-first priority-merge component.
//!
//! The distilled problem (bombay card #225): merge a **control** lane and up to
//! two **user** lanes into a single consumer such that control is served ahead
//! of a user backlog and high user items ahead of normal ones, without the
//! classic downsides (head-of-line blocking, lost wakeups, item loss, or
//! starvation of a lower lane).
//!
//! Both crates under test expose the identical public API:
//!
//! ```ignore
//! pub enum   UserPriority { High, Normal }
//! pub struct HighLane;     // HighLane::new(capacity).with_aging(cap)
//! pub struct ControlDebt;  // ControlDebt::new(depth, aging)
//! pub struct Config;       // Config::new(user_cap).with_control_aging(k)
//!                          //     .with_control_debt(debt).with_high_lane(lane)
//! pub enum   Received<C, U> { Control(C), User { priority: UserPriority, item: U }, UserLaneClosed }
//! pub struct Drained<C, U>  { pub control: Vec<C>, pub high: Vec<U>, pub normal: Vec<U> }
//! pub struct Channel<C, U>  { pub control: ControlSender<C>, pub user: UserSender<U>, pub consumer: Consumer<C, U> }
//! pub fn channel<C, U>(cfg: Config) -> Channel<C, U>;
//! // ControlSender::send(C)              -> Result<(), ControlClosed<C>>   (never blocks)
//! // UserSender::{high, priority}        -> Option<UserSender<U>>, UserPriority
//! // UserSender::send(U).await           -> Result<(), UserClosed<U>>      (bounded backpressure)
//! // UserSender::try_send(U)             -> Result<(), TrySendError<U>>
//! // UserAnchor::{high, priority}        -> Option<UserAnchor<U>>, UserPriority
//! // Consumer::recv().await              -> Option<Received<C, U>>         (None once drained + closed)
//! // Consumer::recv_control().await      -> Option<C>                     (control-only; None once closed + drained)
//! // Consumer::drain(self)               -> Drained<C, U>
//! ```
//!
//! `Received::UserLaneClosed` is the one-shot end-marker of the user lanes: it
//! fires exactly once, after the last item of either user lane, only once every
//! `UserSender` is gone — subject to the same control-first priority and
//! aging as a user item.
//!
//! Every capacity used here is a power of two of at least 2, where a rounding
//! ring and an exact queue have the same capacity.
//!
//! Invoke [`property_suite!`] and [`alloc_guard!`] from each subject crate's
//! `tests/` directory, passing the crate name.

/// Emit the full P1–P6 + ordering + anti-starvation + lane-lifecycle +
/// user-priority property suite against `$fp::channel`. Every awaited `recv` is wrapped in a timeout
/// so a deadlocking or lost-wakeup implementation FAILS the test rather than
/// hanging the whole run — essential for the verification measure loop.
#[macro_export]
macro_rules! property_suite {
    ($fp:ident) => {
        mod communication_property_suite {
            use ::std::collections::BTreeSet;
            use ::std::num::NonZeroUsize;
            use ::std::sync::Arc;
            use ::std::time::Duration;
            use ::tokio::sync::Barrier;
            use ::tokio::time::timeout;
            use $fp::{
                Channel, Config, Consumer, ControlDebt, ControlSender, HighLane, Received,
                TrySendError, UserClosed, UserPriority, UserSender, channel,
            };

            const GUARD: Duration = Duration::from_secs(5);

            async fn recv1(rx: &mut Consumer<u32, u32>) -> Received<u32, u32> {
                match timeout(GUARD, rx.recv()).await {
                    Ok(Some(x)) => x,
                    Ok(None) => panic!("channel closed while an item was expected"),
                    Err(_) => panic!("recv timed out — deadlock or lost wakeup"),
                }
            }

            fn nonzero(value: usize) -> NonZeroUsize {
                NonZeroUsize::new(value).expect("test caps are nonzero")
            }

            // P1 — priority / no head-of-line blocking: a control signal must
            // not wait behind a full user backlog.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn p1_control_skips_full_user_backlog() {
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(8));
                for i in 0..8u32 {
                    usr.try_send(i).expect("user lane has capacity");
                }
                ctl.send(999).expect("control lane open");
                match recv1(&mut rx).await {
                    Received::Control(c) => assert_eq!(c, 999),
                    Received::User { item: u, .. } => {
                        panic!("user {u} served before control — head-of-line blocking (P1)")
                    }
                    Received::UserLaneClosed => {
                        panic!("user lane reported closed while a UserSender lives")
                    }
                }
            }

            // P2 — FIFO within each lane, preserved under interleaved sends.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn p2_fifo_within_each_lane() {
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(16));
                ctl.send(1).unwrap();
                usr.try_send(10).unwrap();
                ctl.send(2).unwrap();
                usr.try_send(11).unwrap();
                ctl.send(3).unwrap();
                usr.try_send(12).unwrap();
                drop(ctl);
                drop(usr);

                let (mut controls, mut users) = (Vec::new(), Vec::new());
                while let Some(x) = timeout(GUARD, rx.recv()).await.expect("no timeout") {
                    match x {
                        Received::Control(c) => controls.push(c),
                        Received::User { item: u, .. } => users.push(u),
                        // The user stream's end-marker: expected here (both
                        // senders dropped), not part of the FIFO multisets.
                        Received::UserLaneClosed => {}
                    }
                }
                assert_eq!(controls, vec![1, 2, 3], "control lane not FIFO (P2)");
                assert_eq!(users, vec![10, 11, 12], "user lane not FIFO (P2)");
            }

            // P3 — progress: with no control traffic, users flow in order.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn p3_users_flow_when_control_idle() {
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(8));
                for i in 0..8u32 {
                    usr.try_send(i).unwrap();
                }
                drop(ctl);
                let mut users = Vec::new();
                for _ in 0..8 {
                    match recv1(&mut rx).await {
                        Received::User { item: u, .. } => users.push(u),
                        Received::Control(c) => panic!("phantom control {c} (P3)"),
                        Received::UserLaneClosed => {
                            panic!("user lane reported closed while a UserSender lives")
                        }
                    }
                }
                assert_eq!(users, (0..8).collect::<Vec<_>>(), "users must flow (P3)");
            }

            // P4 — no loss: concurrent producers on both lanes; every item is
            // delivered exactly once (multiset in == multiset out).
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn p4_no_loss_concurrent() {
                const NC: u32 = 500;
                const NU: u32 = 500;
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(64));
                let (c2, u2) = (ctl.clone(), usr.clone());
                let hc = tokio::spawn(async move {
                    for i in 0..NC {
                        c2.send(i).unwrap();
                    }
                });
                let hu = tokio::spawn(async move {
                    for i in 0..NU {
                        u2.send(i).await.unwrap();
                    }
                });
                drop(ctl);
                drop(usr);

                let (mut controls, mut users) = (BTreeSet::new(), BTreeSet::new());
                loop {
                    match timeout(GUARD, rx.recv()).await.expect("no timeout") {
                        Some(Received::Control(c)) => {
                            assert!(controls.insert(c), "dup control {c}")
                        }
                        Some(Received::User { item: u, .. }) => assert!(users.insert(u), "dup user {u}"),
                        // End-marker, delivered once both lanes are closed
                        // and the ring drained; not part of the multisets.
                        Some(Received::UserLaneClosed) => {}
                        None => break,
                    }
                }
                hc.await.unwrap();
                hu.await.unwrap();
                assert_eq!(controls, (0..NC).collect(), "control loss/dup (P4)");
                assert_eq!(users, (0..NU).collect(), "user loss/dup (P4)");
            }

            // P5 — lost-wakeup: a consumer parked on an empty channel must be
            // woken by an arrival on EITHER lane.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn p5_wake_on_control() {
                let Channel { control: ctl, user: _usr, consumer: mut rx } = channel::<u32, u32>(Config::new(8));
                let b = Arc::new(Barrier::new(2));
                let b2 = b.clone();
                let h = tokio::spawn(async move {
                    b2.wait().await;
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    ctl.send(7).unwrap();
                });
                b.wait().await;
                assert!(
                    matches!(recv1(&mut rx).await, Received::Control(7)),
                    "consumer not woken by control arrival (P5)"
                );
                h.await.unwrap();
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn p5_wake_on_user() {
                let Channel { control: _ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(8));
                let b = Arc::new(Barrier::new(2));
                let b2 = b.clone();
                let h = tokio::spawn(async move {
                    b2.wait().await;
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    usr.try_send(7).unwrap();
                });
                b.wait().await;
                assert!(
                    matches!(recv1(&mut rx).await, Received::User { priority: UserPriority::Normal, item: 7 }),
                    "consumer not woken by user arrival (P5)"
                );
                h.await.unwrap();
            }

            // P6 — lifecycle: at teardown, queued items on BOTH lanes are
            // retrievable in FIFO order (the generic form of bombay's
            // synthetic-death-on-drop obligation for queued watch registrations).
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn p6_drain_returns_queued_items() {
                let Channel { control: ctl, user: usr, consumer: rx } = channel::<u32, u32>(Config::new(8));
                ctl.send(1).unwrap();
                ctl.send(2).unwrap();
                usr.try_send(10).unwrap();
                usr.try_send(11).unwrap();
                let drained = rx.drain();
                assert_eq!(drained.control, vec![1, 2], "drain control not FIFO (P6)");
                assert_eq!(drained.normal, vec![10, 11], "drain user not FIFO (P6)");
            }

            // Ordering witness — the deliberate relaxation: a control enqueued
            // AFTER a user may overtake it. This is the one property that is a
            // downside elsewhere and an upside here, scoped to runtime signals.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn overtake_control_beats_earlier_user() {
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(8));
                usr.try_send(1).unwrap(); // enqueued first
                ctl.send(2).unwrap(); // enqueued second, must run first
                assert!(
                    matches!(recv1(&mut rx).await, Received::Control(2)),
                    "control must overtake an earlier user (ordering witness)"
                );
                assert!(matches!(recv1(&mut rx).await, Received::User { priority: UserPriority::Normal, item: 1 }));
            }

            // P3 (strong) — anti-starvation: under a continuous control flood a
            // waiting user must still be served within the aging cap K. Pure
            // strict priority (no aging cap) would starve it forever; this is the
            // "no-downside" upgrade. Discriminates the best-outcome algorithm.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn anti_starvation_user_served_within_aging_cap() {
                const K: u32 = 4;
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(64).with_control_aging(nonzero(K as usize)));
                for i in 0..(K * 3) {
                    ctl.send(i).unwrap();
                }
                usr.try_send(1000).unwrap();
                let mut saw_user = false;
                for _ in 0..=K {
                    if let Received::User { .. } = recv1(&mut rx).await {
                        saw_user = true;
                        break;
                    }
                }
                assert!(saw_user, "user starved past aging cap K={K} (P3 strong)");
            }

            // User FIFO-per-sender must survive arbitrary control interleave
            // (card: "user-message FIFO-per-sender unaffected").
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn user_fifo_survives_control_interleave() {
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(32));
                for i in 0..10u32 {
                    usr.try_send(i).unwrap();
                    if i % 2 == 0 {
                        ctl.send(1000 + i).unwrap();
                    }
                }
                drop(ctl);
                drop(usr);
                let mut users = Vec::new();
                while let Some(x) = timeout(GUARD, rx.recv()).await.expect("no timeout") {
                    if let Received::User { item: u, .. } = x {
                        users.push(u);
                    }
                }
                assert_eq!(
                    users,
                    (0..10).collect::<Vec<_>>(),
                    "user FIFO broke under interleave"
                );
            }

            // Lifecycle (1) — `UserLaneClosed` fires AT MOST once per channel.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn user_lane_closed_fires_at_most_once() {
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(8));
                usr.try_send(1).unwrap();
                drop(usr);
                assert!(matches!(recv1(&mut rx).await, Received::User { priority: UserPriority::Normal, item: 1 }));
                assert!(matches!(recv1(&mut rx).await, Received::UserLaneClosed));
                // The latch holds: with the control lane still open, further
                // recvs serve control only — never a second leg.
                ctl.send(7).unwrap();
                assert!(matches!(recv1(&mut rx).await, Received::Control(7)));
                drop(ctl);
                while let Some(x) = timeout(GUARD, rx.recv()).await.expect("recv stalled") {
                    assert!(
                        !matches!(x, Received::UserLaneClosed),
                        "UserLaneClosed fired twice — the one-shot latch is broken"
                    );
                }
            }

            // Lifecycle (2) — the leg fires only after every sent user item
            // was received; no user item ever appears after it.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn user_lane_closed_only_after_all_user_items() {
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(16));
                for i in 0..10u32 {
                    usr.try_send(i).unwrap();
                }
                ctl.send(999).unwrap(); // control-first: served before the users
                drop(usr);
                drop(ctl);

                let mut users = Vec::new();
                let mut legs = 0u32;
                while let Some(x) = timeout(GUARD, rx.recv()).await.expect("recv stalled") {
                    match x {
                        Received::Control(_) => {}
                        Received::User { item: u, .. } => {
                            assert_eq!(legs, 0, "user {u} served after UserLaneClosed");
                            users.push(u);
                        }
                        Received::UserLaneClosed => {
                            legs += 1;
                            assert_eq!(
                                users,
                                (0..10).collect::<Vec<_>>(),
                                "UserLaneClosed fired before every user item was received"
                            );
                        }
                    }
                }
                assert_eq!(legs, 1, "UserLaneClosed must fire exactly once");
            }

            // Lifecycle (3) — the leg never fires while any `UserSender` (or
            // clone) is alive, even with the ring drained.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn user_lane_closed_never_fires_while_sender_alive() {
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(8));
                let usr2 = usr.clone();
                usr.try_send(1).unwrap();
                drop(usr); // one clone remains: the lane is NOT closed

                assert!(matches!(recv1(&mut rx).await, Received::User { priority: UserPriority::Normal, item: 1 }));
                // Ring drained, a clone alive, control lane open: recv must
                // PARK — no leg, no None. (Deterministic: nothing can wake or
                // satisfy the consumer, so only the timeout fires.)
                assert!(
                    timeout(Duration::from_millis(100), rx.recv())
                        .await
                        .is_err(),
                    "recv returned while a UserSender clone lives (premature leg or None)"
                );
                usr2.try_send(2).unwrap();
                assert!(matches!(recv1(&mut rx).await, Received::User { priority: UserPriority::Normal, item: 2 }));
                drop(usr2);
                assert!(matches!(recv1(&mut rx).await, Received::UserLaneClosed));
                drop(ctl);
                assert!(
                    timeout(GUARD, rx.recv())
                        .await
                        .expect("recv stalled")
                        .is_none()
                );
            }

            // Lifecycle (4) — after the leg, `recv` keeps serving control
            // items; `None` only once the control lane is also closed and
            // drained.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn user_lane_closed_then_control_continues_until_none() {
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(8).with_control_aging(NonZeroUsize::MIN));
                ctl.send(0).unwrap();
                ctl.send(1).unwrap();
                ctl.send(2).unwrap();
                usr.try_send(100).unwrap();
                drop(usr);

                // Aging cap 1 interleaves control and the user stream; the
                // leg takes the user slot right after the last user item.
                let expected = [
                    Received::Control(0),
                    Received::User { priority: UserPriority::Normal, item: 100 },
                    Received::Control(1),
                    Received::UserLaneClosed,
                    Received::Control(2),
                ];
                for want in expected {
                    assert_eq!(recv1(&mut rx).await, want);
                }
                // Control lane still open: NOT None — a fresh control is served.
                ctl.send(3).unwrap();
                assert_eq!(recv1(&mut rx).await, Received::Control(3));
                drop(ctl);
                assert!(
                    timeout(GUARD, rx.recv())
                        .await
                        .expect("recv stalled")
                        .is_none()
                );
            }

            // Lifecycle (5) — `recv_control` serves control in ticket (FIFO)
            // order and never reduces the user items the consumer later
            // observes.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn recv_control_fifo_and_never_consumes_user_items() {
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(8));
                for i in 0..8u32 {
                    usr.try_send(i).unwrap(); // ring FULL: control reads must not touch it
                }
                for i in 0..4u32 {
                    ctl.send(i).unwrap();
                }
                let mut controls = Vec::new();
                for _ in 0..4 {
                    controls.push(
                        timeout(GUARD, rx.recv_control())
                            .await
                            .expect("recv_control stalled")
                            .expect("control item expected"),
                    );
                }
                assert_eq!(
                    controls,
                    (0..4).collect::<Vec<_>>(),
                    "recv_control not FIFO"
                );
                // Every user item is still there, in order: close the user
                // lane and drain to the end-marker (a stolen item shrinks
                // the drained count, failing the assert — never a stall).
                drop(usr);
                let mut users = Vec::new();
                loop {
                    match recv1(&mut rx).await {
                        Received::User { item: u, .. } => users.push(u),
                        Received::UserLaneClosed => break,
                        x => panic!("expected a user item or the end-marker, got {x:?}"),
                    }
                }
                assert_eq!(
                    users,
                    (0..8).collect::<Vec<_>>(),
                    "recv_control consumed user items"
                );
            }

            // Lifecycle (6) — `recv_control` returns `None` only when the
            // control lane is closed AND drained; a queued item beats the
            // closure, and an open lane parks instead.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn recv_control_none_only_when_control_closed_and_drained() {
                let Channel { control: ctl, user: _usr, consumer: mut rx } = channel::<u32, u32>(Config::new(8));
                // Open + empty: parks (no None while a sender lives).
                assert!(
                    timeout(Duration::from_millis(100), rx.recv_control())
                        .await
                        .is_err(),
                    "recv_control returned on an open, empty control lane"
                );
                // Queued item + closed lane: the item comes first, then None
                // (stable).
                ctl.send(1).unwrap();
                drop(ctl);
                assert_eq!(
                    timeout(GUARD, rx.recv_control())
                        .await
                        .expect("recv_control stalled"),
                    Some(1),
                    "queued control lost to the lane closure"
                );
                assert_eq!(
                    timeout(GUARD, rx.recv_control())
                        .await
                        .expect("recv_control stalled"),
                    None,
                    "control lane closed and drained — must be None"
                );
                // And on a fresh channel closed with an EMPTY queue: None at once.
                let Channel { control: ctl2, user: _usr2, consumer: mut rx2 } = channel::<u32, u32>(Config::new(8));
                drop(ctl2);
                assert_eq!(
                    timeout(GUARD, rx2.recv_control())
                        .await
                        .expect("recv_control stalled"),
                    None,
                    "closed empty control lane must yield None"
                );
            }

            // ——— UserAnchor (address-table endpoint, card 3) ———

            // Anchor clone/drop neutrality: cloned anchors (the address-table
            // shape) must not keep the user lane open — the end-marker fires
            // and `recv` drains to `None` while they are held.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn anchor_shared_clone_neutrality() {
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(8));
                let a1 = usr.anchor();
                let a2 = a1.clone();
                usr.try_send(1).unwrap();
                drop(usr);
                assert!(matches!(recv1(&mut rx).await, Received::User { priority: UserPriority::Normal, item: 1 }));
                assert!(
                    matches!(recv1(&mut rx).await, Received::UserLaneClosed),
                    "the leg must fire with only anchors held"
                );
                // The control lane continues to work past the marker.
                ctl.send(7).unwrap();
                assert!(matches!(recv1(&mut rx).await, Received::Control(7)));
                drop(ctl);
                assert!(
                    timeout(GUARD, rx.recv())
                        .await
                        .expect("recv stalled")
                        .is_none(),
                    "recv must return None once both lanes are closed and drained"
                );
                drop((a1, a2));
            }

            // A live anchor upgrades and delivers while a counting sender
            // lives — both through `upgrade` + the sender ops and through
            // the anchor's own `try_send`.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn anchor_shared_upgrade_and_send_while_live() {
                let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(8));
                let anchor = usr.anchor();
                let upgraded = anchor.upgrade().expect("sender is live");
                upgraded.try_send(11).unwrap();
                drop(upgraded);
                assert!(matches!(recv1(&mut rx).await, Received::User { priority: UserPriority::Normal, item: 11 }));
                anchor.try_send(12).unwrap();
                assert!(matches!(recv1(&mut rx).await, Received::User { priority: UserPriority::Normal, item: 12 }));
                drop(usr);
                drop(ctl);
            }

            // After the last counting sender drops: `upgrade` returns `None`,
            // and `send`/`try_send` return the ORIGINAL payload as closed.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn anchor_shared_fails_after_last_sender() {
                let Channel { control: _ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(8));
                let anchor = usr.anchor();
                drop(usr);
                assert!(
                    matches!(recv1(&mut rx).await, Received::UserLaneClosed),
                    "the leg must fire after the last sender drops"
                );
                assert!(
                    anchor.upgrade().is_none(),
                    "upgrade succeeded after the lane closed"
                );
                match anchor.try_send(99) {
                    Err(TrySendError::Closed(v)) => assert_eq!(v, 99, "payload mangled"),
                    Err(TrySendError::Full(v)) => {
                        panic!("closed lane reported Full({v}) — must be Closed")
                    }
                    Ok(()) => panic!("try_send succeeded after the lane closed"),
                }
                let err = timeout(GUARD, anchor.send(100))
                    .await
                    .expect("anchor send stalled")
                    .expect_err("send succeeded after the lane closed");
                match err {
                    UserClosed(v) => assert_eq!(v, 100, "payload mangled"),
                }
            }

            // Anchors fail once the CONSUMER is dropped (never resurrect a
            // lane): delivery reports the payload back as closed, and once
            // the senders are also gone the anchor is permanently dead.
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn anchor_shared_fails_after_consumer_drop() {
                let Channel { control: ctl, user: usr, consumer: rx } = channel::<u32, u32>(Config::new(8));
                let anchor = usr.anchor();
                drop(rx); // consumer gone
                match anchor.try_send(7) {
                    Err(TrySendError::Closed(v)) => assert_eq!(v, 7, "payload mangled"),
                    Err(TrySendError::Full(v)) => {
                        panic!("dropped consumer reported Full({v}) — must be Closed")
                    }
                    Ok(()) => panic!("try_send succeeded after the consumer dropped"),
                }
                // Never resurrects: with the senders gone too, the anchor is
                // dead for good.
                drop(usr);
                drop(ctl);
                assert!(
                    anchor.upgrade().is_none(),
                    "upgrade resurrected a lane with no counting sender"
                );
            }

            // ——— Two user lanes ———

            /// Caps swept by the fairness tests: the minimum, its successor,
            /// an odd interior value, and one control block (64 slots).
            const CAPS: [usize; 4] = [1, 2, 7, 64];

            /// Every lane kept non-empty: each dequeue is replaced on its own
            /// lane before the next one, so each lane is continuously waiting.
            struct Saturated {
                control: ControlSender<u32>,
                normal: UserSender<u32>,
                high: UserSender<u32>,
                consumer: Consumer<u32, u32>,
            }

            impl Saturated {
                fn new(control_aging: usize, high_aging: usize) -> Self {
                    let Channel { control, user: normal, consumer } = channel::<u32, u32>(
                        Config::new(2)
                            .with_control_aging(nonzero(control_aging))
                            .with_high_lane(
                                HighLane::new(nonzero(2)).with_aging(nonzero(high_aging)),
                            ),
                    );
                    let high = normal.high().expect("the high lane is provisioned");
                    control.send(0).unwrap();
                    normal.try_send(0).unwrap();
                    high.try_send(0).unwrap();
                    Self { control, normal, high, consumer }
                }

                async fn step(&mut self) -> Received<u32, u32> {
                    let received = recv1(&mut self.consumer).await;
                    match received {
                        Received::Control(item) => self.control.send(item).unwrap(),
                        Received::User { priority: UserPriority::High, item } => {
                            self.high.try_send(item).unwrap();
                        }
                        Received::User { priority: UserPriority::Normal, item } => {
                            self.normal.try_send(item).unwrap();
                        }
                        Received::UserLaneClosed => panic!("both user senders are live"),
                    }
                    received
                }

                /// Dequeue `steps` items and return the 1-based positions of
                /// those served from the user lane `priority`.
                async fn positions(&mut self, priority: UserPriority, steps: usize) -> Vec<usize> {
                    let mut positions = Vec::new();
                    for position in 1..=steps {
                        if matches!(self.step().await, Received::User { priority: lane, .. } if lane == priority)
                        {
                            positions.push(position);
                        }
                    }
                    positions
                }
            }

            /// Distances between consecutive positions, starting from 0.
            fn gaps(positions: &[usize]) -> Vec<usize> {
                ::std::iter::once(&0)
                    .chain(positions)
                    .zip(positions)
                    .map(|(earlier, later)| later - earlier)
                    .collect()
            }

            #[tokio::test]
            async fn high_overtakes_normal_backlog() {
                let Channel { control: _control, user, mut consumer } = channel::<u32, u32>(
                    Config::new(8).with_high_lane(HighLane::new(nonzero(2))),
                );
                let high = user.high().expect("the high lane is provisioned");
                for item in 0..8 {
                    user.try_send(item).unwrap();
                }
                high.try_send(100).unwrap();
                assert_eq!(
                    recv1(&mut consumer).await,
                    Received::User { priority: UserPriority::High, item: 100 }
                );
                for item in 0..8 {
                    assert_eq!(
                        recv1(&mut consumer).await,
                        Received::User { priority: UserPriority::Normal, item }
                    );
                }
            }

            // Control outranks the high lane exactly as it outranks the normal one.
            #[tokio::test]
            async fn control_overtakes_high_and_normal() {
                let Channel { control, user, mut consumer } = channel::<u32, u32>(
                    Config::new(2).with_high_lane(HighLane::new(nonzero(2))),
                );
                let high = user.high().expect("the high lane is provisioned");
                user.try_send(1).unwrap();
                high.try_send(2).unwrap();
                control.send(3).unwrap();
                assert_eq!(recv1(&mut consumer).await, Received::Control(3));
                assert_eq!(
                    recv1(&mut consumer).await,
                    Received::User { priority: UserPriority::High, item: 2 }
                );
                assert_eq!(
                    recv1(&mut consumer).await,
                    Received::User { priority: UserPriority::Normal, item: 1 }
                );
            }

            // Without a high-lane aging cap the high lane is strictly first.
            #[tokio::test]
            async fn high_without_aging_strictly_outranks_normal() {
                let Channel { control: _control, user, mut consumer } = channel::<u32, u32>(
                    Config::new(2).with_high_lane(HighLane::new(nonzero(2))),
                );
                let high = user.high().expect("the high lane is provisioned");
                user.try_send(7).unwrap();
                high.try_send(0).unwrap();
                for item in 0..256 {
                    assert_eq!(
                        recv1(&mut consumer).await,
                        Received::User { priority: UserPriority::High, item }
                    );
                    if item < 255 {
                        high.try_send(item + 1).unwrap();
                    }
                }
                assert_eq!(
                    recv1(&mut consumer).await,
                    Received::User { priority: UserPriority::Normal, item: 7 }
                );
            }

            // F2 — a waiting normal item is served once per (k+1)(h+1)
            // dequeues with every lane saturated, and exactly that often.
            #[tokio::test]
            async fn normal_bound_is_k_plus_1_times_h_plus_1() {
                const PERIODS: usize = 3;
                for k in CAPS {
                    for h in CAPS {
                        let period = (k + 1) * (h + 1);
                        let positions = Saturated::new(k, h)
                            .positions(UserPriority::Normal, PERIODS * period)
                            .await;
                        assert_eq!(gaps(&positions), [period; PERIODS], "k={k} h={h}");
                    }
                }
            }

            // F3 — a waiting high item is served within two user slots. In one
            // period the high gaps are one user slot each, except the gap that
            // spans the forced normal slot, which is exactly two.
            #[tokio::test]
            async fn high_bound_is_two_user_slots() {
                for k in CAPS {
                    for h in CAPS {
                        let period = (k + 1) * (h + 1);
                        let positions = Saturated::new(k, h)
                            .positions(UserPriority::High, 2 * period)
                            .await;
                        let mut expected = vec![k + 1; 2 * h];
                        expected[h] = 2 * (k + 1);
                        assert_eq!(gaps(&positions), expected, "k={k} h={h}");
                    }
                }
            }

            // F4 — shares per period: control k(h+1), high h, normal 1.
            #[tokio::test]
            async fn saturated_shares_are_exact_per_period() {
                for k in CAPS {
                    for h in CAPS {
                        let mut lanes = Saturated::new(k, h);
                        let (mut control, mut high, mut normal) = (0, 0, 0);
                        for _ in 0..(k + 1) * (h + 1) {
                            match lanes.step().await {
                                Received::Control(_) => control += 1,
                                Received::User { priority: UserPriority::High, .. } => high += 1,
                                Received::User { priority: UserPriority::Normal, .. } => normal += 1,
                                Received::UserLaneClosed => panic!("both user senders are live"),
                            }
                        }
                        assert_eq!([control, high, normal], [k * (h + 1), h, 1], "k={k} h={h}");
                    }
                }
            }

            /// Distances between consecutive user dequeues while the control
            /// depth seen by every dequeue decision stays at `held_depth` and a
            /// user item is always waiting.
            async fn user_gaps_at_depth(config: Config, held_depth: usize, steps: usize) -> Vec<usize> {
                let Channel { control, user, mut consumer } = channel::<u32, u32>(config);
                for _ in 0..held_depth {
                    control.send(0).unwrap();
                }
                user.try_send(0).unwrap();
                let mut positions = Vec::new();
                for position in 1..=steps {
                    match recv1(&mut consumer).await {
                        Received::Control(item) => control.send(item).unwrap(),
                        Received::User { item, .. } => {
                            positions.push(position);
                            user.try_send(item).unwrap();
                        }
                        Received::UserLaneClosed => panic!("the user sender is live"),
                    }
                }
                gaps(&positions)
            }

            // F6 — control debt widens the aging window to max(k, d) at the
            // threshold, leaves it at k one item below, and never closes it.
            #[tokio::test]
            async fn control_debt_widens_aging_and_never_starves_users() {
                const ROUNDS: usize = 3;
                for k in CAPS {
                    for d in CAPS {
                        for depth in [2, 65] {
                            let config = Config::new(2)
                                .with_control_aging(nonzero(k))
                                .with_control_debt(ControlDebt::new(nonzero(depth), nonzero(d)));
                            let widened = k.max(d) + 1;
                            assert_eq!(
                                user_gaps_at_depth(config, depth, ROUNDS * widened).await,
                                [widened; ROUNDS],
                                "in debt: k={k} d={d} depth={depth}"
                            );
                            assert_eq!(
                                user_gaps_at_depth(config, depth - 1, ROUNDS * (k + 1)).await,
                                [k + 1; ROUNDS],
                                "below the threshold: k={k} d={d} depth={depth}"
                            );
                        }
                    }
                }
            }

            // Leaving debt with a streak above k makes the next slot a user slot.
            #[tokio::test]
            async fn leaving_control_debt_serves_the_waiting_user_at_once() {
                let Channel { control, user, mut consumer } = channel::<u32, u32>(
                    Config::new(2)
                        .with_control_aging(nonzero(1))
                        .with_control_debt(ControlDebt::new(nonzero(3), nonzero(64))),
                );
                user.try_send(9).unwrap();
                for item in 0..6 {
                    control.send(item).unwrap();
                }
                // Depth 6, 5, 4 and 3 are in debt; at depth 2 the streak is 4.
                for item in 0..4 {
                    assert_eq!(recv1(&mut consumer).await, Received::Control(item));
                }
                assert_eq!(
                    recv1(&mut consumer).await,
                    Received::User { priority: UserPriority::Normal, item: 9 }
                );
                assert_eq!(recv1(&mut consumer).await, Received::Control(4));
            }

            // Debt has no window to widen without control aging.
            #[tokio::test]
            async fn control_debt_without_aging_keeps_strict_control_priority() {
                let Channel { control, user, mut consumer } = channel::<u32, u32>(
                    Config::new(2).with_control_debt(ControlDebt::new(nonzero(2), nonzero(1))),
                );
                user.try_send(9).unwrap();
                for item in 0..8 {
                    control.send(item).unwrap();
                }
                for item in 0..8 {
                    assert_eq!(recv1(&mut consumer).await, Received::Control(item));
                }
                assert_eq!(
                    recv1(&mut consumer).await,
                    Received::User { priority: UserPriority::Normal, item: 9 }
                );
            }

            // The end-marker follows the last item of BOTH user lanes. With a
            // high aging cap of 1 the normal lane empties first, while high
            // items are still queued.
            #[tokio::test]
            async fn user_lane_closed_fires_once_after_both_rings_drain() {
                let Channel { control, user, mut consumer } = channel::<u32, u32>(
                    Config::new(4)
                        .with_high_lane(HighLane::new(nonzero(4)).with_aging(nonzero(1))),
                );
                let high = user.high().expect("the high lane is provisioned");
                user.try_send(10).unwrap();
                for item in 1..=3 {
                    high.try_send(item).unwrap();
                }
                drop((user, high));
                let expected = [
                    Received::User { priority: UserPriority::High, item: 1 },
                    Received::User { priority: UserPriority::Normal, item: 10 },
                    Received::User { priority: UserPriority::High, item: 2 },
                    Received::User { priority: UserPriority::High, item: 3 },
                    Received::UserLaneClosed,
                ];
                for want in expected {
                    assert_eq!(recv1(&mut consumer).await, want);
                }
                control.send(5).unwrap();
                assert_eq!(recv1(&mut consumer).await, Received::Control(5));
                drop(control);
                assert_eq!(
                    timeout(GUARD, consumer.recv()).await.expect("recv stalled"),
                    None
                );
            }

            // One liveness count covers both lanes: a high sender alone keeps
            // the user lanes open, and its drop closes them.
            #[tokio::test]
            async fn a_high_sender_alone_keeps_the_user_lanes_open() {
                let Channel { control: _control, user, mut consumer } = channel::<u32, u32>(
                    Config::new(2).with_high_lane(HighLane::new(nonzero(2))),
                );
                let high = user.high().expect("the high lane is provisioned");
                let anchor = user.anchor();
                drop(user);
                // Nothing can wake or satisfy the consumer: only the timeout fires.
                assert!(
                    timeout(Duration::from_millis(50), consumer.recv())
                        .await
                        .is_err(),
                    "the end-marker fired while a high sender lives"
                );
                anchor.try_send(1).unwrap();
                assert_eq!(
                    recv1(&mut consumer).await,
                    Received::User { priority: UserPriority::Normal, item: 1 }
                );
                drop(high);
                assert_eq!(recv1(&mut consumer).await, Received::UserLaneClosed);
                assert!(anchor.upgrade().is_none());
            }

            #[tokio::test]
            async fn drain_returns_three_lanes_in_fifo_order() {
                let Channel { control, user, mut consumer } = channel::<u32, u32>(
                    Config::new(4)
                        .with_control_aging(nonzero(1))
                        .with_high_lane(HighLane::new(nonzero(4)).with_aging(nonzero(1))),
                );
                let high = user.high().expect("the high lane is provisioned");
                for item in 0..4 {
                    control.send(item).unwrap();
                    high.try_send(10 + item).unwrap();
                    user.try_send(20 + item).unwrap();
                }
                let expected = [
                    Received::Control(0),
                    Received::User { priority: UserPriority::High, item: 10 },
                    Received::Control(1),
                    Received::User { priority: UserPriority::Normal, item: 20 },
                ];
                for want in expected {
                    assert_eq!(recv1(&mut consumer).await, want);
                }
                let drained = consumer.drain();
                assert_eq!(drained.control, [2, 3]);
                assert_eq!(drained.high, [11, 12, 13]);
                assert_eq!(drained.normal, [21, 22, 23]);
            }

            #[tokio::test]
            async fn high_handle_is_none_without_high_lane() {
                let Channel { control: _control, user, consumer: _consumer } =
                    channel::<u32, u32>(Config::new(2));
                assert!(user.high().is_none());
                assert!(user.anchor().high().is_none());
                assert_eq!(user.priority(), UserPriority::Normal);
                assert_eq!(user.anchor().priority(), UserPriority::Normal);
            }

            // A handle derived from a high handle stays on the high lane.
            #[tokio::test]
            async fn derived_handles_keep_their_lane() {
                let Channel { control: _control, user, mut consumer } = channel::<u32, u32>(
                    Config::new(8).with_high_lane(HighLane::new(nonzero(8))),
                );
                let high = user.high().expect("the high lane is provisioned");
                let anchor = high.anchor();
                let upgraded = anchor.upgrade().expect("senders are live");
                let normal_anchor = user.anchor();
                let raised = normal_anchor.high().expect("the high lane is provisioned");
                assert_eq!(high.priority(), UserPriority::High);
                assert_eq!(anchor.priority(), UserPriority::High);
                assert_eq!(upgraded.priority(), UserPriority::High);
                assert_eq!(raised.priority(), UserPriority::High);

                normal_anchor.try_send(9).unwrap();
                high.try_send(0).unwrap();
                high.clone().try_send(1).unwrap();
                high.high().expect("provisioned").try_send(2).unwrap();
                anchor.clone().try_send(3).unwrap();
                upgraded.try_send(4).unwrap();
                raised.send(5).await.unwrap();
                for item in 0..6 {
                    assert_eq!(
                        recv1(&mut consumer).await,
                        Received::User { priority: UserPriority::High, item }
                    );
                }
                assert_eq!(
                    recv1(&mut consumer).await,
                    Received::User { priority: UserPriority::Normal, item: 9 }
                );
            }

            // Capacity is per lane: a full high lane neither blocks the normal
            // lane nor borrows its free slots.
            #[tokio::test]
            async fn each_user_lane_has_its_own_capacity() {
                let Channel { control: _control, user, consumer: _consumer } = channel::<u32, u32>(
                    Config::new(4).with_high_lane(HighLane::new(nonzero(2))),
                );
                let high = user.high().expect("the high lane is provisioned");
                high.try_send(0).unwrap();
                high.try_send(1).unwrap();
                assert!(matches!(high.try_send(2), Err(TrySendError::Full(2))));
                for item in 0..4 {
                    user.try_send(item).unwrap();
                }
                assert!(matches!(user.try_send(4), Err(TrySendError::Full(4))));
            }

            // Before it parks, the consumer releases a producer blocked on
            // either user lane. Ticket 0 is consumed first, so the two pops
            // that empty the full lane are tickets 1 and 2: no in-pop wake is
            // due, and only the pre-park release can wake the producer.
            #[tokio::test]
            async fn a_blocked_producer_on_either_user_lane_is_released_before_the_consumer_parks() {
                for priority in [UserPriority::Normal, UserPriority::High] {
                    let Channel { control: _control, user, mut consumer } = channel::<u32, u32>(
                        Config::new(2).with_high_lane(HighLane::new(nonzero(2))),
                    );
                    let lane = match priority {
                        UserPriority::Normal => user.clone(),
                        UserPriority::High => user.high().expect("the high lane is provisioned"),
                    };
                    lane.try_send(0).unwrap();
                    assert_eq!(recv1(&mut consumer).await, Received::User { priority, item: 0 });
                    lane.try_send(1).unwrap();
                    lane.try_send(2).unwrap();
                    let blocked = tokio::spawn(async move { lane.send(3).await });
                    // Bounded yields on this current-thread runtime park the send.
                    for _ in 0..8 {
                        tokio::task::yield_now().await;
                    }
                    assert!(!blocked.is_finished(), "the send must block on the full lane");
                    for item in 1..=3 {
                        assert_eq!(
                            recv1(&mut consumer).await,
                            Received::User { priority, item }
                        );
                    }
                    blocked.await.unwrap().expect("the consumer is alive");
                }
            }

            // Teardown hands a send blocked on the high lane its payload back.
            #[tokio::test]
            async fn teardown_releases_a_producer_blocked_on_the_high_lane() {
                let Channel { control: _control, user, consumer } = channel::<u32, u32>(
                    Config::new(2).with_high_lane(HighLane::new(nonzero(2))),
                );
                let high = user.high().expect("the high lane is provisioned");
                high.try_send(1).unwrap();
                high.try_send(2).unwrap();
                let blocked = tokio::spawn(async move { high.send(3).await });
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
                assert!(!blocked.is_finished(), "the send must block on the full lane");
                drop(consumer);
                let UserClosed(item) = timeout(GUARD, blocked)
                    .await
                    .expect("the blocked send was not released")
                    .unwrap()
                    .expect_err("a send that never published gets its payload back");
                assert_eq!(item, 3);
            }
        }
    };
}

/// Emit the P7 hot-path allocation guard in its own test binary (a global
/// allocator is binary-scoped, so this cannot share a binary with the suite).
#[macro_export]
macro_rules! alloc_guard {
    ($fp:ident) => {
        mod communication_alloc_guard {
            use ::std::alloc::{GlobalAlloc, Layout, System};
            use ::std::cell::Cell;
            use ::std::num::NonZeroUsize;
            use $fp::{Channel, Config, Consumer, HighLane, UserSender, channel};

            thread_local! {
                /// Allocations made by this thread. A process-wide counter would
                /// also absorb the test harness's own threads into the window.
                static ALLOCS: Cell<usize> = const { Cell::new(0) };
            }

            struct Counting;
            // SAFETY: forwards verbatim to the System allocator; the only added
            // effect is a thread-local increment per allocation.
            unsafe impl GlobalAlloc for Counting {
                unsafe fn alloc(&self, l: Layout) -> *mut u8 {
                    ALLOCS.set(ALLOCS.get() + 1);
                    unsafe { System.alloc(l) }
                }
                unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
                    unsafe { System.dealloc(p, l) }
                }
            }

            #[global_allocator]
            static GLOBAL: Counting = Counting;

            /// Capacity of every lane under measurement.
            const LANE: u32 = 8;

            fn two_user_lanes() -> Channel<u32, u32> {
                let capacity = NonZeroUsize::new(LANE as usize).expect("LANE is not zero");
                channel(Config::new(LANE as usize).with_high_lane(HighLane::new(capacity)))
            }

            /// Allocations performed by `sends` on this thread.
            fn allocations(sends: impl FnOnce()) -> usize {
                let before = ALLOCS.get();
                sends();
                ALLOCS.get() - before
            }

            // P7 — a steady-state user send must not allocate on either lane.
            // Warm each lane to its steady size first (so any one-time buffer
            // growth is already paid), then measure a single `try_send`.
            #[test]
            fn user_send_steady_state_is_zero_alloc() {
                let Channel {
                    control: _control,
                    user,
                    mut consumer,
                } = two_user_lanes();
                let high = user.high().expect("the high lane is provisioned");
                warm(&user, &mut consumer);
                warm(&high, &mut consumer);
                assert_eq!(
                    allocations(|| user.try_send(42).unwrap()),
                    0,
                    "normal lane (P7)"
                );
                assert_eq!(
                    allocations(|| high.try_send(42).unwrap()),
                    0,
                    "high lane (P7)"
                );
            }

            // Card-3 gate 8 — anchor steady-state `try_send` must not
            // allocate on either lane: the upgrade is a conditional RMW over
            // the live-sender count (plus, in the optimized crate, a `Weak`
            // bump), and the push goes into the warm ring. Same
            // warm-then-measure discipline as P7.
            #[test]
            fn anchor_try_send_steady_state_is_zero_alloc() {
                let Channel {
                    control: _control,
                    user,
                    mut consumer,
                } = two_user_lanes();
                let anchor = user.anchor();
                let high = anchor.high().expect("the high lane is provisioned");
                warm(&user, &mut consumer);
                warm(&user.high().expect("provisioned"), &mut consumer);
                assert_eq!(
                    allocations(|| anchor.try_send(42).unwrap()),
                    0,
                    "normal lane (gate 8)"
                );
                assert_eq!(
                    allocations(|| high.try_send(42).unwrap()),
                    0,
                    "high lane (gate 8)"
                );
            }

            /// Fill `sender`'s lane once and drain it again.
            fn warm(sender: &UserSender<u32>, consumer: &mut Consumer<u32, u32>) {
                for item in 0..LANE {
                    sender.try_send(item).unwrap();
                }
                ::tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(async {
                        for _ in 0..LANE {
                            consumer.recv().await.expect("the lane was filled");
                        }
                    });
            }
        }
    };
}
