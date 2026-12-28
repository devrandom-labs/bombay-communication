//! Clean-room adversarial red-team verification suite for `bombay-communication v0.2.0`.
//!
//! Attacks the public contract from first principles without mirroring private internals:
//! 1. Zero-shared-code 3-lane `VecDeque` reference model (`proptest`, 256 cases).
//! 2. Starvation-freedom bounds under continuous Control + High floods (with & without `ControlDebt`).
//! 3. Stepwise future-cancellation & lost-wakeup torture (`L6`) with custom `Waker`s.
//! 4. Drop / panic unwind isolation (payload `Drop`, `send_map`, panicking `Waker`s).
//! 5. Capacity, occupancy, custody, retirement, and concurrent teardown-cut conservation.

use std::collections::VecDeque;
use std::future::Future;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

use communication::{
    Capacity, Channel, Config, ControlClosed, ControlDebt, ControlSender, Drained, HighLane,
    Mailbox, Received, RetainedSend, TrySendError, UserClosed, UserPriority, UserSender, channel,
    mailbox_channel,
};
use proptest::prelude::*;

// ============================================================================
// Custom Waker Testbed (Counting & Panicking)
// ============================================================================

struct CountingWake {
    wakes: AtomicUsize,
}

impl CountingWake {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            wakes: AtomicUsize::new(0),
        })
    }

    fn count(&self) -> usize {
        self.wakes.load(Ordering::SeqCst)
    }

    fn reset(&self) -> usize {
        self.wakes.swap(0, Ordering::SeqCst)
    }

    fn waker(self: &Arc<Self>) -> Waker {
        Waker::from(Arc::clone(self))
    }
}

impl Wake for CountingWake {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }
}

struct PanickingWake {
    armed: AtomicBool,
    attempts: AtomicUsize,
}

impl PanickingWake {
    fn new(armed: bool) -> Arc<Self> {
        Arc::new(Self {
            armed: AtomicBool::new(armed),
            attempts: AtomicUsize::new(0),
        })
    }

    fn waker(self: &Arc<Self>) -> Waker {
        Waker::from(Arc::clone(self))
    }
}

impl Wake for PanickingWake {
    fn wake(self: Arc<Self>) {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        if self.armed.load(Ordering::SeqCst) {
            panic!("intentional custom waker panic");
        }
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        if self.armed.load(Ordering::SeqCst) {
            panic!("intentional custom waker panic");
        }
    }
}

fn poll_once<F: Future + ?Sized>(fut: Pin<&mut F>, wake: &Arc<CountingWake>) -> Poll<F::Output> {
    let waker = wake.waker();
    let mut cx = Context::from_waker(&waker);
    fut.poll(&mut cx)
}

fn poll_with_waker<F: Future + ?Sized>(fut: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
    let mut cx = Context::from_waker(waker);
    fut.poll(&mut cx)
}

fn assert_pending<T: std::fmt::Debug>(poll: Poll<T>) {
    match poll {
        Poll::Pending => {}
        Poll::Ready(val) => panic!("expected Poll::Pending, got Poll::Ready({val:?})"),
    }
}

// ============================================================================
// Non-Copy Custody & Drop-Accounting Payload
// ============================================================================

#[derive(Debug)]
struct TrackedPayload {
    id: u64,
    live: Arc<AtomicUsize>,
    dropped: Arc<Mutex<Vec<u64>>>,
    panic_on_drop: bool,
}

impl TrackedPayload {
    fn new(
        id: u64,
        live: &Arc<AtomicUsize>,
        dropped: &Arc<Mutex<Vec<u64>>>,
        panic_on_drop: bool,
    ) -> Self {
        live.fetch_add(1, Ordering::SeqCst);
        Self {
            id,
            live: Arc::clone(live),
            dropped: Arc::clone(dropped),
            panic_on_drop,
        }
    }
}

impl Drop for TrackedPayload {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::SeqCst);
        if let Ok(mut log) = self.dropped.lock() {
            log.push(self.id);
        }
        if self.panic_on_drop {
            panic!("intentional drop panic for payload {}", self.id);
        }
    }
}

// ============================================================================
// 1. Zero-Shared-Code 3-Lane VecDeque Reference Model
// ============================================================================

#[derive(Clone, Debug)]
struct ModelSpec {
    normal_req: usize,
    high_req: Option<usize>,
    control_aging: Option<usize>,
    debt: Option<(usize, usize)>,
    high_aging: Option<usize>,
}

impl ModelSpec {
    fn to_config(&self) -> Config {
        let mut cfg = Config::new(self.normal_req);
        if let Some(k) = self.control_aging {
            cfg = cfg.with_control_aging(NonZeroUsize::new(k).expect("non-zero control aging"));
        }
        if let Some((depth, aging)) = self.debt {
            cfg = cfg.with_control_debt(ControlDebt::new(
                NonZeroUsize::new(depth).expect("non-zero debt depth"),
                NonZeroUsize::new(aging).expect("non-zero debt aging"),
            ));
        }
        if let Some(h_cap) = self.high_req {
            let mut lane = HighLane::new(NonZeroUsize::new(h_cap).expect("non-zero high cap"));
            if let Some(h_age) = self.high_aging {
                lane = lane.with_aging(NonZeroUsize::new(h_age).expect("non-zero high aging"));
            }
            cfg = cfg.with_high_lane(lane);
        }
        cfg
    }
}

struct ReferenceModel {
    control: VecDeque<u64>,
    high: Option<VecDeque<u64>>,
    normal: VecDeque<u64>,
    normal_cap: usize,
    high_cap: Option<usize>,
    control_aging: Option<usize>,
    debt: Option<(usize, usize)>,
    high_aging: Option<usize>,
    control_streak: usize,
    high_streak: usize,
    control_open: bool,
    user_open: bool,
    user_closed_reported: bool,
    normal_dequeued: u64,
    high_dequeued: u64,
    admitted_control: Vec<u64>,
    admitted_high: Vec<u64>,
    admitted_normal: Vec<u64>,
    received_control: Vec<u64>,
    received_high: Vec<u64>,
    received_normal: Vec<u64>,
}

impl ReferenceModel {
    fn new(spec: &ModelSpec) -> Self {
        let normal_cap = spec.normal_req.max(2).next_power_of_two();
        let high_cap = spec.high_req.map(|c| c.max(2).next_power_of_two());
        Self {
            control: VecDeque::new(),
            high: high_cap.map(|_| VecDeque::new()),
            normal: VecDeque::new(),
            normal_cap,
            high_cap,
            control_aging: spec.control_aging,
            debt: spec.debt,
            high_aging: spec.high_aging,
            control_streak: 0,
            high_streak: 0,
            control_open: true,
            user_open: true,
            user_closed_reported: false,
            normal_dequeued: 0,
            high_dequeued: 0,
            admitted_control: Vec::new(),
            admitted_high: Vec::new(),
            admitted_normal: Vec::new(),
            received_control: Vec::new(),
            received_high: Vec::new(),
            received_normal: Vec::new(),
        }
    }

    fn send_control(&mut self, item: u64) {
        self.control.push_back(item);
        self.admitted_control.push(item);
    }

    fn try_send_user(&mut self, priority: UserPriority, item: u64) -> Result<(), u64> {
        match priority {
            UserPriority::Normal => {
                if self.normal.len() >= self.normal_cap {
                    return Err(item);
                }
                self.normal.push_back(item);
                self.admitted_normal.push(item);
                Ok(())
            }
            UserPriority::High => {
                let cap = self.high_cap.expect("high lane provisioned");
                let q = self.high.as_mut().expect("high queue provisioned");
                if q.len() >= cap {
                    return Err(item);
                }
                q.push_back(item);
                self.admitted_high.push(item);
                Ok(())
            }
        }
    }

    fn user_slot_ready(&self) -> bool {
        let high_non_empty = self.high.as_ref().is_some_and(|q| !q.is_empty());
        high_non_empty || !self.normal.is_empty() || (!self.user_open && !self.user_closed_reported)
    }

    fn pop_user_slot(&mut self) -> Option<Received<u64, u64>> {
        let normal_due = self.high_aging.is_some_and(|cap| self.high_streak >= cap);
        if normal_due && let Some(item) = self.normal.pop_front() {
            self.control_streak = 0;
            self.high_streak = 0;
            self.normal_dequeued += 1;
            self.received_normal.push(item);
            return Some(Received::User {
                priority: UserPriority::Normal,
                item,
            });
        }
        if let Some(item) = self.high.as_mut().and_then(VecDeque::pop_front) {
            self.control_streak = 0;
            self.high_streak = self.high_streak.saturating_add(1);
            self.high_dequeued += 1;
            self.received_high.push(item);
            return Some(Received::User {
                priority: UserPriority::High,
                item,
            });
        }
        if let Some(item) = self.normal.pop_front() {
            self.control_streak = 0;
            self.high_streak = 0;
            self.normal_dequeued += 1;
            self.received_normal.push(item);
            return Some(Received::User {
                priority: UserPriority::Normal,
                item,
            });
        }
        if !self.user_open && !self.user_closed_reported {
            self.user_closed_reported = true;
            self.control_streak = 0;
            self.high_streak = 0;
            return Some(Received::UserLaneClosed);
        }
        None
    }

    fn pop_control_item(&mut self) -> Option<Received<u64, u64>> {
        let item = self.control.pop_front()?;
        self.control_streak = self.control_streak.saturating_add(1);
        self.received_control.push(item);
        Some(Received::Control(item))
    }

    fn try_recv(&mut self) -> Poll<Option<Received<u64, u64>>> {
        let control_cap = self.control_aging.map(|k| match self.debt {
            Some((depth, d_aging)) if self.control.len() >= depth => k.max(d_aging),
            _ => k,
        });
        let user_due = control_cap.is_some_and(|cap| self.control_streak >= cap);

        if user_due && self.user_slot_ready() {
            return Poll::Ready(self.pop_user_slot());
        }
        if let Some(ctl) = self.pop_control_item() {
            return Poll::Ready(Some(ctl));
        }
        if let Some(usr) = self.pop_user_slot() {
            return Poll::Ready(Some(usr));
        }
        if !self.control_open && !self.user_open && self.user_closed_reported {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }

    fn try_recv_control(&mut self) -> Poll<Option<u64>> {
        if let Some(item) = self.control.pop_front() {
            self.received_control.push(item);
            Poll::Ready(Some(item))
        } else if !self.control_open {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }

    fn drain(&mut self) -> (Vec<u64>, Vec<u64>, Vec<u64>) {
        (
            self.control.drain(..).collect(),
            self.high
                .as_mut()
                .map(|q| q.drain(..).collect())
                .unwrap_or_default(),
            self.normal.drain(..).collect(),
        )
    }
}

#[derive(Clone, Debug)]
enum ModelOp {
    SendControl,
    TrySendNormal,
    TrySendHigh,
    SendAsyncNormal,
    SendAsyncHigh,
    Recv,
    RecvControl,
    CheckOccupancy,
    CloseUser,
    CloseControl,
}

fn arb_spec() -> impl Strategy<Value = ModelSpec> {
    (
        prop_oneof![
            Just(0usize),
            Just(1),
            Just(2),
            Just(3),
            Just(4),
            Just(5),
            Just(8)
        ],
        prop::option::of(prop_oneof![
            Just(1usize),
            Just(2),
            Just(3),
            Just(4),
            Just(6)
        ]),
        prop::option::of(1usize..=5),
        prop::option::of((1usize..=6, 1usize..=7)),
        prop::option::of(1usize..=4),
    )
        .prop_map(
            |(normal_req, high_req, control_aging, debt, high_aging)| ModelSpec {
                normal_req,
                high_req,
                control_aging,
                debt,
                high_aging: high_req.and(high_aging),
            },
        )
}

fn arb_ops() -> impl Strategy<Value = Vec<ModelOp>> {
    prop::collection::vec(
        prop_oneof![
            4 => Just(ModelOp::SendControl),
            4 => Just(ModelOp::TrySendNormal),
            4 => Just(ModelOp::TrySendHigh),
            2 => Just(ModelOp::SendAsyncNormal),
            2 => Just(ModelOp::SendAsyncHigh),
            6 => Just(ModelOp::Recv),
            2 => Just(ModelOp::RecvControl),
            2 => Just(ModelOp::CheckOccupancy),
            1 => Just(ModelOp::CloseUser),
            1 => Just(ModelOp::CloseControl),
        ],
        1..=90,
    )
}

struct ParkedAsyncSend<'a> {
    priority: UserPriority,
    item: u64,
    fut: Pin<Box<dyn Future<Output = Result<(), UserClosed<u64>>> + 'a>>,
    wake: Arc<CountingWake>,
}

fn drive_parked_sends(
    parked: &mut VecDeque<ParkedAsyncSend<'_>>,
    model: &mut ReferenceModel,
) -> Result<(), TestCaseError> {
    // Poll parked sends in FIFO order whenever their target lane has room.
    let mut remaining = VecDeque::new();
    while let Some(mut entry) = parked.pop_front() {
        let has_room = match entry.priority {
            UserPriority::Normal => model.normal.len() < model.normal_cap,
            UserPriority::High => {
                model.high.as_ref().expect("high").len() < model.high_cap.expect("high cap")
            }
        };
        if has_room {
            let poll = poll_once(entry.fut.as_mut(), &entry.wake);
            match poll {
                Poll::Ready(Ok(())) => {
                    let res = model.try_send_user(entry.priority, entry.item);
                    prop_assert_eq!(res, Ok(()));
                }
                Poll::Ready(Err(UserClosed(returned))) => {
                    return Err(TestCaseError::fail(format!(
                        "unexpected UserClosed({returned}) while consumer alive"
                    )));
                }
                Poll::Pending => {
                    remaining.push_back(entry);
                }
            }
        } else {
            remaining.push_back(entry);
        }
    }
    *parked = remaining;
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn prop_reference_model_equivalence_and_conservation(
        spec in arb_spec(),
        ops in arb_ops(),
    ) {
        let Channel {
            control,
            user,
            mut consumer,
        } = channel::<u64, u64>(spec.to_config());

        let high_sender = user.high();
        prop_assert_eq!(high_sender.is_some(), spec.high_req.is_some());

        let mut control_opt: Option<ControlSender<u64>> = Some(control);
        let mut normal_opt: Option<UserSender<u64>> = Some(user);
        let mut high_opt: Option<UserSender<u64>> = high_sender;

        let mut model = ReferenceModel::new(&spec);
        let recv_wake = CountingWake::new();
        let mut next_id = 1u64;

        // Track one parked async send per lane max so we do not block CloseUser unintentionally.
        let mut parked_normal: VecDeque<(u64, Arc<CountingWake>)> = VecDeque::new();
        let mut parked_high: VecDeque<(u64, Arc<CountingWake>)> = VecDeque::new();

        // Keep owned senders in a separate box only for non-blocking ops; for parked async sends
        // we use scoped boxed futures with cloned senders so CloseUser can still drop originals
        // once parked sends are cleared.
        let mut active_parked: VecDeque<ParkedAsyncSend<'_>> = VecDeque::new();

        for op in ops {
            match op {
                ModelOp::SendControl => {
                    if let Some(ctl) = &control_opt {
                        let id = next_id;
                        next_id += 1;
                        let res = ctl.send(id);
                        prop_assert!(res.is_ok(), "control send failed while consumer alive");
                        model.send_control(id);
                    }
                }
                ModelOp::TrySendNormal => {
                    if let Some(usr) = &normal_opt {
                        let id = next_id;
                        next_id += 1;
                        let actual = usr.try_send(id);
                        let expected = model.try_send_user(UserPriority::Normal, id);
                        match (actual, expected) {
                            (Ok(()), Ok(())) => {}
                            (Err(TrySendError::Full(ret)), Err(exp)) => {
                                prop_assert_eq!(ret, exp);
                            }
                            (act, exp) => {
                                prop_assert!(
                                    false,
                                    "TrySendNormal mismatch: actual={act:?} expected={exp:?}"
                                );
                            }
                        }
                    }
                }
                ModelOp::TrySendHigh => {
                    if let Some(usr) = &high_opt {
                        let id = next_id;
                        next_id += 1;
                        let actual = usr.try_send(id);
                        let expected = model.try_send_user(UserPriority::High, id);
                        match (actual, expected) {
                            (Ok(()), Ok(())) => {}
                            (Err(TrySendError::Full(ret)), Err(exp)) => {
                                prop_assert_eq!(ret, exp);
                            }
                            (act, exp) => {
                                prop_assert!(
                                    false,
                                    "TrySendHigh mismatch: actual={act:?} expected={exp:?}"
                                );
                            }
                        }
                    }
                }
                ModelOp::SendAsyncNormal => {
                    if let Some(usr) = normal_opt.as_ref().cloned() && active_parked.len() < 4 {
                        let id = next_id;
                        next_id += 1;
                        let wake = CountingWake::new();
                        let mut fut: Pin<Box<dyn Future<Output = Result<(), UserClosed<u64>>>>> =
                            Box::pin(async move { usr.send(id).await });
                        match poll_once(fut.as_mut(), &wake) {
                            Poll::Ready(Ok(())) => {
                                let exp = model.try_send_user(UserPriority::Normal, id);
                                prop_assert_eq!(exp, Ok(()));
                            }
                            Poll::Ready(Err(UserClosed(ret))) => {
                                prop_assert!(false, "unexpected UserClosed({ret})");
                            }
                            Poll::Pending => {
                                // Must have been full!
                                prop_assert_eq!(model.normal.len(), model.normal_cap);
                                parked_normal.push_back((id, Arc::clone(&wake)));
                                active_parked.push_back(ParkedAsyncSend {
                                    priority: UserPriority::Normal,
                                    item: id,
                                    fut,
                                    wake,
                                });
                            }
                        }
                    }
                }
                ModelOp::SendAsyncHigh => {
                    if let Some(usr) = high_opt.as_ref().cloned() && active_parked.len() < 4 {
                        let id = next_id;
                        next_id += 1;
                        let wake = CountingWake::new();
                        let mut fut: Pin<Box<dyn Future<Output = Result<(), UserClosed<u64>>>>> =
                            Box::pin(async move { usr.send(id).await });
                        match poll_once(fut.as_mut(), &wake) {
                            Poll::Ready(Ok(())) => {
                                let exp = model.try_send_user(UserPriority::High, id);
                                prop_assert_eq!(exp, Ok(()));
                            }
                            Poll::Ready(Err(UserClosed(ret))) => {
                                prop_assert!(false, "unexpected UserClosed({ret})");
                            }
                            Poll::Pending => {
                                prop_assert_eq!(
                                    model.high.as_ref().expect("high").len(),
                                    model.high_cap.expect("high cap")
                                );
                                parked_high.push_back((id, Arc::clone(&wake)));
                                active_parked.push_back(ParkedAsyncSend {
                                    priority: UserPriority::High,
                                    item: id,
                                    fut,
                                    wake,
                                });
                            }
                        }
                    }
                }
                ModelOp::Recv => {
                    let expected = model.try_recv();
                    let actual = {
                        let mut fut = Box::pin(consumer.recv());
                        poll_once(fut.as_mut(), &recv_wake)
                    };
                    prop_assert_eq!(actual, expected, "recv mismatch for spec={:?}", spec);
                    drive_parked_sends(&mut active_parked, &mut model)?;
                }
                ModelOp::RecvControl => {
                    let expected = model.try_recv_control();
                    let actual = {
                        let mut fut = Box::pin(consumer.recv_control());
                        poll_once(fut.as_mut(), &recv_wake)
                    };
                    prop_assert_eq!(actual, expected, "recv_control mismatch for spec={:?}", spec);
                }
                ModelOp::CheckOccupancy => {
                    let occ = consumer.occupancy();
                    prop_assert_eq!(occ.normal.capacity(), model.normal_cap);
                    prop_assert_eq!(occ.normal.depth(), model.normal.len());
                    prop_assert_eq!(occ.normal.dequeued(), model.normal_dequeued);
                    prop_assert_eq!(occ.control_depth, model.control.len() as u64);
                    match (occ.high, &model.high, model.high_cap) {
                        (Some(h_occ), Some(h_q), Some(h_cap)) => {
                            prop_assert_eq!(h_occ.capacity(), h_cap);
                            prop_assert_eq!(h_occ.depth(), h_q.len());
                            prop_assert_eq!(h_occ.dequeued(), model.high_dequeued);
                        }
                        (None, None, None) => {}
                        other => prop_assert!(false, "high occupancy mismatch: {other:?}"),
                    }
                }
                ModelOp::CloseUser => {
                    // Only close user when no parked async senders are still holding cloned UserSenders.
                    if active_parked.is_empty() && model.user_open {
                        normal_opt = None;
                        high_opt = None;
                        model.user_open = false;
                    }
                }
                ModelOp::CloseControl => {
                    if model.control_open {
                        control_opt = None;
                        model.control_open = false;
                    }
                }
            }
        }

        // Release any still-parked async senders before teardown, verifying they unwind cleanly.
        let mut parked_before_drain = active_parked;
        let Drained {
            control: drained_ctl,
            high: drained_high,
            normal: drained_normal,
        } = consumer.drain();

        // Any parked async sends MUST now wake and immediately return Err(UserClosed(exact_item))!
        while let Some(mut entry) = parked_before_drain.pop_front() {
            prop_assert!(
                entry.wake.count() > 0,
                "parked send for item {} was not woken by consumer.drain()",
                entry.item
            );
            let res = poll_once(entry.fut.as_mut(), &entry.wake);
            match res {
                Poll::Ready(Err(UserClosed(returned))) => {
                    prop_assert_eq!(returned, entry.item);
                }
                other => {
                    prop_assert!(
                        false,
                        "expected Ready(Err(UserClosed({}))) after drain, got {:?}",
                        entry.item,
                        other
                    );
                }
            }
        }

        // Check exact drained contents and conservation law: received + drained == admitted!
        let (exp_ctl, exp_high, exp_normal) = model.drain();
        prop_assert_eq!(&drained_ctl, &exp_ctl);
        prop_assert_eq!(&drained_high, &exp_high);
        prop_assert_eq!(&drained_normal, &exp_normal);

        let mut all_ctl = model.received_control;
        all_ctl.extend(drained_ctl);
        prop_assert_eq!(all_ctl, model.admitted_control);

        let mut all_high = model.received_high;
        all_high.extend(drained_high);
        prop_assert_eq!(all_high, model.admitted_high);

        let mut all_normal = model.received_normal;
        all_normal.extend(drained_normal);
        prop_assert_eq!(all_normal, model.admitted_normal);

        // Post-drain sends on any remaining handles MUST fail with exact payload returned.
        if let Some(ctl) = control_opt {
            match ctl.send(999_999) {
                Err(ControlClosed(v)) => prop_assert_eq!(v, 999_999),
                Ok(()) => prop_assert!(false, "control send succeeded after drain"),
            }
        }
        if let Some(usr) = normal_opt {
            match usr.try_send(888_888) {
                Err(TrySendError::Closed(v)) => prop_assert_eq!(v, 888_888),
                other => prop_assert!(false, "normal try_send after drain returned {other:?}"),
            }
        }
        if let Some(usr) = high_opt {
            match usr.try_send(777_777) {
                Err(TrySendError::Closed(v)) => prop_assert_eq!(v, 777_777),
                other => prop_assert!(false, "high try_send after drain returned {other:?}"),
            }
        }
    }

    // ========================================================================
    // 2. Starvation-Freedom Law (Proptest Across All Aging / Debt Params)
    // ========================================================================

    #[test]
    fn prop_starvation_freedom_under_continuous_floods(
        k in 1usize..=6,
        h in 1usize..=5,
        debt in prop::option::of((1usize..=8, 1usize..=10)),
    ) {
        let mut cfg = Config::new(4)
            .with_control_aging(NonZeroUsize::new(k).expect("non-zero k"))
            .with_high_lane(
                HighLane::new(NonZeroUsize::new(4).expect("non-zero high cap"))
                    .with_aging(NonZeroUsize::new(h).expect("non-zero h")),
            );
        let k_eff = match debt {
            Some((depth, d)) => {
                cfg = cfg.with_control_debt(ControlDebt::new(
                    NonZeroUsize::new(depth).expect("non-zero depth"),
                    NonZeroUsize::new(d).expect("non-zero debt aging"),
                ));
                k.max(d)
            }
            None => k,
        };

        let Channel {
            control,
            user,
            mut consumer,
        } = channel::<u64, u64>(cfg);
        let high = user.high().expect("high provisioned");
        let wake = CountingWake::new();

        // Preload enough items so control can be above debt depth AND all 3 lanes are always waiting.
        let mut ctl_id = 0u64;
        let mut high_id = 0u64;
        let mut norm_id = 0u64;
        for _ in 0..16 {
            control.send(ctl_id).expect("control preload");
            ctl_id += 1;
        }
        for _ in 0..4 {
            high.try_send(high_id).expect("high preload");
            high_id += 1;
            user.try_send(norm_id).expect("normal preload");
            norm_id += 1;
        }

        let user_bound = k_eff + 1;
        let high_bound = 2 * (k_eff + 1);
        let normal_bound = (k_eff + 1) * (h + 1);
        let steps = (normal_bound * 4).max(64);

        let mut since_user = 0usize;
        let mut since_high = 0usize;
        let mut since_normal = 0usize;
        let mut expected_ctl = 0u64;
        let mut expected_high = 0u64;
        let mut expected_norm = 0u64;

        for step in 0..steps {
            let item = {
                let mut fut = Box::pin(consumer.recv());
                match poll_once(fut.as_mut(), &wake) {
                    Poll::Ready(Some(v)) => v,
                    other => {
                        prop_assert!(false, "step {step}: expected Ready(Some(_)), got {other:?}");
                        return Ok(());
                    }
                }
            };
            match item {
                Received::Control(v) => {
                    prop_assert_eq!(v, expected_ctl);
                    expected_ctl += 1;
                    since_user += 1;
                    since_high += 1;
                    since_normal += 1;
                    control.send(ctl_id).expect("control refill");
                    ctl_id += 1;
                }
                Received::User {
                    priority: UserPriority::High,
                    item: v,
                } => {
                    prop_assert_eq!(v, expected_high);
                    expected_high += 1;
                    since_user = 0;
                    since_high = 0;
                    since_normal += 1;
                    high.try_send(high_id).expect("high refill");
                    high_id += 1;
                }
                Received::User {
                    priority: UserPriority::Normal,
                    item: v,
                } => {
                    prop_assert_eq!(v, expected_norm);
                    expected_norm += 1;
                    since_user = 0;
                    since_high += 1;
                    since_normal = 0;
                    user.try_send(norm_id).expect("normal refill");
                    norm_id += 1;
                }
                Received::UserLaneClosed => {
                    prop_assert!(false, "unexpected UserLaneClosed while senders alive");
                }
            }

            prop_assert!(
                since_user < user_bound,
                "user starved: since_user={since_user} >= {user_bound} (k={k}, h={h}, debt={debt:?})"
            );
            prop_assert!(
                since_high < high_bound,
                "high starved: since_high={since_high} >= {high_bound} (k={k}, h={h}, debt={debt:?})"
            );
            prop_assert!(
                since_normal < normal_bound,
                "normal starved: since_normal={since_normal} >= {normal_bound} (k={k}, h={h}, debt={debt:?})"
            );
        }
    }
}

// ============================================================================
// Deterministic Fairness Edge Cases (Debt Thresholds, Fall-Through Stays Due)
// ============================================================================

#[test]
fn fairness_forced_slot_falls_through_and_stays_due() {
    let cfg = Config::new(4)
        .with_control_aging(NonZeroUsize::new(2).unwrap())
        .with_high_lane(
            HighLane::new(NonZeroUsize::new(4).unwrap()).with_aging(NonZeroUsize::new(2).unwrap()),
        );
    let Channel {
        control,
        user,
        mut consumer,
    } = channel::<u64, u64>(cfg);
    let high = user.high().unwrap();
    let wake = CountingWake::new();

    // Dequeue 3 control items while both user lanes are empty: forced user slot stays due.
    for i in 0..4 {
        control.send(i).unwrap();
    }
    for i in 0..3 {
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(i)))
        );
    }

    // Now enqueue a High item while control item 3 is STILL waiting: forced user slot MUST fire immediately.
    high.try_send(100).unwrap();
    {
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::High,
                item: 100
            }))
        );
    }

    // Dequeue 2 more High items (with control interleaved!) while Normal is empty:
    // high_streak reaches 3 >= 2, forced Normal slot falls through and stays due!
    high.try_send(101).unwrap();
    high.try_send(102).unwrap();
    high.try_send(103).unwrap();
    {
        // Control 3 comes first (control_streak = 1)
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(3)))
        );
    }
    {
        // High 101 (high_streak = 2)
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::High,
                item: 101
            }))
        );
    }
    {
        // High 102 (normal was empty so forced normal fell through; high_streak = 3, stays due!)
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::High,
                item: 102
            }))
        );
    }

    // Interleave a control dequeue — doc guarantees control dequeues do NOT reset high_streak!
    control.send(4).unwrap();
    {
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(4)))
        );
    }

    // Now enqueue a Normal item while High 103 is waiting: forced Normal MUST win!
    user.try_send(200).unwrap();
    {
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 200
            }))
        );
    }
    {
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::High,
                item: 103
            }))
        );
    }
}

#[test]
fn control_debt_without_control_aging_has_no_effect() {
    let cfg = Config::new(4).with_control_debt(ControlDebt::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
    ));
    let Channel {
        control,
        user,
        mut consumer,
    } = channel::<u64, u64>(cfg);
    let wake = CountingWake::new();

    user.try_send(999).unwrap();
    for i in 0..10 {
        control.send(i).unwrap();
    }
    for i in 0..10 {
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(i)))
        );
    }
    let mut fut = Box::pin(consumer.recv());
    assert_eq!(
        poll_once(fut.as_mut(), &wake),
        Poll::Ready(Some(Received::User {
            priority: UserPriority::Normal,
            item: 999
        }))
    );
}

#[test]
fn control_debt_boundary_and_never_narrows_aging() {
    // Part A: debt aging < control_aging -> must NOT narrow below control_aging=3
    let cfg = Config::new(4)
        .with_control_aging(NonZeroUsize::new(3).unwrap())
        .with_control_debt(ControlDebt::new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroUsize::new(1).unwrap(),
        ));
    let Channel {
        control,
        user,
        mut consumer,
    } = channel::<u64, u64>(cfg);
    let wake = CountingWake::new();

    for i in 0..5 {
        control.send(i).unwrap();
    }
    user.try_send(42).unwrap();
    for i in 0..3 {
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(i)))
        );
    }
    {
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 42
            }))
        );
    }

    // Part B: debt depth=3, debt aging=4, control aging=1:
    // While control_depth >= 3, window is 4; once control_depth drops below 3, window snaps back to 1.
    let cfg2 = Config::new(4)
        .with_control_aging(NonZeroUsize::new(1).unwrap())
        .with_control_debt(ControlDebt::new(
            NonZeroUsize::new(3).unwrap(),
            NonZeroUsize::new(4).unwrap(),
        ));
    let Channel {
        control: c2,
        user: u2,
        consumer: mut cons2,
    } = channel::<u64, u64>(cfg2);
    for i in 0..6 {
        c2.send(i).unwrap();
    }
    u2.try_send(10).unwrap();
    u2.try_send(20).unwrap();
    // Depth starts at 6 -> 5 -> 4 -> 3 (all >= 3), so 4 control items run before user 10!
    for i in 0..4 {
        let mut fut = Box::pin(cons2.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(i)))
        );
    }
    {
        let mut fut = Box::pin(cons2.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 10
            }))
        );
    }
    // Now control_depth is 2 (< 3, NOT in debt): window is 1!
    {
        let mut fut = Box::pin(cons2.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(4)))
        );
    }
    {
        let mut fut = Box::pin(cons2.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 20
            }))
        );
    }
    {
        let mut fut = Box::pin(cons2.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(5)))
        );
    }
}

#[test]
fn user_lane_closed_respects_control_aging_and_resets_streaks() {
    let cfg = Config::new(2).with_control_aging(NonZeroUsize::new(2).unwrap());
    let Channel {
        control,
        user,
        mut consumer,
    } = channel::<u64, u64>(cfg);
    let wake = CountingWake::new();

    for i in 0..5 {
        control.send(i).unwrap();
    }
    drop(user);

    // Control 0, 1 first, then UserLaneClosed forced on 3rd dequeue!
    for i in 0..2 {
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(i)))
        );
    }
    {
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::UserLaneClosed))
        );
    }
    // Remaining control items arrive, then None — UserLaneClosed is NEVER emitted twice!
    for i in 2..5 {
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(i)))
        );
    }
    drop(control);
    let mut fut = Box::pin(consumer.recv());
    assert_eq!(poll_once(fut.as_mut(), &wake), Poll::Ready(None));
}

#[test]
fn recv_control_leaves_fairness_streaks_and_user_items_untouched() {
    let cfg = Config::new(2).with_control_aging(NonZeroUsize::new(2).unwrap());
    let Channel {
        control,
        user,
        mut consumer,
    } = channel::<u64, u64>(cfg);
    let wake = CountingWake::new();

    user.try_send(77).unwrap();
    for i in 0..5 {
        control.send(i).unwrap();
    }

    // Consume 3 control items via recv_control: must NOT advance control_streak!
    for i in 0..3 {
        let mut fut = Box::pin(consumer.recv_control());
        assert_eq!(poll_once(fut.as_mut(), &wake), Poll::Ready(Some(i)));
    }
    assert_eq!(consumer.occupancy().normal.depth(), 1);
    assert_eq!(consumer.occupancy().normal.dequeued(), 0);

    // Now recv() must still run 2 full control items (3 and 4) before forcing user 77!
    for i in 3..5 {
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(i)))
        );
    }
    {
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 77
            }))
        );
    }
}

// ============================================================================
// 3. Stepwise Future-Cancellation & Lost-Wakeup Torture (L6)
// ============================================================================

#[test]
fn l6_dropped_woken_send_passes_baton_to_queued_waiter_normal_and_high() {
    for priority in [UserPriority::Normal, UserPriority::High] {
        let cfg = Config::new(2).with_high_lane(HighLane::new(NonZeroUsize::new(2).unwrap()));
        let Channel {
            control: _ctl,
            user,
            mut consumer,
        } = channel::<u64, u64>(cfg);
        let sender = match priority {
            UserPriority::Normal => user.clone(),
            UserPriority::High => user.high().unwrap(),
        };

        // Fill the 2-slot ring completely.
        sender.try_send(1).unwrap();
        sender.try_send(2).unwrap();

        let w1 = CountingWake::new();
        let w2 = CountingWake::new();
        let w3 = CountingWake::new();

        let mut f1 = Box::pin(sender.send(101));
        let mut f2 = Box::pin(sender.send(102));
        let mut f3 = Box::pin(sender.send(103));

        assert_pending(poll_once(f1.as_mut(), &w1));
        assert_pending(poll_once(f2.as_mut(), &w2));
        assert_pending(poll_once(f3.as_mut(), &w3));

        // Pop item 1 (head=0 -> wakes one parked producer).
        let recv_w = CountingWake::new();
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &recv_w),
                Poll::Ready(Some(Received::User { priority, item: 1 }))
            );
        }

        // f1 was woken first. DROP f1 WITHOUT polling it!
        assert!(
            w1.count() > 0,
            "expected f1 to be woken on first pop ({priority:?})"
        );
        drop(f1);

        // Baton MUST pass to f2 (without requiring any extra consumer pop)!
        assert!(
            w2.count() > 0,
            "LOST WAKEUP: dropping woken-but-unpolled send f1 failed to pass baton to f2 ({priority:?})"
        );
        // Drop f2 WITHOUT polling it either -> baton MUST pass to f3!
        drop(f2);
        assert!(
            w3.count() > 0,
            "LOST WAKEUP: dropping baton-woken send f2 failed to pass baton to f3 ({priority:?})"
        );

        // Polling f3 MUST now succeed immediately!
        match poll_once(f3.as_mut(), &w3) {
            Poll::Ready(Ok(())) => {}
            other => {
                panic!("expected f3 to complete after baton pass ({priority:?}), got {other:?}")
            }
        }

        let Drained { high, normal, .. } = consumer.drain();
        let remaining = match priority {
            UserPriority::Normal => normal,
            UserPriority::High => high,
        };
        assert_eq!(remaining, vec![2, 103]);
    }
}

#[test]
fn l6_dropped_woken_recv_passes_readiness_to_next_recv_and_recv_control() {
    let cfg = Config::new(2).with_high_lane(HighLane::new(NonZeroUsize::new(2).unwrap()));
    let Channel {
        control,
        user,
        mut consumer,
    } = channel::<u64, u64>(cfg);
    let high = user.high().unwrap();

    // Case 1: recv() parks -> normal item arrives (wakes f1) -> f1 is DROPPED -> new recv() finds item.
    {
        let w1 = CountingWake::new();
        let mut f1 = Box::pin(consumer.recv());
        assert_eq!(poll_once(f1.as_mut(), &w1), Poll::Pending);
        user.try_send(10).unwrap();
        assert!(w1.count() > 0, "user send must wake parked recv");
        drop(f1);
    }
    {
        let w2 = CountingWake::new();
        let mut f2 = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(f2.as_mut(), &w2),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 10
            }))
        );
    }

    // Case 2: recv_control() parks -> high item arrives (spurious wake) -> f1 is DROPPED ->
    // new recv_control() parks -> control item arrives (wakes f2) -> f2 is DROPPED ->
    // new recv_control() finds control item, AND user item is still intact for recv()!
    {
        let w1 = CountingWake::new();
        let mut f1 = Box::pin(consumer.recv_control());
        assert_eq!(poll_once(f1.as_mut(), &w1), Poll::Pending);
        high.try_send(20).unwrap();
        drop(f1);
    }
    {
        let w2 = CountingWake::new();
        let mut f2 = Box::pin(consumer.recv_control());
        assert_eq!(poll_once(f2.as_mut(), &w2), Poll::Pending);
        control.send(30).unwrap();
        assert!(w2.count() > 0, "control send must wake parked recv_control");
        drop(f2);
    }
    {
        let w3 = CountingWake::new();
        let mut f3 = Box::pin(consumer.recv_control());
        assert_eq!(poll_once(f3.as_mut(), &w3), Poll::Ready(Some(30)));
    }
    {
        let w4 = CountingWake::new();
        let mut f4 = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(f4.as_mut(), &w4),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::High,
                item: 20
            }))
        );
    }

    // Case 3: recv() parks -> all user senders drop (wakes f1) -> f1 is DROPPED ->
    // next recv() MUST still emit UserLaneClosed and NOT park forever!
    {
        let w1 = CountingWake::new();
        let mut f1 = Box::pin(consumer.recv());
        assert_eq!(poll_once(f1.as_mut(), &w1), Poll::Pending);
        drop(high);
        drop(user);
        assert!(
            w1.count() > 0,
            "dropping last user sender must wake parked recv"
        );
        drop(f1);
    }
    {
        let w2 = CountingWake::new();
        let mut f2 = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(f2.as_mut(), &w2),
            Poll::Ready(Some(Received::UserLaneClosed))
        );
    }

    // Case 4: recv() parks -> last control sender drops (wakes f1) -> f1 is DROPPED ->
    // next recv() MUST return Ready(None)!
    {
        let w1 = CountingWake::new();
        let mut f1 = Box::pin(consumer.recv());
        assert_eq!(poll_once(f1.as_mut(), &w1), Poll::Pending);
        drop(control);
        assert!(
            w1.count() > 0,
            "dropping last control sender must wake parked recv"
        );
        drop(f1);
    }
    {
        let w2 = CountingWake::new();
        let mut f2 = Box::pin(consumer.recv());
        assert_eq!(poll_once(f2.as_mut(), &w2), Poll::Ready(None));
    }
}

#[test]
fn l6_send_wake_on_space_opening_when_consumer_does_not_park() {
    // RED-TEAM PROBE: Fill ring, cycle past head=0 so head=1 (NOT divisible by 8!),
    // park a producer on send(), then have consumer pop items WITHOUT ever parking
    // in recv() (e.g. consumer waits on producer ack or switches to recv_control()).
    // Does the parked producer get woken when the ring becomes completely empty?
    let Channel {
        control,
        user,
        mut consumer,
    } = channel::<u64, u64>(Config::new(2));
    let recv_w = CountingWake::new();

    // Advance head from 0 to 1, refilling ring to full (items 1 and 2 in ring).
    user.try_send(0).unwrap();
    user.try_send(1).unwrap();
    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &recv_w),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 0
            }))
        );
    }
    user.try_send(2).unwrap();

    // Park producer on send(3) while head == 1, tail == 3 (ring full: 2/2).
    let send_w = CountingWake::new();
    let mut send_fut = Box::pin(user.send(3));
    assert_pending(poll_once(send_fut.as_mut(), &send_w));

    // Consumer pops item 1 (head 1 -> 2) and item 2 (head 2 -> 3). Ring is now 0/2 EMPTY!
    // Consumer does NOT park on recv() (imagine it now serves a control flood or waits for producer).
    for expected in [1u64, 2u64] {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &recv_w),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: expected
            }))
        );
    }
    assert_eq!(consumer.occupancy().normal.depth(), 0);

    // Even if consumer keeps serving control items (so consumer NEVER parks in recv()!),
    // does the producer parked on an EMPTY ring wake up?
    control.send(900).unwrap();
    {
        let mut rf = Box::pin(consumer.recv_control());
        assert_eq!(poll_once(rf.as_mut(), &recv_w), Poll::Ready(Some(900)));
    }

    // Check if producer was woken by the ring emptying without consumer parking.
    let woken_before_consumer_park = send_w.count();

    // Now consumer parks on recv() -> doc states "wakes one more on each provisioned ring before it parks".
    let mut rf = Box::pin(consumer.recv());
    assert_eq!(poll_once(rf.as_mut(), &recv_w), Poll::Pending);
    assert!(
        send_w.count() > 0,
        "producer MUST at least be woken before consumer parks (woken_before_consumer_park={woken_before_consumer_park})"
    );
    match poll_once(send_fut.as_mut(), &send_w) {
        Poll::Ready(Ok(())) => {}
        other => panic!("expected parked send to succeed, got {other:?}"),
    }
    assert!(
        recv_w.count() > 0,
        "published send must wake parked consumer"
    );
    assert_eq!(
        poll_once(rf.as_mut(), &recv_w),
        Poll::Ready(Some(Received::User {
            priority: UserPriority::Normal,
            item: 3
        }))
    );
    // Log observation for red-team audit if ring emptied without waking until consumer parked.
    eprintln!(
        "[L6 observation] cap=2 head=1..3 emptied without parking: send_wakes_before_park={woken_before_consumer_park}"
    );
}

#[test]
fn red_witness_parked_sender_starved_forever_on_empty_ring_under_control_flood() {
    // ADVERSARIAL STARVATION / LOST-WAKEUP PROBE:
    // Normal ring capacity = 2, control_aging = 1 (guarantees user served within 2 dequeues!).
    // 1. Advance head to 1 (not a multiple of 8), refill Normal to full (2/2).
    // 2. Producer parks on user.send(3) (Poll::Pending).
    // 3. Consumer pops Normal 1 and Normal 2 -> Normal ring is now 0/2 EMPTY!
    // 4. Continuous Control flood arrives; consumer keeps calling recv() (never parks!).
    // Under the documented contract, once Normal is empty (space available!) and control_aging=1,
    // the parked Normal producer MUST wake up and deliver item 3 instead of starving forever!
    let cfg = Config::new(2).with_control_aging(NonZeroUsize::new(1).unwrap());
    let Channel {
        control,
        user,
        mut consumer,
    } = channel::<u64, u64>(cfg);
    let recv_w = CountingWake::new();

    // Advance head from 0 -> 1 and refill Normal to full (items 1 and 2).
    user.try_send(0).unwrap();
    user.try_send(1).unwrap();
    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &recv_w),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 0
            }))
        );
    }
    user.try_send(2).unwrap();

    // Park producer on send(3).
    let send_w = CountingWake::new();
    let mut send_fut = Box::pin(user.send(3));
    assert_pending(poll_once(send_fut.as_mut(), &send_w));

    // Consumer pops Normal 1 and Normal 2 -> ring is now 0/2 EMPTY.
    for expected in [1u64, 2u64] {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &recv_w),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: expected
            }))
        );
    }
    assert_eq!(consumer.occupancy().normal.depth(), 0);

    // Now simulate an async runtime polling consumer.recv() under a continuous Control flood,
    // polling send_fut ONLY when its Waker has been notified (exactly as Tokio/smol/async-std do!).
    let mut sent_3 = false;
    let mut received_3 = false;
    for ctl_seq in 0..50u64 {
        control.send(ctl_seq).unwrap();
        if !sent_3
            && send_w.reset() > 0
            && let Poll::Ready(Ok(())) = poll_once(send_fut.as_mut(), &send_w)
        {
            sent_3 = true;
        }
        let mut rf = Box::pin(consumer.recv());
        match poll_once(rf.as_mut(), &recv_w) {
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 3,
            })) => {
                received_3 = true;
                break;
            }
            Poll::Ready(Some(Received::Control(_))) => {}
            other => panic!("unexpected recv result during control flood: {other:?}"),
        }
    }
    assert!(
        sent_3 && received_3,
        "RED_WITNESS: parked user.send(3) was NEVER woken across 50 control dequeues on an EMPTY ring (cap=2, control_aging=1)! sent_3={sent_3}, received_3={received_3}, send_wakes={}",
        send_w.count()
    );
}

#[test]
fn l6_wait_for_capacity_wakes_on_head_1_pop() {
    // Check whether MailboxRef::wait_for_capacity wakes on every pop (not just head % 8 == 0)!
    let Mailbox {
        control: _ctl,
        owner: _owner,
        actor_ref,
        mut consumer,
    } = mailbox_channel::<u64, u64>(Config::new(2));
    let recv_w = CountingWake::new();

    // Advance head 0 -> 1 and refill to full.
    actor_ref.try_send(0).unwrap();
    actor_ref.try_send(1).unwrap();
    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &recv_w),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 0
            }))
        );
    }
    actor_ref.try_send(2).unwrap();

    // Register wait_for_capacity on full ring at head=1.
    let cap_w = CountingWake::new();
    let mut cap_fut = Box::pin(actor_ref.wait_for_capacity());
    assert_eq!(poll_once(cap_fut.as_mut(), &cap_w), Poll::Pending);

    // Consumer pops item 1 (head 1 -> 2), freeing a slot (depth 2 -> 1), WITHOUT parking!
    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &recv_w),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 1
            }))
        );
    }
    assert_eq!(consumer.occupancy().normal.depth(), 1);
    assert!(
        cap_w.count() > 0,
        "RED_WITNESS: wait_for_capacity() was NOT woken when ring freed a slot at head=1 (depth 2 -> 1) without consumer parking!"
    );
    assert_eq!(
        poll_once(cap_fut.as_mut(), &cap_w),
        Poll::Ready(Capacity::Available)
    );
}

#[test]
fn l6_cancel_parked_send_retained_and_anchor_after_close_wakes_consumer() {
    // Part A: MailboxRef::send_retained cancelled after owner.close_admission()
    {
        let Mailbox {
            control: _ctl,
            owner,
            actor_ref,
            mut consumer,
        } = mailbox_channel::<u64, u64>(Config::new(2));

        actor_ref.try_send(1).unwrap();
        actor_ref.try_send(2).unwrap();

        let mut slot = Some(3u64);
        let send_w = CountingWake::new();
        let recv_w = CountingWake::new();

        {
            let mut sf = Box::pin(actor_ref.send_retained(&mut slot));
            assert_eq!(poll_once(sf.as_mut(), &send_w), Poll::Pending);

            // Close admission while send_retained holds the last pre-close permit!
            owner.close_admission();

            // Drain items 1 and 2, then consumer parks waiting for either item 3 or UserLaneClosed.
            for exp in [1u64, 2u64] {
                let mut rf = Box::pin(consumer.recv());
                assert_eq!(
                    poll_once(rf.as_mut(), &recv_w),
                    Poll::Ready(Some(Received::User {
                        priority: UserPriority::Normal,
                        item: exp
                    }))
                );
            }

            let mut rf = Box::pin(consumer.recv());
            assert_eq!(poll_once(rf.as_mut(), &recv_w), Poll::Pending);
            recv_w.reset();

            // Now CANCEL (drop) the parked send_retained future without ever polling it again!
            drop(sf);

            // Dropping sf released the last admission permit -> MUST wake parked consumer!
            assert!(
                recv_w.count() > 0,
                "LOST WAKEUP: cancelling parked send_retained after close_admission failed to wake consumer"
            );
            assert_eq!(
                poll_once(rf.as_mut(), &recv_w),
                Poll::Ready(Some(Received::UserLaneClosed))
            );
        }
        // Retained slot MUST still hold the exact original value!
        assert_eq!(slot, Some(3u64));
    }

    // Part B: UserAnchor::send cancelled after last UserSender dropped
    {
        let Channel {
            control: _ctl,
            user,
            mut consumer,
        } = channel::<u64, u64>(Config::new(2));
        let anchor = user.anchor();
        user.try_send(10).unwrap();
        user.try_send(20).unwrap();

        let send_w = CountingWake::new();
        let recv_w = CountingWake::new();

        let mut sf = Box::pin(anchor.send(30));
        assert_pending(poll_once(sf.as_mut(), &send_w));

        // Drop the sole counting UserSender; anchor.send holds the only temporary sender!
        drop(user);
        assert!(
            anchor.upgrade().is_some(),
            "in-flight anchor.send keeps temporary sender live"
        );

        for exp in [10u64, 20u64] {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &recv_w),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::Normal,
                    item: exp
                }))
            );
        }

        let mut rf = Box::pin(consumer.recv());
        assert_eq!(poll_once(rf.as_mut(), &recv_w), Poll::Pending);
        recv_w.reset();

        // Cancel parked anchor.send -> releases final temporary sender -> MUST wake consumer!
        drop(sf);
        assert!(
            recv_w.count() > 0,
            "LOST WAKEUP: cancelling parked UserAnchor::send after last UserSender drop failed to wake consumer"
        );
        assert_eq!(
            poll_once(rf.as_mut(), &recv_w),
            Poll::Ready(Some(Received::UserLaneClosed))
        );
        assert!(
            anchor.upgrade().is_none(),
            "closed lane must never resurrect via upgrade"
        );
    }
}

#[test]
fn l6_close_admission_and_drain_wake_all_parked_wait_for_capacity_and_sends() {
    // Part A: close_admission wakes multiple parked wait_for_capacity observers even when consumer is idle.
    {
        let Mailbox {
            control: _ctl,
            owner,
            actor_ref,
            consumer: _consumer,
        } = mailbox_channel::<u64, u64>(
            Config::new(2).with_high_lane(HighLane::new(NonZeroUsize::new(2).unwrap())),
        );
        let high_ref = actor_ref.high().unwrap();

        actor_ref.try_send(1).unwrap();
        actor_ref.try_send(2).unwrap();
        high_ref.try_send(3).unwrap();
        high_ref.try_send(4).unwrap();

        let wn1 = CountingWake::new();
        let wn2 = CountingWake::new();
        let wh1 = CountingWake::new();
        let mut fn1 = Box::pin(actor_ref.wait_for_capacity());
        let mut fn2 = Box::pin(actor_ref.wait_for_capacity());
        let mut fh1 = Box::pin(high_ref.wait_for_capacity());

        assert_eq!(poll_once(fn1.as_mut(), &wn1), Poll::Pending);
        assert_eq!(poll_once(fn2.as_mut(), &wn2), Poll::Pending);
        assert_eq!(poll_once(fh1.as_mut(), &wh1), Poll::Pending);

        owner.close_admission();

        assert!(
            wn1.count() > 0,
            "close_admission must wake normal wait_for_capacity #1"
        );
        assert!(
            wn2.count() > 0,
            "close_admission must wake normal wait_for_capacity #2"
        );
        assert!(
            wh1.count() > 0,
            "close_admission must wake high wait_for_capacity #1"
        );

        // Drop fn1 without polling -> fn2 and fh1 MUST STILL observe Capacity::Closed!
        drop(fn1);
        assert_eq!(poll_once(fn2.as_mut(), &wn2), Poll::Ready(Capacity::Closed));
        assert_eq!(poll_once(fh1.as_mut(), &wh1), Poll::Ready(Capacity::Closed));
    }

    // Part B: consumer.drain() wakes ALL parked senders AND wait_for_capacity observers
    // even when the first waiter in each group is dropped without polling!
    {
        let Mailbox {
            control: _ctl,
            owner: _owner,
            actor_ref,
            consumer,
        } = mailbox_channel::<u64, u64>(Config::new(2));
        actor_ref.try_send(1).unwrap();
        actor_ref.try_send(2).unwrap();

        let ws1 = CountingWake::new();
        let ws2 = CountingWake::new();
        let wc1 = CountingWake::new();
        let wc2 = CountingWake::new();
        let mut slot1 = Some(10u64);
        let mut slot2 = Some(20u64);

        let mut fs1 = Box::pin(actor_ref.send_retained(&mut slot1));
        let mut fs2 = Box::pin(actor_ref.send_retained(&mut slot2));
        let mut fc1 = Box::pin(actor_ref.wait_for_capacity());
        let mut fc2 = Box::pin(actor_ref.wait_for_capacity());

        assert_eq!(poll_once(fs1.as_mut(), &ws1), Poll::Pending);
        assert_eq!(poll_once(fs2.as_mut(), &ws2), Poll::Pending);
        assert_eq!(poll_once(fc1.as_mut(), &wc1), Poll::Pending);
        assert_eq!(poll_once(fc2.as_mut(), &wc2), Poll::Pending);

        let drained = consumer.drain();
        assert_eq!(drained.normal, vec![1, 2]);

        assert!(ws1.count() > 0, "drain must wake send_retained #1");
        assert!(ws2.count() > 0, "drain must wake send_retained #2");
        assert!(wc1.count() > 0, "drain must wake wait_for_capacity #1");
        assert!(wc2.count() > 0, "drain must wake wait_for_capacity #2");

        drop(fs1);
        drop(fc1);
        assert_eq!(
            poll_once(fs2.as_mut(), &ws2),
            Poll::Ready(RetainedSend::Closed)
        );
        assert_eq!(poll_once(fc2.as_mut(), &wc2), Poll::Ready(Capacity::Closed));
        drop(fs2);
        assert_eq!(slot1, Some(10u64));
        assert_eq!(slot2, Some(20u64));
    }
}

#[test]
fn l6_wait_for_capacity_wakes_on_pop_and_does_not_steal_sender_wake() {
    let Mailbox {
        control: _ctl,
        owner: _owner,
        actor_ref,
        mut consumer,
    } = mailbox_channel::<u64, u64>(Config::new(2));

    actor_ref.try_send(1).unwrap();
    actor_ref.try_send(2).unwrap();

    let w_cap = CountingWake::new();
    let w_send = CountingWake::new();
    let mut f_cap = Box::pin(actor_ref.wait_for_capacity());
    let mut f_send = Box::pin(actor_ref.send(3));

    assert_eq!(poll_once(f_cap.as_mut(), &w_cap), Poll::Pending);
    assert_pending(poll_once(f_send.as_mut(), &w_send));

    // Consumer pops item 1 (head=0 -> wakes both capacity observers and a parked sender).
    let w_recv = CountingWake::new();
    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &w_recv),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 1
            }))
        );
    }

    assert!(
        w_cap.count() > 0,
        "wait_for_capacity must wake when space opens"
    );
    assert!(
        w_send.count() > 0,
        "parked send must ALSO wake (wait_for_capacity must not steal its wake!)"
    );
    assert_eq!(
        poll_once(f_cap.as_mut(), &w_cap),
        Poll::Ready(Capacity::Available)
    );
    match poll_once(f_send.as_mut(), &w_send) {
        Poll::Ready(Ok(())) => {}
        other => panic!("expected send(3) to succeed, got {other:?}"),
    }
}

// ============================================================================
// 4. Drop / Panic Unwind Isolation
// ============================================================================

#[test]
fn panic_in_payload_drop_during_drained_teardown_drops_all_siblings() {
    let cfg = Config::new(4).with_high_lane(HighLane::new(NonZeroUsize::new(4).unwrap()));
    let Channel {
        control,
        user,
        consumer,
    } = channel::<TrackedPayload, TrackedPayload>(cfg);
    let high = user.high().unwrap();

    let live = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(Mutex::new(Vec::new()));

    // Populate > 1 control block (130 items) + high + normal; panic on control item 65!
    for i in 0..130u64 {
        control
            .send(TrackedPayload::new(i, &live, &dropped, i == 65))
            .unwrap();
    }
    for i in 1000..1004u64 {
        high.try_send(TrackedPayload::new(i, &live, &dropped, false))
            .unwrap();
    }
    for i in 2000..2004u64 {
        user.try_send(TrackedPayload::new(i, &live, &dropped, false))
            .unwrap();
    }

    let drained = consumer.drain();
    assert_eq!(drained.control.len(), 130);
    assert_eq!(drained.high.len(), 4);
    assert_eq!(drained.normal.len(), 4);

    let res = catch_unwind(AssertUnwindSafe(move || {
        drop(drained);
    }));
    assert!(res.is_err(), "expected panic from payload #65 Drop");

    // ZERO leaks: every single payload across all 3 Vecs must have been dropped exactly once!
    assert_eq!(
        live.load(Ordering::SeqCst),
        0,
        "leaked payloads after Drained drop panic"
    );
    let mut ids = dropped.lock().unwrap().clone();
    ids.sort_unstable();
    let mut expected: Vec<u64> = (0..130).chain(1000..1004).chain(2000..2004).collect();
    expected.sort_unstable();
    assert_eq!(
        ids, expected,
        "double-drop or missing drop on Drained unwind"
    );
}

fn run_consumer_drop_panic_in_lane(panic_lane: &str) {
    let cfg = Config::new(4).with_high_lane(HighLane::new(NonZeroUsize::new(4).unwrap()));
    let Channel {
        control,
        user,
        consumer,
    } = channel::<TrackedPayload, TrackedPayload>(cfg);
    let high = user.high().unwrap();

    let live = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(Mutex::new(Vec::new()));

    // Multi-block control (70 items) + full high (4 items) + full normal (4 items).
    for i in 0..70u64 {
        control
            .send(TrackedPayload::new(
                i,
                &live,
                &dropped,
                panic_lane == "control" && i == 10,
            ))
            .unwrap();
    }
    for i in 1000..1004u64 {
        high.try_send(TrackedPayload::new(
            i,
            &live,
            &dropped,
            panic_lane == "high" && i == 1001,
        ))
        .unwrap();
    }
    for i in 2000..2004u64 {
        user.try_send(TrackedPayload::new(
            i,
            &live,
            &dropped,
            panic_lane == "normal" && i == 2001,
        ))
        .unwrap();
    }

    // Park a sender on normal AND high before Consumer::drop!
    let wn = CountingWake::new();
    let wh = CountingWake::new();
    let mut fn_send = Box::pin(user.send(TrackedPayload::new(9001, &live, &dropped, false)));
    let mut fh_send = Box::pin(high.send(TrackedPayload::new(9002, &live, &dropped, false)));
    assert_pending(poll_once(fn_send.as_mut(), &wn));
    assert_pending(poll_once(fh_send.as_mut(), &wh));

    let consumer_drop_res = catch_unwind(AssertUnwindSafe(move || {
        drop(consumer);
    }));

    // Parked senders MUST still be woken and recover their exact payloads (no poison/deadlock)!
    assert!(
        wn.count() > 0,
        "normal parked sender not woken on Consumer::drop ({panic_lane})"
    );
    assert!(
        wh.count() > 0,
        "high parked sender not woken on Consumer::drop ({panic_lane})"
    );

    match poll_once(fn_send.as_mut(), &wn) {
        Poll::Ready(Err(UserClosed(p))) => assert_eq!(p.id, 9001),
        other => {
            panic!("expected UserClosed(9001) after Consumer::drop ({panic_lane}), got {other:?}")
        }
    }
    match poll_once(fh_send.as_mut(), &wh) {
        Poll::Ready(Err(UserClosed(p))) => assert_eq!(p.id, 9002),
        other => {
            panic!("expected UserClosed(9002) after Consumer::drop ({panic_lane}), got {other:?}")
        }
    }
    drop(fn_send);
    drop(fh_send);

    // Subsequent sends on every lane MUST cleanly return Closed (no poisoned mutex!).
    match control.send(TrackedPayload::new(9999, &live, &dropped, false)) {
        Err(ControlClosed(p)) => assert_eq!(p.id, 9999),
        Ok(()) => panic!("control send succeeded after Consumer::drop ({panic_lane})"),
    }
    match user.try_send(TrackedPayload::new(9998, &live, &dropped, false)) {
        Err(TrySendError::Closed(p)) => assert_eq!(p.id, 9998),
        other => panic!("normal try_send returned {other:?} after Consumer::drop ({panic_lane})"),
    }
    match high.try_send(TrackedPayload::new(9997, &live, &dropped, false)) {
        Err(TrySendError::Closed(p)) => assert_eq!(p.id, 9997),
        other => panic!("high try_send returned {other:?} after Consumer::drop ({panic_lane})"),
    }

    // Drop each remaining sender in its own catch_unwind so a panic in one
    // lane's Arc::drop never prevents dropping the sibling senders!
    let ctl_drop_res = catch_unwind(AssertUnwindSafe(move || drop(control)));
    let high_drop_res = catch_unwind(AssertUnwindSafe(move || drop(high)));
    let user_drop_res = catch_unwind(AssertUnwindSafe(move || drop(user)));

    let saw_panic = consumer_drop_res.is_err()
        || ctl_drop_res.is_err()
        || high_drop_res.is_err()
        || user_drop_res.is_err();
    assert!(
        saw_panic,
        "expected intentional Drop panic to fire during teardown for panic_lane={panic_lane}"
    );

    let leaked = live.load(Ordering::SeqCst);
    let mut ids = dropped.lock().unwrap().clone();
    ids.sort_unstable();
    let mut expected: Vec<u64> = (0..70)
        .chain(1000..1004)
        .chain(2000..2004)
        .chain([9001, 9002, 9997, 9998, 9999])
        .collect();
    expected.sort_unstable();
    assert_eq!(
        leaked,
        0,
        "RED_WITNESS: LEAKED {leaked} payloads during teardown Drop panic in {panic_lane} lane! dropped_count={} expected_count={}",
        ids.len(),
        expected.len()
    );
    assert_eq!(
        ids, expected,
        "RED_WITNESS: missing or duplicate drop after teardown Drop panic in {panic_lane} lane!"
    );
}

#[test]
fn red_witness_drop_panic_in_control_lane_leaks_remaining_items_and_blocks() {
    run_consumer_drop_panic_in_lane("control");
}

#[test]
fn red_witness_drop_panic_in_high_ring_leaks_remaining_items() {
    run_consumer_drop_panic_in_lane("high");
}

#[test]
fn red_witness_drop_panic_in_normal_ring_leaks_remaining_items() {
    run_consumer_drop_panic_in_lane("normal");
}

#[test]
fn panic_in_control_send_map_does_not_corrupt_control_lane() {
    let Channel {
        control,
        user: _user,
        mut consumer,
    } = channel::<u64, u64>(Config::new(2));
    let wake = CountingWake::new();

    for i in 0..64u64 {
        control.send(i).unwrap();
    }
    // Panic right on a 64-slot block boundary!
    let res = catch_unwind(AssertUnwindSafe(|| {
        let _ = control.send_map(999u64, |_v| -> u64 { panic!("map panic") });
    }));
    assert!(res.is_err());

    // Continue sending across another block boundary.
    for i in 64..130u64 {
        control.send_map(i, |v| v * 10).unwrap();
    }
    assert_eq!(consumer.occupancy().control_depth, 130);

    for i in 0..130u64 {
        let expected = if i < 64 { i } else { i * 10 };
        let mut fut = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(expected)))
        );
    }
    assert_eq!(consumer.occupancy().control_depth, 0);

    // After drain, send_map MUST return original input WITHOUT calling map!
    let _ = consumer.drain();
    let called = AtomicBool::new(false);
    let err = control.send_map(555u64, |v| {
        called.store(true, Ordering::SeqCst);
        v
    });
    match err {
        Err(ControlClosed(v)) => assert_eq!(v, 555),
        Ok(()) => panic!("send_map succeeded after drain"),
    }
    assert!(
        !called.load(Ordering::SeqCst),
        "send_map invoked map after teardown"
    );
}

#[test]
fn panic_in_custom_waker_preserves_item_conservation() {
    // Part A: Producer's custom waker panics when consumer pops item -> item MUST NOT be lost!
    {
        let Channel {
            control: _ctl,
            user,
            mut consumer,
        } = channel::<u64, u64>(Config::new(2));
        user.try_send(11).unwrap();
        user.try_send(22).unwrap();

        let bad_wake = PanickingWake::new(true);
        let mut sf = Box::pin(user.send(33));
        assert_pending(poll_with_waker(sf.as_mut(), &bad_wake.waker()));

        // Consumer pops item 11 (head=0 -> wakes producer -> bad_wake panics!).
        let good_wake = CountingWake::new();
        let panic_res = catch_unwind(AssertUnwindSafe(|| {
            let mut rf = Box::pin(consumer.recv());
            let _ = poll_once(rf.as_mut(), &good_wake);
        }));
        assert!(
            panic_res.is_err(),
            "expected panicking producer waker to unwind"
        );

        // Disarm the waker and call recv() again -> item 11 MUST still be returned (never lost)!
        bad_wake.armed.store(false, Ordering::SeqCst);
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &good_wake),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 11
                }))
            );
        }
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &good_wake),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 22
                }))
            );
        }
        match poll_with_waker(sf.as_mut(), &bad_wake.waker()) {
            Poll::Ready(Ok(())) => {}
            other => panic!("expected send(33) to succeed after waker disarmed, got {other:?}"),
        }
        let drained = consumer.drain();
        assert_eq!(drained.normal, vec![33]);
    }

    // Part B: Consumer's custom waker panics when producer publishes -> item is still delivered!
    {
        let Channel {
            control,
            user,
            mut consumer,
        } = channel::<u64, u64>(Config::new(2));
        let bad_wake = PanickingWake::new(true);
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_with_waker(rf.as_mut(), &bad_wake.waker()),
                Poll::Pending
            );
            let res = catch_unwind(AssertUnwindSafe(|| {
                let _ = user.try_send(44);
            }));
            assert!(res.is_err(), "expected panicking consumer waker to unwind");
            // Disarm before dropping rf to keep teardown clean.
            bad_wake.armed.store(false, Ordering::SeqCst);
        }
        control.send(55).unwrap();
        let good_wake = CountingWake::new();
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &good_wake),
                Poll::Ready(Some(Received::Control(55)))
            );
        }
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &good_wake),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 44
                }))
            );
        }
    }

    // Part C: wait_for_capacity panicking waker during close_admission -> closure still takes effect!
    {
        let Mailbox {
            control: _ctl,
            owner,
            actor_ref,
            consumer,
        } = mailbox_channel::<u64, u64>(Config::new(2));
        actor_ref.try_send(1).unwrap();
        actor_ref.try_send(2).unwrap();

        let bad_wake = PanickingWake::new(true);
        let mut fc = Box::pin(actor_ref.wait_for_capacity());
        assert_eq!(
            poll_with_waker(fc.as_mut(), &bad_wake.waker()),
            Poll::Pending
        );

        let res = catch_unwind(AssertUnwindSafe(move || {
            owner.close_admission();
        }));
        assert!(
            res.is_err(),
            "expected panicking wait_for_capacity waker to unwind"
        );
        bad_wake.armed.store(false, Ordering::SeqCst);

        // Closure MUST have taken effect and queued items MUST remain recoverable!
        assert!(actor_ref.occupancy().is_none());
        match actor_ref.try_send(99) {
            Err(TrySendError::Closed(v)) => assert_eq!(v, 99),
            other => panic!("expected Closed(99) after close_admission waker panic, got {other:?}"),
        }
        let drained = consumer.drain();
        assert_eq!(drained.normal, vec![1, 2]);
    }
}

// ============================================================================
// 5. Capacity Rounding, Custody, Occupancy, Retirement & Concurrency Stress
// ============================================================================

#[test]
fn capacity_rounding_and_high_lane_layout_persistence() {
    for (req, expected) in [
        (0usize, 2usize),
        (1, 2),
        (2, 2),
        (3, 4),
        (4, 4),
        (5, 8),
        (7, 8),
        (9, 16),
    ] {
        let Channel { user, consumer, .. } = channel::<u64, u64>(Config::new(req));
        assert_eq!(user.occupancy().capacity(), expected);
        assert_eq!(consumer.occupancy().normal.capacity(), expected);
        assert_eq!(user.priority(), UserPriority::Normal);
        assert!(user.high().is_none());
        assert!(user.anchor().high().is_none());
    }

    // High lane layout persists on MailboxRef and UserAnchor even after close + consumer drop!
    let Mailbox {
        control: _ctl,
        owner,
        actor_ref,
        consumer,
    } = mailbox_channel::<u64, u64>(
        Config::new(3).with_high_lane(HighLane::new(NonZeroUsize::new(3).unwrap())),
    );
    assert_eq!(owner.occupancy().capacity(), 4);
    assert_eq!(actor_ref.occupancy().unwrap().capacity(), 4);
    let high_ref = actor_ref.high().expect("high lane provisioned");
    assert_eq!(high_ref.priority(), UserPriority::High);
    assert_eq!(high_ref.occupancy().unwrap().capacity(), 4);
    assert_eq!(high_ref.high().unwrap().priority(), UserPriority::High);

    owner.close_admission();
    assert!(actor_ref.occupancy().is_none());
    assert!(high_ref.occupancy().is_none());
    assert!(
        actor_ref.high().is_some(),
        "MailboxRef::high must stay Some after close"
    );
    drop(consumer);
    assert!(
        actor_ref.high().is_some(),
        "MailboxRef::high must stay Some after consumer drop"
    );

    // UserAnchor occupancy becomes None once all UserSenders and Consumer drop,
    // yet anchor.high() still answers truthfully!
    let Channel {
        control: _c2,
        user,
        consumer: cons2,
    } = channel::<u64, u64>(
        Config::new(2).with_high_lane(HighLane::new(NonZeroUsize::new(2).unwrap())),
    );
    let anchor = user.anchor();
    assert!(anchor.occupancy().is_some());
    drop(user);
    assert!(
        anchor.occupancy().is_some(),
        "Consumer still keeps lanes alive"
    );
    assert!(anchor.upgrade().is_none(), "no counting senders remain");
    drop(cons2);
    assert!(
        anchor.occupancy().is_none(),
        "lanes reclaimed once senders & consumer dropped"
    );
    assert!(
        anchor.high().is_some(),
        "UserAnchor::high stays Some after reclamation"
    );
}

#[test]
#[should_panic]
fn normal_capacity_above_ticket_window_panics() {
    let _ = channel::<u64, u64>(Config::new((1usize << 30) + 1));
}

#[test]
#[should_panic]
fn high_capacity_above_ticket_window_panics() {
    let huge = NonZeroUsize::new((1usize << 30) + 1).unwrap();
    let _ = channel::<u64, u64>(Config::new(2).with_high_lane(HighLane::new(huge)));
}

#[test]
fn send_retained_empty_slot_and_closed_semantics() {
    let Mailbox {
        control: _ctl,
        owner,
        actor_ref,
        consumer,
    } = mailbox_channel::<u64, u64>(Config::new(2));
    let wake = CountingWake::new();

    // Empty slot refused immediately even when open, full, admission-closed, or consumer-gone.
    let mut empty: Option<u64> = None;
    {
        let mut fut = Box::pin(actor_ref.send_retained(&mut empty));
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(RetainedSend::Empty)
        );
    }

    // Fill ring and test empty slot on full ring.
    actor_ref.try_send(1).unwrap();
    actor_ref.try_send(2).unwrap();
    {
        let mut fut = Box::pin(actor_ref.send_retained(&mut empty));
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(RetainedSend::Empty)
        );
    }

    // Close admission: empty slot -> Empty; non-empty -> Closed with payload retained!
    owner.close_admission();
    {
        let mut fut = Box::pin(actor_ref.send_retained(&mut empty));
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(RetainedSend::Empty)
        );
    }
    let mut full_slot = Some(77u64);
    {
        let mut fut = Box::pin(actor_ref.send_retained(&mut full_slot));
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(RetainedSend::Closed)
        );
    }
    assert_eq!(full_slot, Some(77));

    // Consumer dropped: same guarantees!
    let drained = consumer.drain();
    assert_eq!(drained.normal, vec![1, 2]);
    {
        let mut fut = Box::pin(actor_ref.send_retained(&mut empty));
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(RetainedSend::Empty)
        );
    }
    {
        let mut fut = Box::pin(actor_ref.send_retained(&mut full_slot));
        assert_eq!(
            poll_once(fut.as_mut(), &wake),
            Poll::Ready(RetainedSend::Closed)
        );
    }
    assert_eq!(full_slot, Some(77));
}

#[test]
fn ring_wraparound_conservation_and_fifo_over_4096_cycles() {
    let cfg = Config::new(0).with_high_lane(HighLane::new(NonZeroUsize::new(1).unwrap()));
    let Channel {
        control,
        user,
        mut consumer,
    } = channel::<u64, u64>(cfg);
    let high = user.high().unwrap();
    let wake = CountingWake::new();

    for i in 0..4096u64 {
        control.send(i).unwrap();
        high.try_send(i).unwrap();
        user.try_send(i).unwrap();

        {
            let mut f1 = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(f1.as_mut(), &wake),
                Poll::Ready(Some(Received::Control(i)))
            );
        }
        {
            let mut f2 = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(f2.as_mut(), &wake),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::High,
                    item: i
                }))
            );
        }
        {
            let mut f3 = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(f3.as_mut(), &wake),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::Normal,
                    item: i
                }))
            );
        }
    }

    let occ = consumer.occupancy();
    assert_eq!(occ.control_depth, 0);
    assert_eq!(occ.normal.depth(), 0);
    assert_eq!(occ.normal.dequeued(), 4096);
    assert_eq!(occ.high.unwrap().depth(), 0);
    assert_eq!(occ.high.unwrap().dequeued(), 4096);
}

#[test]
fn concurrent_teardown_cut_conservation_across_all_lanes() {
    // Multiple threads race direct sends on Control, High, Normal against Consumer::drain().
    // Every submitted item MUST appear in exactly one of: received, drained, or rejected!
    for round in 0..16u64 {
        let cfg = Config::new(8)
            .with_control_aging(NonZeroUsize::new(2).unwrap())
            .with_high_lane(
                HighLane::new(NonZeroUsize::new(8).unwrap())
                    .with_aging(NonZeroUsize::new(2).unwrap()),
            );
        let Channel {
            control,
            user,
            mut consumer,
        } = channel::<(u64, u64), (u64, u64)>(cfg);
        let high = user.high().unwrap();
        let anchor = user.anchor();

        let barrier = Arc::new(Barrier::new(5));
        let per_thread = 150u64;

        let t_ctl = {
            let b = Arc::clone(&barrier);
            let c = control.clone();
            thread::spawn(move || {
                b.wait();
                let mut rejected = Vec::new();
                for seq in 0..per_thread {
                    if let Err(ControlClosed(v)) = c.send((0, seq)) {
                        rejected.push(v);
                    }
                }
                rejected
            })
        };
        let t_high = {
            let b = Arc::clone(&barrier);
            let h = high.clone();
            thread::spawn(move || {
                b.wait();
                let mut rejected = Vec::new();
                for seq in 0..per_thread {
                    loop {
                        match h.try_send((1, seq)) {
                            Ok(()) => break,
                            Err(TrySendError::Full(_)) => thread::yield_now(),
                            Err(TrySendError::Closed(v)) => {
                                rejected.push(v);
                                break;
                            }
                        }
                    }
                }
                rejected
            })
        };
        let t_norm = {
            let b = Arc::clone(&barrier);
            let u = user.clone();
            thread::spawn(move || {
                b.wait();
                let mut rejected = Vec::new();
                for seq in 0..per_thread {
                    loop {
                        match u.try_send((2, seq)) {
                            Ok(()) => break,
                            Err(TrySendError::Full(_)) => thread::yield_now(),
                            Err(TrySendError::Closed(v)) => {
                                rejected.push(v);
                                break;
                            }
                        }
                    }
                }
                rejected
            })
        };
        let t_anchor = {
            let b = Arc::clone(&barrier);
            let a = anchor.clone();
            thread::spawn(move || {
                b.wait();
                let mut rejected = Vec::new();
                for seq in 0..per_thread {
                    loop {
                        match a.try_send((3, seq)) {
                            Ok(()) => break,
                            Err(TrySendError::Full(_)) => thread::yield_now(),
                            Err(TrySendError::Closed(v)) => {
                                rejected.push(v);
                                break;
                            }
                        }
                    }
                }
                rejected
            })
        };

        barrier.wait();
        let wake = CountingWake::new();
        let mut rec_ctl = Vec::new();
        let mut rec_high = Vec::new();
        let mut rec_norm = Vec::new();

        // Receive a varying number of items before firing the teardown cut.
        let recv_budget = ((round + 1) * 11) as usize;
        for _ in 0..recv_budget {
            let mut fut = Box::pin(consumer.recv());
            match poll_once(fut.as_mut(), &wake) {
                Poll::Ready(Some(Received::Control(v))) => rec_ctl.push(v),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::High,
                    item: v,
                })) => rec_high.push(v),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::Normal,
                    item: v,
                })) => rec_norm.push(v),
                Poll::Ready(Some(Received::UserLaneClosed)) | Poll::Ready(None) => break,
                Poll::Pending => thread::yield_now(),
            }
        }

        let Drained {
            control: d_ctl,
            high: d_high,
            normal: d_norm,
        } = consumer.drain();

        let rej_ctl = t_ctl.join().unwrap();
        let rej_high = t_high.join().unwrap();
        let rej_norm = t_norm.join().unwrap();
        let rej_anchor = t_anchor.join().unwrap();

        // Verify exact conservation and per-producer FIFO for each thread!
        let check_producer = |tid: u64, accepted: &[&(u64, u64)], rejected: &[(u64, u64)]| {
            // FIFO within accepted stream
            for pair in accepted.windows(2) {
                assert!(
                    pair[0].1 < pair[1].1,
                    "FIFO violated for producer {tid}: {:?} before {:?}",
                    pair[0],
                    pair[1]
                );
            }
            // Conservation: accepted ∪ rejected == 0..per_thread with no duplicates/drops
            let mut all: Vec<u64> = accepted
                .iter()
                .map(|x| x.1)
                .chain(rejected.iter().map(|x| x.1))
                .collect();
            all.sort_unstable();
            let expected: Vec<u64> = (0..per_thread).collect();
            assert_eq!(
                all, expected,
                "round {round}: conservation violated for producer {tid}"
            );
        };

        let ctl_acc: Vec<&(u64, u64)> = rec_ctl.iter().chain(d_ctl.iter()).collect();
        check_producer(0, &ctl_acc, &rej_ctl);

        let high_acc: Vec<&(u64, u64)> = rec_high.iter().chain(d_high.iter()).collect();
        check_producer(1, &high_acc, &rej_high);

        let norm_all: Vec<&(u64, u64)> = rec_norm.iter().chain(d_norm.iter()).collect();
        let norm_t2: Vec<&(u64, u64)> = norm_all.iter().copied().filter(|x| x.0 == 2).collect();
        let norm_t3: Vec<&(u64, u64)> = norm_all.iter().copied().filter(|x| x.0 == 3).collect();
        check_producer(2, &norm_t2, &rej_norm);
        check_producer(3, &norm_t3, &rej_anchor);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_multithread_backpressure_and_retirement_conservation() {
    let cfg = Config::new(2)
        .with_control_aging(NonZeroUsize::new(3).unwrap())
        .with_high_lane(
            HighLane::new(NonZeroUsize::new(2).unwrap()).with_aging(NonZeroUsize::new(2).unwrap()),
        );
    let Mailbox {
        control,
        owner,
        actor_ref,
        mut consumer,
    } = mailbox_channel::<(u8, u64), (u8, u64)>(cfg);
    let high_ref = actor_ref.high().unwrap();

    const N: u64 = 200;

    let h_ctl = tokio::spawn({
        let c = control.clone();
        async move {
            for i in 0..N {
                c.send((0, i)).expect("control send");
                if i % 16 == 0 {
                    tokio::task::yield_now().await;
                }
            }
        }
    });
    let h_high = tokio::spawn({
        let r = high_ref.clone();
        async move {
            for i in 0..N {
                r.send((1, i)).await.expect("high send");
            }
        }
    });
    let h_norm = tokio::spawn({
        let r = actor_ref.clone();
        async move {
            for i in 0..N {
                let mut slot = Some((2, i));
                assert_eq!(r.send_retained(&mut slot).await, RetainedSend::Admitted);
                assert_eq!(slot, None);
            }
        }
    });
    let h_cap = tokio::spawn({
        let r = actor_ref.clone();
        async move {
            let mut saw_avail = 0usize;
            while let Capacity::Available = r.wait_for_capacity().await {
                saw_avail += 1;
                tokio::task::yield_now().await;
            }
            saw_avail
        }
    });

    let h_retire = tokio::spawn(async move {
        h_high.await.unwrap();
        h_norm.await.unwrap();
        owner.close_admission();
        h_ctl.await.unwrap();
        drop(control);
    });

    let mut got_ctl = Vec::new();
    let mut got_high = Vec::new();
    let mut got_norm = Vec::new();
    let mut closed_markers = 0usize;

    while let Some(ev) = consumer.recv().await {
        match ev {
            Received::Control((0, i)) => got_ctl.push(i),
            Received::User {
                priority: UserPriority::High,
                item: (1, i),
            } => got_high.push(i),
            Received::User {
                priority: UserPriority::Normal,
                item: (2, i),
            } => got_norm.push(i),
            Received::UserLaneClosed => closed_markers += 1,
            other => panic!("unexpected event {other:?}"),
        }
    }

    h_retire.await.unwrap();
    let _saw_avail = h_cap.await.unwrap();

    let expected: Vec<u64> = (0..N).collect();
    assert_eq!(got_ctl, expected);
    assert_eq!(got_high, expected);
    assert_eq!(got_norm, expected);
    assert_eq!(closed_markers, 1);
}

// ============================================================================
// 6. Deep Adversarial Probes (Retained-Item Teardown, Tokio Starvation, SendMap)
// ============================================================================

#[test]
fn retained_item_after_waker_panic_survives_drain_and_user_lane_close() {
    // Part A: Normal retained item after waker panic -> Consumer::drain() MUST include it!
    {
        let cfg = Config::new(2).with_high_lane(HighLane::new(NonZeroUsize::new(2).unwrap()));
        let Channel {
            control: _ctl,
            user,
            mut consumer,
        } = channel::<u64, u64>(cfg);
        let high = user.high().unwrap();

        user.try_send(11).unwrap();
        user.try_send(22).unwrap();
        high.try_send(101).unwrap();
        high.try_send(102).unwrap();

        let bad_norm = PanickingWake::new(true);
        let bad_high = PanickingWake::new(true);
        let mut sf_norm = Box::pin(user.send(33));
        let mut sf_high = Box::pin(high.send(103));
        assert_pending(poll_with_waker(sf_norm.as_mut(), &bad_norm.waker()));
        assert_pending(poll_with_waker(sf_high.as_mut(), &bad_high.waker()));

        // First recv pops High 101 -> bad_high panics -> 101 stays retained!
        let good = CountingWake::new();
        let p1 = catch_unwind(AssertUnwindSafe(|| {
            let mut rf = Box::pin(consumer.recv());
            let _ = poll_once(rf.as_mut(), &good);
        }));
        assert!(p1.is_err());

        // Disarm wakers and call consumer.drain() immediately -> BOTH 101 and 102 MUST be in Drained::high!
        bad_norm.armed.store(false, Ordering::SeqCst);
        bad_high.armed.store(false, Ordering::SeqCst);
        let drained = consumer.drain();
        assert_eq!(
            drained.high,
            vec![101, 102],
            "RED_WITNESS: retained_high item 101 lost or misordered by Consumer::drain()!"
        );
        assert_eq!(drained.normal, vec![11, 22]);
    }

    // Part B: Normal retained item after waker panic -> drain() includes it!
    {
        let Channel {
            control: _ctl,
            user,
            mut consumer,
        } = channel::<u64, u64>(Config::new(2));
        user.try_send(11).unwrap();
        user.try_send(22).unwrap();

        let bad_norm = PanickingWake::new(true);
        let mut sf = Box::pin(user.send(33));
        assert_pending(poll_with_waker(sf.as_mut(), &bad_norm.waker()));

        let good = CountingWake::new();
        let p1 = catch_unwind(AssertUnwindSafe(|| {
            let mut rf = Box::pin(consumer.recv());
            let _ = poll_once(rf.as_mut(), &good);
        }));
        assert!(p1.is_err());

        bad_norm.armed.store(false, Ordering::SeqCst);
        let drained = consumer.drain();
        assert_eq!(
            drained.normal,
            vec![11, 22],
            "RED_WITNESS: retained_normal item 11 lost or misordered by Consumer::drain()!"
        );
    }

    // Part C: Retained item when ALL UserSenders drop and ring is otherwise empty ->
    // MUST deliver retained item BEFORE UserLaneClosed!
    {
        let Channel {
            control: _ctl,
            user,
            mut consumer,
        } = channel::<u64, u64>(Config::new(2));
        user.try_send(11).unwrap();
        user.try_send(22).unwrap();

        let bad_norm = PanickingWake::new(true);
        let mut sf = Box::pin(user.send(33));
        assert_pending(poll_with_waker(sf.as_mut(), &bad_norm.waker()));

        let good = CountingWake::new();
        let p1 = catch_unwind(AssertUnwindSafe(|| {
            let mut rf = Box::pin(consumer.recv());
            let _ = poll_once(rf.as_mut(), &good);
        }));
        assert!(p1.is_err());

        bad_norm.armed.store(false, Ordering::SeqCst);
        drop(sf);
        drop(user);

        // Must get 11, then 22, THEN UserLaneClosed!
        for expected in [
            Received::User {
                priority: UserPriority::Normal,
                item: 11,
            },
            Received::User {
                priority: UserPriority::Normal,
                item: 22,
            },
            Received::UserLaneClosed,
        ] {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(poll_once(rf.as_mut(), &good), Poll::Ready(Some(expected)));
        }
    }
}

#[test]
fn send_map_teardown_during_closure_drops_mapped_value_without_leak() {
    let Channel {
        control,
        user: _user,
        consumer,
    } = channel::<TrackedPayload, u64>(Config::new(2));
    let live = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(Mutex::new(Vec::new()));

    let mut consumer_opt = Some(consumer);
    let res = control.send_map(42u64, |input| {
        // Trigger teardown cut synchronously INSIDE map!
        let drained = consumer_opt.take().unwrap().drain();
        assert!(drained.control.is_empty());
        TrackedPayload::new(input, &live, &dropped, false)
    });
    // Contract: returns Ok(()), excludes mapped value from Drained, drops it with control lane.
    assert!(
        res.is_ok(),
        "send_map must return Ok(()) if teardown cuts during map"
    );
    drop(control);
    assert_eq!(
        live.load(Ordering::SeqCst),
        0,
        "mapped value leaked after teardown during send_map"
    );
    assert_eq!(*dropped.lock().unwrap(), vec![42]);
}

#[test]
fn mailbox_owner_drop_closes_admission_and_send_retained_reusable_after_cancel() {
    let Mailbox {
        control,
        owner,
        actor_ref,
        mut consumer,
    } = mailbox_channel::<u64, u64>(Config::new(2));
    let ref2 = owner.actor_ref();
    let wake = CountingWake::new();

    actor_ref.try_send(1).unwrap();
    ref2.try_send(2).unwrap();

    // Poll send_retained to Pending, then cancel, then pop 1, then re-send the SAME slot!
    let mut slot = Some(3u64);
    {
        let mut sf = Box::pin(actor_ref.send_retained(&mut slot));
        assert_eq!(poll_once(sf.as_mut(), &wake), Poll::Pending);
    }
    assert_eq!(slot, Some(3u64));

    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &wake),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 1
            }))
        );
    }
    {
        let mut sf = Box::pin(ref2.send_retained(&mut slot));
        assert_eq!(
            poll_once(sf.as_mut(), &wake),
            Poll::Ready(RetainedSend::Admitted)
        );
    }
    assert_eq!(slot, None);

    // Dropping owner directly (without calling close_admission) closes admission!
    // Ring is currently full ([2, 3]); register wait_for_capacity before dropping owner.
    let w_cap = CountingWake::new();
    let mut fc = Box::pin(actor_ref.wait_for_capacity());
    assert_eq!(poll_once(fc.as_mut(), &w_cap), Poll::Pending);

    drop(owner);
    assert!(
        w_cap.count() > 0,
        "dropping MailboxOwner must wake wait_for_capacity"
    );
    assert_eq!(
        poll_once(fc.as_mut(), &w_cap),
        Poll::Ready(Capacity::Closed)
    );

    // Consumer receives 2, 3, then UserLaneClosed, then None when control drops!
    for exp in [2u64, 3] {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &wake),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: exp
            }))
        );
    }
    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &wake),
            Poll::Ready(Some(Received::UserLaneClosed))
        );
    }
    drop(control);
    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(poll_once(rf.as_mut(), &wake), Poll::Ready(None));
    }
}

#[test]
fn high_and_normal_senders_share_single_user_lane_liveness() {
    let cfg = Config::new(2).with_high_lane(HighLane::new(NonZeroUsize::new(2).unwrap()));
    let Channel {
        control: _ctl,
        user,
        mut consumer,
    } = channel::<u64, u64>(cfg);
    let high = user.high().unwrap();
    let wake = CountingWake::new();

    // Dropping Normal sender while High sender is alive must NOT close user lanes!
    drop(user);
    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(poll_once(rf.as_mut(), &wake), Poll::Pending);
    }
    high.try_send(55).unwrap();
    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &wake),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::High,
                item: 55
            }))
        );
    }
    drop(high);
    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &wake),
            Poll::Ready(Some(Received::UserLaneClosed))
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn red_witness_tokio_real_deadlock_normal_parked_sender_under_high_flood() {
    // REAL TOKIO EXECUTOR REPRODUCER for RED_WITNESS #1 (High-flood variant!):
    // Normal ring cap=2, High ring cap=4 with HighLane::with_aging(1).
    // 1. Advance Normal head to 1 and refill Normal to full (items 1 and 2).
    // 2. Spawn a real Tokio task calling user.send(3).await -> parks on Normal ring!
    // 3. Consumer drains Normal 1 and 2 -> Normal ring is 0/2 EMPTY!
    // 4. A High producer keeps High non-empty so consumer.recv().await never parks.
    // Even with HighLane::with_aging(1), user.send(3).await deadlocks forever!
    let cfg = Config::new(2).with_high_lane(
        HighLane::new(NonZeroUsize::new(4).unwrap()).with_aging(NonZeroUsize::new(1).unwrap()),
    );
    let Channel {
        control: _ctl,
        user,
        mut consumer,
    } = channel::<u64, u64>(cfg);
    let high = user.high().unwrap();

    // Advance Normal head 0 -> 1 and refill to full.
    user.try_send(0).unwrap();
    user.try_send(1).unwrap();
    assert_eq!(
        consumer.recv().await,
        Some(Received::User {
            priority: UserPriority::Normal,
            item: 0
        })
    );
    user.try_send(2).unwrap();

    // Spawn parked Normal sender task and let it park.
    let send_task = tokio::spawn(async move { user.send(3).await });
    tokio::task::yield_now().await;

    // Drain Normal items 1 and 2 -> Normal ring is now 0/2 EMPTY.
    assert_eq!(
        consumer.recv().await,
        Some(Received::User {
            priority: UserPriority::Normal,
            item: 1
        })
    );
    assert_eq!(
        consumer.recv().await,
        Some(Received::User {
            priority: UserPriority::Normal,
            item: 2
        })
    );
    assert_eq!(consumer.occupancy().normal.depth(), 0);

    // Keep High populated while running consumer.recv().await -> must receive Normal(3) well before 100ms!
    let mut high_seq = 0u64;
    high.try_send(high_seq).unwrap();
    high_seq += 1;

    let outcome = tokio::time::timeout(Duration::from_millis(100), async {
        loop {
            match consumer.recv().await {
                Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 3,
                }) => return Ok::<(), ()>(()),
                Some(Received::User {
                    priority: UserPriority::High,
                    ..
                }) => {
                    high.try_send(high_seq).unwrap();
                    high_seq += 1;
                    tokio::task::yield_now().await;
                }
                other => panic!("unexpected recv: {other:?}"),
            }
        }
    })
    .await;

    send_task.abort();
    assert!(
        outcome.is_ok(),
        "RED_WITNESS (Tokio): parked Normal user.send(3) DEADLOCKED for >100ms on an EMPTY ring under High flood despite HighLane::with_aging(1) (served {high_seq} High items)!"
    );
}

#[test]
fn wait_for_capacity_and_async_sends_immediate_closed_and_available_states() {
    let wake = CountingWake::new();

    // 1. MailboxRef: Available immediately when non-full, Closed immediately after close_admission,
    //    and Closed immediately after consumer drop while owner is alive.
    {
        let Mailbox {
            control: _ctl,
            owner,
            actor_ref,
            consumer: _consumer,
        } = mailbox_channel::<u64, u64>(Config::new(2));
        {
            let mut f = Box::pin(actor_ref.wait_for_capacity());
            assert_eq!(
                poll_once(f.as_mut(), &wake),
                Poll::Ready(Capacity::Available)
            );
        }
        owner.close_admission();
        {
            let mut f = Box::pin(actor_ref.wait_for_capacity());
            assert_eq!(poll_once(f.as_mut(), &wake), Poll::Ready(Capacity::Closed));
        }
        {
            let mut f = Box::pin(actor_ref.send(42));
            match poll_once(f.as_mut(), &wake) {
                Poll::Ready(Err(UserClosed(v))) => assert_eq!(v, 42),
                other => panic!("expected Ready(Err(UserClosed(42))), got {other:?}"),
            }
        }
    }
    {
        let Mailbox {
            control: _ctl,
            owner: _owner,
            actor_ref,
            consumer,
        } = mailbox_channel::<u64, u64>(Config::new(2));
        drop(consumer);
        {
            let mut f = Box::pin(actor_ref.wait_for_capacity());
            assert_eq!(poll_once(f.as_mut(), &wake), Poll::Ready(Capacity::Closed));
        }
        {
            let mut f = Box::pin(actor_ref.send(43));
            match poll_once(f.as_mut(), &wake) {
                Poll::Ready(Err(UserClosed(v))) => assert_eq!(v, 43),
                other => panic!("expected Ready(Err(UserClosed(43))), got {other:?}"),
            }
        }
    }

    // 2. UserAnchor & UserSender immediate Closed states.
    {
        let Channel {
            control: _ctl,
            user,
            consumer: _consumer,
        } = channel::<u64, u64>(Config::new(2));
        let anchor = user.anchor();
        drop(user);
        {
            let mut f = Box::pin(anchor.send(51));
            match poll_once(f.as_mut(), &wake) {
                Poll::Ready(Err(UserClosed(v))) => assert_eq!(v, 51),
                other => panic!("expected Ready(Err(UserClosed(51))), got {other:?}"),
            }
        }
        match anchor.try_send(52) {
            Err(TrySendError::Closed(v)) => assert_eq!(v, 52),
            other => panic!("expected TrySendError::Closed(52), got {other:?}"),
        }
    }
    {
        let Channel {
            control: _ctl,
            user,
            consumer,
        } = channel::<u64, u64>(Config::new(2));
        let anchor = user.anchor();
        drop(consumer);
        {
            let mut f = Box::pin(user.send(61));
            match poll_once(f.as_mut(), &wake) {
                Poll::Ready(Err(UserClosed(v))) => assert_eq!(v, 61),
                other => panic!("expected Ready(Err(UserClosed(61))), got {other:?}"),
            }
        }
        {
            let mut f = Box::pin(anchor.send(62));
            match poll_once(f.as_mut(), &wake) {
                Poll::Ready(Err(UserClosed(v))) => assert_eq!(v, 62),
                other => panic!("expected Ready(Err(UserClosed(62))), got {other:?}"),
            }
        }
    }
}

#[test]
fn l6_dropped_woken_send_retained_passes_baton_and_preserves_slot() {
    let Mailbox {
        control: _ctl,
        owner: _owner,
        actor_ref,
        mut consumer,
    } = mailbox_channel::<u64, u64>(Config::new(2));

    actor_ref.try_send(1).unwrap();
    actor_ref.try_send(2).unwrap();

    let mut slot1 = Some(101u64);
    let mut slot2 = Some(102u64);
    let w1 = CountingWake::new();
    let w2 = CountingWake::new();
    let w_recv = CountingWake::new();

    {
        let mut f1 = Box::pin(actor_ref.send_retained(&mut slot1));
        let mut f2 = Box::pin(actor_ref.send_retained(&mut slot2));
        assert_eq!(poll_once(f1.as_mut(), &w1), Poll::Pending);
        assert_eq!(poll_once(f2.as_mut(), &w2), Poll::Pending);

        // Pop item 1 (head=0 -> wakes f1).
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &w_recv),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 1
                }))
            );
        }
        assert!(w1.count() > 0, "f1 must be woken on pop");
        // Drop f1 WITHOUT polling -> baton MUST pass to f2!
        drop(f1);
        assert!(
            w2.count() > 0,
            "LOST WAKEUP: dropping woken send_retained f1 failed to pass baton to f2"
        );
        assert_eq!(
            poll_once(f2.as_mut(), &w2),
            Poll::Ready(RetainedSend::Admitted)
        );
    }

    assert_eq!(
        slot1,
        Some(101),
        "cancelled send_retained must keep exact original payload"
    );
    assert_eq!(
        slot2, None,
        "admitted send_retained must take payload out of slot"
    );
    let drained = consumer.drain();
    assert_eq!(drained.normal, vec![2, 102]);
}

#[test]
fn control_send_map_reentrant_block_boundary_advance_preserves_fifo() {
    let Channel {
        control,
        user: _user,
        mut consumer,
    } = channel::<u64, u64>(Config::new(2));
    let wake = CountingWake::new();

    // While inside send_map's closure, enqueue 130 items across 3 blocks, then return mapped item.
    // Because send_map claims its ticket AFTER map returns, the mapped item must follow all 130!
    let ctl_clone = control.clone();
    control
        .send_map(999u64, move |v| {
            for i in 0..130u64 {
                ctl_clone.send(i).unwrap();
            }
            v
        })
        .unwrap();

    for i in 0..130u64 {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(i)))
        );
    }
    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &wake),
            Poll::Ready(Some(Received::Control(999)))
        );
    }
    assert_eq!(consumer.occupancy().control_depth, 0);
}

// ============================================================================
// 7. Mutation-Hardening Tests (Teardown Drops, Capacity Closure, High Anchor,
//    Cross-Lane Teardown Linearizability, Multi-Block Control Reclamation)
// ============================================================================

#[test]
fn control_lane_drop_without_drain_exact_boundary_counts_no_leaks() {
    let wake = CountingWake::new();
    for (total, consume) in [
        (0u64, 0u64),
        (1, 0),
        (1, 1),
        (63, 0),
        (64, 0),
        (64, 64),
        (65, 0),
        (65, 1),
        (65, 64),
        (127, 63),
        (128, 0),
        (128, 64),
        (129, 65),
        (200, 70),
    ] {
        let Channel {
            control,
            user: _user,
            mut consumer,
        } = channel::<TrackedPayload, u64>(Config::new(2));
        let live = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(Mutex::new(Vec::new()));

        for i in 0..total {
            control
                .send(TrackedPayload::new(i, &live, &dropped, false))
                .unwrap();
        }
        for expected_id in 0..consume {
            let mut rf = Box::pin(consumer.recv());
            match poll_once(rf.as_mut(), &wake) {
                Poll::Ready(Some(Received::Control(p))) => assert_eq!(p.id, expected_id),
                other => panic!(
                    "total={total}, consume={consume}: expected Control({expected_id}), got {other:?}"
                ),
            }
        }
        assert_eq!(
            live.load(Ordering::SeqCst),
            (total - consume) as usize,
            "consumed items must drop immediately before teardown (total={total}, consume={consume})"
        );

        // Drop consumer directly WITHOUT drain(), then drop control sender!
        drop(consumer);
        drop(control);

        assert_eq!(
            live.load(Ordering::SeqCst),
            0,
            "leaked control payloads on drop without drain (total={total}, consume={consume})"
        );
        let mut ids = dropped.lock().unwrap().clone();
        ids.sort_unstable();
        let expected: Vec<u64> = (0..total).collect();
        assert_eq!(
            ids, expected,
            "missing or double drop on control teardown (total={total}, consume={consume})"
        );
    }
}

#[test]
fn mailbox_wait_for_capacity_closed_under_full_ring_and_live_permit_edge_cases() {
    let wake = CountingWake::new();

    // Case A: Ring FULL, owner ALIVE, drop(consumer) (no drain) -> both parked and fresh wait_for_capacity see Closed!
    {
        let Mailbox {
            control: _ctl,
            owner: _owner,
            actor_ref,
            consumer,
        } = mailbox_channel::<u64, u64>(Config::new(2));
        actor_ref.try_send(1).unwrap();
        actor_ref.try_send(2).unwrap();

        let w_parked = CountingWake::new();
        let mut f_parked = Box::pin(actor_ref.wait_for_capacity());
        assert_eq!(poll_once(f_parked.as_mut(), &w_parked), Poll::Pending);

        drop(consumer);
        assert!(
            w_parked.count() > 0,
            "Consumer::drop must wake parked wait_for_capacity"
        );
        assert_eq!(
            poll_once(f_parked.as_mut(), &w_parked),
            Poll::Ready(Capacity::Closed)
        );

        let mut f_fresh = Box::pin(actor_ref.wait_for_capacity());
        assert_eq!(
            poll_once(f_fresh.as_mut(), &wake),
            Poll::Ready(Capacity::Closed)
        );
    }

    // Case B: Ring FULL, a parked send holds a live pre-close admission permit (lanes not yet closed),
    // owner closes admission while consumer is alive -> fresh wait_for_capacity MUST see Closed!
    {
        let Mailbox {
            control: _ctl,
            owner,
            actor_ref,
            consumer: _consumer,
        } = mailbox_channel::<u64, u64>(Config::new(2));
        actor_ref.try_send(1).unwrap();
        actor_ref.try_send(2).unwrap();

        let w_send = CountingWake::new();
        let mut f_send = Box::pin(actor_ref.send(3));
        assert_pending(poll_once(f_send.as_mut(), &w_send));

        owner.close_admission();
        let mut f_cap = Box::pin(actor_ref.wait_for_capacity());
        assert_eq!(
            poll_once(f_cap.as_mut(), &wake),
            Poll::Ready(Capacity::Closed)
        );
        drop(f_send);
    }

    // Case C: Ring FULL on High lane, owner ALIVE, drop(consumer) -> High wait_for_capacity sees Closed!
    {
        let Mailbox {
            control: _ctl,
            owner: _owner,
            actor_ref,
            consumer,
        } = mailbox_channel::<u64, u64>(
            Config::new(2).with_high_lane(HighLane::new(NonZeroUsize::new(2).unwrap())),
        );
        let high_ref = actor_ref.high().unwrap();
        high_ref.try_send(10).unwrap();
        high_ref.try_send(20).unwrap();

        let w_parked = CountingWake::new();
        let mut f_parked = Box::pin(high_ref.wait_for_capacity());
        assert_eq!(poll_once(f_parked.as_mut(), &w_parked), Poll::Pending);

        drop(consumer);
        assert!(w_parked.count() > 0);
        assert_eq!(
            poll_once(f_parked.as_mut(), &w_parked),
            Poll::Ready(Capacity::Closed)
        );

        let mut f_fresh = Box::pin(high_ref.wait_for_capacity());
        assert_eq!(
            poll_once(f_fresh.as_mut(), &wake),
            Poll::Ready(Capacity::Closed)
        );
    }

    // Case D: Ring FULL, BOTH wait_for_capacity AND a send (holding a live pre-close permit)
    // are parked BEFORE owner.close_admission() -> close_admission MUST wake wait_for_capacity
    // and return Ready(Capacity::Closed) even while the parked send still holds lanes.senders > 0!
    {
        let Mailbox {
            control: _ctl,
            owner,
            actor_ref,
            consumer: _consumer,
        } = mailbox_channel::<u64, u64>(Config::new(2));
        actor_ref.try_send(1).unwrap();
        actor_ref.try_send(2).unwrap();

        let w_send = CountingWake::new();
        let w_cap = CountingWake::new();
        let mut f_send = Box::pin(actor_ref.send(3));
        let mut f_cap = Box::pin(actor_ref.wait_for_capacity());
        assert_pending(poll_once(f_send.as_mut(), &w_send));
        assert_eq!(poll_once(f_cap.as_mut(), &w_cap), Poll::Pending);

        owner.close_admission();
        assert!(
            w_cap.count() > 0,
            "close_admission must wake parked wait_for_capacity even with in-flight send"
        );
        assert_eq!(
            poll_once(f_cap.as_mut(), &w_cap),
            Poll::Ready(Capacity::Closed)
        );
        drop(f_send);
    }
}

#[test]
fn user_anchor_concurrent_upgrade_contention_never_resurrects_or_corrupts() {
    for _round in 0..16 {
        let Channel {
            control: _ctl,
            user,
            mut consumer,
        } = channel::<u64, u64>(Config::new(8));
        let anchor = user.anchor();
        let barrier = Arc::new(Barrier::new(5));

        let mut handles = Vec::new();
        for _ in 0..4 {
            let a = anchor.clone();
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                let mut upgrades = 0usize;
                for _ in 0..500 {
                    if let Some(s) = a.upgrade() {
                        upgrades += 1;
                        drop(s);
                    }
                }
                upgrades
            }));
        }

        barrier.wait();
        for _ in 0..50 {
            let c = user.clone();
            drop(c);
        }
        drop(user);

        for h in handles {
            let _ = h.join().unwrap();
        }
        assert!(
            anchor.upgrade().is_none(),
            "closed lane must never resurrect"
        );
        let wake = CountingWake::new();
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &wake),
            Poll::Ready(Some(Received::UserLaneClosed))
        );
    }
}

#[test]
fn user_anchor_high_upgrade_preserves_priority_and_delivers_on_high_lane() {
    let cfg = Config::new(2).with_high_lane(HighLane::new(NonZeroUsize::new(2).unwrap()));
    let Channel {
        control: _ctl,
        user,
        mut consumer,
    } = channel::<u64, u64>(cfg);
    let wake = CountingWake::new();

    let norm_anchor = user.anchor();
    let high_anchor = norm_anchor.high().expect("high lane provisioned");
    assert_eq!(norm_anchor.priority(), UserPriority::Normal);
    assert_eq!(high_anchor.priority(), UserPriority::High);
    assert_eq!(high_anchor.high().unwrap().priority(), UserPriority::High);
    assert_eq!(
        user.high().unwrap().high().unwrap().priority(),
        UserPriority::High
    );

    let upgraded_norm = norm_anchor.upgrade().expect("channel open");
    let upgraded_high = high_anchor.upgrade().expect("channel open");
    assert_eq!(upgraded_norm.priority(), UserPriority::Normal);
    assert_eq!(upgraded_high.priority(), UserPriority::High);

    upgraded_norm.try_send(10).unwrap();
    upgraded_high.try_send(20).unwrap();
    drop(upgraded_norm);
    drop(upgraded_high);
    drop(user);

    // High must be served before Normal, followed by UserLaneClosed!
    for expected in [
        Received::User {
            priority: UserPriority::High,
            item: 20,
        },
        Received::User {
            priority: UserPriority::Normal,
            item: 10,
        },
        Received::UserLaneClosed,
    ] {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(poll_once(rf.as_mut(), &wake), Poll::Ready(Some(expected)));
    }
    assert!(norm_anchor.upgrade().is_none());
    assert!(high_anchor.upgrade().is_none());
}

#[test]
fn cross_lane_teardown_cut_linearizability_closed_implies_closed_on_other_lanes() {
    // Once ANY lane returns Closed due to consumer teardown, every other lane MUST
    // already be past the teardown cut and never subsequently return Ok(())!
    for round in 0..64u64 {
        let cfg = Config::new(8).with_high_lane(HighLane::new(NonZeroUsize::new(8).unwrap()));
        let Channel {
            control,
            user,
            consumer,
        } = channel::<u64, u64>(cfg);
        let high = user.high().unwrap();

        let barrier = Arc::new(Barrier::new(4));
        let saw_closed = Arc::new(AtomicBool::new(false));
        let violation = Arc::new(AtomicBool::new(false));

        let t_norm = {
            let b = Arc::clone(&barrier);
            let sc = Arc::clone(&saw_closed);
            let v = Arc::clone(&violation);
            let u = user.clone();
            thread::spawn(move || {
                b.wait();
                for i in 0..2000u64 {
                    let already_closed = sc.load(Ordering::Acquire);
                    match u.try_send(i) {
                        Ok(()) => {
                            if already_closed {
                                v.store(true, Ordering::SeqCst);
                                break;
                            }
                        }
                        Err(TrySendError::Full(_)) => thread::yield_now(),
                        Err(TrySendError::Closed(_)) => {
                            sc.store(true, Ordering::Release);
                            break;
                        }
                    }
                }
            })
        };

        let t_high = {
            let b = Arc::clone(&barrier);
            let sc = Arc::clone(&saw_closed);
            let v = Arc::clone(&violation);
            let h = high.clone();
            thread::spawn(move || {
                b.wait();
                for i in 0..2000u64 {
                    let already_closed = sc.load(Ordering::Acquire);
                    match h.try_send(i) {
                        Ok(()) => {
                            if already_closed {
                                v.store(true, Ordering::SeqCst);
                                break;
                            }
                        }
                        Err(TrySendError::Full(_)) => thread::yield_now(),
                        Err(TrySendError::Closed(_)) => {
                            sc.store(true, Ordering::Release);
                            break;
                        }
                    }
                }
            })
        };

        let t_ctl = {
            let b = Arc::clone(&barrier);
            let sc = Arc::clone(&saw_closed);
            let v = Arc::clone(&violation);
            let c = control.clone();
            thread::spawn(move || {
                b.wait();
                for i in 0..2000u64 {
                    let already_closed = sc.load(Ordering::Acquire);
                    match c.send(i) {
                        Ok(()) => {
                            if already_closed {
                                v.store(true, Ordering::SeqCst);
                                break;
                            }
                        }
                        Err(ControlClosed(_)) => {
                            sc.store(true, Ordering::Release);
                            break;
                        }
                    }
                }
            })
        };

        barrier.wait();
        if round % 2 == 0 {
            let _ = consumer.drain();
        } else {
            drop(consumer);
        }

        t_norm.join().unwrap();
        t_high.join().unwrap();
        t_ctl.join().unwrap();
        assert!(
            !violation.load(Ordering::SeqCst),
            "round {round}: cross-lane teardown linearizability violated (send returned Ok after sibling lane observed Closed)!"
        );
    }
}

#[test]
fn control_lane_multi_block_reclaim_stress_across_16_blocks() {
    let Channel {
        control,
        user: _user,
        mut consumer,
    } = channel::<TrackedPayload, u64>(Config::new(2));
    let live = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(Mutex::new(Vec::new()));
    let wake = CountingWake::new();

    // Send & consume 16 full 64-slot blocks in rolling waves so block reclamation runs repeatedly.
    let mut sent = 0u64;
    let mut recvd = 0u64;
    for _wave in 0..16 {
        for _ in 0..64 {
            control
                .send(TrackedPayload::new(sent, &live, &dropped, false))
                .unwrap();
            sent += 1;
        }
        for _ in 0..64 {
            let mut rf = Box::pin(consumer.recv());
            match poll_once(rf.as_mut(), &wake) {
                Poll::Ready(Some(Received::Control(p))) => {
                    assert_eq!(p.id, recvd);
                    recvd += 1;
                }
                other => panic!("expected Control({recvd}), got {other:?}"),
            }
        }
        assert_eq!(live.load(Ordering::SeqCst), 0);
        assert_eq!(consumer.occupancy().control_depth, 0);
    }

    // Concurrent multi-producer wave across 8 blocks while consumer drains continuously.
    let c1 = control.clone();
    let c2 = control.clone();
    let l1 = Arc::clone(&live);
    let l2 = Arc::clone(&live);
    let d1 = Arc::clone(&dropped);
    let d2 = Arc::clone(&dropped);
    let base = sent;
    let t1 = thread::spawn(move || {
        for i in 0..256u64 {
            c1.send(TrackedPayload::new(base + i * 2, &l1, &d1, false))
                .unwrap();
        }
    });
    let t2 = thread::spawn(move || {
        for i in 0..256u64 {
            c2.send(TrackedPayload::new(base + i * 2 + 1, &l2, &d2, false))
                .unwrap();
        }
    });

    let mut got = 0usize;
    while got < 512 {
        let mut rf = Box::pin(consumer.recv());
        match poll_once(rf.as_mut(), &wake) {
            Poll::Ready(Some(Received::Control(_))) => got += 1,
            Poll::Pending => thread::yield_now(),
            other => panic!("unexpected recv during multi-block stress: {other:?}"),
        }
    }
    t1.join().unwrap();
    t2.join().unwrap();
    assert_eq!(live.load(Ordering::SeqCst), 0);
    assert_eq!(consumer.occupancy().control_depth, 0);
}

// ============================================================================
// 8. Loop 2 Adversarial Re-Attack on Blue Team Fixes
// ============================================================================

#[test]
fn red_witness_loop2_full_to_nonfull_cap4_head1_pop1_must_wake_parked_send() {
    // LOOP-2 CRITICAL LIVENESS ATTACK (Normal & High rings):
    // 1. Open channel with cap = 4 (both Normal and High).
    // 2. Fill at head = 0, tail = 4 (items 0..4), pop 1 (head = 0 -> 1), push 1 (tail = 5 -> FULL 4/4 at head = 1).
    // 3. Park a sender on send(5) -> Poll::Pending (waiting for 1 free slot).
    // 4. Consumer pops 1 item (head = 1 -> 2), so ring transitions FULL (4/4) -> NON-FULL (3/4, 1 free slot!).
    // 5. Consumer waits for send(5) before calling recv() again (standard bounded-channel handoff).
    // At head = 1: `1 % 8 != 0` AND `is_published(2) == true` (items 2, 3, 4 remain queued!).
    // A parked send MUST receive a Waker::wake() when a full ring gains free capacity!
    for priority in [UserPriority::Normal, UserPriority::High] {
        let cfg = Config::new(4).with_high_lane(HighLane::new(NonZeroUsize::new(4).unwrap()));
        let Channel {
            control: _ctl,
            user,
            mut consumer,
        } = channel::<u64, u64>(cfg);
        let sender = match priority {
            UserPriority::Normal => user.clone(),
            UserPriority::High => user.high().unwrap(),
        };
        let recv_w = CountingWake::new();

        for i in 0..4u64 {
            sender.try_send(i).unwrap();
        }
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &recv_w),
                Poll::Ready(Some(Received::User { priority, item: 0 }))
            );
        }
        sender.try_send(4).unwrap();

        // Park sender on full 4/4 ring at head = 1.
        let send_w = CountingWake::new();
        let mut send_fut = Box::pin(sender.send(5));
        assert_pending(poll_once(send_fut.as_mut(), &send_w));
        send_w.reset();

        // Consumer pops 1 item (head = 1 -> 2): ring is now 3/4 (1 free slot!).
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &recv_w),
                Poll::Ready(Some(Received::User { priority, item: 1 }))
            );
        }

        assert!(
            send_w.count() > 0,
            "RED_WITNESS (Loop 2, {priority:?}): parked send(5) received ZERO wakes when full cap=4 ring transitioned 4/4 -> 3/4 at head=1 (is_published(2)==true, 1%8!=0)!"
        );
        match poll_once(send_fut.as_mut(), &send_w) {
            Poll::Ready(Ok(())) => {}
            other => {
                panic!(
                    "expected parked send(5) to succeed after 4/4 -> 3/4 transition ({priority:?}), got {other:?}"
                )
            }
        }
    }
}

#[test]
fn red_witness_loop2_two_parked_senders_cap4_pop2_both_must_complete_without_drain() {
    // Strengthened Loop-2 check: even if a fix only woke on the single 4/4 -> 3/4 edge,
    // popping TWO items (4/4 -> 2/4, 2 free slots!) with TWO parked senders (P1, P2)
    // MUST wake both so both P1 and P2 can complete without requiring consumer to drain further!
    let Channel {
        control: _ctl,
        user,
        mut consumer,
    } = channel::<u64, u64>(Config::new(4));
    let recv_w = CountingWake::new();

    for i in 0..4u64 {
        user.try_send(i).unwrap();
    }
    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &recv_w),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 0,
            }))
        );
    }
    user.try_send(4).unwrap();

    let w1 = CountingWake::new();
    let w2 = CountingWake::new();
    let mut f1 = Box::pin(user.send(5));
    let mut f2 = Box::pin(user.send(6));
    assert_pending(poll_once(f1.as_mut(), &w1));
    assert_pending(poll_once(f2.as_mut(), &w2));
    w1.reset();
    w2.reset();

    // Pop 2 items (head = 1 -> 3): ring now has 2 free slots (depth 2/4).
    for exp in [1u64, 2u64] {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &recv_w),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: exp,
            }))
        );
    }
    assert_eq!(consumer.occupancy().normal.depth(), 2);

    assert!(
        w1.count() > 0 && w2.count() > 0,
        "RED_WITNESS (Loop 2): after 2 pops opened 2 free slots (4/4 -> 2/4 at head=1..3), both parked senders must wake! w1={}, w2={}",
        w1.count(),
        w2.count()
    );
    match poll_once(f1.as_mut(), &w1) {
        Poll::Ready(Ok(())) => {}
        other => panic!("expected f1 to complete, got {other:?}"),
    }
    match poll_once(f2.as_mut(), &w2) {
        Poll::Ready(Ok(())) => {}
        other => panic!("expected f2 to complete, got {other:?}"),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn red_witness_loop2_tokio_cap4_full_to_nonfull_handoff_deadlock() {
    // Real Tokio reproducer for the Loop-2 full (4/4) -> non-full (3/4) lost wakeup:
    // Producer task awaits `user.send(5)` and then signals `control.send(999)`.
    // Consumer pops 1 item from full cap=4 ring at head=1 (freeing 1 slot -> depth 3/4!),
    // then awaits `consumer.recv_control()` for the producer's completion signal.
    let Channel {
        control,
        user,
        mut consumer,
    } = channel::<u64, u64>(Config::new(4));

    for i in 0..4u64 {
        user.try_send(i).unwrap();
    }
    assert_eq!(
        consumer.recv().await,
        Some(Received::User {
            priority: UserPriority::Normal,
            item: 0
        })
    );
    user.try_send(4).unwrap();

    let producer = tokio::spawn(async move {
        user.send(5)
            .await
            .expect("send(5) must succeed once slot opens");
        control.send(999).expect("control ack");
    });
    tokio::task::yield_now().await;

    // Pop 1 item (head = 1 -> 2): ring is now 3/4 (1 free slot available!).
    assert_eq!(
        consumer.recv().await,
        Some(Received::User {
            priority: UserPriority::Normal,
            item: 1
        })
    );
    assert_eq!(consumer.occupancy().normal.depth(), 3);

    let ack = tokio::time::timeout(Duration::from_millis(100), consumer.recv_control()).await;
    producer.abort();
    assert_eq!(
        ack.ok().flatten(),
        Some(999),
        "RED_WITNESS (Loop 2 Tokio): bounded-channel handoff DEADLOCKED for >100ms after full cap=4 ring freed 1 slot (depth 3/4 at head=1)!"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn loop2_multi_parked_sender_cascade_cap1_cap2_cap3_under_high_and_control_flood() {
    // Park 4 and 8 concurrent Normal senders on cap=1 (eff 2), cap=2 (eff 2), cap=3 (eff 4)
    // while continuous High + Control floods keep Consumer::recv busy (never parking!).
    for (req_cap, num_parked) in [(1usize, 4u64), (2, 4), (2, 8), (3, 8)] {
        let cfg = Config::new(req_cap)
            .with_control_aging(NonZeroUsize::new(1).unwrap())
            .with_high_lane(
                HighLane::new(NonZeroUsize::new(4).unwrap())
                    .with_aging(NonZeroUsize::new(1).unwrap()),
            );
        let Channel {
            control,
            user,
            mut consumer,
        } = channel::<u64, u64>(cfg);
        let high = user.high().unwrap();
        let eff_cap = user.occupancy().capacity() as u64;

        // Advance Normal head 0 -> 1 and refill to full so we start off the % 8 boundary!
        for i in 0..eff_cap {
            user.try_send(i).unwrap();
        }
        assert_eq!(
            consumer.recv().await,
            Some(Received::User {
                priority: UserPriority::Normal,
                item: 0
            })
        );
        user.try_send(eff_cap).unwrap();

        // Spawn `num_parked` concurrent Normal senders that all park on the full ring.
        let mut tasks = Vec::new();
        for k in 0..num_parked {
            let u = user.clone();
            let id = 100 + k;
            tasks.push(tokio::spawn(async move { u.send(id).await.unwrap() }));
        }
        // Let every spawned sender poll and park on send_notify.
        for _ in 0..num_parked * 2 {
            tokio::task::yield_now().await;
        }

        // Seed continuous Control + High floods so consumer.recv() NEVER parks!
        let mut ctl_seq = 0u64;
        let mut high_seq = 0u64;
        control.send(ctl_seq).unwrap();
        ctl_seq += 1;
        high.try_send(high_seq).unwrap();
        high_seq += 1;

        let expected_normal_total = (eff_cap as usize) + (num_parked as usize);
        let mut got_normal = Vec::new();

        let res = tokio::time::timeout(Duration::from_millis(500), async {
            while got_normal.len() < expected_normal_total {
                match consumer.recv().await {
                    Some(Received::User {
                        priority: UserPriority::Normal,
                        item,
                    }) => {
                        got_normal.push(item);
                        tokio::task::yield_now().await;
                    }
                    Some(Received::User {
                        priority: UserPriority::High,
                        ..
                    }) => {
                        high.try_send(high_seq).unwrap();
                        high_seq += 1;
                        tokio::task::yield_now().await;
                    }
                    Some(Received::Control(_)) => {
                        control.send(ctl_seq).unwrap();
                        ctl_seq += 1;
                        tokio::task::yield_now().await;
                    }
                    other => panic!("unexpected recv: {other:?}"),
                }
            }
        })
        .await;

        for t in &tasks {
            assert!(
                res.is_ok(),
                "cap={req_cap} num_parked={num_parked}: parked sender cascade timed out! got_normal={got_normal:?}"
            );
            let _ = t;
        }
        for t in tasks {
            t.await.unwrap();
        }
        got_normal.sort_unstable();
        let mut expected: Vec<u64> = (1..=eff_cap).chain(100..100 + num_parked).collect();
        expected.sort_unstable();
        assert_eq!(got_normal, expected);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn loop2_oscillating_cap4_occupancy_never_starves_parked_sender() {
    // Cap = 4, head = 1, ring full (4/4), P1 parked on user.send(9999).
    // Oscillate ring occupancy between len=2 and len=4 across head = 1..7 (so ring NEVER
    // becomes empty -> is_published(head+1) stays true!) while High flood prevents parking.
    // Once head advances past 8, P1 MUST wake and succeed (never starved forever)!
    let cfg = Config::new(4).with_high_lane(
        HighLane::new(NonZeroUsize::new(4).unwrap()).with_aging(NonZeroUsize::new(1).unwrap()),
    );
    let Channel {
        control: _ctl,
        user,
        mut consumer,
    } = channel::<u64, u64>(cfg);
    let high = user.high().unwrap();

    // Advance head 0 -> 1 and refill to 4/4.
    for i in 0..4u64 {
        user.try_send(i).unwrap();
    }
    assert_eq!(
        consumer.recv().await,
        Some(Received::User {
            priority: UserPriority::Normal,
            item: 0
        })
    );
    user.try_send(4).unwrap();

    // Park P1 on send(9999).
    let u_parked = user.clone();
    let p1 = tokio::spawn(async move { u_parked.send(9999).await.unwrap() });
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    // Keep High populated so consumer never parks, and oscillate Normal between 2 and 4
    // for 7 Normal pops (head = 1..=7) before letting P1's wake at head=8 claim its slot!
    let mut high_seq = 0u64;
    let mut osc_seq = 500u64;
    let mut normal_pops = 0usize;
    let mut saw_9999 = false;
    high.try_send(high_seq).unwrap();
    high_seq += 1;

    let res = tokio::time::timeout(Duration::from_millis(500), async {
        while !saw_9999 {
            match consumer.recv().await {
                Some(Received::User {
                    priority: UserPriority::Normal,
                    item,
                }) => {
                    normal_pops += 1;
                    if item == 9999 {
                        saw_9999 = true;
                        break;
                    }
                    // For pops 1..=6 (head=1..=6), keep ring hovering between 2 and 4 (never empty!).
                    // Stop hogging after pop 6 so when head=8 wakes P1, P1 can take the open slot!
                    if normal_pops <= 6 && consumer.occupancy().normal.depth() <= 2 {
                        let _ = user.try_send(osc_seq);
                        osc_seq += 1;
                        let _ = user.try_send(osc_seq);
                        osc_seq += 1;
                    }
                    tokio::task::yield_now().await;
                }
                Some(Received::User {
                    priority: UserPriority::High,
                    ..
                }) => {
                    high.try_send(high_seq).unwrap();
                    high_seq += 1;
                    tokio::task::yield_now().await;
                }
                other => panic!("unexpected recv: {other:?}"),
            }
        }
    })
    .await;

    assert!(
        res.is_ok() && saw_9999,
        "oscillating cap=4 starved parked P1 (normal_pops={normal_pops})"
    );
    p1.await.unwrap();
}

#[test]
fn loop2_drop_panic_boundary_slot_zero_ring_wraparound_and_cblock_63_64() {
    let wake = CountingWake::new();

    // Case A: Single-item panic (index 0) and slot-0 panic in multi-item Control, High, Normal.
    for (total, panic_at) in [(1u64, 0u64), (70, 0), (130, 63), (130, 64), (130, 129)] {
        let Channel {
            control,
            user: _user,
            consumer,
        } = channel::<TrackedPayload, u64>(Config::new(2));
        let live = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(Mutex::new(Vec::new()));
        for i in 0..total {
            control
                .send(TrackedPayload::new(i, &live, &dropped, i == panic_at))
                .unwrap();
        }
        drop(consumer);
        let res = catch_unwind(AssertUnwindSafe(move || drop(control)));
        assert!(
            res.is_err(),
            "Control total={total} panic_at={panic_at} must panic"
        );
        assert_eq!(
            live.load(Ordering::SeqCst),
            0,
            "Control leak at total={total} panic_at={panic_at}"
        );
        let mut ids = dropped.lock().unwrap().clone();
        ids.sort_unstable();
        let expected: Vec<u64> = (0..total).collect();
        assert_eq!(
            ids, expected,
            "Control missing/double drop at total={total} panic_at={panic_at}"
        );
    }

    // Case B: ControlLane::drop with partial consumption landing right on block boundary 63 and 64!
    for (consume, panic_at) in [(63u64, 63u64), (64, 64), (63, 64), (64, 127), (64, 128)] {
        let Channel {
            control,
            user: _user,
            mut consumer,
        } = channel::<TrackedPayload, u64>(Config::new(2));
        let live = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(Mutex::new(Vec::new()));
        let total = 132u64;
        for i in 0..total {
            control
                .send(TrackedPayload::new(i, &live, &dropped, i == panic_at))
                .unwrap();
        }
        for exp in 0..consume {
            let mut rf = Box::pin(consumer.recv());
            match poll_once(rf.as_mut(), &wake) {
                Poll::Ready(Some(Received::Control(p))) => assert_eq!(p.id, exp),
                other => panic!("expected Control({exp}), got {other:?}"),
            }
        }
        drop(consumer);
        let res = catch_unwind(AssertUnwindSafe(move || drop(control)));
        assert!(
            res.is_err(),
            "Control consume={consume} panic_at={panic_at} must panic"
        );
        assert_eq!(
            live.load(Ordering::SeqCst),
            0,
            "Control leak at consume={consume} panic_at={panic_at}"
        );
        let mut ids = dropped.lock().unwrap().clone();
        ids.sort_unstable();
        let expected: Vec<u64> = (0..total).collect();
        assert_eq!(
            ids, expected,
            "Control missing/double drop at consume={consume} panic_at={panic_at}"
        );
    }

    // Case C: Ring::drop boundary panics — index 0, single item, and wrap-around (cap-1 -> 0) on BOTH Normal & High!
    for priority in [UserPriority::Normal, UserPriority::High] {
        // Subcase C1: Single item at index 0, and 4 items starting at head=0 with panic on 0 or 3.
        for (count, panic_at) in [(1u64, 0u64), (4, 0), (4, 3)] {
            let cfg = Config::new(4).with_high_lane(HighLane::new(NonZeroUsize::new(4).unwrap()));
            let Channel {
                control: _ctl,
                user,
                consumer,
            } = channel::<u64, TrackedPayload>(cfg);
            let high = user.high().unwrap();
            let sender = match priority {
                UserPriority::Normal => user.clone(),
                UserPriority::High => high.clone(),
            };
            let live = Arc::new(AtomicUsize::new(0));
            let dropped = Arc::new(Mutex::new(Vec::new()));
            for i in 0..count {
                sender
                    .try_send(TrackedPayload::new(i, &live, &dropped, i == panic_at))
                    .unwrap();
            }
            drop(consumer);
            drop(sender);
            drop(high);
            let res = catch_unwind(AssertUnwindSafe(move || drop(user)));
            assert!(
                res.is_err(),
                "Ring {priority:?} count={count} panic_at={panic_at} must panic"
            );
            assert_eq!(
                live.load(Ordering::SeqCst),
                0,
                "Ring {priority:?} leak at count={count} panic_at={panic_at}"
            );
            let mut ids = dropped.lock().unwrap().clone();
            ids.sort_unstable();
            let expected: Vec<u64> = (0..count).collect();
            assert_eq!(
                ids, expected,
                "Ring {priority:?} missing/double drop at count={count} panic_at={panic_at}"
            );
        }

        // Subcase C2: Wrap-around! Advance head from 0 -> 3 on cap=4 ring, then enqueue 4 items
        // occupying physical slots [3, 0, 1, 2]. Panic on logical offsets 0 (slot 3), 1 (slot 0), 2 (slot 1), 3 (slot 2)!
        for panic_offset in 0..4u64 {
            let cfg = Config::new(4).with_high_lane(HighLane::new(NonZeroUsize::new(4).unwrap()));
            let Channel {
                control: _ctl,
                user,
                mut consumer,
            } = channel::<u64, TrackedPayload>(cfg);
            let high = user.high().unwrap();
            let sender = match priority {
                UserPriority::Normal => user.clone(),
                UserPriority::High => high.clone(),
            };
            let live = Arc::new(AtomicUsize::new(0));
            let dropped = Arc::new(Mutex::new(Vec::new()));

            // Advance head to 3 (cap - 1).
            for i in 0..3u64 {
                sender
                    .try_send(TrackedPayload::new(i, &live, &dropped, false))
                    .unwrap();
                let mut rf = Box::pin(consumer.recv());
                match poll_once(rf.as_mut(), &wake) {
                    Poll::Ready(Some(Received::User { priority: p, item })) => {
                        assert_eq!(p, priority);
                        assert_eq!(item.id, i);
                    }
                    other => panic!("expected wraparound warmup item {i}, got {other:?}"),
                }
            }
            assert_eq!(live.load(Ordering::SeqCst), 0);

            // Fill physical slots [3, 0, 1, 2] with logical ids 10..14.
            for offset in 0..4u64 {
                sender
                    .try_send(TrackedPayload::new(
                        10 + offset,
                        &live,
                        &dropped,
                        offset == panic_offset,
                    ))
                    .unwrap();
            }
            drop(consumer);
            drop(sender);
            drop(high);
            let res = catch_unwind(AssertUnwindSafe(move || drop(user)));
            assert!(
                res.is_err(),
                "Ring wraparound {priority:?} panic_offset={panic_offset} must panic"
            );
            assert_eq!(
                live.load(Ordering::SeqCst),
                0,
                "Ring wraparound {priority:?} leaked at panic_offset={panic_offset}"
            );
            let mut ids = dropped.lock().unwrap().clone();
            ids.sort_unstable();
            let expected: Vec<u64> = (0..3).chain(10..14).collect();
            assert_eq!(
                ids, expected,
                "Ring wraparound {priority:?} missing/double drop at panic_offset={panic_offset}"
            );
        }
    }
}

// ============================================================================
// 9. Loop 3 Adversarial Re-Attack on ParkedSender RAII Guard & Teardown Cut
// ============================================================================

#[test]
fn loop3_parked_sender_cancel_never_breaks_sibling_or_underflows_normal_and_high() {
    for priority in [UserPriority::Normal, UserPriority::High] {
        let cfg = Config::new(4).with_high_lane(HighLane::new(NonZeroUsize::new(4).unwrap()));
        let Channel {
            control: _ctl,
            user,
            mut consumer,
        } = channel::<u64, u64>(cfg);
        let sender = match priority {
            UserPriority::Normal => user.clone(),
            UserPriority::High => user.high().unwrap(),
        };
        let anchor = sender.anchor();
        let recv_w = CountingWake::new();

        // Advance head 0 -> 1 and refill to 4/4 (off the % 8 boundary).
        for i in 0..4u64 {
            sender.try_send(i).unwrap();
        }
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &recv_w),
                Poll::Ready(Some(Received::User { priority, item: 0 }))
            );
        }
        sender.try_send(4).unwrap();

        // Drop an unpolled send future (never parked -> must not touch parked_senders).
        drop(sender.send(999));

        // Park f1 (UserSender) and f2 (UserAnchor) behind it on full 4/4 ring at head=1.
        let w1 = CountingWake::new();
        let w2 = CountingWake::new();
        let mut f1 = Box::pin(sender.send(101));
        let mut f2 = Box::pin(anchor.send(102));
        assert_pending(poll_once(f1.as_mut(), &w1));
        assert_pending(poll_once(f2.as_mut(), &w2));
        w1.reset();
        w2.reset();

        // Cancel f1 BEFORE any pop -> parked_senders must decrement 2 -> 1 (NOT 0!).
        drop(f1);

        // Pop 1 item (head = 1 -> 2, ring is 3/4, is_published(2) == true, 1 % 8 != 0).
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &recv_w),
                Poll::Ready(Some(Received::User { priority, item: 1 }))
            );
        }
        assert!(
            w2.count() > 0,
            "RED_WITNESS (Loop 3, {priority:?}): cancelling f1 broke parked_senders wakeup for sibling f2!"
        );
        match poll_once(f2.as_mut(), &w2) {
            Poll::Ready(Ok(())) => {}
            other => {
                panic!("expected sibling anchor send f2 to succeed ({priority:?}), got {other:?}")
            }
        }

        // Now ring is full 4/4 again at head=2; park & cancel repeatedly so parked_senders
        // cycles 0 -> 1 -> 0 multiple times, then verify a fresh parked sender still wakes!
        for cycle in 0..8u64 {
            let wc = CountingWake::new();
            let mut fc = Box::pin(sender.send(500 + cycle));
            assert_pending(poll_once(fc.as_mut(), &wc));
            drop(fc);
        }

        let w3 = CountingWake::new();
        let mut f3 = Box::pin(sender.send(103));
        assert_pending(poll_once(f3.as_mut(), &w3));
        w3.reset();

        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &recv_w),
                Poll::Ready(Some(Received::User { priority, item: 2 }))
            );
        }
        assert!(
            w3.count() > 0,
            "RED_WITNESS (Loop 3, {priority:?}): parked_senders corrupted after repeated cancel cycles!"
        );
        match poll_once(f3.as_mut(), &w3) {
            Poll::Ready(Ok(())) => {}
            other => panic!("expected f3 to succeed ({priority:?}), got {other:?}"),
        }

        let drained = consumer.drain();
        let rem = match priority {
            UserPriority::Normal => drained.normal,
            UserPriority::High => drained.high,
        };
        assert_eq!(rem, vec![3, 4, 102, 103]);
    }
}

#[test]
fn loop3_send_retained_cancel_baton_and_counter_balance_to_zero() {
    let Mailbox {
        control: _ctl,
        owner,
        actor_ref,
        mut consumer,
    } = mailbox_channel::<u64, u64>(Config::new(4));
    let recv_w = CountingWake::new();

    // Advance head 0 -> 1 and fill to 4/4.
    for i in 0..4u64 {
        actor_ref.try_send(i).unwrap();
    }
    {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &recv_w),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: 0,
            }))
        );
    }
    actor_ref.try_send(4).unwrap();

    let mut slot1 = Some(101u64);
    let mut slot2 = Some(102u64);
    let mut slot3 = Some(103u64);
    let mut slot4 = Some(104u64);

    let w1 = CountingWake::new();
    let w2 = CountingWake::new();
    let w3 = CountingWake::new();

    {
        let mut f1 = Box::pin(actor_ref.send_retained(&mut slot1));
        let mut f2 = Box::pin(actor_ref.send_retained(&mut slot2));
        let mut f3 = Box::pin(actor_ref.send_retained(&mut slot3));
        assert_eq!(poll_once(f1.as_mut(), &w1), Poll::Pending);
        assert_eq!(poll_once(f2.as_mut(), &w2), Poll::Pending);
        assert_eq!(poll_once(f3.as_mut(), &w3), Poll::Pending);
        w1.reset();
        w2.reset();
        w3.reset();

        // Pop 1 item (head = 1 -> 2): wakes f1. Drop f1 without polling -> baton passes to f2!
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &recv_w),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 1,
                }))
            );
        }
        assert!(w1.count() > 0, "f1 must wake on head=1 pop");
        drop(f1);
        assert!(w2.count() > 0, "baton must pass from cancelled f1 to f2");
        assert_eq!(
            poll_once(f2.as_mut(), &w2),
            Poll::Ready(RetainedSend::Admitted)
        );
        drop(f2);

        // Ring is back to 4/4 at head=2 while f3 is STILL parked (parked_senders must be 1!).
        w3.reset();
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &recv_w),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 2,
                }))
            );
        }
        assert!(
            w3.count() > 0,
            "RED_WITNESS (Loop 3): f3 failed to wake at head=2 after f1 cancel + f2 completion!"
        );
        assert_eq!(
            poll_once(f3.as_mut(), &w3),
            Poll::Ready(RetainedSend::Admitted)
        );
    }

    assert_eq!(slot1, Some(101));
    assert_eq!(slot2, None);
    assert_eq!(slot3, None);

    // Park f4 on full 4/4 ring then cancel it so parked_senders returns to 0 and permit releases!
    {
        let w4 = CountingWake::new();
        let mut f4 = Box::pin(actor_ref.send_retained(&mut slot4));
        assert_eq!(poll_once(f4.as_mut(), &w4), Poll::Pending);
    }
    assert_eq!(slot4, Some(104));

    // Close admission: zero leaked permits, so draining remaining items delivers UserLaneClosed!
    owner.close_admission();
    for exp in [3u64, 4, 102, 103] {
        let mut rf = Box::pin(consumer.recv());
        assert_eq!(
            poll_once(rf.as_mut(), &recv_w),
            Poll::Ready(Some(Received::User {
                priority: UserPriority::Normal,
                item: exp,
            }))
        );
    }
    let mut rf = Box::pin(consumer.recv());
    assert_eq!(
        poll_once(rf.as_mut(), &recv_w),
        Poll::Ready(Some(Received::UserLaneClosed))
    );
}

#[test]
fn loop3_parked_sender_panicking_waker_preserves_retained_item_and_wakes_sibling() {
    // Part A: Panicking waker on f1 during head=1 pop (4/4 -> 3/4) leaves item 1 retained;
    // dropping f1 and re-calling recv() returns item 1 AND wakes sibling f2!
    {
        let Channel {
            control: _ctl,
            user,
            mut consumer,
        } = channel::<u64, u64>(Config::new(4));
        let good = CountingWake::new();

        for i in 0..4u64 {
            user.try_send(i).unwrap();
        }
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &good),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 0,
                }))
            );
        }
        user.try_send(4).unwrap();

        let bad_w = PanickingWake::new(true);
        let sib_w = CountingWake::new();
        let mut f1 = Box::pin(user.send(101));
        let mut f2 = Box::pin(user.send(102));
        assert_pending(poll_with_waker(f1.as_mut(), &bad_w.waker()));
        assert_pending(poll_once(f2.as_mut(), &sib_w));
        sib_w.reset();

        // Pop item 1 at head=1 -> wakes f1 -> panics inside bad_w!
        let panic_res = catch_unwind(AssertUnwindSafe(|| {
            let mut rf = Box::pin(consumer.recv());
            let _ = poll_once(rf.as_mut(), &good);
        }));
        assert!(panic_res.is_err(), "expected f1 panicking waker to unwind");

        // Disarm bad_w and drop f1 while item 1 is retained in consumer.
        bad_w.armed.store(false, Ordering::SeqCst);
        drop(f1);

        // Next recv() MUST return retained item 1 AND ensure sibling f2 is woken!
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &good),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 1,
                }))
            );
        }
        assert!(
            sib_w.count() > 0,
            "sibling f2 must wake after panicking f1 dropped and retained item 1 delivered"
        );
        match poll_once(f2.as_mut(), &sib_w) {
            Poll::Ready(Ok(())) => {}
            other => panic!("expected f2 to complete, got {other:?}"),
        }
        let drained = consumer.drain();
        assert_eq!(drained.normal, vec![2, 3, 4, 102]);
    }

    // Part B: Panicking waker on f1 during head=1 pop, followed immediately by Consumer::drain() ->
    // retained item 1 is conserved in Drained::normal AND sibling f2 wakes with Err(UserClosed(102))!
    {
        let Channel {
            control: _ctl,
            user,
            mut consumer,
        } = channel::<u64, u64>(Config::new(4));
        let good = CountingWake::new();

        for i in 0..4u64 {
            user.try_send(i).unwrap();
        }
        {
            let mut rf = Box::pin(consumer.recv());
            assert_eq!(
                poll_once(rf.as_mut(), &good),
                Poll::Ready(Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 0,
                }))
            );
        }
        user.try_send(4).unwrap();

        let bad_w = PanickingWake::new(true);
        let sib_w = CountingWake::new();
        let mut f1 = Box::pin(user.send(101));
        let mut f2 = Box::pin(user.send(102));
        assert_pending(poll_with_waker(f1.as_mut(), &bad_w.waker()));
        assert_pending(poll_once(f2.as_mut(), &sib_w));
        sib_w.reset();

        let panic_res = catch_unwind(AssertUnwindSafe(|| {
            let mut rf = Box::pin(consumer.recv());
            let _ = poll_once(rf.as_mut(), &good);
        }));
        assert!(panic_res.is_err());

        bad_w.armed.store(false, Ordering::SeqCst);
        let drained = consumer.drain();
        assert_eq!(drained.normal, vec![1, 2, 3, 4]);
        assert!(sib_w.count() > 0, "drain must wake sibling f2");
        match poll_once(f2.as_mut(), &sib_w) {
            Poll::Ready(Err(UserClosed(v))) => assert_eq!(v, 102),
            other => panic!("expected Ready(Err(UserClosed(102))), got {other:?}"),
        }
        drop(f1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn loop3_concurrent_cancel_storm_and_drain_teardown_conservation() {
    // 16 rounds: 4 async tasks hammer cancelling + non-cancelling send / send_retained on cap=4
    // while consumer pops a partial slice and then executes Consumer::drain().
    // Proves zero deadlocks, zero leaked payloads, and exact conservation!
    for round in 0..16u64 {
        let cfg = Config::new(4).with_high_lane(HighLane::new(NonZeroUsize::new(4).unwrap()));
        let Mailbox {
            control: _ctl,
            owner: _owner,
            actor_ref,
            mut consumer,
        } = mailbox_channel::<u64, TrackedPayload>(cfg);
        let high_ref = actor_ref.high().unwrap();

        let live = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(Mutex::new(Vec::new()));
        let admitted = Arc::new(Mutex::new(Vec::new()));

        let mut tasks = Vec::new();
        // 2 cancelling send_retained tasks (Normal & High) that cancel on immediate 0ms timeout
        for (lane_idx, target) in [(0u64, actor_ref.clone()), (1u64, high_ref.clone())] {
            let live = Arc::clone(&live);
            let dropped = Arc::clone(&dropped);
            let admitted = Arc::clone(&admitted);
            tasks.push(tokio::spawn(async move {
                for seq in 0..40u64 {
                    let id = (round * 1000) + (lane_idx * 100) + seq;
                    let mut slot = Some(TrackedPayload::new(id, &live, &dropped, false));
                    match tokio::time::timeout(
                        Duration::from_micros(50),
                        target.send_retained(&mut slot),
                    )
                    .await
                    {
                        Ok(RetainedSend::Admitted) => {
                            assert!(slot.is_none());
                            admitted.lock().unwrap().push(id);
                        }
                        Ok(RetainedSend::Closed) => {
                            assert_eq!(slot.as_ref().map(|p| p.id), Some(id));
                            break;
                        }
                        Ok(RetainedSend::Empty) => panic!("unexpected Empty"),
                        Err(_elapsed) => {
                            // Cancelled mid-park: exact original MUST still be in slot!
                            assert_eq!(slot.as_ref().map(|p| p.id), Some(id));
                        }
                    }
                }
            }));
        }

        // 2 non-cancelling send tasks (Normal & High) that MUST NOT deadlock!
        for (lane_idx, target) in [(2u64, actor_ref.clone()), (3u64, high_ref.clone())] {
            let live = Arc::clone(&live);
            let dropped = Arc::clone(&dropped);
            let admitted = Arc::clone(&admitted);
            tasks.push(tokio::spawn(async move {
                for seq in 0..25u64 {
                    let id = (round * 1000) + (lane_idx * 100) + seq;
                    match target
                        .send(TrackedPayload::new(id, &live, &dropped, false))
                        .await
                    {
                        Ok(()) => admitted.lock().unwrap().push(id),
                        Err(UserClosed(p)) => {
                            assert_eq!(p.id, id);
                            break;
                        }
                    }
                }
            }));
        }

        // Consume a varying slice before firing Consumer::drain() teardown cut.
        let mut observed = Vec::new();
        let target_pops = ((round % 10) + 5) as usize;
        for _ in 0..target_pops {
            match tokio::time::timeout(Duration::from_millis(200), consumer.recv()).await {
                Ok(Some(Received::User { item, .. })) => observed.push(item.id),
                _ => break,
            }
        }

        let Drained { high, normal, .. } = consumer.drain();
        for p in high.into_iter().chain(normal) {
            observed.push(p.id);
        }

        for t in tasks {
            tokio::time::timeout(Duration::from_secs(2), t)
                .await
                .expect("sender task hung during cancel storm + drain teardown!")
                .unwrap();
        }

        observed.sort_unstable();
        let mut exp = admitted.lock().unwrap().clone();
        exp.sort_unstable();
        assert_eq!(
            observed, exp,
            "round {round}: conservation mismatch under cancel storm + drain teardown"
        );
        assert_eq!(
            live.load(Ordering::SeqCst),
            0,
            "round {round}: leaked payload under cancel storm + drain teardown"
        );
    }
}
