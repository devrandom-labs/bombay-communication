//! Proptest over arbitrary lane compositions and interleavings — the upgrade
//! from the suite's 3-hardcoded-sends witnesses (review 2026-07-29).
//!
//! 1. `preloaded_backlog_matches_policy_model` — every lane fully preloaded,
//!    senders dropped, then drained. With no timing in play the merge is a
//!    pure function of the lane contents and the configured caps, so the
//!    expected output is computed EXACTLY by a model of the documented policy
//!    and compared item for item. This fails on: the user-biased stub, missing
//!    aging, a suspended debt window, an off-by-one in a streak counter, a
//!    mislabeled lane, or a lost/duplicated item.
//! 2. `per_lane_fifo_is_preserved` — generated send/receive schedules over all
//!    three lanes, ended by receiving or by teardown at any point: each lane
//!    yields its sequence numbers in order with none missing.
//! 3. `concurrent_producers_no_loss_fifo` — spawned producers with generated
//!    yield patterns race the consumer; only timing-independent invariants are
//!    asserted (no loss, no duplication, per-lane FIFO), the ones that must
//!    hold under EVERY interleaving.
//! 4. `anchor_schedules_match_lane_state_machine` — generated
//!    send/anchor-send/upgrade/drop/recv schedules compared step for step
//!    against the card-3 user-lane state machine (Open / Closing / Closed):
//!    an anchor op succeeds iff the state is Open, closed ops return the
//!    original payload, and the stream ends with the one-shot end-marker.

use communication::{
    Channel, Config, ControlDebt, HighLane, Received, TrySendError, UserPriority, channel,
};
use proptest::prelude::*;
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::time::Duration;

const GUARD: Duration = Duration::from_secs(10);

/// The caps of one generated configuration; `None` = that step is strict.
#[derive(Clone, Copy, Debug)]
struct Caps {
    control: Option<NonZeroUsize>,
    debt: Option<Debt>,
    high: Option<NonZeroUsize>,
}

#[derive(Clone, Copy, Debug)]
struct Debt {
    depth: NonZeroUsize,
    aging: NonZeroUsize,
}

impl Caps {
    fn config(self, normal_capacity: usize, high_capacity: usize) -> Config {
        let lane = HighLane::new(NonZeroUsize::new(high_capacity).unwrap());
        let lane = self.high.map_or(lane, |cap| lane.with_aging(cap));
        let config = Config::new(normal_capacity).with_high_lane(lane);
        let config = self
            .control
            .map_or(config, |cap| config.with_control_aging(cap));
        self.debt.map_or(config, |debt| {
            config.with_control_debt(ControlDebt::new(debt.depth, debt.aging))
        })
    }
}

fn caps() -> impl Strategy<Value = Caps> {
    let cap = || (1usize..=5).prop_map(|cap| NonZeroUsize::new(cap).unwrap());
    let depth = (1usize..=12).prop_map(|depth| NonZeroUsize::new(depth).unwrap());
    let debt = (depth, cap()).prop_map(|(depth, aging)| Debt { depth, aging });
    (
        prop::option::of(cap()),
        prop::option::of(debt),
        prop::option::of(cap()),
    )
        .prop_map(|(control, debt, high)| Caps {
            control,
            debt,
            high,
        })
}

/// The documented dequeue policy, modeled exactly over preloaded lanes whose
/// senders are already gone.
///
/// The model keeps the unbounded number of dequeues since each lower lane was
/// last served and compares it with the cap in force, instead of mirroring the
/// consumer's capped counters. The end-marker takes a user slot once both user
/// queues are empty, exactly once.
struct Model {
    controls: VecDeque<u32>,
    high: VecDeque<u32>,
    normal: VecDeque<u32>,
    caps: Caps,
    controls_since_user: usize,
    highs_since_normal: usize,
    marker_pending: bool,
}

impl Model {
    fn control_window(&self) -> Option<usize> {
        let aging = self.caps.control?.get();
        Some(match self.caps.debt {
            Some(debt) if self.controls.len() >= debt.depth.get() => aging.max(debt.aging.get()),
            _ => aging,
        })
    }

    fn serve_user(&mut self) -> Option<Received<u32, u32>> {
        let normal_first = self
            .caps
            .high
            .is_some_and(|cap| self.highs_since_normal >= cap.get());
        let priority = match (self.high.is_empty(), self.normal.is_empty()) {
            (true, true) => {
                return std::mem::take(&mut self.marker_pending).then(|| {
                    self.controls_since_user = 0;
                    self.highs_since_normal = 0;
                    Received::UserLaneClosed
                });
            }
            (false, true) => UserPriority::High,
            (true, false) => UserPriority::Normal,
            (false, false) if normal_first => UserPriority::Normal,
            (false, false) => UserPriority::High,
        };
        self.controls_since_user = 0;
        let item = match priority {
            UserPriority::High => {
                self.highs_since_normal += 1;
                self.high.pop_front()
            }
            UserPriority::Normal => {
                self.highs_since_normal = 0;
                self.normal.pop_front()
            }
        };
        item.map(|item| Received::User { priority, item })
    }
}

impl Iterator for Model {
    type Item = Received<u32, u32>;

    fn next(&mut self) -> Option<Self::Item> {
        let user_due = self
            .control_window()
            .is_some_and(|window| self.controls_since_user >= window);
        if user_due && let Some(received) = self.serve_user() {
            return Some(received);
        }
        if let Some(item) = self.controls.pop_front() {
            self.controls_since_user += 1;
            return Some(Received::Control(item));
        }
        self.serve_user()
    }
}

/// One step of a generated three-lane schedule.
#[derive(Clone, Copy, Debug)]
enum Step {
    Control,
    User(UserPriority),
    Receive,
}

/// Sequence numbers sent on, or observed from, each lane.
#[derive(Debug, Default, PartialEq, Eq)]
struct Trace {
    control: Vec<u32>,
    high: Vec<u32>,
    normal: Vec<u32>,
}

impl Trace {
    fn record(&mut self, received: Received<u32, u32>) {
        match received {
            Received::Control(item) => self.control.push(item),
            Received::User {
                priority: UserPriority::High,
                item,
            } => self.high.push(item),
            Received::User {
                priority: UserPriority::Normal,
                item,
            } => self.normal.push(item),
            Received::UserLaneClosed => panic!("the senders outlive the schedule"),
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn preloaded_backlog_matches_policy_model(
        caps in caps(),
        normal in prop::collection::vec(any::<u32>(), 0..=40),
        high in prop::collection::vec(any::<u32>(), 0..=40),
        controls in prop::collection::vec(any::<u32>(), 0..=40),
    ) {
        let expected: Vec<_> = Model {
            controls: controls.clone().into(),
            high: high.clone().into(),
            normal: normal.clone().into(),
            caps,
            controls_since_user: 0,
            highs_since_normal: 0,
            marker_pending: true,
        }
        .collect();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async move {
            let Channel { control, user, mut consumer } =
                channel::<u32, u32>(caps.config(normal.len(), high.len().max(1)));
            let high_sender = user.high().unwrap();
            for item in normal {
                user.try_send(item).unwrap();
            }
            for item in high {
                high_sender.try_send(item).unwrap();
            }
            for item in controls {
                control.send(item).unwrap();
            }
            drop((control, user, high_sender));

            let mut got = Vec::with_capacity(expected.len());
            while let Some(x) = tokio::time::timeout(GUARD, consumer.recv())
                .await
                .expect("recv stalled on a preloaded, closed channel")
            {
                got.push(x);
            }
            prop_assert_eq!(got, expected, "merge diverged from the policy model");
            Ok(())
        })?;
    }

    #[test]
    fn per_lane_fifo_is_preserved(
        caps in caps(),
        steps in prop::collection::vec(
            prop_oneof![
                1 => Just(Step::Control),
                1 => Just(Step::User(UserPriority::High)),
                1 => Just(Step::User(UserPriority::Normal)),
                2 => Just(Step::Receive),
            ],
            0..=200,
        ),
        teardown in any::<bool>(),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async move {
            // Capacity 4 makes both rings wrap within one schedule.
            let Channel { control, user, mut consumer } =
                channel::<u32, u32>(caps.config(4, 4));
            let high = user.high().unwrap();
            let mut sent = Trace::default();
            let mut got = Trace::default();
            let mut queued = 0usize;
            for (sequence, step) in (0u32..).zip(steps) {
                match step {
                    Step::Control => {
                        control.send(sequence).unwrap();
                        sent.control.push(sequence);
                        queued += 1;
                    }
                    Step::User(priority) => {
                        let (sender, accepted) = match priority {
                            UserPriority::High => (&high, &mut sent.high),
                            UserPriority::Normal => (&user, &mut sent.normal),
                        };
                        match sender.try_send(sequence) {
                            Ok(()) => {
                                accepted.push(sequence);
                                queued += 1;
                            }
                            Err(TrySendError::Full(item)) => prop_assert_eq!(item, sequence),
                            Err(TrySendError::Closed(_)) => panic!("the consumer is alive"),
                        }
                    }
                    Step::Receive if queued > 0 => {
                        let received = tokio::time::timeout(GUARD, consumer.recv())
                            .await
                            .expect("recv stalled with items queued")
                            .expect("the senders are alive");
                        got.record(received);
                        queued -= 1;
                    }
                    Step::Receive => {}
                }
            }
            if teardown {
                let drained = consumer.drain();
                got.control.extend(drained.control);
                got.high.extend(drained.high);
                got.normal.extend(drained.normal);
            } else {
                for _ in 0..queued {
                    let received = tokio::time::timeout(GUARD, consumer.recv())
                        .await
                        .expect("recv stalled with items queued")
                        .expect("the senders are alive");
                    got.record(received);
                }
            }
            // The sent sequences are strictly increasing within each lane, so
            // equality is per-lane FIFO plus no loss and no duplication.
            prop_assert_eq!(got, sent);
            Ok(())
        })?;
    }

    #[test]
    #[allow(
        clippy::cast_possible_truncation,
        reason = "generated counts are bounded to 200 by the proptest strategy"
    )]
    fn concurrent_producers_no_loss_fifo(
        caps in caps(),
        n_users in 0usize..=200,
        n_controls in 0usize..=200,
        // Yield pattern: which iterations each producer yields on — drives
        // different consumer/producer interleavings per case.
        c_yield in any::<u32>(),
        u_yield in any::<u32>(),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async move {
            let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(caps.config(64, 1));
            let producers = tokio::spawn(async move {
                let cp = tokio::spawn(async move {
                    for i in 0..n_controls as u32 {
                        ctl.send(i).unwrap();
                        if i % 7 == c_yield % 7 {
                            tokio::task::yield_now().await;
                        }
                    }
                });
                let up = tokio::spawn(async move {
                    for i in 0..n_users as u32 {
                        usr.send(i).await.unwrap();
                        if i % 7 == u_yield % 7 {
                            tokio::task::yield_now().await;
                        }
                    }
                });
                cp.await.unwrap();
                up.await.unwrap();
                // Senders drop here, closing both lanes.
            });

            let mut got_c = Vec::new();
            let mut got_u = Vec::new();
            let mut legs = 0u32;
            loop {
                match tokio::time::timeout(GUARD, rx.recv()).await.expect("recv stalled") {
                    Some(Received::Control(c)) => got_c.push(c),
                    Some(Received::User { item: u, .. }) => got_u.push(u),
                    // End-marker: deliverable once the producers' senders
                    // drop with the ring drained; at most once per channel.
                    Some(Received::UserLaneClosed) => legs += 1,
                    None => break,
                }
            }
            producers.await.unwrap();

            prop_assert!(legs <= 1, "UserLaneClosed fired {legs}x — must be at most once");

            prop_assert_eq!(
                got_c,
                (0..n_controls as u32).collect::<Vec<_>>(),
                "control lane: loss/dup/reorder"
            );
            prop_assert_eq!(
                got_u,
                (0..n_users as u32).collect::<Vec<_>>(),
                "user lane: loss/dup/reorder"
            );
            Ok(())
        })?;
    }
}

/// One step of a generated anchor schedule. The schedule is sequential, so
/// each op's outcome is a pure function of the model state (card 3).
#[derive(Clone, Copy, Debug)]
enum Op {
    /// `UserSender::try_send` through the counting sender.
    Send(u32),
    /// `UserAnchor::try_send` — succeeds iff the state is Open.
    AnchorSend(u32),
    /// `UserAnchor::upgrade` — `Some` iff the state is Open.
    Upgrade,
    /// Drop the (single) counting sender — moves the state to Closing.
    DropLastSender,
    /// Consume one stream item and compare with the model.
    Recv,
}

/// The user-lane anchor state machine (card 3): `Open(count>0)`,
/// `Closing(count==0, items or the leg still pending)`, and `Closed(0, leg
/// delivered — terminal)`. The queue holds the items published by
/// successful sends in FIFO order; the leg is the stream's terminal item.
struct LaneModel {
    count: usize,
    queue: VecDeque<u32>,
    leg_delivered: bool,
}

impl LaneModel {
    fn new() -> Self {
        Self {
            count: 1,
            queue: VecDeque::new(),
            leg_delivered: false,
        }
    }

    fn anchor_ok(&self) -> bool {
        self.count > 0
    }

    fn drop_sender(&mut self) {
        self.count = 0;
    }

    /// The next stream item the policy must produce, or `None` when recv
    /// would park (open empty lane, or closed empty lane with the marker
    /// already spent).
    fn next_stream(&mut self) -> Option<Received<u32, u32>> {
        if let Some(u) = self.queue.pop_front() {
            return Some(Received::User {
                priority: UserPriority::Normal,
                item: u,
            });
        }
        if self.count == 0 && !self.leg_delivered {
            self.leg_delivered = true;
            return Some(Received::UserLaneClosed);
        }
        None
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn anchor_schedules_match_lane_state_machine(
        ops in prop::collection::vec(
            prop_oneof![
                any::<u32>().prop_map(Op::Send),
                any::<u32>().prop_map(Op::AnchorSend),
                Just(Op::Upgrade),
                Just(Op::DropLastSender),
                Just(Op::Recv),
            ],
            0..=60,
        ),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async move {
            let Channel { control: ctl, user: usr, consumer: mut rx } = channel::<u32, u32>(Config::new(64));
            let anchor = usr.anchor();
            let mut model = LaneModel::new();
            let mut usr = Some(usr); // owned, so DropLastSender can consume it

            for op in ops {
                match op {
                    Op::Send(n) => {
                        if model.count == 0 {
                            continue; // invalid op post-close — skip
                        }
                        usr.as_ref().unwrap().try_send(n).unwrap();
                        model.queue.push_back(n);
                    }
                    Op::AnchorSend(n) => match anchor.try_send(n) {
                        Ok(()) => {
                            prop_assert!(
                                model.anchor_ok(),
                                "anchor send succeeded in the {} state",
                                if model.count > 0 { "Open" } else { "Closed" }
                            );
                            model.queue.push_back(n);
                        }
                        Err(TrySendError::Closed(v)) => {
                            prop_assert_eq!(v, n, "closed anchor send must return the payload");
                            prop_assert!(
                                !model.anchor_ok(),
                                "anchor send failed while the lane is Open"
                            );
                        }
                        Err(TrySendError::Full(_)) => {
                            panic!("capacity 64 cannot fill with <= 60 schedule ops")
                        }
                    },
                    Op::Upgrade => {
                        let upgraded = anchor.upgrade();
                        prop_assert_eq!(
                            upgraded.is_some(),
                            model.anchor_ok(),
                            "upgrade must track the lane state"
                        );
                        drop(upgraded);
                    }
                    Op::DropLastSender => {
                        if model.count == 0 {
                            continue; // invalid op — already closed
                        }
                        drop(usr.take().unwrap());
                        model.drop_sender();
                    }
                    Op::Recv => {
                        // Skip a recv the model says would park: open empty
                        // lane, or closed with the marker already spent.
                        if model.queue.is_empty() && (model.count > 0 || model.leg_delivered) {
                            continue;
                        }
                        let want = model.next_stream();
                        let got = tokio::time::timeout(GUARD, rx.recv())
                            .await
                            .expect("recv stalled");
                        prop_assert_eq!(got, want, "stream diverged from the state machine");
                    }
                }
            }

            // Close both lanes and drain: the model must agree to the end.
            if let Some(usr) = usr.take() {
                drop(usr);
                model.drop_sender();
            }
            drop(ctl);
            loop {
                let want = model.next_stream();
                if let Some(x) = tokio::time::timeout(GUARD, rx.recv())
                    .await
                    .expect("recv stalled on the closed channel")
                {
                    prop_assert_eq!(
                        Some(x),
                        want,
                        "final drain diverged from the state machine"
                    );
                    if want.is_none() {
                        break;
                    }
                } else {
                    prop_assert!(
                        want.is_none(),
                        "premature None while the model still expects a stream item"
                    );
                    break;
                }
            }
            Ok(())
        })?;
    }
}
