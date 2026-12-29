//! Gold reference for the control-first priority merge (bombay card #225).
//!
//! # The problem, in the abstract
//!
//! One consumer, up to three FIFO lanes: a **control** lane (runtime signals)
//! and one or two **user** lanes (domain messages, [`UserPriority`]). We want
//! *all* of:
//!
//! - **P1** control latency independent of user-queue depth (priority),
//! - **P2** FIFO within each lane,
//! - **P3** every lane always makes progress (starvation-freedom),
//! - **P4** no loss, **P5** no lost wakeups, **P6** a clean teardown drain,
//! - **P7** a zero-alloc steady-state hot path,
//!
//! with the single, deliberately-accepted relaxation that an item may
//! **overtake** an earlier item of a lower lane (there is no cross-lane total
//! order — that *is* the feature; see EEP-76, Erlang/OTP 28).
//!
//! # Why "all upsides, no downsides" is achievable here
//!
//! Strict priority queueing is textbook (network `QoS`) and gives P1 exactly, but
//! its textbook downside is that a busy high-priority class *starves* the low
//! one — breaking P3. We neutralise that with an **aging cap** `K`: after `K`
//! consecutive control dequeues, one waiting user is forced through. This is a
//! degenerate deficit-round-robin (Shreedhar & Varghese, SIGCOMM '95) tuned so
//! the priority class effectively always wins:
//!
//! - In normal operation the control lane is **rate-bounded by contract** (a
//!   watcher registers ≤1 signal; a supervisor emits O(actions)), so `K` is
//!   never reached and P1 holds *exactly* — control is served immediately.
//! - Under an adversarial control flood the cap still bounds a user's wait to
//!   `K` control items, so P3 holds *unconditionally*. The only cost is that
//!   one control item per `K` may wait behind a single user service — a
//!   negligible, tunable price paid only in a regime the contract forbids.
//!
//! The same argument applies one step down: after `H` high dequeues one waiting
//! normal item is forced through ([`HighLane::with_aging`]). Control debt
//! ([`ControlDebt`]) widens `K` while the control backlog is deep and never
//! suspends it, so P3 holds in debt with the wider bound.
//!
//! Without a cap the step is pure strict priority (P3 downgrades to "progress
//! only when the lanes above are idle").
//!
//! # Mechanism
//!
//! One flume channel per lane (control unbounded, users bounded) drained by a
//! biased `try_recv`-then-`select!` loop. Flume owns the wakeup/disconnect
//! machinery (P5), so nothing is hand-rolled here (bombay ADR-0001: flume is
//! the seam).

use std::future::pending;
use std::num::NonZeroUsize;
use std::sync::{Arc, Weak};

/// Which user lane an item travels on. Control always outranks both.
///
/// FIFO holds per sender **per lane**. Two items from one sender on different
/// lanes can be received in either order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum UserPriority {
    /// Served before [`Self::Normal`], subject to [`HighLane::with_aging`].
    High,
    /// The default lane.
    Normal,
}

/// The optional second user lane. Its capacity and its aging cap are one
/// value, so an aging cap cannot exist without the lane it protects against.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HighLane {
    capacity: NonZeroUsize,
    aging: Option<NonZeroUsize>,
}

impl HighLane {
    /// A high lane holding `capacity` items. Without an aging cap,
    /// [`UserPriority::High`] strictly outranks [`UserPriority::Normal`].
    #[must_use]
    pub const fn new(capacity: NonZeroUsize) -> Self {
        Self {
            capacity,
            aging: None,
        }
    }

    /// Force one waiting [`UserPriority::Normal`] item through after `cap`
    /// consecutive [`UserPriority::High`] dequeues. Control dequeues in between
    /// do not restart the count.
    #[must_use]
    pub const fn with_aging(mut self, cap: NonZeroUsize) -> Self {
        self.aging = Some(cap);
        self
    }
}

/// How the consumer paces user turns while the control backlog is deep.
///
/// Debt widens the control aging window. It never closes it, so a user item
/// that is waiting is always served within a stated number of dequeues.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ControlDebt {
    depth: NonZeroUsize,
    aging: NonZeroUsize,
}

impl ControlDebt {
    /// In debt while at least `depth` control items are queued. In debt, one
    /// waiting user item is forced through after `max(aging, control_aging)`
    /// consecutive control dequeues.
    #[must_use]
    pub const fn new(depth: NonZeroUsize, aging: NonZeroUsize) -> Self {
        Self { depth, aging }
    }
}

/// Consumer configuration.
#[derive(Debug, Clone, Copy)]
pub struct Config {
    user_capacity: usize,
    control_aging: Option<NonZeroUsize>,
    control_debt: Option<ControlDebt>,
    high: Option<HighLane>,
}

impl Config {
    /// A config with the given bounded normal-lane capacity, no aging and no
    /// high lane.
    #[must_use]
    pub const fn new(user_capacity: usize) -> Self {
        Self {
            user_capacity,
            control_aging: None,
            control_debt: None,
            high: None,
        }
    }

    /// Force one waiting user item through after `cap` consecutive control
    /// dequeues. Absent, control strictly outranks both user lanes.
    #[must_use]
    pub const fn with_control_aging(mut self, cap: NonZeroUsize) -> Self {
        self.control_aging = Some(cap);
        self
    }

    /// Widen the control aging window while the control backlog is deep.
    /// Absent, the window never changes. It has no effect without
    /// [`Self::with_control_aging`]: there is then no window to widen.
    #[must_use]
    pub const fn with_control_debt(mut self, debt: ControlDebt) -> Self {
        self.control_debt = Some(debt);
        self
    }

    /// Provision the high user lane.
    #[must_use]
    pub const fn with_high_lane(mut self, lane: HighLane) -> Self {
        self.high = Some(lane);
        self
    }
}

/// The item handed back by [`Consumer::recv`], tagged by the lane it was
/// served from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Received<C, U> {
    /// A control-lane item.
    Control(C),
    /// A user-lane item.
    User {
        /// The lane the item was sent on.
        priority: UserPriority,
        /// The item.
        item: U,
    },
    /// The user lanes are TERMINALLY closed: every [`UserSender`] is gone and
    /// BOTH user queues are drained. Delivered EXACTLY ONCE, after the last user
    /// item of either lane, subject to the same control-first priority and
    /// aging as a user item. Terminal by construction: one sender count covers
    /// both queues and never leaves zero.
    UserLaneClosed,
}

/// Items still queued when the consumer tears down (see [`Consumer::drain`]).
#[derive(Debug)]
pub struct Drained<C, U> {
    /// Queued control items, in FIFO order.
    pub control: Vec<C>,
    /// Queued [`UserPriority::High`] items, in FIFO order. Empty without a
    /// high lane.
    pub high: Vec<U>,
    /// Queued [`UserPriority::Normal`] items, in FIFO order.
    pub normal: Vec<U>,
}

/// The endpoints built by [`channel`].
pub struct Channel<C, U> {
    /// Handle to the control lane.
    pub control: ControlSender<C>,
    /// Counting sender bound to [`UserPriority::Normal`]; derive the high-lane
    /// sender with [`UserSender::high`].
    pub user: UserSender<U>,
    /// The single consumer of every lane.
    pub consumer: Consumer<C, U>,
}

/// The control lane closed because the [`Consumer`] was dropped. Carries the
/// undelivered item back to the caller.
#[derive(Debug, thiserror::Error)]
#[error("control lane closed: consumer dropped")]
pub struct ControlClosed<T>(pub T);

/// The user lane closed because the [`Consumer`] was dropped.
#[derive(Debug, thiserror::Error)]
#[error("user lane closed: consumer dropped")]
pub struct UserClosed<T>(pub T);

/// A non-blocking user send could not be enqueued.
#[derive(Debug, thiserror::Error)]
pub enum TrySendError<T> {
    /// The bounded user lane is at capacity.
    #[error("user lane full")]
    Full(T),
    /// The consumer was dropped.
    #[error("user lane closed: consumer dropped")]
    Closed(T),
}

/// Cloneable handle to the control lane. `send` never blocks.
pub struct ControlSender<C> {
    tx: flume::Sender<C>,
}

impl<C> Clone for ControlSender<C> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
        }
    }
}

impl<C> ControlSender<C> {
    /// Enqueue a control signal. Never blocks (the lane is unbounded).
    ///
    /// # Errors
    /// Returns [`ControlClosed`] carrying `item` if the consumer is gone.
    pub fn send(&self, item: C) -> Result<(), ControlClosed<C>> {
        self.tx
            .send(item)
            .map_err(|flume::SendError(v)| ControlClosed(v))
    }
}

/// The producer side of both user lanes. Its strong count is the one liveness
/// count: the last [`UserSender`] drops both flume senders together.
struct UserLanes<U> {
    normal: flume::Sender<U>,
    high: Option<flume::Sender<U>>,
}

/// Cloneable handle to one bounded user lane. Handles of both lanes share one
/// liveness count.
pub struct UserSender<U> {
    lanes: Arc<UserLanes<U>>,
    priority: UserPriority,
}

impl<U> Clone for UserSender<U> {
    fn clone(&self) -> Self {
        Self {
            lanes: self.lanes.clone(),
            priority: self.priority,
        }
    }
}

impl<U> UserSender<U> {
    /// A sender bound to the high lane, or `None` when the channel was built
    /// without one. Counts as a sender exactly like `Clone`.
    #[must_use]
    pub fn high(&self) -> Option<Self> {
        self.lanes.high.is_some().then(|| Self {
            lanes: self.lanes.clone(),
            priority: UserPriority::High,
        })
    }

    /// The lane this sender is bound to.
    #[must_use]
    pub const fn priority(&self) -> UserPriority {
        self.priority
    }

    fn tx(&self) -> &flume::Sender<U> {
        match self.priority {
            UserPriority::Normal => &self.lanes.normal,
            UserPriority::High => self
                .lanes
                .high
                .as_ref()
                .expect("a high-bound handle is derived only from a provisioned high lane"),
        }
    }

    /// Enqueue a user message, awaiting capacity (backpressure).
    ///
    /// # Errors
    /// Returns [`UserClosed`] carrying `item` if the consumer is gone.
    pub async fn send(&self, item: U) -> Result<(), UserClosed<U>> {
        self.tx()
            .send_async(item)
            .await
            .map_err(|flume::SendError(v)| UserClosed(v))
    }

    /// Enqueue a user message without blocking.
    ///
    /// # Errors
    /// [`TrySendError::Full`] if the lane is at capacity, [`TrySendError::Closed`]
    /// if the consumer is gone — each carrying `item` back.
    pub fn try_send(&self, item: U) -> Result<(), TrySendError<U>> {
        self.tx().try_send(item).map_err(|e| match e {
            flume::TrySendError::Full(v) => TrySendError::Full(v),
            flume::TrySendError::Disconnected(v) => TrySendError::Closed(v),
        })
    }

    /// Derive a non-owning anchor from this sender (address-table
    /// endpoint), bound to the same lane. The anchor holds no liveness: the
    /// user lanes close when the last counting `UserSender` drops even while
    /// anchors are held.
    #[must_use]
    pub fn anchor(&self) -> UserAnchor<U> {
        UserAnchor {
            lanes: Arc::downgrade(&self.lanes),
            priority: self.priority,
            has_high_lane: self.lanes.high.is_some(),
        }
    }
}

/// Non-owning weak capability to one user lane. Holds no liveness: the lanes
/// close when the last counting [`UserSender`] drops even while anchors are
/// held. A delivery first upgrades to a temporary live sender, so a delivery
/// racing the last sender drop either linearizes entirely before
/// `UserLaneClosed` or fails with its payload entirely after.
pub struct UserAnchor<U> {
    lanes: Weak<UserLanes<U>>,
    priority: UserPriority,
    has_high_lane: bool,
}

impl<U> Clone for UserAnchor<U> {
    fn clone(&self) -> Self {
        Self {
            lanes: self.lanes.clone(),
            priority: self.priority,
            has_high_lane: self.has_high_lane,
        }
    }
}

impl<U> UserAnchor<U> {
    /// An anchor bound to the high lane, or `None` when the channel was built
    /// without one. Holds no liveness, like the anchor it is derived from.
    #[must_use]
    pub fn high(&self) -> Option<Self> {
        self.has_high_lane.then(|| Self {
            priority: UserPriority::High,
            ..self.clone()
        })
    }

    /// The lane this anchor is bound to.
    #[must_use]
    pub const fn priority(&self) -> UserPriority {
        self.priority
    }

    /// Acquire a temporary live [`UserSender`] iff the user lanes are open.
    /// The liveness increment is CONDITIONAL and atomic (`Weak::upgrade` on the
    /// shared sender count): it succeeds only while a counting sender is
    /// live, so it can never resurrect closed lanes. The returned sender
    /// counts as live until dropped — held across an async send, released
    /// on success, error, or cancellation.
    #[must_use]
    pub fn upgrade(&self) -> Option<UserSender<U>> {
        self.lanes.upgrade().map(|lanes| UserSender {
            lanes,
            priority: self.priority,
        })
    }

    /// Enqueue a user message through a temporary live sender, awaiting
    /// capacity (backpressure). The temporary sender stays alive across the
    /// await — the lane cannot close while the delivery is in flight — and
    /// is dropped on success, error, or future cancellation, releasing its
    /// temporary liveness.
    ///
    /// # Errors
    /// Returns [`UserClosed`] carrying `item` if the lane is closed (no
    /// live counting sender, or the consumer is gone).
    pub async fn send(&self, item: U) -> Result<(), UserClosed<U>> {
        let Some(sender) = self.upgrade() else {
            return Err(UserClosed(item));
        };
        sender.send(item).await
    }

    /// Enqueue a user message without blocking, through a temporary live
    /// sender.
    ///
    /// # Errors
    /// [`TrySendError::Closed`] carrying `item` if the lane is closed (no
    /// live counting sender, or the consumer is gone);
    /// [`TrySendError::Full`] if the lane is at capacity.
    pub fn try_send(&self, item: U) -> Result<(), TrySendError<U>> {
        let Some(sender) = self.upgrade() else {
            return Err(TrySendError::Closed(item));
        };
        sender.try_send(item)
    }
}

/// One user lane's receiving half and whether flume reported it disconnected,
/// which it does only once every sender is gone and the queue is drained.
struct UserQueue<U> {
    rx: flume::Receiver<U>,
    closed: bool,
}

impl<U> UserQueue<U> {
    const fn new(rx: flume::Receiver<U>) -> Self {
        Self { rx, closed: false }
    }

    fn pop(&mut self) -> Option<U> {
        match self.rx.try_recv() {
            Ok(item) => Some(item),
            Err(flume::TryRecvError::Disconnected) => {
                self.closed = true;
                None
            }
            Err(flume::TryRecvError::Empty) => None,
        }
    }
}

/// The single consumer. Serves control, then high, then normal, with an aging
/// safety net at each step.
pub struct Consumer<C, U> {
    crx: flume::Receiver<C>,
    normal: UserQueue<U>,
    high: Option<UserQueue<U>>,
    control_aging: Option<NonZeroUsize>,
    control_debt: Option<ControlDebt>,
    high_aging: Option<NonZeroUsize>,
    /// Consecutive control dequeues since the last user slot.
    control_streak: usize,
    /// High dequeues since the last normal dequeue.
    high_streak: usize,
    ctl_closed: bool,
    /// One-shot latch: the `Received::UserLaneClosed` end-marker has been
    /// delivered. Plain consumer-side state (single owner, no atomics).
    usr_closed_reported: bool,
}

impl<C, U> Consumer<C, U> {
    /// The control aging window in force right now; `None` without aging.
    fn control_window(&self) -> Option<NonZeroUsize> {
        let aging = self.control_aging?;
        let in_debt = self
            .control_debt
            .filter(|debt| self.crx.len() >= debt.depth.get());
        Some(in_debt.map_or(aging, |debt| aging.max(debt.aging)))
    }

    // Record a control dequeue. The streak stops at the widest window it is
    // ever compared with, so it can never overflow.
    fn take_control(&mut self, item: C) -> Received<C, U> {
        let widest = self.control_aging.map(|aging| {
            self.control_debt
                .map_or(aging, |debt| aging.max(debt.aging))
        });
        if widest.is_some_and(|cap| self.control_streak < cap.get()) {
            self.control_streak += 1;
        }
        Received::Control(item)
    }

    fn take_high(&mut self, item: U) -> Received<C, U> {
        self.control_streak = 0;
        if self
            .high_aging
            .is_some_and(|cap| self.high_streak < cap.get())
        {
            self.high_streak += 1;
        }
        Received::User {
            priority: UserPriority::High,
            item,
        }
    }

    fn take_normal(&mut self, item: U) -> Received<C, U> {
        self.control_streak = 0;
        self.high_streak = 0;
        Received::User {
            priority: UserPriority::Normal,
            item,
        }
    }

    fn users_closed(&self) -> bool {
        self.normal.closed && self.high.as_ref().is_none_or(|high| high.closed)
    }

    /// Serve one user slot: a ready user item in lane order, or the end-marker
    /// once both lanes are terminally closed and drained. The end-marker resets
    /// both streaks exactly as a normal item would, and fires at most once.
    fn user_slot(&mut self) -> Option<Received<C, U>> {
        if self
            .high_aging
            .is_some_and(|cap| self.high_streak >= cap.get())
            && let Some(item) = self.normal.pop()
        {
            return Some(self.take_normal(item));
        }
        if let Some(item) = self.high.as_mut().and_then(UserQueue::pop) {
            return Some(self.take_high(item));
        }
        if let Some(item) = self.normal.pop() {
            return Some(self.take_normal(item));
        }
        if self.usr_closed_reported || !self.users_closed() {
            return None;
        }
        self.usr_closed_reported = true;
        self.control_streak = 0;
        self.high_streak = 0;
        Some(Received::UserLaneClosed)
    }

    /// Receive the next item: control, then high, then normal.
    ///
    /// Returns `None` only once every lane is closed (all senders dropped) and
    /// empty.
    ///
    /// Once every `UserSender` is gone AND both user queues are drained (flume
    /// reports `Disconnected` only in that state), the one-shot end-marker
    /// ([`Received::UserLaneClosed`]) is delivered through the same path a user
    /// item takes: control keeps its priority over it, aging forces it through
    /// exactly as for users, and it resets the streaks.
    pub async fn recv(&mut self) -> Option<Received<C, U>> {
        loop {
            // Aging safety net: after a full window of back-to-back controls,
            // let one user slot through if one is waiting.
            if self
                .control_window()
                .is_some_and(|window| self.control_streak >= window.get())
                && let Some(received) = self.user_slot()
            {
                return Some(received);
            }

            // Strict priority: drain control first.
            match self.crx.try_recv() {
                Ok(c) => return Some(self.take_control(c)),
                Err(flume::TryRecvError::Disconnected) => self.ctl_closed = true,
                Err(flume::TryRecvError::Empty) => {}
            }

            // Control empty: serve a ready user — or the end-marker once the
            // user lanes are terminally closed and drained.
            if let Some(received) = self.user_slot() {
                return Some(received);
            }

            if self.ctl_closed && self.users_closed() {
                return None;
            }

            // Every lane momentarily empty: park until one delivers. `biased`
            // keeps the lane order if several wake together; flume's
            // `recv_async` provides the wakeup (P5) and disconnect signal —
            // a last-sender drop wakes the parked select, and the loop above
            // then delivers the end-marker.
            let high = self.high.as_ref().filter(|high| !high.closed);
            tokio::select! {
                biased;
                c = self.crx.recv_async(), if !self.ctl_closed => match c {
                    Ok(c) => return Some(self.take_control(c)),
                    Err(flume::RecvError::Disconnected) => self.ctl_closed = true,
                },
                u = async {
                    match high {
                        Some(high) => high.rx.recv_async().await,
                        None => pending().await,
                    }
                } => match u {
                    Ok(u) => return Some(self.take_high(u)),
                    Err(flume::RecvError::Disconnected) => {
                        if let Some(high) = &mut self.high {
                            high.closed = true;
                        }
                    }
                },
                u = self.normal.rx.recv_async(), if !self.normal.closed => match u {
                    Ok(u) => return Some(self.take_normal(u)),
                    Err(flume::RecvError::Disconnected) => self.normal.closed = true,
                },
            }
        }
    }

    /// Receive the next CONTROL item only, never consuming a user lane.
    /// `None` once the control lane is closed and drained. Cancel-safe under
    /// the same registration protocol as `recv`; here the lanes are
    /// independent flume channels, so a user-lane push cannot even cause a
    /// spurious wake — and no user item is ever consumed. The aging streaks
    /// are untouched by this path.
    pub async fn recv_control(&mut self) -> Option<C> {
        if self.ctl_closed {
            return None;
        }
        // flume's `recv_async` yields every queued item before reporting
        // disconnection, so this single await IS the closed-and-drained
        // sweep `recv` documents for the closed path.
        match self.crx.recv_async().await {
            Ok(c) => Some(c),
            Err(flume::RecvError::Disconnected) => {
                self.ctl_closed = true;
                None
            }
        }
    }

    /// Consume the consumer and return everything still queued on every lane,
    /// in FIFO order. This is the teardown seam: a caller that stops the
    /// consumer can still answer queued control signals (P6).
    #[must_use]
    pub fn drain(self) -> Drained<C, U> {
        Drained {
            control: self.crx.drain().collect(),
            high: self
                .high
                .map_or_else(Vec::new, |high| high.rx.drain().collect()),
            normal: self.normal.rx.drain().collect(),
        }
    }
}

/// Build a priority channel: an unbounded control lane and the configured
/// bounded user lanes feeding one [`Consumer`].
#[must_use]
pub fn channel<C, U>(cfg: Config) -> Channel<C, U> {
    let (control_tx, crx) = flume::unbounded();
    let (normal_tx, normal_rx) = flume::bounded(cfg.user_capacity);
    let (high_tx, high_rx) = cfg
        .high
        .map(|lane| flume::bounded(lane.capacity.get()))
        .unzip();
    Channel {
        control: ControlSender { tx: control_tx },
        user: UserSender {
            lanes: Arc::new(UserLanes {
                normal: normal_tx,
                high: high_tx,
            }),
            priority: UserPriority::Normal,
        },
        consumer: Consumer {
            crx,
            normal: UserQueue::new(normal_rx),
            high: high_rx.map(UserQueue::new),
            control_aging: cfg.control_aging,
            control_debt: cfg.control_debt,
            high_aging: cfg.high.and_then(|lane| lane.aging),
            control_streak: 0,
            high_streak: 0,
            ctl_closed: false,
            usr_closed_reported: false,
        },
    }
}
