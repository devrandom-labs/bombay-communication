//! Control-first priority merge (bombay card #225) — a ring + control-sideband design.
//!
//! Merge a **control** lane and up to two **user** lanes ([`UserPriority`])
//! into one [`Consumer`] so that control signals are served ahead of a user
//! backlog, while keeping FIFO per lane, no loss, no lost wakeups, a clean
//! teardown drain, a zero-alloc steady-state send, and bounded user waits
//! under a control flood.
//!
//! # Mechanism
//!
//! - **User lanes** — one preallocated bounded Vyukov MPSC ring per
//!   provisioned [`UserPriority`] (power-of-two slots, one sequence atomic per
//!   slot, claim via a single compare-exchange). Backpressure lives IN the
//!   ring: a producer that finds the head slot occupied parks on that ring's
//!   `send_notify` eventcount and is counted in `parked_senders`. Every pop
//!   that finds the count nonzero wakes one parked producer, so each freed
//!   slot is offered to a waiter whether or not the consumer pops again. A
//!   steady-state `try_send` is a handful of atomics and never allocates (P7).
//! - **Control lane** — an unbounded lock-free MPSC chain of single-use
//!   64-slot blocks: producers claim a global ticket with one compare-exchange
//!   and publish into their slot; the single consumer pops in ticket order.
//!   Consumed blocks are reclaimed by the consumer once no producer can
//!   hold a block hint into them (an `in_flight` registration brackets each
//!   push's hint window), so the lane does not leak (P8). Control never
//!   shares a user ring, so a full ring can never delay it.
//! - **Wakeup** — one shared [`tokio::sync::Notify`]. Every publication
//!   calls `notify_one`, waking a registration or storing one permit.
//!   The consumer registers before rechecking the lanes, then awaits that
//!   registration. `recv` stays cancel-safe: no item moves across an await.
//!   A synchronous notifier models consumer registration and permits under
//!   `cfg(loom)` (`tests/loom.rs`).
//!
//! # Fairness
//!
//! Let `k` be the control aging cap ([`Config::with_control_aging`]) and `h`
//! the high-lane aging cap ([`HighLane::with_aging`]). A dequeue is one
//! `Some(_)` returned by [`Consumer::recv`].
//!
//! - Any `k + 1` consecutive dequeues with a user item waiting serve a user item.
//! - Any `(k + 1)(h + 1)` consecutive dequeues with a [`UserPriority::Normal`]
//!   item waiting serve a `Normal` item.
//! - Any `2(k + 1)` consecutive dequeues with a [`UserPriority::High`] item
//!   waiting serve a `High` item.
//! - In control debt ([`ControlDebt`]) the same bounds hold with `k` replaced
//!   by `max(k, d)`, where `d` is the debt aging cap. Debt never suspends aging.
//!
//! Without a cap the lane above it strictly outranks the lane below it.
//!
//! The property suite in `communication-testkit` pins the public API below; a
//! change to these names or signatures is a coordinated change to both crates.

use std::any::Any;
use std::iter::once;
use std::mem::{MaybeUninit, forget, replace};
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
#[cfg(any(test, not(loom)))]
use std::task::Poll;

#[cfg(all(not(loom), not(target_has_atomic = "64")))]
use portable_atomic::AtomicU64;
#[cfg(all(not(loom), target_has_atomic = "64"))]
use std::sync::atomic::AtomicU64;
#[cfg(not(loom))]
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU8, AtomicU32, AtomicUsize, Ordering};
#[cfg(not(loom))]
use std::sync::{Arc, Mutex, Weak};

#[cfg(loom)]
use loom::sync::atomic::{
    AtomicBool, AtomicPtr, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering,
};
#[cfg(loom)]
use loom::sync::{Arc, Mutex};

#[cfg(not(loom))]
use tokio::sync::Notify;

/// Synchronous stand-in for `tokio::sync::Notify`, used ONLY under
/// `cfg(loom)`: models tokio's consumer registration semantics explicitly.
/// `enable()` arms a registration (the async twins call
/// `Notified::enable` at the same points); `notify_one` wakes one
/// registered waiter or stores a single permit; `notify_waiters` wakes all
/// registered waiters without storing one. Wake credits are pooled
/// (`woken`), so a registration abandoned by an early return can only
/// cause a spurious extra loop turn, never a lost wakeup — matching
/// tokio's `Notify`.
#[cfg(loom)]
mod sync_notify {
    pub struct Notify {
        state: loom::sync::Mutex<State>,
        cv: loom::sync::Condvar,
    }

    struct State {
        /// Stored permit (notify with no registered waiter), at most one.
        permit: bool,
        /// Armed registrations not yet consumed by a `wait`.
        enabled: usize,
        /// Wake credits granted by `notify_one`/`notify_waiters`.
        woken: usize,
        /// Native Notified captures this at creation, before enable/poll.
        broadcast_generation: usize,
    }

    impl Notify {
        pub fn new() -> Self {
            Self {
                state: loom::sync::Mutex::new(State {
                    permit: false,
                    enabled: 0,
                    woken: 0,
                    broadcast_generation: 0,
                }),
                cv: loom::sync::Condvar::new(),
            }
        }

        /// Arm a registration, mirroring `Notified::enable`.
        pub fn enable(&self) {
            self.state.lock().unwrap().enabled += 1;
        }

        pub fn notify_one(&self) {
            let mut g = self.state.lock().unwrap();
            if g.enabled > 0 {
                g.enabled -= 1;
                g.woken += 1;
                self.cv.notify_one();
            } else {
                g.permit = true;
            }
        }

        pub fn notify_waiters(&self) {
            let mut g = self.state.lock().unwrap();
            g.broadcast_generation = g.broadcast_generation.wrapping_add(1);
            g.woken += g.enabled;
            g.enabled = 0;
            self.cv.notify_all();
        }

        #[cfg(test)]
        pub(super) fn broadcast_generation(&self) -> usize {
            self.state.lock().unwrap().broadcast_generation
        }

        /// Capacity observers do not consume the old producers' wake credits.
        #[cfg(test)]
        pub(super) fn wait_for_broadcast(&self, generation: usize) {
            let mut g = self.state.lock().unwrap();
            while g.broadcast_generation == generation {
                g = self.cv.wait(g).unwrap();
            }
        }

        /// Park until a wake credit or stored permit is available, then
        /// consume it.
        pub fn wait(&self) {
            let mut g = self.state.lock().unwrap();
            if g.permit {
                g.permit = false;
                return;
            }
            while g.woken == 0 {
                g = self.cv.wait(g).unwrap();
            }
            g.woken -= 1;
        }

        /// Lock+unlock with no other effect: a happens-before edge to every
        /// notification that ran before it in the mutex order. The closed
        /// sweep uses this to observe a departing sender's publishes — the
        /// sender's pre-decrement `wake_consumer` (a `notify_one` lock) is
        /// program-ordered before the decrement the consumer observed.
        pub fn sync_point(&self) {
            let _g = self.state.lock().unwrap();
        }
    }
}

#[cfg(loom)]
use sync_notify::Notify;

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

/// The optional second user ring. Its capacity and its aging cap are one
/// value, so an aging cap cannot exist without the lane it protects against.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HighLane {
    capacity: NonZeroUsize,
    aging: Option<NonZeroUsize>,
}

impl HighLane {
    /// A high lane holding at least `capacity` items (rounded up to a power of
    /// two with a floor of 2, exactly as the normal ring). Without an aging
    /// cap, [`UserPriority::High`] strictly outranks [`UserPriority::Normal`].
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
    ///
    /// The capacity is a MINIMUM: the ring rounds it up to a power of two
    /// (floor 2), and the rounded size is the effective capacity.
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
    /// BOTH user rings are drained. Delivered EXACTLY ONCE, after the last user
    /// item of either lane, subject to the same control-first priority and
    /// aging as a user item. Terminal by construction: one sender count covers
    /// both rings and never leaves zero.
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

/// The endpoints built by [`mailbox_channel`].
#[must_use = "dropping the mailbox owner closes user-message admission"]
pub struct Mailbox<C, U> {
    /// Handle to the control lane.
    pub control: ControlSender<C>,
    /// Sole authority over user-message admission on both user lanes.
    pub owner: MailboxOwner<U>,
    /// Address bound to [`UserPriority::Normal`]; derive the high-lane address
    /// with [`MailboxRef::high`].
    pub actor_ref: MailboxRef<U>,
    /// The single consumer of every lane.
    pub consumer: Consumer<C, U>,
}

/// The control lane closed because the [`Consumer`] was dropped.
#[derive(Debug, thiserror::Error)]
#[error("control lane closed: consumer dropped")]
pub struct ControlClosed<T>(pub T);

/// The user lane or mailbox admission was closed.
/// The consumer can remain alive and drain accepted work.
#[derive(Debug, thiserror::Error)]
#[error("user lane closed")]
pub struct UserClosed<T>(pub T);

/// A non-blocking user send could not be enqueued.
#[derive(Debug, thiserror::Error)]
pub enum TrySendError<T> {
    /// The bounded user lane is at capacity.
    #[error("user lane full")]
    Full(T),
    /// The user lane or mailbox admission was closed.
    /// The consumer can remain alive and drain accepted work.
    #[error("user lane closed")]
    Closed(T),
}

/// An observation of mailbox capacity, without a delivery or reservation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Capacity {
    /// A free insertion ticket was observed while mailbox admission was open.
    /// Another producer or closure may win before the next delivery attempt.
    Available,
    /// Mailbox admission closed or its consumer is gone.
    Closed,
}

/// Outcome of [`MailboxRef::send_retained`].
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetainedSend {
    /// The message was taken once from the caller's slot and published to the ring.
    Admitted,
    /// Mailbox admission closed or consumer teardown won before publication;
    /// the caller's slot retains its exact original value.
    Closed,
    /// The caller's slot was `None`; refused without acquiring an admission permit.
    Empty,
}

/// Point-in-time occupancy snapshot of one bounded user lane.
///
/// Sampled directly from the ring's existing ticket counters without adding
/// extra atomics or locking producers against the consumer. Under concurrent
/// sends and receives, [`Self::depth`] is a racy, capacity-clamped estimate
/// that includes reserved-but-unpublished tickets (and, after `Consumer::drop`
/// without `drain`, cancelled reservations until the lane is reclaimed).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UserOccupancy {
    depth: usize,
    capacity: usize,
    dequeued: u64,
}

impl UserOccupancy {
    /// Approximate number of user-lane tickets currently reserved or queued in
    /// the ring (`<= capacity`).
    #[must_use]
    pub const fn depth(&self) -> usize {
        self.depth
    }

    /// Effective power-of-two ring capacity allocated for the user lane.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    /// Monotonic count of user-lane tickets consumed (popped or advanced to the
    /// teardown cut during [`Consumer::drain`]).
    #[must_use]
    pub const fn dequeued(&self) -> u64 {
        self.dequeued
    }
}

/// Point-in-time occupancy of every lane, from the consumer side.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LaneOccupancy {
    /// The [`UserPriority::Normal`] lane.
    pub normal: UserOccupancy,
    /// The [`UserPriority::High`] lane, or `None` when unprovisioned.
    pub high: Option<UserOccupancy>,
    /// Published-or-reserved control items not yet dequeued.
    pub control_depth: u64,
}

/// Top bit of a lane's 64-bit `tail` ticket counter, set atomically at consumer
/// teardown to seal ticket reservation at the exact teardown cut. Ticket
/// counters are 64-bit on every target, using `portable-atomic`'s fallback when
/// native 64-bit atomics are unavailable.
const TAIL_CLOSED: u64 = 1u64 << 63;

/// Exclusive upper bound on live ticket allocation (`2^62`), leaving `2^62`
/// headroom below [`TAIL_CLOSED`] so ticket increments can never reach the seal bit.
const MAX_TICKETS: u64 = 1u64 << 62;

/// Control-slot states for linearizable publication versus teardown cut.
const CSLOT_EMPTY: u8 = 0;
const CSLOT_PUBLISHED: u8 = 1;
const CSLOT_CANCELLED: u8 = 2;
const CSLOT_CONSUMED: u8 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PushOutcome {
    Published,
    Full,
    Closed,
}

#[cfg(all(test, not(loom)))]
mod test_hooks {
    use std::cell::Cell;

    type TicketHook = Box<dyn FnOnce(u64)>;

    thread_local! {
        static USER_TAIL_LOAD_HOOK: Cell<Option<TicketHook>> = const { Cell::new(None) };
        static USER_CLAIM_HOOK: Cell<Option<TicketHook>> = const { Cell::new(None) };
        static CONTROL_CLAIM_HOOK: Cell<Option<TicketHook>> = const { Cell::new(None) };
        static CONTROL_HINT_LOAD_HOOK: Cell<Option<TicketHook>> = const { Cell::new(None) };
    }

    pub(super) fn install_user_tail_load_hook(hook: impl FnOnce(u64) + 'static) {
        USER_TAIL_LOAD_HOOK.with(|slot| slot.set(Some(Box::new(hook))));
    }

    pub(super) fn install_user_claim_hook(hook: impl FnOnce(u64) + 'static) {
        USER_CLAIM_HOOK.with(|slot| slot.set(Some(Box::new(hook))));
    }

    pub(super) fn install_control_claim_hook(hook: impl FnOnce(u64) + 'static) {
        CONTROL_CLAIM_HOOK.with(|slot| slot.set(Some(Box::new(hook))));
    }

    pub(super) fn install_control_hint_load_hook(hook: impl FnOnce(u64) + 'static) {
        CONTROL_HINT_LOAD_HOOK.with(|slot| slot.set(Some(Box::new(hook))));
    }

    #[inline]
    pub(super) fn on_user_tail_loaded(pos: u64) {
        if let Some(hook) = USER_TAIL_LOAD_HOOK.with(Cell::take) {
            hook(pos);
        }
    }

    #[inline]
    pub(super) fn on_user_ticket_claimed(pos: u64) {
        if let Some(hook) = USER_CLAIM_HOOK.with(Cell::take) {
            hook(pos);
        }
    }

    #[inline]
    pub(super) fn on_control_ticket_claimed(pos: u64) {
        if let Some(hook) = CONTROL_CLAIM_HOOK.with(Cell::take) {
            hook(pos);
        }
    }

    #[inline]
    pub(super) fn on_control_hint_loaded(pos: u64) {
        if let Some(hook) = CONTROL_HINT_LOAD_HOOK.with(Cell::take) {
            hook(pos);
        }
    }
}

/// State shared by every lane and the consumer: the single wakeup point,
/// the consumer-liveness flag, and the cold teardown-cut gate.
struct Core {
    /// Consumer wakeup. Single waiter (the consumer), `notify_one` suffices.
    notify: Notify,
    /// Published (`Release`) only AFTER every lane's ticket counter is sealed
    /// and every reserved slot in every lane is finalized to published or
    /// cancelled, establishing one shared teardown linearization point.
    consumer_gone: AtomicBool,
    /// Leaf gate held ONLY by consumer teardown while sealing every lane and
    /// cancelling unpublished slots, and acquired ONLY on cold `Closed` return
    /// paths that observed a sealed tail or cancelled slot before
    /// `consumer_gone` became visible. Steady-state sends and receives never
    /// touch this lock.
    teardown_cut: Mutex<()>,
}

impl Core {
    /// Wake a registered consumer or leave a permit for its next wait.
    #[inline]
    fn wake_consumer(&self) {
        self.notify.notify_one();
    }

    /// Cold-path barrier ensuring no operation returns `Closed` from consumer
    /// teardown until every lane's slot cuts have completed and `consumer_gone`
    /// is published.
    #[cold]
    fn wait_teardown_cut(&self) {
        if !self.consumer_gone.load(Ordering::Acquire) {
            let _cut = self.teardown_cut.lock().expect("teardown cut poisoned");
            debug_assert!(self.consumer_gone.load(Ordering::Relaxed));
        }
    }
}

/// One slot of a user ring. `seq` is the Vyukov ticket, stored as `u32`
/// (all ticket arithmetic is mod 2^32; the live-ticket window is bounded by
/// `ring.len() < 2^31`, so truncation is sound): it equals the slot's
/// position when free, `position + 1` once published, and `position - 1`
/// if cancelled at a consumer teardown cut before publication. The narrow
/// ticket halves slot memory for small `U`.
struct Slot<U> {
    seq: AtomicU32,
    val: std::cell::UnsafeCell<MaybeUninit<U>>,
}

/// Largest ring length. Live tickets must stay within half the `u32` ticket
/// space (see [`Slot`]), so the ring length must be below `2^31`.
const MAX_RING_LEN: usize = 1 << 30;

/// Effective ring length for a requested minimum capacity.
///
/// A capacity-0 (rendezvous) config is served by buffer slots: the FIFO and
/// no-loss semantics are identical, and the send side still paces on the
/// consumer taking items. The floor is 2 because the Vyukov ticket for "free
/// next cycle" (`pos + ring_len`) must be distinct from "published"
/// (`pos + 1`), which collapses at length 1.
fn ring_len(requested: usize) -> usize {
    assert!(
        requested <= MAX_RING_LEN,
        "user lane capacity {requested} exceeds the u32 ticket window"
    );
    requested.max(2).next_power_of_two()
}

/// One bounded user lane: a Vyukov MPSC ring with in-ring backpressure.
struct Ring<U> {
    /// Ring slots; the length comes from [`ring_len`].
    ring: Box<[Slot<U>]>,
    /// Next claim ticket for producers (multi-producer CAS), with [`TAIL_CLOSED`]
    /// OR'd in at consumer teardown to establish the linearizable cut.
    tail: AtomicU64,
    /// Next pop ticket; written only by the single consumer.
    head: AtomicU64,
    /// Producer wakeup; each release wakes a registration or stores a permit.
    send_notify: Notify,
    /// Sends holding a `send_notify` registration (see [`ParkedSender`]).
    parked_senders: AtomicUsize,
    /// Broadcast capacity observations independently of parked senders.
    capacity_notify: Notify,
}

/// Counts one send in `parked_senders` until dropped, so completion,
/// cancellation and unwinding all uncount it.
///
/// Create it after enabling the `Notified` registration and before rechecking
/// the ring. A pop that reads the count then finds the registration in place.
/// Dropping a registration that was notified but never polled needs no help
/// here: tokio passes that `notify_one` on to the next waiter.
struct ParkedSender<'a>(&'a AtomicUsize);

impl<'a> ParkedSender<'a> {
    fn register(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(count)
    }
}

impl Drop for ParkedSender<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Both user lanes under one liveness count.
struct UserLanes<U> {
    normal: Ring<U>,
    high: Option<Ring<U>>,
    /// Live [`UserSender`] handles across both rings; the lanes close together
    /// when this reaches 0.
    senders: AtomicUsize,
    core: Arc<Core>,
}

// SAFETY: the ring protocol is the standard bounded-queue ticket discipline —
// a slot's value is written before its `seq` is published (AcqRel) and read by
// the consumer only after observing the published `seq` (Acquire); if consumer
// teardown cancels an unpublished slot (`pos -> pos - 1`), neither the consumer
// nor `Ring::drop` ever touches `slot.val`, leaving exclusive access with
// the claiming producer to recover its value. `U` crosses threads only through
// that protocol, so `U: Send` suffices.
unsafe impl<U: Send> Send for Ring<U> {}
unsafe impl<U: Send> Sync for Ring<U> {}

impl<U> UserLanes<U> {
    /// The ring a handle bound to `priority` sends on.
    #[inline]
    fn ring(&self, priority: UserPriority) -> &Ring<U> {
        match priority {
            UserPriority::Normal => &self.normal,
            UserPriority::High => self
                .high
                .as_ref()
                .expect("a high-bound handle is derived only from a provisioned high ring"),
        }
    }

    /// Every provisioned ring.
    fn rings(&self) -> impl Iterator<Item = &Ring<U>> {
        once(&self.normal).chain(self.high.as_ref())
    }

    /// True once every [`UserSender`] is gone.
    #[inline]
    fn closed(&self) -> bool {
        self.senders.load(Ordering::Acquire) == 0
    }
}

impl<U> Ring<U> {
    #[allow(
        clippy::cast_possible_truncation,
        reason = "ring_len bounds the length below the u32 ticket window"
    )]
    fn new(requested: usize) -> Self {
        let ring = (0..ring_len(requested))
            .map(|i| Slot {
                seq: AtomicU32::new(i as u32),
                val: std::cell::UnsafeCell::new(MaybeUninit::uninit()),
            })
            .collect();
        Self {
            ring,
            tail: AtomicU64::new(0),
            head: AtomicU64::new(0),
            send_notify: Notify::new(),
            parked_senders: AtomicUsize::new(0),
            capacity_notify: Notify::new(),
        }
    }

    #[inline]
    fn mask(&self) -> usize {
        self.ring.len() - 1
    }

    /// The slot serving ticket `pos`.
    #[inline]
    #[allow(
        clippy::cast_possible_truncation,
        reason = "the mask keeps only low bits, which truncation preserves"
    )]
    fn slot(&self, pos: u64) -> &Slot<U> {
        // SAFETY: `ring_len` makes the length a nonzero power of two, so
        // masking with `len - 1` is always in bounds.
        unsafe { self.ring.get_unchecked((pos as usize) & self.mask()) }
    }

    /// True once ticket `pos` is published and not yet consumed. The Acquire
    /// read orders the producer's write before any later read of the value.
    #[inline]
    #[allow(
        clippy::cast_possible_truncation,
        reason = "ticket arithmetic intentionally operates modulo 2^32; ring_len() bounds the live window"
    )]
    fn is_published(&self, pos: u64) -> bool {
        self.slot(pos).seq.load(Ordering::Acquire) == (pos as u32).wrapping_add(1)
    }

    /// Try to publish `*item` into the ring.
    ///
    /// Takes `*item` if and only if publication wins before any consumer
    /// teardown cut (`PushOutcome::Published`). On `Full` or `Closed`, `*item`
    /// retains its exact original value.
    #[inline]
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        clippy::comparison_chain,
        reason = "ticket arithmetic intentionally operates modulo 2^32; ring_len() bounds the live window"
    )]
    fn try_push_option(&self, core: &Core, item: &mut Option<U>) -> PushOutcome {
        debug_assert!(item.is_some());
        let mask = self.mask();
        let mut pos = self.tail.load(Ordering::Acquire);
        #[cfg(all(test, not(loom)))]
        test_hooks::on_user_tail_loaded(pos);
        loop {
            if (pos & TAIL_CLOSED) != 0 {
                core.wait_teardown_cut();
                return PushOutcome::Closed;
            }
            // SAFETY: `(pos as usize) & mask` is always in bounds.
            let slot = unsafe { self.ring.get_unchecked((pos as usize) & mask) };
            let seq = slot.seq.load(Ordering::Acquire);
            let pos32 = pos as u32;
            let diff = seq.wrapping_sub(pos32) as i32;
            if diff == 0 {
                assert!(pos < MAX_TICKETS, "user lane ticket counter exhausted");
                match self.tail.compare_exchange_weak(
                    pos,
                    pos + 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        #[cfg(all(test, not(loom)))]
                        test_hooks::on_user_ticket_claimed(pos);

                        let v = item.take().expect("try_push_option requires Some");
                        // SAFETY: we exclusively claimed cycle `pos` of this slot;
                        // the free `seq` ticket proves any previous occupant was
                        // consumed. The consumer reads `slot.val` ONLY after
                        // observing `seq == pos32 + 1` (Acquire), and `Ring::drop`
                        // drops `slot.val` ONLY when `seq == pos32 + 1`. If consumer
                        // teardown cancels this slot (`pos32 -> pos32 - 1`), neither
                        // the consumer nor `Ring::drop` ever touches `slot.val`,
                        // so this producer retains exclusive access to recover `v`.
                        unsafe { slot.val.get().write(MaybeUninit::new(v)) };
                        match slot.seq.compare_exchange(
                            pos32,
                            pos32.wrapping_add(1),
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => return PushOutcome::Published,
                            Err(actual) => {
                                debug_assert_eq!(actual, pos32.wrapping_sub(1));
                                let recovered = unsafe { slot.val.get().read().assume_init() };
                                *item = Some(recovered);
                                core.wait_teardown_cut();
                                return PushOutcome::Closed;
                            }
                        }
                    }
                    Err(actual) => pos = actual,
                }
            } else if diff < 0 {
                if core.consumer_gone.load(Ordering::Acquire) {
                    return PushOutcome::Closed;
                }
                let current_tail = self.tail.load(Ordering::Acquire);
                if (current_tail & TAIL_CLOSED) != 0 {
                    core.wait_teardown_cut();
                    return PushOutcome::Closed;
                }
                if current_tail != pos {
                    pos = current_tail;
                    continue;
                }
                return PushOutcome::Full;
            } else {
                pos = self.tail.load(Ordering::Acquire);
            }
        }
    }

    /// Dequeue the head item, if one is published. Consumer-only.
    ///
    /// The item stays in `retained`, this ring's own slot, until every wake
    /// call returns. If a waker panics, the next pop of this ring reads no slot
    /// and hands the retained item back after repeating its wakes.
    #[inline]
    #[allow(
        clippy::cast_possible_truncation,
        reason = "ticket arithmetic intentionally operates modulo 2^32; ring_len() bounds the live window"
    )]
    fn pop(&self, retained: &mut Option<U>) -> Option<U> {
        if retained.is_none() {
            let head = self.head.load(Ordering::Relaxed);
            if !self.is_published(head) {
                return None;
            }
            let slot = self.slot(head);
            let head32 = head as u32;
            // SAFETY: the published `seq` (Acquire) orders the producer's write
            // before this read; only the consumer pops, and the slot is not
            // reused until re-ticketed below.
            *retained = Some(unsafe { slot.val.get().read().assume_init() });
            slot.seq.store(
                head32.wrapping_add(self.ring.len() as u32),
                Ordering::Release,
            );
            self.head.store(head.wrapping_add(1), Ordering::Relaxed);
        }
        // The count is read with a read-modify-write, not a load: a `SeqCst`
        // load may still be reordered before the `Release` store that freed the
        // slot. Read-modify-writes of one atomic are totally ordered, so either
        // this one sees a parking sender's increment and wakes a producer, or
        // that increment synchronizes with this one and the sender's recheck
        // finds the slot free.
        if self.parked_senders.fetch_add(0, Ordering::SeqCst) > 0 {
            self.release_one_waiter();
        }
        self.capacity_notify.notify_waiters();
        retained.take()
    }

    /// Wake one registered producer or leave a permit for its next wait.
    #[inline]
    fn release_one_waiter(&self) {
        self.send_notify.notify_one();
    }

    /// Sample point-in-time ring occupancy from the existing ticket counters.
    #[inline]
    #[allow(
        clippy::cast_possible_truncation,
        reason = "depth_u64 is explicitly clamped to `capacity as u64` (`capacity: usize`)"
    )]
    fn occupancy(&self) -> UserOccupancy {
        let capacity = self.ring.len();
        let tail = self.tail.load(Ordering::Relaxed) & !TAIL_CLOSED;
        let head = self.head.load(Ordering::Relaxed);
        let depth_u64 = match tail.checked_sub(head) {
            // A concurrent consumer may advance `head` past a stale `tail` sample,
            // or the two `Relaxed` loads may observe out-of-order states.
            None => 0,
            // `pop` releases a slot's `seq` before advancing `head`, and two
            // `Relaxed` loads are unordered, so `tail - head` can transiently
            // exceed `capacity`; clamping guarantees `depth <= capacity`.
            Some(raw) => raw.min(capacity as u64),
        };
        UserOccupancy {
            depth: depth_u64 as usize,
            capacity,
            dequeued: head,
        }
    }

    /// Seal ticket allocation and return the cut: the tickets claimed so far.
    fn seal(&self) -> u64 {
        self.tail.fetch_or(TAIL_CLOSED, Ordering::AcqRel) & !TAIL_CLOSED
    }

    /// Finalize every reserved, unread slot below `cut_tail` to published or
    /// cancelled. Consumer-only, after [`Self::seal`].
    #[allow(
        clippy::cast_possible_truncation,
        reason = "ticket arithmetic intentionally operates modulo 2^32; ring_len() bounds the live window"
    )]
    fn cut_in_place(&self, cut_tail: u64) {
        let head = self.head.load(Ordering::Relaxed);
        let mask = self.mask();
        for pos in head..cut_tail {
            // SAFETY: `(pos as usize) & mask` is always in bounds.
            let slot = unsafe { self.ring.get_unchecked((pos as usize) & mask) };
            let pos32 = pos as u32;
            if let Err(actual) = slot.seq.compare_exchange(
                pos32,
                pos32.wrapping_sub(1),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                debug_assert_eq!(actual, pos32.wrapping_add(1));
            }
        }
    }

    /// Move out this ring's retained item, then every published item below
    /// `cut_tail`, in FIFO order. Consumer-only, after [`Self::cut_in_place`].
    #[allow(
        clippy::cast_possible_truncation,
        reason = "ticket arithmetic intentionally operates modulo 2^32; ring_len() bounds the live window"
    )]
    fn collect_cut(&self, cut_tail: u64, retained: &mut Option<U>) -> Vec<U> {
        let mut items = Vec::from_iter(retained.take());
        let head = self.head.load(Ordering::Relaxed);
        let mask = self.mask();
        for pos in head..cut_tail {
            // SAFETY: `(pos as usize) & mask` is always in bounds.
            let slot = unsafe { self.ring.get_unchecked((pos as usize) & mask) };
            let pos32 = pos as u32;
            if slot.seq.load(Ordering::Acquire) == pos32.wrapping_add(1) {
                // SAFETY: `pos32 + 1` (Acquire) orders the producer's write
                // before this read; exclusive consumer after cut.
                let v = unsafe { slot.val.get().read().assume_init() };
                slot.seq.store(pos32.wrapping_sub(1), Ordering::Release);
                items.push(v);
            }
        }
        self.head.store(cut_tail, Ordering::Relaxed);
        items
    }
}

/// Drop every item `items` yields. If one destructor unwinds, the guard drops
/// the rest while that panic propagates; a second panic then aborts, as it
/// does for `Vec`. `items` must advance past an item before yielding it.
fn drop_all<T>(items: impl Iterator<Item = T>) {
    struct Remaining<I: Iterator>(I);

    impl<I: Iterator> Drop for Remaining<I> {
        fn drop(&mut self) {
            self.0.by_ref().for_each(drop);
        }
    }

    let mut remaining = Remaining(items);
    remaining.0.by_ref().for_each(drop);
}

impl<U> Drop for Ring<U> {
    fn drop(&mut self) {
        // Quiescent: all senders and the consumer are gone, so `head..tail`
        // contains at most the published-but-unconsumed items.
        let head = self.head.load(Ordering::Relaxed); // quiescent: &mut self
        let tail = self.tail.load(Ordering::Relaxed) & !TAIL_CLOSED; // quiescent: &mut self
        let ring = &*self;
        drop_all(
            (head..tail)
                .filter(|&pos| ring.is_published(pos))
                .map(|pos| {
                    // SAFETY: published and never consumed, with exclusive `&mut self`;
                    // the range yields each ticket once, so each value moves out once.
                    unsafe { ring.slot(pos).val.get().read().assume_init() }
                }),
        );
    }
}

/// Slots per control block. Blocks are single-use (never reused), so a slot
/// needs no Vyukov ticket — just a lifecycle state byte. Under `cfg(loom)` the
/// block is shrunk so the tiny model crosses block boundaries (linking,
/// hint advance, and reclamation are all exercised).
#[cfg(not(loom))]
const CBLOCK: usize = 64;
/// `CBLOCK` under loom — see above.
#[cfg(loom)]
const CBLOCK: usize = 2;
const CBLOCK_U64: u64 = CBLOCK as u64;

/// One control slot: written once, arbitrated via `state` (`CSLOT_*`).
struct CSlot<C> {
    state: AtomicU8,
    val: std::cell::UnsafeCell<MaybeUninit<C>>,
}

/// A linked block of the control queue.
struct CBlock<C> {
    /// Global block index (`block_base = idx * CBLOCK_U64`).
    idx: u64,
    slots: [CSlot<C>; CBLOCK],
    next: AtomicPtr<CBlock<C>>,
}

impl<C> CBlock<C> {
    #[allow(
        clippy::unnecessary_box_returns,
        reason = "control blocks are immediately converted to stable raw pointers for the linked queue"
    )]
    fn new(idx: u64) -> Box<Self> {
        Box::new(Self {
            idx,
            slots: std::array::from_fn(|_| CSlot {
                state: AtomicU8::new(CSLOT_EMPTY),
                val: std::cell::UnsafeCell::new(MaybeUninit::uninit()),
            }),
            next: AtomicPtr::new(std::ptr::null_mut()),
        })
    }
}

/// The unbounded control sideband: a lock-free MPSC chain of single-use
/// blocks. Producers claim a global ticket with one `fetch_add` and publish
/// into their slot; the single consumer pops in ticket order lock-free.
/// Control never shares a user ring, so a full ring can never delay it.
struct ControlLane<C> {
    /// Next claim ticket (multi-producer `fetch_add`; unbounded), with [`TAIL_CLOSED`]
    /// OR'd in at consumer teardown to establish the linearizable cut.
    tail: AtomicU64,
    /// Highest linked block (best-effort hint; producers walk forward from
    /// it). Never points behind `first_block` (reclaim's `min` bound), so
    /// any value read here is a live block.
    tail_block: AtomicPtr<CBlock<C>>,
    /// Live frontier: the first block a push may walk from. Monotonic,
    /// consumer-only writer, published BEFORE the corresponding reclamation
    /// check so a push that registers in-flight afterwards is guaranteed
    /// (`SeqCst` chain) to read a frontier above the freed prefix.
    first_block: AtomicPtr<CBlock<C>>,
    /// First unfreed block. Blocks in `[free_anchor, first_block)` are
    /// retired (fully consumed) but not yet freed — freeing waits for an
    /// `in_flight == 0` crossing. Consumer-only writer, read at lane drop.
    free_anchor: AtomicPtr<CBlock<C>>,
    /// Active control pushes between their `in_flight` registration and slot
    /// commit. The consumer frees retired blocks only while this is zero,
    /// which proves no push can be dereferencing or walking the freed prefix.
    in_flight: AtomicUsize,
    /// Tickets consumed, published by the consumer ONLY at teardown so the
    /// lane's `Drop` reclaims exactly the published-but-unconsumed items.
    consumed: AtomicU64,
    /// Live [`ControlSender`] handles; lane is closed when this reaches 0.
    senders: AtomicUsize,
    /// Post-cut custody for [`ControlSender::send_map`] items whose one-way
    /// `Input -> C` conversion completed while the consumer tore down.
    abandoned_mapped: Mutex<Vec<C>>,
    core: Arc<Core>,
}

// SAFETY: a slot's value is written before `state` becomes `CSLOT_PUBLISHED`
// (AcqRel) and read by the consumer only after observing `CSLOT_PUBLISHED`
// (Acquire); if consumer teardown cancels an unpublished slot (`CSLOT_EMPTY ->
// CSLOT_CANCELLED`), neither the consumer nor `ControlLane::drop` ever touches
// `slot.val`, leaving exclusive access with the claiming producer to recover
// its value. Blocks are freed only when safe (`reclaim` or `ControlLane::drop`).
// `C` crosses threads only through that protocol, so `C: Send` suffices.
unsafe impl<C: Send> Send for ControlLane<C> {}
unsafe impl<C: Send> Sync for ControlLane<C> {}

/// Registers one push against [`ControlLane::reclaim`]. Absent under loom,
/// where `reclaim` never frees a block.
#[cfg(not(loom))]
struct InFlightGuard<'a, C> {
    lane: &'a ControlLane<C>,
}

#[cfg(not(loom))]
impl<'a, C> InFlightGuard<'a, C> {
    #[inline]
    fn enter(lane: &'a ControlLane<C>) -> Self {
        lane.in_flight.fetch_add(1, Ordering::SeqCst);
        Self { lane }
    }
}

#[cfg(not(loom))]
impl<C> Drop for InFlightGuard<'_, C> {
    #[inline]
    fn drop(&mut self) {
        self.lane.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

impl<C> ControlLane<C> {
    #[inline]
    fn commit_slot(slot: &CSlot<C>, item: C) -> Result<(), C> {
        // SAFETY: the ticket for `slot` was claimed exclusively by this push.
        // The consumer reads `slot.val` ONLY after observing `CSLOT_PUBLISHED`
        // (Acquire), and `ControlLane::drop` drops `slot.val` ONLY when
        // `state == CSLOT_PUBLISHED`. If consumer teardown wins the cut
        // (`CSLOT_EMPTY -> CSLOT_CANCELLED`), neither the consumer nor
        // `ControlLane::drop` ever touches `slot.val`, so this push retains
        // exclusive access to recover `item`.
        unsafe { slot.val.get().write(MaybeUninit::new(item)) };
        match slot.state.compare_exchange(
            CSLOT_EMPTY,
            CSLOT_PUBLISHED,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Ok(()),
            Err(actual) => {
                debug_assert_eq!(actual, CSLOT_CANCELLED);
                let recovered = unsafe { slot.val.get().read().assume_init() };
                Err(recovered)
            }
        }
    }

    /// Claim the next ticket before any teardown cut and publish `item` into
    /// its slot, returning `Err(item)` if consumer teardown won at the cut.
    #[allow(
        clippy::cast_possible_truncation,
        reason = "`pos % CBLOCK_U64` is strictly bounded by `CBLOCK` (<= 64)"
    )]
    fn try_push(&self, item: C) -> Result<(), C> {
        let mut pos = self.tail.load(Ordering::Acquire);
        loop {
            if (pos & TAIL_CLOSED) != 0 {
                self.core.wait_teardown_cut();
                return Err(item);
            }
            assert!(pos < MAX_TICKETS, "control lane ticket counter exhausted");
            match self
                .tail
                .compare_exchange(pos, pos + 1, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(actual) => pos = actual,
            }
        }

        #[cfg(all(test, not(loom)))]
        test_hooks::on_control_ticket_claimed(pos);

        // Register `in_flight` BEFORE loading or dereferencing any block pointer
        // so `reclaim` (Dekker over `SeqCst`) cannot free `tail_block` or
        // `first_block` while this push inspects, walks, or commits into the chain.
        #[cfg(not(loom))]
        let in_flight = InFlightGuard::enter(self);
        let want = pos / CBLOCK_U64;
        let mut b = self.tail_block.load(Ordering::SeqCst);
        #[cfg(all(test, not(loom)))]
        test_hooks::on_control_hint_loaded(pos);

        // SAFETY: `b` is live: `tail_block` never points behind the consumer's
        // reclaim frontier, and `in_flight >= 1` blocks new frees for the rest
        // of this push.
        if unsafe { &*b }.idx > want {
            // Another producer advanced `tail_block` past our ticket's block;
            // walk from `first_block` instead. Because our ticket in `want` is
            // still unpublished, the consumer's cursor cannot have crossed
            // `want`, so `first_block.idx <= want` and `first_block` is live.
            b = self.first_block.load(Ordering::SeqCst);
        }
        // Advance the block chain to the block containing `pos` (zero iterations
        // in the steady-state fast path where `b.idx == want`), linking fresh
        // blocks as needed. Racing linkers (including `Consumer::drain`
        // establishing a teardown cut across a block boundary): exactly one CAS
        // wins per `next` pointer; losers free their spare block.
        while unsafe { &*b }.idx < want {
            let next = unsafe { &*b }.next.load(Ordering::Acquire);
            if next.is_null() {
                let fresh = Box::into_raw(CBlock::new(unsafe { &*b }.idx + 1));
                match unsafe { &*b }.next.compare_exchange(
                    std::ptr::null_mut(),
                    fresh,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        let _ = self.tail_block.compare_exchange(
                            b,
                            fresh,
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                        );
                    }
                    Err(_) => drop(unsafe { Box::from_raw(fresh) }),
                }
                continue;
            }
            let _ = self
                .tail_block
                .compare_exchange(b, next, Ordering::SeqCst, Ordering::SeqCst);
            b = next;
        }
        // SAFETY: `b` is the block containing `pos` (`b.idx == want`), live
        // under `in_flight` and `Arc<ControlLane>`.
        let slot = unsafe { &(*b).slots[(pos % CBLOCK_U64) as usize] };
        let result = Self::commit_slot(slot, item);
        #[cfg(not(loom))]
        drop(in_flight);
        if result.is_err() {
            self.core.wait_teardown_cut();
        }
        result
    }

    /// Free fully-consumed blocks behind `cursor` (the consumer's current
    /// block). Consumer-only. Two-phase:
    ///
    /// 1. PUBLISH the live frontier (`first_block`) to the first block at
    ///    or after `min(cursor, tail_block)`. A block below `cursor` was
    ///    fully consumed (values moved out); a block below `tail_block`
    ///    can never be a push's walk start. The `min` is load-bearing: a
    ///    freshly LINKED block briefly lags `tail_block` while its
    ///    linker's advance CAS is in flight.
    /// 2. FREE the retired prefix `[free_anchor, frontier)` — only if
    ///    `in_flight == 0`; otherwise freeing catches up at a later
    ///    crossing (no leak: `free_anchor` only advances on real frees).
    ///
    /// Ordering (Dekker over SeqCst): the frontier store (p1) precedes the
    /// `in_flight` read (p2) in program order. Every push's `in_flight`
    /// increment (p3) precedes its hint/frontier loads (p4), and its
    /// `in_flight` decrement follows all block dereferences. If p2 observes
    /// zero, any push that loads a block afterwards has p3 AFTER p2 in the
    /// `SeqCst` order, hence p4 > p3 > p2 > p1: it reads a frontier >= the
    /// one published here, and `tail_block` >= `first_block` always, so no
    /// push ever dereferences or walks a block this call frees.
    fn reclaim(&self, cursor: *const CBlock<C>) {
        // Under loom the block chain is never reclaimed: loom's visibility
        // model (deliberately) allows a load to observe a cell's INITIAL
        // value absent a happens-before edge, so the SeqCst Dekker chain
        // that makes this safe on hardware cannot be model-checked — a
        // stale hint read would manufacture a use-after-free the real
        // protocol forbids. The wakeup/FIFO/no-loss properties the loom
        // lane exists to prove are unaffected; the leak gate (`tests/
        // leak.rs`) covers reclamation on hardware.
        if cfg!(loom) {
            return;
        }
        // Amortize: reclaim on every 8th block crossing — the retired prefix
        // stays bounded by a few blocks (and is reclaimed wholesale at lane
        // drop), while the drain hot path pays the check, and the dealloc
        // churn, once per 8 crossings.
        if unsafe { &*cursor }.idx % 8 != 0 {
            return;
        }
        let tb = self.tail_block.load(Ordering::SeqCst);
        // SAFETY: `tb` and `cursor` are live blocks (reclamation only ever
        // frees strictly behind both).
        let bound = unsafe { &*tb }.idx.min(unsafe { &*cursor }.idx);
        // Advance the frontier to the first block at or after `bound`. The
        // walk cannot run off the chain: `bound` is the index of a linked
        // block at or after `first_block`.
        let mut stop = self.first_block.load(Ordering::Relaxed);
        while unsafe { &*stop }.idx < bound {
            stop = unsafe { &*stop }.next.load(Ordering::Acquire);
        }
        self.first_block.store(stop, Ordering::SeqCst);
        if self.in_flight.load(Ordering::SeqCst) != 0 {
            return;
        }
        // `free_anchor` never passes `first_block`, so this walk reaches `stop`.
        let mut b = self.free_anchor.load(Ordering::Relaxed);
        while b != stop {
            let next = unsafe { &*b }.next.load(Ordering::Acquire);
            // SAFETY: the consumer crossed every block below `stop`, so
            // all their slots were consumed (values moved out, nothing to
            // drop); `in_flight == 0` proves no push is walking them;
            // behind `tail_block`, so no new push reaches them.
            drop(unsafe { Box::from_raw(b) });
            b = next;
        }
        self.free_anchor.store(b, Ordering::Relaxed);
    }

    /// Published-or-reserved tickets at or after the consumer's pop ticket.
    #[inline]
    fn depth_from(&self, popped: u64) -> u64 {
        let claimed = self.tail.load(Ordering::Acquire) & !TAIL_CLOSED;
        // The consumer pops a ticket only after observing its publication
        // (Acquire), which orders the claim before this load.
        claimed
            .checked_sub(popped)
            .expect("the consumer pops only claimed control tickets")
    }

    /// True once every [`ControlSender`] is gone.
    #[inline]
    fn closed(&self) -> bool {
        self.senders.load(Ordering::Acquire) == 0
    }
}

impl<C> Drop for ControlLane<C> {
    fn drop(&mut self) {
        // Quiescent: all senders and the consumer are gone, so the cursor owns
        // every block the consumer has not freed (those are behind `free_anchor`).
        drop_all(UnreadControl {
            block: self.free_anchor.load(Ordering::Relaxed), // quiescent: &mut self
            pos: self.consumed.load(Ordering::Relaxed),      // quiescent: &mut self
        });
    }
}

/// Owning cursor over a quiescent control lane. Yields every published, unread
/// item and frees each block once it has moved past it, so running it to the
/// end also frees the whole chain.
struct UnreadControl<C> {
    block: *mut CBlock<C>,
    /// Next ticket to visit. Slots below it were consumed; slots past the last
    /// claimed ticket are still `CSLOT_EMPTY`, so no upper bound is needed.
    pos: u64,
}

impl<C> Iterator for UnreadControl<C> {
    type Item = C;

    #[allow(
        clippy::cast_possible_truncation,
        reason = "`pos % CBLOCK_U64` is strictly bounded by `CBLOCK` (<= 64)"
    )]
    fn next(&mut self) -> Option<C> {
        while !self.block.is_null() {
            // SAFETY: the cursor exclusively owns every block from `block` on.
            let block = unsafe { &*self.block };
            let end = (block.idx + 1) * CBLOCK_U64;
            while self.pos < end {
                let slot = &block.slots[(self.pos % CBLOCK_U64) as usize];
                self.pos += 1;
                if slot.state.load(Ordering::Relaxed) == CSLOT_PUBLISHED {
                    // SAFETY: published and never consumed; `pos` is already
                    // past this slot, so the value moves out exactly once.
                    return Some(unsafe { slot.val.get().read().assume_init() });
                }
            }
            let next = block.next.load(Ordering::Relaxed);
            // SAFETY: every slot of this block is consumed, moved out or never
            // published, and the chain links each block exactly once.
            drop(unsafe { Box::from_raw(self.block) });
            self.block = next;
        }
        None
    }
}

/// Cloneable handle to the control lane. `send` never blocks.
pub struct ControlSender<C> {
    lane: Arc<ControlLane<C>>,
}

impl<C> Clone for ControlSender<C> {
    fn clone(&self) -> Self {
        self.lane.senders.fetch_add(1, Ordering::Relaxed);
        Self {
            lane: self.lane.clone(),
        }
    }
}

impl<C> Drop for ControlSender<C> {
    fn drop(&mut self) {
        // Under loom, mutex-synchronize departing publishes with the consumer's
        // closed double-sweep (`sync_point` never invokes a waker, so it cannot
        // panic). Retire the sender count BEFORE invoking any consumer waker so
        // a panicking waker cannot strand the count nonzero.
        #[cfg(loom)]
        self.lane.core.notify.sync_point();
        if self.lane.senders.fetch_sub(1, Ordering::Release) == 1 {
            // Last sender: wake a parked consumer so `recv` can observe the
            // closure and return `None` once every lane is drained.
            self.lane.core.wake_consumer();
        }
    }
}

impl<C> ControlSender<C> {
    /// Enqueue a control signal. Never blocks (the lane is unbounded).
    ///
    /// # Errors
    /// Returns [`ControlClosed`] carrying `item` if the consumer is gone or
    /// its teardown cut won before publication.
    pub fn send(&self, item: C) -> Result<(), ControlClosed<C>> {
        if self.lane.core.consumer_gone.load(Ordering::Acquire) {
            return Err(ControlClosed(item));
        }
        match self.lane.try_push(item) {
            Ok(()) => {
                self.lane.core.wake_consumer();
                Ok(())
            }
            Err(rejected) => Err(ControlClosed(rejected)),
        }
    }

    /// Map an owned input into a control signal after checking admission.
    ///
    /// If the mapped signal is published before the teardown cut, it enters the
    /// queue in FIFO order just like [`Self::send`]. If teardown cuts the lane
    /// while `map` runs, or before the mapped signal can be published, this
    /// method still returns `Ok(())`. The mapped value is excluded from
    /// [`Drained`] and is dropped with the control lane. The guarantee that
    /// [`Consumer::drain`] returns every acknowledged, unread item applies to
    /// direct sends, including `send`, `try_send`, and `send_retained`.
    ///
    /// Mapping runs synchronously before a queue slot is claimed; its panic cannot
    /// leave an unpublished slot. The supplied mapping may itself block or panic.
    /// Keep all values requiring rejection custody in `input`, rather than owned
    /// captures of `map`.
    ///
    /// # Errors
    /// Returns the complete original input without invoking `map` when the
    /// consumer is already gone or sealed.
    pub fn send_map<Input, Map>(&self, input: Input, map: Map) -> Result<(), ControlClosed<Input>>
    where
        Map: FnOnce(Input) -> C,
    {
        if self.lane.core.consumer_gone.load(Ordering::Acquire) {
            return Err(ControlClosed(input));
        }
        if (self.lane.tail.load(Ordering::Acquire) & TAIL_CLOSED) != 0 {
            self.lane.core.wait_teardown_cut();
            return Err(ControlClosed(input));
        }
        let mapped = map(input);
        match self.lane.try_push(mapped) {
            Ok(()) => {
                self.lane.core.wake_consumer();
                Ok(())
            }
            Err(unconsumed) => {
                self.lane
                    .abandoned_mapped
                    .lock()
                    .expect("abandoned control tail poisoned")
                    .push(unconsumed);
                Ok(())
            }
        }
    }
}

/// Cloneable handle to one bounded user lane.
///
/// Every method acts on the lane the handle is bound to. Handles of both lanes
/// share one liveness count: [`Received::UserLaneClosed`] waits for all of them.
pub struct UserSender<U> {
    lanes: Arc<UserLanes<U>>,
    /// `High` only when `lanes.high` is provisioned.
    priority: UserPriority,
}

impl<U> Clone for UserSender<U> {
    fn clone(&self) -> Self {
        self.bound_to(self.priority)
    }
}

impl<U> Drop for UserSender<U> {
    fn drop(&mut self) {
        // Retire the sender permit BEFORE invoking any consumer waker so a
        // panicking waker cannot strand the count nonzero — see `ControlSender::drop`.
        #[cfg(loom)]
        self.lanes.core.notify.sync_point();
        if self.lanes.senders.fetch_sub(1, Ordering::Release) == 1 {
            self.lanes.core.wake_consumer();
        }
    }
}

impl<U> UserSender<U> {
    /// Another counting sender on the lane `priority`, which must be provisioned.
    fn bound_to(&self, priority: UserPriority) -> Self {
        self.lanes.senders.fetch_add(1, Ordering::Relaxed);
        Self {
            lanes: self.lanes.clone(),
            priority,
        }
    }

    /// A sender bound to the high lane, or `None` when the channel was built
    /// without one. Counts as a sender exactly like `Clone`.
    #[must_use]
    pub fn high(&self) -> Option<Self> {
        self.lanes
            .high
            .is_some()
            .then(|| self.bound_to(UserPriority::High))
    }

    /// The lane this sender is bound to.
    #[must_use]
    pub const fn priority(&self) -> UserPriority {
        self.priority
    }

    #[cfg(not(loom))]
    async fn send_option(&self, item: &mut Option<U>) -> RetainedSend {
        let core = &self.lanes.core;
        let ring = self.lanes.ring(self.priority);
        loop {
            if core.consumer_gone.load(Ordering::Acquire) {
                return RetainedSend::Closed;
            }
            match ring.try_push_option(core, item) {
                PushOutcome::Published => {
                    core.wake_consumer();
                    return RetainedSend::Admitted;
                }
                PushOutcome::Closed => return RetainedSend::Closed,
                PushOutcome::Full => {}
            }
            // Ring full: register before rechecking. A concurrent capacity
            // release or consumer teardown wakes this registration or leaves a permit.
            let notified = ring.send_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let _parked = ParkedSender::register(&ring.parked_senders);
            match ring.try_push_option(core, item) {
                PushOutcome::Published => {
                    core.wake_consumer();
                    return RetainedSend::Admitted;
                }
                PushOutcome::Closed => return RetainedSend::Closed,
                PushOutcome::Full => {}
            }
            if core.consumer_gone.load(Ordering::Acquire) {
                return RetainedSend::Closed;
            }
            notified.await;
            if core.consumer_gone.load(Ordering::Acquire) {
                return RetainedSend::Closed;
            }
        }
    }

    #[cfg(loom)]
    fn send_option_blocking(&self, item: &mut Option<U>) -> RetainedSend {
        let core = &self.lanes.core;
        let ring = self.lanes.ring(self.priority);
        loop {
            if core.consumer_gone.load(Ordering::Acquire) {
                return RetainedSend::Closed;
            }
            match ring.try_push_option(core, item) {
                PushOutcome::Published => {
                    core.wake_consumer();
                    return RetainedSend::Admitted;
                }
                PushOutcome::Closed => return RetainedSend::Closed,
                PushOutcome::Full => {}
            }
            // Register before rechecking, matching the async producer.
            ring.send_notify.enable();
            let _parked = ParkedSender::register(&ring.parked_senders);
            match ring.try_push_option(core, item) {
                PushOutcome::Published => {
                    core.wake_consumer();
                    return RetainedSend::Admitted;
                }
                PushOutcome::Closed => return RetainedSend::Closed,
                PushOutcome::Full => {}
            }
            if core.consumer_gone.load(Ordering::Acquire) {
                return RetainedSend::Closed;
            }
            ring.send_notify.wait();
            if core.consumer_gone.load(Ordering::Acquire) {
                return RetainedSend::Closed;
            }
        }
    }

    /// Enqueue a user message, awaiting capacity (backpressure).
    ///
    /// The send linearizes at the ring-slot publish. If the consumer is
    /// dropped while this send is blocked on a full ring, teardown releases
    /// it with its payload — a blocked send never reports success for an
    /// item that was not enqueued.
    ///
    /// # Errors
    /// Returns [`UserClosed`] carrying `item` if the consumer is gone —
    /// including when teardown releases a send blocked on a full ring.
    #[cfg(not(loom))]
    pub async fn send(&self, item: U) -> Result<(), UserClosed<U>> {
        let mut slot = Some(item);
        match self.send_option(&mut slot).await {
            RetainedSend::Admitted => Ok(()),
            RetainedSend::Closed => Err(UserClosed(
                slot.take().expect("closed send retains its original item"),
            )),
            RetainedSend::Empty => unreachable!("slot was initialized with Some"),
        }
    }

    /// Blocking twin of `send`, compiled ONLY under `cfg(loom)`: the same
    /// register/recheck/park protocol, with the sync
    /// `Notify` stand-in's `wait()` in place of the `Notified` future.
    /// Drives the loom model in `tests/loom.rs`.
    #[cfg(loom)]
    #[doc(hidden)]
    pub fn send_blocking(&self, item: U) -> Result<(), UserClosed<U>> {
        let mut slot = Some(item);
        match self.send_option_blocking(&mut slot) {
            RetainedSend::Admitted => Ok(()),
            RetainedSend::Closed => Err(UserClosed(
                slot.take().expect("closed send retains its original item"),
            )),
            RetainedSend::Empty => unreachable!("slot was initialized with Some"),
        }
    }

    /// Enqueue a user message without blocking.
    ///
    /// # Errors
    /// [`TrySendError::Full`] if the lane is at capacity, [`TrySendError::Closed`]
    /// if the consumer is gone — each carrying `item` back.
    #[inline]
    pub fn try_send(&self, item: U) -> Result<(), TrySendError<U>> {
        let core = &self.lanes.core;
        if core.consumer_gone.load(Ordering::Acquire) {
            return Err(TrySendError::Closed(item));
        }
        let mut slot = Some(item);
        match self
            .lanes
            .ring(self.priority)
            .try_push_option(core, &mut slot)
        {
            PushOutcome::Published => {
                core.wake_consumer();
                Ok(())
            }
            PushOutcome::Full => Err(TrySendError::Full(
                slot.take()
                    .expect("full try_push retains its original item"),
            )),
            PushOutcome::Closed => Err(TrySendError::Closed(
                slot.take()
                    .expect("closed try_push retains its original item"),
            )),
        }
    }

    /// Derive a non-owning anchor from this sender (address-table
    /// endpoint), bound to the same lane. The anchor holds no liveness: the
    /// user lanes close when the last counting `UserSender` drops even while
    /// anchors are held.
    #[must_use]
    pub fn anchor(&self) -> UserAnchor<U> {
        #[cfg(not(loom))]
        let lanes = Arc::downgrade(&self.lanes);
        #[cfg(loom)]
        let lanes = self.lanes.clone();
        UserAnchor {
            lanes,
            priority: self.priority,
            has_high_lane: self.lanes.high.is_some(),
        }
    }

    /// Observe point-in-time occupancy of this sender's lane without blocking
    /// or modifying admission state.
    #[must_use]
    pub fn occupancy(&self) -> UserOccupancy {
        self.lanes.ring(self.priority).occupancy()
    }
}

/// Non-owning weak capability to one user lane (address-table
/// endpoint). Holds no liveness: the lanes close when the last counting
/// [`UserSender`] drops even while anchors are held. Every delivery first
/// atomically acquires a temporary live [`UserSender`], so a delivery racing
/// the last sender drop either linearizes entirely before `UserLaneClosed`
/// or fails with its payload entirely after.
///
/// Under `cfg(loom)` the anchor holds a strong `Arc` instead of a `Weak`
/// (loom's `Arc` has no `downgrade`): the semantic liveness is governed by
/// the `senders` counter, NOT the strong count, so the model stays faithful
/// — the strong-ref distinction is pure memory reclamation, covered on
/// hardware by `tests/leak.rs`.
pub struct UserAnchor<U> {
    #[cfg(not(loom))]
    lanes: Weak<UserLanes<U>>,
    #[cfg(loom)]
    lanes: Arc<UserLanes<U>>,
    priority: UserPriority,
    /// Copied from the fixed lane layout, so [`Self::high`] needs no upgrade.
    has_high_lane: bool,
}

/// Affine authority over user-message admission for an actor mailbox.
///
/// One owner admits to both user lanes: closing it closes both together.
///
/// Unlike [`UserSender`], this capability is deliberately not cloneable and
/// does not expose a counting sender. Cloneable addresses are obtained as
/// [`MailboxRef`]s instead. Consuming this owner with
/// [`MailboxOwner::close_admission`] prevents every stale reference from
/// acquiring a new delivery permit while allowing permits acquired before
/// the close to finish. The consumer can then receive every accepted message
/// followed by [`Received::UserLaneClosed`].
///
/// Dropping the owner has the same admission-closing effect. The explicit
/// method is preferred at graceful-retirement sites because it documents the
/// lifecycle transition.
#[must_use = "dropping the mailbox owner closes user-message admission"]
pub struct MailboxOwner<U> {
    admission: Arc<Mutex<MailboxAdmission<U>>>,
    has_high_lane: bool,
}

/// Admission is independent of the sender count: already acquired permits
/// retain their sender while this owner closes every subsequent acquisition.
/// Critical sections contain only enum replacement, sender cloning, and
/// read-only occupancy sampling: no user code, payload destruction, or await
/// can unwind while holding the lock.
enum MailboxAdmission<U> {
    Open(UserSender<U>),
    Closed,
}

impl<U> MailboxOwner<U> {
    /// Create another non-owning, cloneable address for this mailbox, bound to
    /// [`UserPriority::Normal`].
    #[must_use]
    pub fn actor_ref(&self) -> MailboxRef<U> {
        #[cfg(not(loom))]
        let admission = Arc::downgrade(&self.admission);
        #[cfg(loom)]
        let admission = self.admission.clone();
        MailboxRef {
            admission,
            priority: UserPriority::Normal,
            has_high_lane: self.has_high_lane,
        }
    }

    /// Observe point-in-time occupancy of the [`UserPriority::Normal`] lane
    /// without modifying admission state.
    #[must_use]
    pub fn occupancy(&self) -> UserOccupancy {
        let admission = self.admission.lock().expect("mailbox admission poisoned");
        match &*admission {
            MailboxAdmission::Open(sender) => sender.occupancy(),
            MailboxAdmission::Closed => {
                unreachable!("live MailboxOwner always holds Open admission")
            }
        }
    }

    /// Atomically close admission to both user lanes with respect to
    /// deliveries through every [`MailboxRef`], including stale clones.
    ///
    /// A racing delivery has exactly one of two outcomes: it acquired a
    /// temporary sender before this close and must be received before the
    /// terminal marker, or it receives its original payload back as closed.
    /// This operation does not destroy the consumer or discard queued work.
    pub fn close_admission(self) {
        drop(self);
    }
}

impl<U> Drop for MailboxOwner<U> {
    #[inline(never)]
    fn drop(&mut self) {
        let retired_admission = {
            let mut admission = self.admission.lock().expect("mailbox admission poisoned");
            replace(&mut *admission, MailboxAdmission::Closed)
        };
        // Final lane destruction can drop queued user payloads; release the
        // admission lock before dropping the durable sender and its lanes.
        if let MailboxAdmission::Open(sender) = &retired_admission {
            let mut wakes = IsolatedWakes::new();
            for ring in sender.lanes.rings() {
                wakes.run(|| ring.capacity_notify.notify_waiters());
            }
            wakes.propagate();
        }
        drop(retired_admission);
    }
}

/// Cloneable, non-owning actor address governed by a [`MailboxOwner`].
///
/// Every method acts on the user lane the address is bound to.
///
/// Each send acquires exactly one temporary admission permit. Unlike
/// [`UserAnchor`], this restricted address deliberately does not expose that
/// permit as a [`UserSender`], so code holding stale references cannot retain
/// or clone admission beyond an individual delivery operation.
pub struct MailboxRef<U> {
    #[cfg(not(loom))]
    admission: Weak<Mutex<MailboxAdmission<U>>>,
    #[cfg(loom)]
    admission: Arc<Mutex<MailboxAdmission<U>>>,
    priority: UserPriority,
    /// Copied from the fixed lane layout, so [`Self::high`] needs no upgrade.
    has_high_lane: bool,
}

impl<U> Clone for MailboxRef<U> {
    fn clone(&self) -> Self {
        Self {
            admission: self.admission.clone(),
            priority: self.priority,
            has_high_lane: self.has_high_lane,
        }
    }
}

impl<U> MailboxRef<U> {
    /// An address bound to the high lane, or `None` when unprovisioned.
    ///
    /// Answerable without upgrading the weak admission handle: the lane layout
    /// is fixed at [`mailbox_channel`] time and copied into every address, so
    /// the answer does not change after admission closes.
    #[must_use]
    pub fn high(&self) -> Option<Self> {
        self.has_high_lane.then(|| Self {
            priority: UserPriority::High,
            ..self.clone()
        })
    }

    /// The lane this address is bound to.
    #[must_use]
    pub const fn priority(&self) -> UserPriority {
        self.priority
    }

    /// Sample whether the next insertion ticket is free. `Pending` is safe to
    /// park on when the caller registered with `capacity_notify` first: every
    /// pop, admission closure and teardown broadcasts after taking effect.
    #[cfg(any(test, not(loom)))]
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        reason = "the observed insertion ticket uses the existing bounded u32 ring window"
    )]
    fn observe_capacity(&self, lanes: &UserLanes<U>) -> Poll<Capacity> {
        let core = &lanes.core;
        let ring = lanes.ring(self.priority);
        loop {
            let (position, ticket_difference) = {
                #[cfg(not(loom))]
                let Some(admission) = self.admission.upgrade() else {
                    return Poll::Ready(Capacity::Closed);
                };
                #[cfg(loom)]
                let admission = self.admission.clone();
                let admission = admission.lock().expect("mailbox admission poisoned");
                if matches!(&*admission, MailboxAdmission::Closed) {
                    return Poll::Ready(Capacity::Closed);
                }
                // Teardown seals the tail before it publishes `consumer_gone`,
                // so the seal alone reports a departed consumer.
                let position = ring.tail.load(Ordering::Acquire);
                if (position & TAIL_CLOSED) != 0 {
                    drop(admission);
                    core.wait_teardown_cut();
                    return Poll::Ready(Capacity::Closed);
                }
                let sequence = ring.slot(position).seq.load(Ordering::Acquire);
                (position, sequence.wrapping_sub(position as u32) as i32)
            };
            if ticket_difference == 0 {
                return Poll::Ready(Capacity::Available);
            }
            // Any change of `tail`, the seal included, makes the sample stale.
            if ticket_difference < 0 && ring.tail.load(Ordering::Acquire) == position {
                return Poll::Pending;
            }
        }
    }

    /// Wait until an insertion ticket is available on this address's lane or
    /// this mailbox closes.
    ///
    /// This operation takes no message, reserves no slot and holds no sender
    /// permit. Cancelling its future leaves outside originals untouched and
    /// does not keep admission open. An Available observation can be followed
    /// by Full or Closed from a later delivery attempt. Recheck any applicable
    /// authority before the existing nonwaiting attempt; readiness is no grant.
    ///
    /// With nonpanicking executor wakers, changes wake registered observers.
    /// Notification can propagate a custom waker's panic; sibling scheduling
    /// after that panic is not guaranteed. Closure still takes effect and
    /// original queued messages remain recoverable or owned until surrender.
    #[cfg(not(loom))]
    pub async fn wait_for_capacity(&self) -> Capacity {
        let lanes = {
            let Some(admission) = self.admission.upgrade() else {
                return Capacity::Closed;
            };
            let admission = admission.lock().expect("mailbox admission poisoned");
            match &*admission {
                MailboxAdmission::Open(sender) => sender.lanes.clone(),
                MailboxAdmission::Closed => return Capacity::Closed,
            }
        };
        let ring = lanes.ring(self.priority);
        loop {
            let notified = ring.capacity_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.observe_capacity(&lanes) {
                Poll::Ready(capacity) => return capacity,
                Poll::Pending => notified.await,
            }
        }
    }

    fn acquire_sender(&self) -> Option<UserSender<U>> {
        #[cfg(not(loom))]
        let admission = self.admission.upgrade()?;
        #[cfg(loom)]
        let admission = self.admission.clone();
        let sender = match &*admission.lock().expect("mailbox admission poisoned") {
            MailboxAdmission::Open(sender) => Some(sender.bound_to(self.priority)),
            MailboxAdmission::Closed => None,
        };
        // The lock and promoted admission Arc are gone before any delivery
        // awaits capacity; only the exact acquired UserSender remains live.
        sender
    }

    /// Deliver one message, awaiting bounded-lane capacity.
    ///
    /// Returns the original message if admission was already closed or the
    /// consumer disappeared before the message was accepted.
    #[cfg(not(loom))]
    pub async fn send(&self, item: U) -> Result<(), UserClosed<U>> {
        let Some(sender) = self.acquire_sender() else {
            return Err(UserClosed(item));
        };
        sender.send(item).await
    }

    /// Deliver one message from `item`, awaiting bounded-lane capacity while
    /// retaining the message in `item` until ring publication.
    ///
    /// An empty slot (`item.is_none()`) is refused immediately with
    /// [`RetainedSend::Empty`] without acquiring an admission permit.
    /// Otherwise, the first poll acquires one counting pre-close admission
    /// permit and holds it across capacity waits; dropping the pending future
    /// or losing to admission closure / consumer teardown leaves the exact
    /// original value in `*item` and releases any held permit. Accepted
    /// delivery takes `*item` once at ring publication (`*item` becomes `None`)
    /// and returns [`RetainedSend::Admitted`].
    #[cfg(not(loom))]
    pub async fn send_retained(&self, item: &mut Option<U>) -> RetainedSend {
        if item.is_none() {
            return RetainedSend::Empty;
        }
        let Some(sender) = self.acquire_sender() else {
            return RetainedSend::Closed;
        };
        sender.send_option(item).await
    }

    /// Blocking twin of [`Self::send_retained`], compiled ONLY under `cfg(loom)`.
    #[cfg(loom)]
    #[doc(hidden)]
    pub fn send_retained_blocking(&self, item: &mut Option<U>) -> RetainedSend {
        if item.is_none() {
            return RetainedSend::Empty;
        }
        let Some(sender) = self.acquire_sender() else {
            return RetainedSend::Closed;
        };
        sender.send_option_blocking(item)
    }

    /// Try to deliver one message without waiting for capacity.
    ///
    /// A close racing this call either follows the accepted message in the
    /// receive stream or wins and returns the original message as closed.
    pub fn try_send(&self, item: U) -> Result<(), TrySendError<U>> {
        let Some(sender) = self.acquire_sender() else {
            return Err(TrySendError::Closed(item));
        };
        sender.try_send(item)
    }

    /// Observe point-in-time occupancy of this address's lane while mailbox
    /// admission is still open.
    ///
    /// Returns `None` once the owning [`MailboxOwner`] has closed admission.
    #[must_use]
    pub fn occupancy(&self) -> Option<UserOccupancy> {
        #[cfg(not(loom))]
        let admission = self.admission.upgrade()?;
        #[cfg(loom)]
        let admission = self.admission.clone();
        let guard = admission.lock().expect("mailbox admission poisoned");
        match &*guard {
            MailboxAdmission::Open(sender) => Some(sender.lanes.ring(self.priority).occupancy()),
            MailboxAdmission::Closed => None,
        }
    }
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

    /// Acquire a temporary live [`UserSender`] on this anchor's lane iff the
    /// user lanes are still open.
    ///
    /// The liveness increment is CONDITIONAL and atomic — one read-modify-
    /// write loop over the live-sender count that succeeds only while the
    /// count is nonzero. It never increments zero, so it can never resurrect
    /// a closed lane; a last-sender drop racing this upgrade is caught by
    /// the RMW reading zero, and the upgrade then fails with no side effect.
    /// The returned sender counts as live until dropped — held across an
    /// async send, released on success, error, or cancellation.
    #[must_use]
    pub fn upgrade(&self) -> Option<UserSender<U>> {
        // Strong ref first: the consumer or another sender keeps the lane
        // alive. Then the conditional RMW gates on the live-sender count —
        // the `Weak` step only fails once the lane is fully reclaimed.
        #[cfg(not(loom))]
        let lanes = self.lanes.upgrade()?;
        #[cfg(loom)]
        let lanes = self.lanes.clone();
        // Conditional: succeed only while the count is nonzero — a zero count
        // is terminal (the lane is closed) and must never be incremented, or
        // the anchor would resurrect the lane.
        let one_more = |live: usize| if live == 0 { None } else { live.checked_add(1) };
        #[cfg(not(loom))]
        let updated = lanes
            .senders
            .try_update(Ordering::Relaxed, Ordering::Relaxed, one_more);
        #[cfg(loom)]
        let updated = lanes
            .senders
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, one_more);
        updated.ok()?;
        Some(UserSender {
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
    #[cfg(not(loom))]
    pub async fn send(&self, item: U) -> Result<(), UserClosed<U>> {
        let Some(sender) = self.upgrade() else {
            return Err(UserClosed(item));
        };
        sender.send(item).await
    }

    /// Blocking twin of `send`, compiled ONLY under `cfg(loom)` — drives the
    /// anchor loom models in `tests/loom.rs`.
    #[cfg(loom)]
    #[doc(hidden)]
    pub fn send_blocking(&self, item: U) -> Result<(), UserClosed<U>> {
        let Some(sender) = self.upgrade() else {
            return Err(UserClosed(item));
        };
        sender.send_blocking(item)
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

    /// Observe point-in-time occupancy of this anchor's lane without acquiring
    /// a live sender permit.
    ///
    /// Returns `None` once all [`UserSender`] handles and the [`Consumer`] have
    /// been dropped and the lanes have been reclaimed.
    #[must_use]
    pub fn occupancy(&self) -> Option<UserOccupancy> {
        #[cfg(not(loom))]
        let lanes = self.lanes.upgrade()?;
        #[cfg(loom)]
        let lanes = self.lanes.clone();
        Some(lanes.ring(self.priority).occupancy())
    }
}

/// Pop the next published control in ticket order, advancing the consumer's
/// block cursor and reclaiming consumed blocks on each crossing. Expands to
/// a block expression evaluating to `Option<C>`; takes the consumer
/// identifier so it can run under `recv`'s split borrows.
macro_rules! pop_control {
    ($slf:ident) => {{
        let mut block = $slf.ctl_block;
        // SAFETY: `ctl_block` is always a live block (reclamation frees
        // only strictly behind it; the chain anchor lives until lane drop,
        // and the consumer holds an Arc on the lane).
        let b = unsafe { &*block };
        if $slf.ctl_head == (b.idx + 1) * CBLOCK_U64 {
            // Crossed a block boundary: the next block is linked before any
            // of its slots are published, so `null` means the lane is empty.
            let next = b.next.load(Ordering::Acquire);
            if next.is_null() {
                None
            } else {
                $slf.ctl_block = next;
                // The block just left is fully consumed; reclaim it (and
                // anything older) once no push can hold a hint into it.
                $slf.ctl.reclaim(next);
                block = next;
                // SAFETY: as above; `(ctl_head % CBLOCK_U64) as usize` is in bounds.
                let slot = unsafe { &(*block).slots[($slf.ctl_head % CBLOCK_U64) as usize] };
                if slot.state.load(Ordering::Acquire) == CSLOT_PUBLISHED {
                    // SAFETY: `CSLOT_PUBLISHED` (Acquire) orders the producer's
                    // write before this read; only the consumer pops, and each
                    // slot is published once.
                    let v = unsafe { slot.val.get().read().assume_init() };
                    $slf.ctl_head = $slf.ctl_head.wrapping_add(1);
                    Some(v)
                } else {
                    None
                }
            }
        } else {
            // SAFETY: as above; `(ctl_head % CBLOCK_U64) as usize` is in bounds.
            let slot = unsafe { &(*block).slots[($slf.ctl_head % CBLOCK_U64) as usize] };
            let __r = slot.state.load(Ordering::Acquire) == CSLOT_PUBLISHED;
            if __r {
                // SAFETY: as above.
                let v = unsafe { slot.val.get().read().assume_init() };
                $slf.ctl_head = $slf.ctl_head.wrapping_add(1);
                Some(v)
            } else {
                None
            }
        }
    }};
}

/// The control aging window in force outside and inside control debt.
struct ControlWindow {
    aging: NonZeroUsize,
    /// `ControlDebt` with its aging cap already widened to
    /// `max(debt.aging, control_aging)`.
    debt: Option<ControlDebt>,
}

/// Consumer-local scheduling state: the configured caps and the streaks they
/// are compared with.
struct Fairness {
    /// `None` = control strictly outranks both user lanes.
    control: Option<ControlWindow>,
    /// `None` = the high lane strictly outranks the normal lane.
    high_aging: Option<NonZeroUsize>,
    /// Consecutive control dequeues since the last user slot was served. Each
    /// one consumed a distinct control ticket and tickets stay below
    /// [`MAX_TICKETS`], so counting needs no cap to rule out overflow.
    control_streak: u64,
    /// High dequeues since the last normal dequeue; never exceeds `high_aging`.
    /// A control dequeue leaves it alone: resetting it there would let
    /// `C H C H …` starve the normal lane.
    high_streak: usize,
}

impl Fairness {
    fn new(cfg: &Config) -> Self {
        let control = cfg.control_aging.map(|aging| ControlWindow {
            aging,
            debt: cfg.control_debt.map(|debt| ControlDebt {
                depth: debt.depth,
                aging: debt.aging.max(aging),
            }),
        });
        Self {
            control,
            high_aging: cfg.high.and_then(|lane| lane.aging),
            control_streak: 0,
            high_streak: 0,
        }
    }

    /// True when the next slot belongs to a waiting user item. `control_depth`
    /// is sampled only once the undebted window is spent.
    #[inline]
    fn user_is_due(&self, control_depth: impl FnOnce() -> u64) -> bool {
        self.control.as_ref().is_some_and(|window| {
            self.control_streak >= window.aging.get() as u64
                && window.debt.is_none_or(|debt| {
                    self.control_streak >= debt.aging.get() as u64
                        || control_depth() < debt.depth.get() as u64
                })
        })
    }

    /// True when the next user slot belongs to a waiting normal item.
    #[inline]
    fn normal_is_due(&self) -> bool {
        self.high_aging
            .is_some_and(|cap| self.high_streak >= cap.get())
    }

    #[inline]
    const fn note_control(&mut self) {
        self.control_streak += 1;
    }

    #[inline]
    fn note_high(&mut self) {
        self.control_streak = 0;
        if self
            .high_aging
            .is_some_and(|cap| self.high_streak < cap.get())
        {
            self.high_streak += 1;
        }
    }

    /// A normal item or the end-marker took the user slot.
    #[inline]
    fn note_normal_or_closed(&mut self) {
        self.control_streak = 0;
        self.high_streak = 0;
    }
}

/// The exact ticket cutoffs of one teardown across every lane.
struct TeardownCut {
    control: u64,
    high: Option<u64>,
    normal: u64,
}

/// Runs wake calls so that a panicking waker cannot suppress a later one.
struct IsolatedWakes {
    first_panic: Option<Box<dyn Any + Send>>,
}

impl IsolatedWakes {
    const fn new() -> Self {
        Self { first_panic: None }
    }

    #[inline(never)]
    fn run(&mut self, wake: impl FnOnce()) {
        if let Err(payload) = catch_unwind(AssertUnwindSafe(wake)) {
            self.record_panic(payload);
        }
    }

    #[cold]
    #[inline(never)]
    fn record_panic(&mut self, payload: Box<dyn Any + Send>) {
        if self.first_panic.is_none() {
            self.first_panic = Some(payload);
        } else if let Err(drop_panic) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
            // A secondary panic payload can itself panic on drop.
            forget(drop_panic);
        }
    }

    /// Continue the first panic, if any wake call panicked.
    #[cold]
    #[inline(never)]
    fn propagate(self) {
        if let Some(payload) = self.first_panic {
            resume_unwind(payload);
        }
    }
}

/// The single consumer that merges the control lane and the user lanes.
pub struct Consumer<C, U> {
    ctl: Arc<ControlLane<C>>,
    usr: Arc<UserLanes<U>>,
    /// Item read out of the normal ring whose dequeue wakes have not returned.
    retained_normal: Option<U>,
    /// The same for the high ring. One slot per ring keeps an item on its own
    /// lane when a wake panics and the next user slot serves the other ring.
    retained_high: Option<U>,
    core: Arc<Core>,
    fairness: Fairness,
    /// Consumer-side control pop ticket (plain counter, no atomic).
    ctl_head: u64,
    /// Block containing `ctl_head`; consumer-only. Blocks strictly behind
    /// it are reclaimed by `ControlLane::reclaim` as the cursor crosses
    /// boundaries; the cursor block itself is freed at lane drop.
    ctl_block: *mut CBlock<C>,
    /// One-shot latch: the `Received::UserLaneClosed` end-marker has been
    /// delivered. Plain consumer-side state — the consumer is single-owner,
    /// so no atomics.
    usr_closed_reported: bool,
}

// Consumer has no structural pin projections or self-references.
// Queued and retained payloads are never pinned through this owner.
impl<C, U> Unpin for Consumer<C, U> {}

// SAFETY: `ctl_block` is dereferenced only by the consumer that owns it, and
// the pointee outlives the consumer (freed in `ControlLane::drop`, and the
// consumer holds an `Arc<ControlLane<C>>`).
unsafe impl<C: Send, U: Send> Send for Consumer<C, U> {}

/// Dequeue one user item in lane order and RETURN it from the enclosing
/// function; falls through when no user lane has one. Each ring pops through
/// its own retained slot, so the tag is always the lane the item was sent on.
///
/// This and the two macros below return from the call site instead of yielding
/// an `Option<Received<C, U>>`: moving that value through helper calls cost
/// about 1 ns per receive (measured against 0.1.8).
macro_rules! return_user_item {
    ($slf:ident) => {
        if let Some(high) = &$slf.usr.high {
            if $slf.fairness.normal_is_due()
                && let Some(item) = $slf.usr.normal.pop(&mut $slf.retained_normal)
            {
                $slf.fairness.note_normal_or_closed();
                return Some(Received::User {
                    priority: UserPriority::Normal,
                    item,
                });
            }
            if let Some(item) = high.pop(&mut $slf.retained_high) {
                $slf.fairness.note_high();
                return Some(Received::User {
                    priority: UserPriority::High,
                    item,
                });
            }
        }
        if let Some(item) = $slf.usr.normal.pop(&mut $slf.retained_normal) {
            $slf.fairness.note_normal_or_closed();
            return Some(Received::User {
                priority: UserPriority::Normal,
                item,
            });
        }
    };
}

/// Serve one user slot: return a user item, or the one-shot end-marker once
/// both rings are drained and TERMINALLY closed; otherwise fall through.
/// `closed()` is monotone (a zero sender count can never rise again), so a
/// stale read can only delay the marker a loop turn, never fire it early.
macro_rules! return_user_slot {
    ($slf:ident) => {{
        return_user_item!($slf);
        if !$slf.usr_closed_reported && $slf.usr.closed() {
            // The `closed()` read (Acquire) synchronizes with the last sender's
            // `fetch_sub(Release)`, so every item published to either ring
            // before that decrement is visible now — re-pop once before
            // declaring the end-marker, so a delivery racing the last drop
            // cannot publish an item AFTER it. A zero sender count is terminal
            // (the anchor's conditional increment refuses it), so one re-pop
            // exhausts the possibilities.
            return_user_item!($slf);
            $slf.usr_closed_reported = true;
            $slf.fairness.note_normal_or_closed();
            return Some(Received::UserLaneClosed);
        }
    }};
}

/// One pass of the dequeue policy: a due user slot, then control, then a user
/// slot. Falls through when every lane was observed empty. Takes the consumer
/// identifier so it can run while a `Notified` registration borrows `core`.
macro_rules! return_next_ready {
    ($slf:ident) => {{
        if $slf
            .fairness
            .user_is_due(|| $slf.ctl.depth_from($slf.ctl_head))
        {
            return_user_slot!($slf);
        }
        if let Some(c) = pop_control!($slf) {
            $slf.fairness.note_control();
            return Some(Received::Control(c));
        }
        return_user_slot!($slf);
    }};
}

impl<C, U> Consumer<C, U> {
    /// Receive the next item.
    ///
    /// Returns `None` once every lane is closed and empty.
    ///
    /// POLICY: control first, then [`UserPriority::High`], then
    /// [`UserPriority::Normal`], with an optional aging cap at each step (see
    /// the crate documentation for the resulting bounds). After
    /// [`Config::with_control_aging`] consecutive control dequeues one waiting
    /// user item is forced through; [`ControlDebt`] widens that window while
    /// the control backlog is deep. After [`HighLane::with_aging`] high
    /// dequeues the next user slot goes to a waiting normal item. A forced slot
    /// that finds its lane empty falls through and stays due.
    ///
    /// Once every [`UserSender`] is gone AND both rings are drained, the
    /// one-shot end-marker ([`Received::UserLaneClosed`]) takes a user slot:
    /// control keeps its priority over it, aging forces it through exactly as
    /// for a user item, and it resets both streaks.
    #[cfg(not(loom))]
    pub async fn recv(&mut self) -> Option<Received<C, U>> {
        loop {
            return_next_ready!(self);
            if self.ctl.closed() && self.usr.closed() {
                // Every lane closed: no item can arrive anymore. Sweep TWICE:
                // items pushed by departing senders are visible here via the
                // `senders` RMW release chain; under loom's (deliberately
                // over-approximating) visibility model a single read may
                // still come back stale, and a stale read cannot repeat
                // within one activation. The second pass is free on
                // hardware — it happens once per channel, at teardown.
                return_next_ready!(self);
                return_next_ready!(self);
                return None;
            }

            // Register before rechecking: a concurrent publication or
            // last-sender drop wakes this registration or leaves a permit.
            // The end-marker is observable from this path too, so the consumer
            // never parks on dead user lanes.
            let notified = self.core.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            return_next_ready!(self);
            if self.ctl.closed() && self.usr.closed() {
                continue; // loop around to the sweep-and-`None` path
            }
            notified.await;
        }
    }

    /// Blocking twin of `recv`, compiled ONLY under `cfg(loom)`: the same
    /// policy pass and consumer registration protocol, with the
    /// sync `Notify` stand-in's `wait()` in place of the `Notified`
    /// future. Drives the loom model in `tests/loom.rs`.
    #[cfg(loom)]
    #[doc(hidden)]
    pub fn recv_blocking(&mut self) -> Option<Received<C, U>> {
        loop {
            return_next_ready!(self);
            if self.ctl.closed() && self.usr.closed() {
                // Synchronize with the departing senders' notification locks so
                // their publishes are visible to the sweep (loom's visibility
                // model does not honor the atomic release chain alone); then
                // sweep TWICE (see the async `recv` for why). The sync point
                // also publishes the final `senders` decrement, so the user
                // slots below observe the closure.
                self.core.notify.sync_point();
                return_next_ready!(self);
                return_next_ready!(self);
                return None;
            }

            // Register before rechecking, matching the async consumer.
            self.core.notify.enable();

            return_next_ready!(self);
            if self.ctl.closed() && self.usr.closed() {
                continue;
            }
            self.core.notify.wait();
        }
    }

    /// Receive the next CONTROL item only, never consuming a user lane.
    /// `None` once the control lane is closed and drained. Cancel-safe under
    /// the same registration protocol as `recv`; a user-lane push may cause a
    /// spurious wake (one extra loop turn), never a lost wakeup and never a
    /// consumed user item. The fairness streaks are untouched.
    #[cfg(not(loom))]
    pub async fn recv_control(&mut self) -> Option<C> {
        let core = &self.core;
        loop {
            if let Some(c) = pop_control!(self) {
                return Some(c);
            }
            if self.ctl.closed() {
                // Control lane closed: no item can arrive anymore. Sweep
                // TWICE — the same discipline `recv` documents for the
                // both-closed path (departing control senders' publishes).
                if let Some(c) = pop_control!(self) {
                    return Some(c);
                }
                if let Some(c) = pop_control!(self) {
                    return Some(c);
                }
                return None;
            }

            // Park with the identical register-then-recheck protocol
            // as `recv`, minus all user-lane interaction.
            let notified = core.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if let Some(c) = pop_control!(self) {
                return Some(c);
            }
            if self.ctl.closed() {
                continue; // loop around to the sweep-and-`None` path
            }
            notified.await;
        }
    }

    /// The `cfg(loom)` blocking twin (drives the loom model).
    #[cfg(loom)]
    #[doc(hidden)]
    pub fn recv_control_blocking(&mut self) -> Option<C> {
        let core = &self.core;
        loop {
            if let Some(c) = pop_control!(self) {
                return Some(c);
            }
            if self.ctl.closed() {
                // Same double-sweep discipline as `recv_blocking`'s
                // both-closed path: synchronize with the departing control
                // senders' notification locks, then sweep TWICE.
                core.notify.sync_point();
                if let Some(c) = pop_control!(self) {
                    return Some(c);
                }
                if let Some(c) = pop_control!(self) {
                    return Some(c);
                }
                return None;
            }

            // The identical register-then-recheck protocol as
            // `recv_blocking`, minus all user-lane interaction.
            core.notify.enable();

            if let Some(c) = pop_control!(self) {
                return Some(c);
            }
            if self.ctl.closed() {
                continue;
            }
            core.notify.wait();
        }
    }

    /// Observe point-in-time occupancy of every lane from the consumer side.
    #[must_use]
    pub fn occupancy(&self) -> LaneOccupancy {
        LaneOccupancy {
            normal: self.usr.normal.occupancy(),
            high: self.usr.high.as_ref().map(Ring::occupancy),
            control_depth: self.ctl.depth_from(self.ctl_head),
        }
    }

    /// Consume the consumer and return everything still queued on every lane,
    /// in FIFO order within each lane (P6 teardown seam).
    ///
    /// # Teardown cut
    ///
    /// Establishes one explicit linearizable teardown cut across every lane:
    /// under `Core::teardown_cut`, ticket allocation on every lane is sealed
    /// and every already-reserved unread slot up to each cutoff is atomically
    /// finalized to published or cancelled BEFORE `consumer_gone` becomes
    /// observable to any caller. Every acknowledged, unread item from a direct
    /// send is returned here in lane FIFO order. Every losing
    /// [`UserSender`], [`UserAnchor`], [`MailboxRef`], or
    /// [`ControlSender::send`] returns its exact original input strictly after
    /// the cut without requiring arbitrary future polls (see
    /// [`ControlSender::send_map`] for the post-conversion mapping exception).
    #[must_use]
    pub fn drain(mut self) -> Drained<C, U> {
        let Some(cut) = self.seal_and_cut_in_place() else {
            return Drained {
                control: Vec::new(),
                high: Vec::new(),
                normal: Vec::new(),
            };
        };
        // Notify waiters BEFORE moving published items out of the lanes so
        // a panicking foreign waker keeps queued originals owned by their
        // lanes until all lane handles drop.
        self.notify_teardown();
        let control = self.collect_cut_control(cut.control);
        let high = self
            .usr
            .high
            .as_ref()
            .zip(cut.high)
            .map_or_else(Vec::new, |(ring, cut_tail)| {
                ring.collect_cut(cut_tail, &mut self.retained_high)
            });
        let normal = self
            .usr
            .normal
            .collect_cut(cut.normal, &mut self.retained_normal);
        Drained {
            control,
            high,
            normal,
        }
    }

    fn seal_and_cut_in_place(&self) -> Option<TeardownCut> {
        let _cut = self
            .core
            .teardown_cut
            .lock()
            .expect("teardown cut poisoned");
        if self.core.consumer_gone.load(Ordering::Relaxed) {
            return None;
        }
        let cut = TeardownCut {
            control: self.ctl.tail.fetch_or(TAIL_CLOSED, Ordering::AcqRel) & !TAIL_CLOSED,
            high: self.usr.high.as_ref().map(Ring::seal),
            normal: self.usr.normal.seal(),
        };
        self.cut_control_in_place(cut.control);
        if let Some((ring, cut_tail)) = self.usr.high.as_ref().zip(cut.high) {
            ring.cut_in_place(cut_tail);
        }
        self.usr.normal.cut_in_place(cut.normal);
        self.core.consumer_gone.store(true, Ordering::Release);
        Some(cut)
    }

    fn ensure_next_control_block(block: *mut CBlock<C>) -> *mut CBlock<C> {
        let next = unsafe { &*block }.next.load(Ordering::Acquire);
        if !next.is_null() {
            return next;
        }
        let fresh = Box::into_raw(CBlock::new(unsafe { &*block }.idx + 1));
        match unsafe { &*block }.next.compare_exchange(
            std::ptr::null_mut(),
            fresh,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => fresh,
            Err(actual) => {
                drop(unsafe { Box::from_raw(fresh) });
                actual
            }
        }
    }

    #[allow(
        clippy::cast_possible_truncation,
        reason = "`pos % CBLOCK_U64` is strictly bounded by `CBLOCK` (<= 64)"
    )]
    fn cut_control_in_place(&self, cut_tail: u64) {
        let mut pos = self.ctl_head;
        let mut block = self.ctl_block;
        while pos < cut_tail {
            let b = unsafe { &*block };
            if pos == (b.idx + 1) * CBLOCK_U64 {
                block = Self::ensure_next_control_block(block);
            }
            debug_assert_eq!(unsafe { &*block }.idx, pos / CBLOCK_U64);
            let slot = unsafe { &(*block).slots[(pos % CBLOCK_U64) as usize] };
            if let Err(actual) = slot.state.compare_exchange(
                CSLOT_EMPTY,
                CSLOT_CANCELLED,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                debug_assert_eq!(actual, CSLOT_PUBLISHED);
            }
            pos += 1;
        }
        self.ctl.consumed.store(self.ctl_head, Ordering::Release);
    }

    #[allow(
        clippy::cast_possible_truncation,
        reason = "`pos % CBLOCK_U64` is strictly bounded by `CBLOCK` (<= 64)"
    )]
    fn collect_cut_control(&mut self, cut_tail: u64) -> Vec<C> {
        let mut control = Vec::new();
        let mut pos = self.ctl_head;
        let mut block = self.ctl_block;
        while pos < cut_tail {
            let b = unsafe { &*block };
            if pos == (b.idx + 1) * CBLOCK_U64 {
                block = unsafe { &*block }.next.load(Ordering::Acquire);
                debug_assert!(!block.is_null());
            }
            let slot = unsafe { &(*block).slots[(pos % CBLOCK_U64) as usize] };
            if slot.state.load(Ordering::Acquire) == CSLOT_PUBLISHED {
                // SAFETY: `CSLOT_PUBLISHED` (Acquire) orders the producer's
                // write before this read; exclusive consumer after cut.
                let v = unsafe { slot.val.get().read().assume_init() };
                slot.state.store(CSLOT_CONSUMED, Ordering::Relaxed);
                control.push(v);
            }
            pos += 1;
        }
        self.ctl_head = cut_tail;
        self.ctl_block = block;
        self.ctl.consumed.store(cut_tail, Ordering::Release);
        control
    }

    /// Idempotent teardown: seal every lane's ticket counter, cancel any
    /// reserved-but-unpublished slots while leaving published tail items for
    /// lane `Drop`, publish `consumer_gone`, then wake parked senders/observers.
    fn teardown(&mut self) {
        if self.seal_and_cut_in_place().is_some() {
            self.notify_teardown();
        }
    }

    #[inline(never)]
    fn notify_teardown(&self) {
        let mut wakes = IsolatedWakes::new();
        for ring in self.usr.rings() {
            wakes.run(|| ring.send_notify.notify_waiters());
            wakes.run(|| ring.capacity_notify.notify_waiters());
        }
        wakes.run(|| self.core.notify.notify_one());
        wakes.propagate();
    }
}

impl<C, U> Drop for Consumer<C, U> {
    fn drop(&mut self) {
        self.teardown();
    }
}

/// Build a priority channel: an unbounded control lane and the configured
/// bounded user lanes feeding one [`Consumer`].
///
/// ```
/// use communication::{Channel, Config, HighLane, Received, UserPriority, channel};
/// use std::num::NonZeroUsize;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # tokio::runtime::Builder::new_current_thread().build()?.block_on(async {
/// let capacity = NonZeroUsize::new(64).expect("64 is not zero");
/// let aging = NonZeroUsize::new(8).expect("8 is not zero");
/// let Channel { control, user, mut consumer } = channel::<&str, &str>(
///     Config::new(1024)
///         .with_control_aging(aging)
///         .with_high_lane(HighLane::new(capacity).with_aging(aging)),
/// );
/// let urgent = user.high().expect("the high lane is provisioned");
///
/// user.send("routine").await?;
/// urgent.send("urgent").await?;
/// control.send("stop")?;
///
/// assert_eq!(consumer.recv().await, Some(Received::Control("stop")));
/// assert_eq!(
///     consumer.recv().await,
///     Some(Received::User { priority: UserPriority::High, item: "urgent" })
/// );
/// assert_eq!(
///     consumer.recv().await,
///     Some(Received::User { priority: UserPriority::Normal, item: "routine" })
/// );
/// # Ok(())
/// # })
/// # }
/// ```
///
/// # Panics
///
/// Panics when a user lane's requested capacity exceeds `2^30`, the largest
/// ring the live `u32` ticket window allows.
#[must_use]
pub fn channel<C, U>(cfg: Config) -> Channel<C, U> {
    let core = Arc::new(Core {
        notify: Notify::new(),
        consumer_gone: AtomicBool::new(false),
        teardown_cut: Mutex::new(()),
    });
    let usr = Arc::new(UserLanes {
        normal: Ring::new(cfg.user_capacity),
        high: cfg.high.map(|lane| Ring::new(lane.capacity.get())),
        senders: AtomicUsize::new(1),
        core: core.clone(),
    });
    let first_block = Box::into_raw(CBlock::new(0));
    let ctl = Arc::new(ControlLane {
        tail: AtomicU64::new(0),
        tail_block: AtomicPtr::new(first_block),
        first_block: AtomicPtr::new(first_block),
        free_anchor: AtomicPtr::new(first_block),
        in_flight: AtomicUsize::new(0),
        consumed: AtomicU64::new(0),
        senders: AtomicUsize::new(1),
        abandoned_mapped: Mutex::new(Vec::new()),
        core: core.clone(),
    });
    Channel {
        control: ControlSender { lane: ctl.clone() },
        user: UserSender {
            lanes: usr.clone(),
            priority: UserPriority::Normal,
        },
        consumer: Consumer {
            ctl,
            usr,
            retained_normal: None,
            retained_high: None,
            core,
            fairness: Fairness::new(&cfg),
            ctl_head: 0,
            ctl_block: first_block,
            usr_closed_reported: false,
        },
    }
}

/// Build an actor-oriented channel with affine admission ownership.
///
/// The returned [`MailboxOwner`] is the sole durable sender for both user
/// lanes. External addresses are restricted [`MailboxRef`]s and therefore
/// neither keep the mailbox open, retain admission permits, nor resurrect the
/// mailbox after retirement. Call
/// [`MailboxOwner::close_admission`], continue receiving until
/// [`Received::UserLaneClosed`], and finally drop the control sender when no
/// further lifecycle traffic can arrive; [`Consumer::recv`] then drains to
/// `None`.
///
/// # Panics
///
/// Panics under the same capacity condition as [`channel`].
pub fn mailbox_channel<C, U>(cfg: Config) -> Mailbox<C, U> {
    let Channel {
        control,
        user,
        consumer,
    } = channel(cfg);
    let owner = MailboxOwner {
        admission: Arc::new(Mutex::new(MailboxAdmission::Open(user))),
        has_high_lane: cfg.high.is_some(),
    };
    let actor_ref = owner.actor_ref();
    Mailbox {
        control,
        owner,
        actor_ref,
        consumer,
    }
}

/// A parked producer is woken by the pops alone: the consumer here never parks
/// and, in the partial-pop tests, never drains the ring.
#[cfg(test)]
mod parked_producer_wake_tests {
    use super::{Channel, Config, Ordering, Received, UserPriority, channel};
    #[cfg(not(loom))]
    use std::pin::{Pin, pin};
    #[cfg(not(loom))]
    use std::sync::Arc;
    #[cfg(not(loom))]
    use std::sync::atomic::AtomicUsize;
    #[cfg(not(loom))]
    use std::task::{Context, Poll, Wake, Waker};

    const fn normal(item: u32) -> Option<Received<(), u32>> {
        Some(Received::User {
            priority: UserPriority::Normal,
            item,
        })
    }

    #[cfg(loom)]
    #[test]
    fn parked_producer_finishes_while_the_consumer_never_parks() {
        // The consumer blocks only on the producer's exit, so a schedule that
        // leaves the producer parked on the dry ring is a deadlock.
        loom::model(|| {
            let Channel {
                control: _control,
                user,
                mut consumer,
            } = channel::<(), u32>(Config::new(2));
            user.try_send(0).unwrap();
            assert_eq!(consumer.recv_blocking(), normal(0));
            user.try_send(1).unwrap();
            user.try_send(2).unwrap();
            let sender = user.clone();
            let producer = loom::thread::spawn(move || sender.send_blocking(3).unwrap());
            assert_eq!(consumer.recv_blocking(), normal(1));
            assert_eq!(consumer.recv_blocking(), normal(2));
            producer.join().unwrap();
            assert_eq!(consumer.recv_blocking(), normal(3));
        });
    }

    #[cfg(loom)]
    #[test]
    fn each_partial_pop_admits_one_of_two_parked_producers() {
        // Between pops the consumer blocks only on one producer's
        // acknowledgement, with an item still queued. A schedule in which a pop
        // frees a slot that no producer is woken for is a deadlock.
        loom::model(|| {
            let Channel {
                control: _control,
                user,
                mut consumer,
            } = channel::<(), u32>(Config::new(2));
            user.try_send(0).unwrap();
            assert_eq!(consumer.recv_blocking(), normal(0));
            user.try_send(1).unwrap();
            user.try_send(2).unwrap();
            let (admitted, acknowledged) = loom::sync::mpsc::channel();
            let producers = [3, 4].map(|item| {
                let sender = user.clone();
                let admitted = admitted.clone();
                loom::thread::spawn(move || {
                    sender.send_blocking(item).unwrap();
                    admitted.send(item).unwrap();
                })
            });

            assert_eq!(consumer.recv_blocking(), normal(1));
            let first = acknowledged.recv().unwrap();
            assert_eq!(consumer.recv_blocking(), normal(2));
            let second = acknowledged.recv().unwrap();
            assert_eq!(first + second, 7);
            for producer in producers {
                producer.join().unwrap();
            }
            assert_eq!(consumer.recv_blocking(), normal(first));
            assert_eq!(consumer.recv_blocking(), normal(second));
            assert_eq!(user.lanes.normal.parked_senders.load(Ordering::SeqCst), 0);
        });
    }

    #[cfg(not(loom))]
    struct Wakes(AtomicUsize);

    #[cfg(not(loom))]
    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[cfg(not(loom))]
    #[test]
    fn a_cancelled_send_passes_its_wake_to_the_next_parked_producer() {
        let Channel {
            control: _control,
            user,
            mut consumer,
        } = channel::<(), u32>(Config::new(2));
        user.try_send(0).unwrap();
        user.try_send(1).unwrap();
        let parked = || user.lanes.normal.parked_senders.load(Ordering::SeqCst);

        let wakes = [(); 2].map(|()| Arc::new(Wakes(AtomicUsize::new(0))));
        let counts = || wakes.each_ref().map(|wake| wake.0.load(Ordering::Relaxed));
        let mut cancelled = Box::pin(user.send(2));
        let mut survivor = Box::pin(user.send(3));
        let [first, second] = wakes.each_ref().map(|wake| Waker::from(wake.clone()));
        assert!(
            cancelled
                .as_mut()
                .poll(&mut Context::from_waker(&first))
                .is_pending()
        );
        assert!(
            survivor
                .as_mut()
                .poll(&mut Context::from_waker(&second))
                .is_pending()
        );
        assert_eq!(parked(), 2);

        assert_eq!(
            pin!(consumer.recv())
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(normal(0))
        );
        assert_eq!(counts(), [1, 0]);
        drop(cancelled);
        assert_eq!((counts(), parked()), ([1, 1], 1));
        assert!(matches!(
            survivor.as_mut().poll(&mut Context::from_waker(&second)),
            Poll::Ready(Ok(()))
        ));
        assert_eq!(parked(), 0);
    }

    #[cfg(not(loom))]
    #[test]
    fn a_pop_with_no_parked_producer_stores_no_permit() {
        let Channel {
            control: _control,
            user,
            mut consumer,
        } = channel::<(), u32>(Config::new(2));
        user.try_send(0).unwrap();
        assert_eq!(
            pin!(consumer.recv())
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(normal(0))
        );
        let mut registration = pin!(user.lanes.normal.send_notify.notified());
        assert!(!registration.as_mut().enable());
    }

    #[cfg(not(loom))]
    #[test]
    fn each_pop_wakes_the_next_parked_producer() {
        let Channel {
            control: _control,
            user,
            mut consumer,
        } = channel::<(), u32>(Config::new(2));
        let mut pop = || {
            pin!(consumer.recv())
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
        };
        user.try_send(0).unwrap();
        assert_eq!(pop(), Poll::Ready(normal(0)));
        user.try_send(1).unwrap();
        user.try_send(2).unwrap();

        let wakes = [(); 3].map(|()| Arc::new(Wakes(AtomicUsize::new(0))));
        let counts = || wakes.each_ref().map(|wake| wake.0.load(Ordering::Relaxed));
        let mut sends = [3, 4, 5].map(|item| Box::pin(user.send(item)));
        let poll_send = |send: Pin<&mut _>, wake: &Arc<Wakes>| {
            Future::poll(send, &mut Context::from_waker(&Waker::from(wake.clone())))
        };
        for (send, wake) in sends.iter_mut().zip(&wakes) {
            assert!(poll_send(send.as_mut(), wake).is_pending());
        }
        assert_eq!(counts(), [0, 0, 0]);

        assert_eq!(pop(), Poll::Ready(normal(1)));
        assert_eq!(counts(), [1, 0, 0], "one slot is free");
        assert_eq!(pop(), Poll::Ready(normal(2)));
        for (woken, expected) in [[1, 1, 0], [1, 1, 1], [1, 1, 1]].into_iter().enumerate() {
            assert_eq!(counts(), expected);
            let sent = poll_send(sends[woken].as_mut(), &wakes[woken]);
            assert!(matches!(sent, Poll::Ready(Ok(()))));
            let item = u32::try_from(woken).unwrap() + 3;
            assert_eq!(pop(), Poll::Ready(normal(item)));
        }
    }
}

#[cfg(test)]
mod mailbox_admission_tests {
    #[cfg(loom)]
    use super::{Capacity, MailboxAdmission, MailboxRef, Received, UserPriority};
    use super::{Config, Mailbox, TrySendError, mailbox_channel};
    #[cfg(loom)]
    use loom::{model, thread};
    #[cfg(loom)]
    use std::task::Poll;

    #[cfg(loom)]
    fn wait_for_capacity_in_model<U>(mailbox: &MailboxRef<U>) -> Capacity {
        let lanes = {
            let admission = mailbox.admission.lock().unwrap();
            match &*admission {
                MailboxAdmission::Open(sender) => sender.lanes.clone(),
                MailboxAdmission::Closed => return Capacity::Closed,
            }
        };
        let ring = lanes.ring(mailbox.priority);
        loop {
            let generation = ring.capacity_notify.broadcast_generation();
            match mailbox.observe_capacity(&lanes) {
                Poll::Ready(capacity) => return capacity,
                Poll::Pending => ring.capacity_notify.wait_for_broadcast(generation),
            }
        }
    }

    #[cfg(loom)]
    #[test]
    fn capacity_model_dequeue_races_registration_without_an_extra_delivery() {
        model(|| {
            let Mailbox {
                control,
                owner,
                actor_ref: mailbox,
                consumer: mut receiver,
            } = mailbox_channel::<(), u32>(Config::new(2));
            mailbox.try_send(11).unwrap();
            mailbox.try_send(13).unwrap();
            let observed = thread::spawn(move || wait_for_capacity_in_model(&mailbox));
            let first = receiver.recv_blocking();
            let capacity = observed.join().unwrap();
            owner.close_admission();
            drop(control);
            let second = receiver.recv_blocking();
            let terminal = receiver.recv_blocking();
            let exhausted = receiver.recv_blocking();
            let trace = [first, second, terminal, exhausted];
            let expected = [
                Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 11,
                }),
                Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 13,
                }),
                Some(Received::UserLaneClosed),
                None,
            ];
            assert_eq!(capacity, Capacity::Available);
            assert_eq!(trace, expected);
        });
    }

    #[cfg(loom)]
    #[test]
    fn capacity_model_owner_close_wakes_with_a_preclose_sender_alive() {
        model(|| {
            let Mailbox {
                control,
                owner,
                actor_ref: mailbox,
                consumer: mut receiver,
            } = mailbox_channel::<(), u32>(Config::new(2));
            mailbox.try_send(17).unwrap();
            mailbox.try_send(19).unwrap();
            let preclose = mailbox.acquire_sender().unwrap();
            let observer = mailbox.clone();
            let observed = thread::spawn(move || wait_for_capacity_in_model(&observer));
            owner.close_admission();
            let capacity = observed.join().unwrap();
            let rejected = mailbox.try_send(23);
            drop(preclose);
            drop(control);
            let first = receiver.recv_blocking();
            let second = receiver.recv_blocking();
            let terminal = receiver.recv_blocking();
            let exhausted = receiver.recv_blocking();
            let trace = [first, second, terminal, exhausted];
            let expected = [
                Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 17,
                }),
                Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 19,
                }),
                Some(Received::UserLaneClosed),
                None,
            ];
            assert_eq!(capacity, Capacity::Closed);
            assert!(matches!(&rejected, Err(TrySendError::Closed(23))));
            assert_eq!(trace, expected);
        });
    }

    #[cfg(loom)]
    #[test]
    fn capacity_model_consumer_teardown_wakes_and_preserves_the_drain() {
        model(|| {
            let Mailbox {
                control,
                owner,
                actor_ref: mailbox,
                consumer: receiver,
            } = mailbox_channel::<(), u32>(Config::new(2));
            mailbox.try_send(29).unwrap();
            mailbox.try_send(31).unwrap();
            let observer = mailbox.clone();
            let observed = thread::spawn(move || wait_for_capacity_in_model(&observer));
            let drained = receiver.drain();
            let capacity = observed.join().unwrap();
            owner.close_admission();
            drop(control);
            assert_eq!(capacity, Capacity::Closed);
            assert_eq!(drained.control, []);
            assert_eq!(drained.normal, [29, 31]);
        });
    }

    #[cfg(loom)]
    #[test]
    fn capacity_model_broadcast_before_registration_survives_competing_refill() {
        model(|| {
            let Mailbox {
                control,
                owner,
                actor_ref: mailbox,
                consumer: mut receiver,
            } = mailbox_channel::<(), u32>(Config::new(2));
            mailbox.try_send(37).unwrap();
            mailbox.try_send(41).unwrap();
            let lanes = {
                let admission = mailbox.admission.lock().unwrap();
                match &*admission {
                    MailboxAdmission::Open(sender) => sender.lanes.clone(),
                    MailboxAdmission::Closed => panic!("the owner remains open"),
                }
            };
            let ring = lanes.ring(mailbox.priority);
            let generation = ring.capacity_notify.broadcast_generation();
            let first = receiver.recv_blocking();
            let competitor = mailbox.try_send(43);
            let capacity = mailbox.observe_capacity(&lanes);
            ring.capacity_notify.wait_for_broadcast(generation);
            owner.close_admission();
            drop(control);
            let second = receiver.recv_blocking();
            let third = receiver.recv_blocking();
            let terminal = receiver.recv_blocking();
            let exhausted = receiver.recv_blocking();
            let trace = [first, second, third, terminal, exhausted];
            let expected = [
                Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 37,
                }),
                Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 41,
                }),
                Some(Received::User {
                    priority: UserPriority::Normal,
                    item: 43,
                }),
                Some(Received::UserLaneClosed),
                None,
            ];
            assert!(matches!(&competitor, Ok(())));
            assert_eq!(capacity, Poll::Pending);
            assert_eq!(trace, expected);
        });
    }

    #[test]
    fn promoted_reference_cannot_extend_owner_admission() {
        let observe_closed_admission = || {
            let Mailbox {
                control,
                owner,
                actor_ref: mailbox,
                consumer: receiver,
            } = mailbox_channel::<(), u32>(Config::new(2));
            // Model a reference paused after promoting allocation liveness,
            // before taking the admission lock. Promotion is not authority.
            let promoted = owner.admission.clone();
            owner.close_admission();
            let rejected = mailbox.try_send(23);
            match rejected {
                Err(TrySendError::Closed(payload)) => assert_eq!(payload, 23),
                Err(TrySendError::Full(payload)) => {
                    panic!("closed admission reported full: {payload}")
                }
                Ok(()) => panic!("promoted allocation retained admission after owner close"),
            }
            drop((promoted, control, receiver));
        };
        #[cfg(loom)]
        loom::model(observe_closed_admission);
        #[cfg(not(loom))]
        observe_closed_admission();
    }

    #[cfg(loom)]
    #[test]
    fn send_retained_model_preclose_permit_empty_and_postclose_rejection() {
        model(|| {
            let Mailbox {
                control,
                owner,
                actor_ref: mailbox,
                consumer: mut receiver,
            } = mailbox_channel::<(), Box<u32>>(Config::new(2));
            let mut empty: Option<Box<u32>> = None;
            assert_eq!(
                mailbox.send_retained_blocking(&mut empty),
                super::RetainedSend::Empty
            );
            assert!(empty.is_none());

            mailbox.try_send(Box::new(1)).unwrap();
            mailbox.try_send(Box::new(2)).unwrap();

            let preclose_box = Box::new(3);
            let preclose_addr = std::ptr::from_ref(preclose_box.as_ref()) as usize;
            let preclose_ref = mailbox.clone();
            let preclose_handle = thread::spawn(move || {
                let mut slot = Some(preclose_box);
                let outcome = preclose_ref.send_retained_blocking(&mut slot);
                (outcome, slot)
            });

            owner.close_admission();
            assert_eq!(
                mailbox.send_retained_blocking(&mut empty),
                super::RetainedSend::Empty
            );

            let postclose_box = Box::new(4);
            let postclose_addr = std::ptr::from_ref(postclose_box.as_ref()) as usize;
            let mut postclose_slot = Some(postclose_box);
            assert_eq!(
                mailbox.send_retained_blocking(&mut postclose_slot),
                super::RetainedSend::Closed
            );
            let retained_postclose =
                postclose_slot.expect("closed send_retained preserves original payload");
            assert_eq!(
                std::ptr::from_ref(retained_postclose.as_ref()) as usize,
                postclose_addr
            );

            drop(control);
            let mut delivered = Vec::new();
            let mut marker_seen = false;
            while let Some(event) = receiver.recv_blocking() {
                match event {
                    Received::User { item, .. } => {
                        assert!(!marker_seen, "user item delivered after UserLaneClosed");
                        delivered.push((*item, std::ptr::from_ref(item.as_ref()) as usize));
                    }
                    Received::UserLaneClosed => marker_seen = true,
                    Received::Control(()) => unreachable!("no control traffic"),
                }
            }
            assert!(marker_seen);

            let (outcome, remaining) = preclose_handle.join().unwrap();
            match outcome {
                super::RetainedSend::Admitted => {
                    assert!(remaining.is_none());
                    assert_eq!(delivered.len(), 3);
                    assert_eq!(delivered[0].0, 1);
                    assert_eq!(delivered[1].0, 2);
                    assert_eq!(delivered[2], (3, preclose_addr));
                }
                super::RetainedSend::Closed => {
                    let recovered = remaining.expect("closed send_retained retains original");
                    assert_eq!(*recovered, 3);
                    assert_eq!(
                        std::ptr::from_ref(recovered.as_ref()) as usize,
                        preclose_addr
                    );
                    assert_eq!(delivered.len(), 2);
                    assert_eq!(delivered[0].0, 1);
                    assert_eq!(delivered[1].0, 2);
                }
                super::RetainedSend::Empty => panic!("non-empty slot reported Empty"),
            }
        });
    }

    #[cfg(loom)]
    #[test]
    fn send_retained_model_parked_on_full_ring_recovers_original_on_drain() {
        model(|| {
            let Mailbox {
                control,
                owner,
                actor_ref: mailbox,
                consumer: receiver,
            } = mailbox_channel::<(), Box<u32>>(Config::new(2));
            let b1 = Box::new(1);
            let a1 = std::ptr::from_ref(b1.as_ref()) as usize;
            let b2 = Box::new(2);
            let a2 = std::ptr::from_ref(b2.as_ref()) as usize;
            mailbox.try_send(b1).unwrap();
            mailbox.try_send(b2).unwrap();

            let b3 = Box::new(3);
            let a3 = std::ptr::from_ref(b3.as_ref()) as usize;
            let parked_ref = mailbox.clone();
            let parked = thread::spawn(move || {
                let mut slot = Some(b3);
                let outcome = parked_ref.send_retained_blocking(&mut slot);
                (outcome, slot)
            });

            let drained = receiver.drain();
            let (outcome, slot) = parked.join().unwrap();
            owner.close_admission();
            drop(control);

            assert_eq!(outcome, super::RetainedSend::Closed);
            let recovered = slot.expect("parked send_retained retains original on drain");
            assert_eq!(
                (*recovered, std::ptr::from_ref(recovered.as_ref()) as usize),
                (3, a3)
            );
            let drained_pairs: Vec<(u32, usize)> = drained
                .normal
                .iter()
                .map(|b| (**b, std::ptr::from_ref(b.as_ref()) as usize))
                .collect();
            assert_eq!(drained_pairs, [(1, a1), (2, a2)]);
        });
    }

    #[cfg(all(test, not(loom)))]
    mod drain_cut_seam_tests {
        use super::super::{
            CBLOCK, CBLOCK_U64, Capacity, Channel, Config, ControlClosed, HighLane, MAX_RING_LEN,
            MAX_TICKETS, Mailbox, Ordering, RetainedSend, TAIL_CLOSED, TrySendError, channel,
            mailbox_channel, ring_len, test_hooks,
        };
        use std::future::Future;
        use std::num::NonZeroUsize;
        use std::panic::{AssertUnwindSafe, catch_unwind};
        use std::pin::pin;
        use std::ptr;
        use std::sync::mpsc;
        use std::task::{Context, Poll, Waker};
        use std::thread;

        #[test]
        fn user_drain_cut_collects_acknowledged_b_past_reserved_unpublished_a() {
            let Mailbox {
                control,
                owner,
                actor_ref: mailbox,
                consumer: receiver,
            } = mailbox_channel::<(), Box<u32>>(Config::new(4));
            let seed = Box::new(10);
            let seed_addr = ptr::from_ref(seed.as_ref()) as usize;
            mailbox.try_send(seed).unwrap();

            let (claimed_tx, claimed_rx) = mpsc::channel();
            let (resume_tx, resume_rx) = mpsc::channel();

            let mailbox_a = mailbox.clone();
            let handle_a = thread::spawn(move || {
                test_hooks::install_user_claim_hook(move |pos| {
                    claimed_tx.send(pos).unwrap();
                    resume_rx.recv().unwrap();
                });
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap();
                let item_a = Box::new(20);
                let addr_a = ptr::from_ref(item_a.as_ref()) as usize;
                let mut slot_a = Some(item_a);
                let outcome = runtime.block_on(mailbox_a.send_retained(&mut slot_a));
                (outcome, slot_a, addr_a)
            });

            // Wait until Producer A has reserved ticket 1, paused before publishing.
            assert_eq!(claimed_rx.recv().unwrap(), 1);

            // Producer B reserves ticket 2 and acknowledges (`Admitted`) before `drain`.
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let item_b = Box::new(30);
            let addr_b = ptr::from_ref(item_b.as_ref()) as usize;
            let mut slot_b = Some(item_b);
            let outcome_b = runtime.block_on(mailbox.send_retained(&mut slot_b));
            assert_eq!(outcome_b, RetainedSend::Admitted);
            assert!(slot_b.is_none());

            // Drain runs while Producer A is STILL paused at reserved ticket 1.
            let drained = receiver.drain();
            let drained_items: Vec<(u32, usize)> = drained
                .normal
                .iter()
                .map(|b| (**b, ptr::from_ref(b.as_ref()) as usize))
                .collect();
            assert_eq!(drained_items, [(10, seed_addr), (30, addr_b)]);
            assert!(drained.control.is_empty());

            // Release Producer A: it loses at the teardown cut and retains its exact Box.
            resume_tx.send(()).unwrap();
            let (outcome_a, slot_a, addr_a) = handle_a.join().unwrap();
            assert_eq!(outcome_a, RetainedSend::Closed);
            let recovered_a = slot_a.expect("losing send_retained retains original payload");
            assert_eq!(*recovered_a, 20);
            assert_eq!(ptr::from_ref(recovered_a.as_ref()) as usize, addr_a);

            owner.close_admission();
            drop(control);
        }

        #[test]
        fn control_drain_cut_across_block_boundary_collects_acknowledged_b_and_returns_losing_a() {
            // Case 1: A reserves the last slot of block 0 (`CBLOCK - 1`), B commits
            // the first slot of block 1 (`CBLOCK`), then `drain` cuts across the boundary.
            {
                let Channel {
                    control,
                    user,
                    consumer: receiver,
                } = channel::<Box<usize>, ()>(Config::new(2));
                let mut expected_prefix = Vec::with_capacity(CBLOCK);
                for i in 0..(CBLOCK - 1) {
                    let b = Box::new(i);
                    expected_prefix.push((i, ptr::from_ref(b.as_ref()) as usize));
                    control.send(b).unwrap();
                }

                let (claimed_tx, claimed_rx) = mpsc::channel();
                let (resume_tx, resume_rx) = mpsc::channel();
                let ctl_a = control.clone();
                let handle_a = thread::spawn(move || {
                    test_hooks::install_control_claim_hook(move |pos| {
                        claimed_tx.send(pos).unwrap();
                        resume_rx.recv().unwrap();
                    });
                    let item_a = Box::new(10_001);
                    let addr_a = ptr::from_ref(item_a.as_ref()) as usize;
                    (ctl_a.send(item_a), addr_a)
                });

                assert_eq!(claimed_rx.recv().unwrap(), CBLOCK_U64 - 1);

                let item_b = Box::new(10_002);
                let addr_b = ptr::from_ref(item_b.as_ref()) as usize;
                control.send(item_b).unwrap();
                expected_prefix.push((10_002, addr_b));

                let drained = receiver.drain();
                let observed: Vec<(usize, usize)> = drained
                    .control
                    .iter()
                    .map(|b| (**b, ptr::from_ref(b.as_ref()) as usize))
                    .collect();
                assert_eq!(observed, expected_prefix);

                resume_tx.send(()).unwrap();
                let (res_a, addr_a) = handle_a.join().unwrap();
                let ControlClosed(recovered_a) =
                    res_a.expect_err("unpublished A must lose at control teardown cut");
                assert_eq!(*recovered_a, 10_001);
                assert_eq!(ptr::from_ref(recovered_a.as_ref()) as usize, addr_a);
                drop((control, user));
            }

            // Case 2: Block 0 is full (`0..CBLOCK`); A reserves `CBLOCK` (first slot of
            // block 1) and pauses BEFORE linking block 1; B links block 1 and commits
            // `CBLOCK + 1`; `drain` cuts and collects `0..CBLOCK` + B while A recovers its original.
            {
                let Channel {
                    control,
                    user,
                    consumer: receiver,
                } = channel::<Box<usize>, ()>(Config::new(2));
                let mut expected_prefix = Vec::with_capacity(CBLOCK + 1);
                for i in 0..CBLOCK {
                    let b = Box::new(i);
                    expected_prefix.push((i, ptr::from_ref(b.as_ref()) as usize));
                    control.send(b).unwrap();
                }

                let (claimed_tx, claimed_rx) = mpsc::channel();
                let (resume_tx, resume_rx) = mpsc::channel();
                let ctl_a = control.clone();
                let handle_a = thread::spawn(move || {
                    test_hooks::install_control_claim_hook(move |pos| {
                        claimed_tx.send(pos).unwrap();
                        resume_rx.recv().unwrap();
                    });
                    let item_a = Box::new(20_001);
                    let addr_a = ptr::from_ref(item_a.as_ref()) as usize;
                    (ctl_a.send(item_a), addr_a)
                });

                assert_eq!(claimed_rx.recv().unwrap(), CBLOCK_U64);

                let item_b = Box::new(20_002);
                let addr_b = ptr::from_ref(item_b.as_ref()) as usize;
                control.send(item_b).unwrap();
                expected_prefix.push((20_002, addr_b));

                let drained = receiver.drain();
                let observed: Vec<(usize, usize)> = drained
                    .control
                    .iter()
                    .map(|b| (**b, ptr::from_ref(b.as_ref()) as usize))
                    .collect();
                assert_eq!(observed, expected_prefix);

                resume_tx.send(()).unwrap();
                let (res_a, addr_a) = handle_a.join().unwrap();
                let ControlClosed(recovered_a) =
                    res_a.expect_err("unpublished A at block head must lose at teardown cut");
                assert_eq!(*recovered_a, 20_001);
                assert_eq!(ptr::from_ref(recovered_a.as_ref()) as usize, addr_a);
                drop((control, user));
            }

            // Case 3: Block 0 is full (`0..CBLOCK`); A reserves `CBLOCK` and pauses BEFORE
            // linking block 1 (`block_0.next` is still null!), and `drain` runs with NO B.
            // `drain` links block 1 itself to cancel slot `CBLOCK`, and A recovers its original.
            {
                let Channel {
                    control,
                    user,
                    consumer: receiver,
                } = channel::<Box<usize>, ()>(Config::new(2));
                let mut expected_prefix = Vec::with_capacity(CBLOCK);
                for i in 0..CBLOCK {
                    let b = Box::new(i);
                    expected_prefix.push((i, ptr::from_ref(b.as_ref()) as usize));
                    control.send(b).unwrap();
                }

                let (claimed_tx, claimed_rx) = mpsc::channel();
                let (resume_tx, resume_rx) = mpsc::channel();
                let ctl_a = control.clone();
                let handle_a = thread::spawn(move || {
                    test_hooks::install_control_claim_hook(move |pos| {
                        claimed_tx.send(pos).unwrap();
                        resume_rx.recv().unwrap();
                    });
                    let item_a = Box::new(30_001);
                    let addr_a = ptr::from_ref(item_a.as_ref()) as usize;
                    (ctl_a.send(item_a), addr_a)
                });

                assert_eq!(claimed_rx.recv().unwrap(), CBLOCK_U64);

                let drained = receiver.drain();
                let observed: Vec<(usize, usize)> = drained
                    .control
                    .iter()
                    .map(|b| (**b, ptr::from_ref(b.as_ref()) as usize))
                    .collect();
                assert_eq!(observed, expected_prefix);

                resume_tx.send(()).unwrap();
                let (res_a, addr_a) = handle_a.join().unwrap();
                let ControlClosed(recovered_a) =
                    res_a.expect_err("unpublished A with unlinked block must lose at teardown cut");
                assert_eq!(*recovered_a, 30_001);
                assert_eq!(ptr::from_ref(recovered_a.as_ref()) as usize, addr_a);
                drop((control, user));
            }
        }

        #[test]
        fn control_reclaim_across_eight_blocks_preserves_paused_producer_target_and_order() {
            let Channel {
                control,
                user,
                consumer: mut receiver,
            } = channel::<Box<usize>, ()>(Config::new(2));
            let prefix_len = 8 * CBLOCK;
            for i in 0..prefix_len {
                control.send(Box::new(i)).unwrap();
            }

            // Producer A claims ticket `8 * CBLOCK` (first slot of block 8) while
            // `tail_block` still points at block 7, then pauses before entering
            // block lookup.
            let (claimed_tx, claimed_rx) = mpsc::channel();
            let (resume_tx, resume_rx) = mpsc::channel();
            let ctl_a = control.clone();
            let handle_a = thread::spawn(move || {
                test_hooks::install_control_claim_hook(move |pos| {
                    claimed_tx.send(pos).unwrap();
                    resume_rx.recv().unwrap();
                });
                let item_a = Box::new(prefix_len);
                let addr_a = ptr::from_ref(item_a.as_ref()) as usize;
                ctl_a.send(item_a).unwrap();
                addr_a
            });
            assert_eq!(claimed_rx.recv().unwrap(), 8 * CBLOCK_U64);

            // Another producer links blocks 8 and 9, advancing `tail_block` to block 9.
            for i in (prefix_len + 1)..=(9 * CBLOCK) {
                control.send(Box::new(i)).unwrap();
            }

            // Pop all `8 * CBLOCK` items in blocks 0..8, then poll `recv_control`
            // once more so `pop_control!` crosses into block 8 (`8 % 8 == 0`) and
            // runs `reclaim`, freeing retired blocks 0..8 (including block 7!).
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            for expected in 0..prefix_len {
                let got = runtime.block_on(receiver.recv_control()).unwrap();
                assert_eq!(*got, expected);
            }
            {
                let mut noop_cx = Context::from_waker(Waker::noop());
                let mut fut = pin!(receiver.recv_control());
                assert!(fut.as_mut().poll(&mut noop_cx).is_pending());
            }
            let free_anchor_idx = unsafe { &*receiver.ctl.free_anchor.load(Ordering::Acquire) }.idx;
            assert_eq!(
                free_anchor_idx, 8,
                "blocks 0..8 (including block 7) must be reclaimed before Producer A resumes"
            );

            // Resume Producer A: `InFlightGuard` + `first_block` fallback safely
            // locates block 8 without touching freed block 7.
            resume_tx.send(()).unwrap();
            let addr_a = handle_a.join().unwrap();

            let first_after = runtime.block_on(receiver.recv_control()).unwrap();
            assert_eq!(*first_after, prefix_len);
            assert_eq!(ptr::from_ref(first_after.as_ref()) as usize, addr_a);
            for expected in (prefix_len + 1)..=(9 * CBLOCK) {
                let got = runtime.block_on(receiver.recv_control()).unwrap();
                assert_eq!(*got, expected);
            }
            drop((control, user, receiver));
        }

        #[test]
        fn control_reclaim_keeps_block_held_by_paused_producer() {
            let Channel {
                control,
                user: _user,
                consumer: mut receiver,
            } = channel::<Box<usize>, ()>(Config::new(2));
            let boundary = 8 * CBLOCK;
            for i in 0..boundary {
                control.send(Box::new(i)).unwrap();
            }
            let hint = control.lane.tail_block.load(Ordering::Acquire);
            assert_eq!(unsafe { &*hint }.idx, 7);

            // A holds the hint to block 7 while waiting to publish in block 8.
            let (loaded_tx, loaded_rx) = mpsc::channel();
            let (resume_tx, resume_rx) = mpsc::channel();
            let paused_sender = control.clone();
            let producer = thread::spawn(move || {
                test_hooks::install_control_hint_load_hook(move |pos| {
                    loaded_tx.send(pos).unwrap();
                    resume_rx.recv().unwrap();
                });
                let item = Box::new(boundary);
                let address = ptr::from_ref(item.as_ref()) as usize;
                paused_sender.send(item).unwrap();
                address
            });
            assert_eq!(loaded_rx.recv().unwrap(), 8 * CBLOCK_U64);

            let last = 16 * CBLOCK;
            for i in (boundary + 1)..=last {
                control.send(Box::new(i)).unwrap();
            }
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            for expected in 0..boundary {
                assert_eq!(
                    *runtime.block_on(receiver.recv_control()).unwrap(),
                    expected
                );
            }
            {
                let mut cx = Context::from_waker(Waker::noop());
                let mut receiving = pin!(receiver.recv_control());
                assert!(receiving.as_mut().poll(&mut cx).is_pending());
            }
            let frontier = receiver.ctl.first_block.load(Ordering::Acquire);
            let free_anchor = receiver.ctl.free_anchor.load(Ordering::Acquire);
            assert_eq!(unsafe { &*frontier }.idx, 8);
            assert!(
                unsafe { &*free_anchor }.idx <= 7,
                "block 7 was freed while the producer still held its pointer"
            );

            resume_tx.send(()).unwrap();
            let address = producer.join().unwrap();
            let item = runtime.block_on(receiver.recv_control()).unwrap();
            assert_eq!(*item, boundary);
            assert_eq!(ptr::from_ref(item.as_ref()) as usize, address);
            for expected in (boundary + 1)..=last {
                assert_eq!(
                    *runtime.block_on(receiver.recv_control()).unwrap(),
                    expected
                );
            }
            let free_anchor = receiver.ctl.free_anchor.load(Ordering::Acquire);
            assert_eq!(unsafe { &*free_anchor }.idx, 16);
            assert!(receiver.drain().control.is_empty());
        }

        #[test]
        fn high_ring_drain_cut_collects_acknowledged_b_past_reserved_unpublished_a() {
            let two = NonZeroUsize::new(2).unwrap();
            let Channel {
                control: _control,
                user,
                consumer,
            } = channel::<(), Box<u32>>(Config::new(2).with_high_lane(HighLane::new(two)));
            let high = user.high().unwrap();
            let paused = high.clone();
            let (claimed_tx, claimed_rx) = mpsc::channel();
            let (resume_tx, resume_rx) = mpsc::channel();
            let producer_a = thread::spawn(move || {
                test_hooks::install_user_claim_hook(move |pos| {
                    claimed_tx.send(pos).unwrap();
                    resume_rx.recv().unwrap();
                });
                let item = Box::new(20);
                let address = ptr::from_ref(item.as_ref()) as usize;
                let Err(TrySendError::Closed(returned)) = paused.try_send(item) else {
                    panic!("unpublished A must lose at the teardown cut");
                };
                assert_eq!(ptr::from_ref(returned.as_ref()) as usize, address);
                *returned
            });
            assert_eq!(claimed_rx.recv().unwrap(), 0);
            high.try_send(Box::new(30)).unwrap();
            user.try_send(Box::new(40)).unwrap();

            let drained = consumer.drain();
            assert_eq!(drained.high, [Box::new(30)]);
            assert_eq!(drained.normal, [Box::new(40)]);
            resume_tx.send(()).unwrap();
            assert_eq!(producer_a.join().unwrap(), 20);
        }

        #[test]
        fn ring_length_rounds_up_and_refuses_capacities_past_the_ticket_window() {
            assert_eq!([0, 1, 2, 3].map(ring_len), [2, 2, 2, 4]);
            assert_eq!(
                [MAX_RING_LEN - 1, MAX_RING_LEN].map(ring_len),
                [MAX_RING_LEN; 2]
            );
            for refused in [MAX_RING_LEN + 1, usize::MAX] {
                assert!(catch_unwind(|| ring_len(refused)).is_err());
            }
        }

        #[test]
        fn user_stale_pos_after_half_u32_wraparound_reloads_instead_of_reporting_full() {
            let Mailbox {
                control,
                owner,
                actor_ref: mailbox,
                consumer: receiver,
            } = mailbox_channel::<(), u32>(Config::new(2));
            let lanes = receiver.usr.clone();
            let jump = 1u64 << 31;
            test_hooks::install_user_tail_load_hook(move |initial_pos| {
                assert_eq!(initial_pos, 0);
                // Simulate `2^31` full cycles completing while the producer was
                // paused after loading `pos = 0`: the ring is completely empty,
                // yet `ring[0].seq.wrapping_sub(0) as i32 == i32::MIN < 0`.
                let ring = &lanes.normal;
                ring.head.store(jump, Ordering::Release);
                ring.tail.store(jump, Ordering::Release);
                ring.ring[0].seq.store(jump as u32, Ordering::Release);
                ring.ring[1]
                    .seq
                    .store((jump as u32).wrapping_add(1), Ordering::Release);
            });

            mailbox
                .try_send(77)
                .expect("empty ring after 2^31 advance must reload tail instead of reporting Full");
            assert_eq!(
                mailbox.observe_capacity(&receiver.usr),
                Poll::Ready(Capacity::Available)
            );
            let drained = receiver.drain();
            assert_eq!(drained.normal, [77]);
            owner.close_admission();
            drop(control);
        }

        #[test]
        #[allow(
            clippy::cast_possible_truncation,
            reason = "test seeds bounded u32 slot tickets at MAX_TICKETS"
        )]
        fn ticket_counter_boundaries_enforce_max_tickets_and_preserve_sealed_cutoff() {
            // User lane at `MAX_TICKETS`: refuses ticket exhaustion in release/debug
            // without corrupting `tail`, and preserves the exact sealed cutoff on `drain`.
            {
                let Channel {
                    control,
                    user,
                    consumer: receiver,
                } = channel::<(), u32>(Config::new(2));
                let ring = &receiver.usr.normal;
                let mask = ring.mask();
                ring.head.store(MAX_TICKETS, Ordering::Release);
                ring.tail.store(MAX_TICKETS, Ordering::Release);
                for offset in 0..ring.ring.len() {
                    let pos = MAX_TICKETS + offset as u64;
                    ring.ring[(pos as usize) & mask]
                        .seq
                        .store(pos as u32, Ordering::Release);
                }
                let exhausted = catch_unwind(AssertUnwindSafe(|| user.try_send(1)));
                assert!(exhausted.is_err());
                assert_eq!(ring.tail.load(Ordering::Acquire), MAX_TICKETS);

                let drained = receiver.drain();
                assert!(drained.normal.is_empty());
                assert_eq!(
                    user.lanes.normal.tail.load(Ordering::Acquire),
                    MAX_TICKETS | TAIL_CLOSED
                );
                assert!(matches!(user.try_send(2), Err(TrySendError::Closed(2))));
                assert_eq!(
                    user.lanes.normal.tail.load(Ordering::Acquire),
                    MAX_TICKETS | TAIL_CLOSED
                );
                drop((control, user));
            }

            // Control lane at `MAX_TICKETS`: refuses ticket exhaustion without advancing
            // `tail`, and post-drain sends do not increment the sealed `tail`.
            {
                let Channel {
                    control,
                    user,
                    consumer: mut receiver,
                } = channel::<u32, ()>(Config::new(2));
                let block_idx = MAX_TICKETS / CBLOCK_U64;
                unsafe { (*receiver.ctl_block).idx = block_idx };
                receiver.ctl_head = MAX_TICKETS;
                receiver.ctl.consumed.store(MAX_TICKETS, Ordering::Release);
                receiver.ctl.tail.store(MAX_TICKETS, Ordering::Release);

                let exhausted = catch_unwind(AssertUnwindSafe(|| control.send(1)));
                assert!(exhausted.is_err());
                assert_eq!(control.lane.tail.load(Ordering::Acquire), MAX_TICKETS);

                let drained = receiver.drain();
                assert!(drained.control.is_empty());
                assert_eq!(
                    control.lane.tail.load(Ordering::Acquire),
                    MAX_TICKETS | TAIL_CLOSED
                );
                assert!(matches!(control.send(2), Err(ControlClosed(2))));
                assert_eq!(
                    control.lane.tail.load(Ordering::Acquire),
                    MAX_TICKETS | TAIL_CLOSED
                );
                drop((control, user));
            }
        }
    }
}
