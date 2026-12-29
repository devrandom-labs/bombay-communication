# Bombay Communication

Priority-aware, bounded communication channels for Rust.

`bombay-communication` combines an unbounded control lane with a bounded normal
user lane, and optionally a bounded high-priority user lane, behind one
consumer. Control traffic can bypass a user backlog and high user traffic can
bypass normal user traffic, while optional aging caps guarantee that no lane
starves. Each lane preserves FIFO order, blocked user producers receive
backpressure, and shutdown returns queued values without losing ownership.

## Install

```toml
[dependencies]
bombay-communication = "0.2"
```

The package is named `bombay-communication` on crates.io and imported as
`communication` in Rust.

## Example

```rust
use communication::{Channel, Config, HighLane, Received, channel};
use std::num::NonZeroUsize;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let control_aging = NonZeroUsize::new(64).expect("64 is not zero");
let high_capacity = NonZeroUsize::new(256).expect("256 is not zero");
let high_aging = NonZeroUsize::new(8).expect("8 is not zero");
let Channel { control, user, mut consumer } = channel::<&'static str, String>(
    Config::new(1024)
        .with_control_aging(control_aging)
        .with_high_lane(HighLane::new(high_capacity).with_aging(high_aging)),
);
let urgent = user.high().expect("the high lane is provisioned");

control.send("shutdown")?;
urgent.send("urgent item".to_owned()).await?;
user.send("work item".to_owned()).await?;

match consumer.recv().await {
    Some(Received::Control(signal)) => println!("control: {signal}"),
    Some(Received::User { priority, item }) => println!("{priority:?}: {item}"),
    Some(Received::UserLaneClosed) => println!("user lane closed"),
    None => println!("channel closed"),
}
# Ok(())
# }
```

## Guarantees

- Control receive latency is independent of user-queue depth.
- FIFO ordering is preserved per sender within each lane. Items one sender puts
  on different lanes can arrive in either order.
- With a control aging cap `k`, a waiting user item is served within `k + 1`
  dequeues. With a high-lane aging cap `h` as well, a waiting normal item is
  served within `(k + 1)(h + 1)` dequeues. Without a cap, the lane above
  strictly outranks the lane below.
- `ControlDebt` widens `k` to `max(k, d)` while the control backlog is deep. It
  never suspends aging, so the bounds above hold with the wider value.
- "No high lane" is observed once, as `None` from `high()` on a sender, anchor,
  or mailbox address. A send cannot be redirected to another lane.
- Values are delivered exactly once and parked consumers cannot miss wakeups.
- `Consumer::drain` returns remaining values from every lane, in FIFO order
  within each lane.
- The steady-state `try_send` path performs no allocations on either user lane.
- `UserAnchor` provides a non-owning capability that does not keep a lane open.
- `mailbox_channel` provides an affine admission owner for graceful actor
  retirement while stale, non-owning addresses remain usable as closed refs.

Mailbox admission closes independently of raw sender liveness. Operations that
acquired a temporary sender before owner closure can finish; later operations
recover their exact original payload as closed. The mailbox adds one shared
admission allocation at construction and a short mutex acquisition per send.
Raw `channel`, `UserSender`, and `UserAnchor` retain their existing semantics.
See [Mailbox admission](docs/mailbox-admission.md) for closure, cancellation,
allocation, and performance evidence.

There is intentionally no total order across lanes: a control value may
overtake an older user value.

## Development

The project uses the same pinned Rust/Nix development model as Nexus.

```bash
nix develop
cargo test --workspace --all-targets
nix flake check
```

The workspace retains the production crate, its shared conformance suite, a
reference implementation, and the performance harness. The support packages
are unpublished; only `bombay-communication` is released.

## License

Licensed under either the Apache License, Version 2.0 or the MIT License, at
your option.
