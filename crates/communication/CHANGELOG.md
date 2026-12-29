# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.1](https://github.com/devrandom-labs/bombay-communication/compare/bombay-communication-v0.2.0...bombay-communication-v0.2.1) - 2026-12-29

### Other

- release v0.2.0 ([#22](https://github.com/devrandom-labs/bombay-communication/pull/22))

## [0.2.0](https://github.com/devrandom-labs/bombay-communication/compare/bombay-communication-v0.1.8...bombay-communication-v0.2.0) - 2026-12-29

### Added

- [**breaking**] three-lane priority mailbox admission with parked-sender wake tracking (v0.2.0) ([#20](https://github.com/devrandom-labs/bombay-communication/pull/20))

### Fixed

- *(communication)* isolate catch_unwind and resume_unwind stack frames in IsolatedWakes ([#21](https://github.com/devrandom-labs/bombay-communication/pull/21))

## [0.1.8](https://github.com/devrandom-labs/bombay-communication/compare/bombay-communication-v0.1.7...bombay-communication-v0.1.8) - 2026-12-26

### Added

- add read-only UserOccupancy accessors and bump toolchain to Rust 1.99.0 ([#19](https://github.com/devrandom-labs/bombay-communication/pull/19))
- add MailboxRef::send_retained and linearizable drain cut

### Fixed

- keep 32-bit atomic targets, isolate teardown waker panics, cover hint reclamation window
- close round-2 concurrency findings in retained send and drain cut

## [0.1.7](https://github.com/devrandom-labs/bombay-communication/compare/bombay-communication-v0.1.6...bombay-communication-v0.1.7) - 2026-11-15

### Fixed

- use Notify directly for mailbox wakeups

## [0.1.6](https://github.com/devrandom-labs/bombay-communication/compare/bombay-communication-v0.1.5...bombay-communication-v0.1.6) - 2026-10-15

### Added

- observe mailbox capacity without taking admission ([#13](https://github.com/devrandom-labs/bombay-communication/pull/13))

## [0.1.5](https://github.com/devrandom-labs/bombay-communication/compare/bombay-communication-v0.1.4...bombay-communication-v0.1.5) - 2026-10-11

### Added

- preserve control inputs before protocol conversion ([#11](https://github.com/devrandom-labs/bombay-communication/pull/11))

## [0.1.4](https://github.com/devrandom-labs/bombay-communication/compare/bombay-communication-v0.1.3...bombay-communication-v0.1.4) - 2026-10-10

### Fixed

- report user admission closure without implying consumer drop

## [0.1.3](https://github.com/devrandom-labs/bombay-communication/compare/bombay-communication-v0.1.2...bombay-communication-v0.1.3) - 2026-10-02

### Fixed

- *(mailbox)* close admission before draining deliveries ([#7](https://github.com/devrandom-labs/bombay-communication/pull/7))

## [0.1.2](https://github.com/devrandom-labs/bombay-communication/compare/bombay-communication-v0.1.1...bombay-communication-v0.1.2) - 2026-08-17

### Added

- add affine mailbox retirement ([#3](https://github.com/devrandom-labs/bombay-communication/pull/3))

## [0.1.1](https://github.com/devrandom-labs/bombay-communication/compare/bombay-communication-v0.1.0...bombay-communication-v0.1.1) - 2026-08-07

### Other

- release v0.1.0

## [0.1.0](https://github.com/devrandom-labs/bombay-communication/releases/tag/bombay-communication-v0.1.0) - 2026-08-07

### Other

- launch bombay-communication
