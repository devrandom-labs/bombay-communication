use communication::{Channel, Config, ControlClosed, channel};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::time::timeout;

#[derive(Debug)]
enum ControlNotice {
    Report(Box<[u8]>),
    Stop { nonce: u64 },
}

#[test]
fn closed_control_returns_original_report_without_mapping() {
    let Channel {
        control,
        user,
        consumer,
    } = channel::<ControlNotice, ()>(Config::new(1));
    drop(consumer);
    let report: Box<[u8]> = Box::from([7, 13, 17]);
    let allocation = report.as_ptr();
    let admitted = control.send_map(report, |_| panic!("closed admission must precede mapping"));
    let Err(ControlClosed(report)) = admitted else {
        panic!("closed control returns its original input");
    };
    assert_eq!(report.as_ptr(), allocation);
    assert_eq!(&*report, &[7, 13, 17]);
    drop(user);
}

#[tokio::test]
async fn mapped_and_direct_control_notices_keep_fifo_and_exact_payloads() {
    let Channel {
        control,
        user,
        mut consumer,
    } = channel::<ControlNotice, ()>(Config::new(1));
    let report: Box<[u8]> = Box::from([19, 23]);
    let allocation = report.as_ptr();
    let first = control.send(ControlNotice::Stop { nonce: 5 });
    let second = control.send_map(report, ControlNotice::Report);
    let third = control.send_map(29, |nonce| ControlNotice::Stop { nonce });
    assert!(first.is_ok());
    assert!(second.is_ok());
    assert!(third.is_ok());
    let first = consumer.recv_control().await;
    let second = consumer.recv_control().await;
    let third = consumer.recv_control().await;
    assert!(matches!(first, Some(ControlNotice::Stop { nonce: 5 })));
    let Some(ControlNotice::Report(report)) = second else {
        panic!("second control notice is the exact mapped report");
    };
    assert_eq!(report.as_ptr(), allocation);
    assert_eq!(&*report, &[19, 23]);
    assert!(matches!(third, Some(ControlNotice::Stop { nonce: 29 })));
    drop((control, user));
    let closed = consumer.recv_control().await;
    assert!(closed.is_none());
}

#[derive(Debug)]
struct ReleaseNotice {
    releases: Arc<AtomicUsize>,
}

impl Drop for ReleaseNotice {
    fn drop(&mut self) {
        self.releases.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn consumer_closure_during_mapping_keeps_current_accepted_tail_custody() {
    let Channel {
        control,
        user,
        consumer,
    } = channel::<ReleaseNotice, ()>(Config::new(1));
    let releases = Arc::new(AtomicUsize::new(0));
    let notice = ReleaseNotice {
        releases: Arc::clone(&releases),
    };
    let admitted = control.send_map(notice, |notice| {
        drop(consumer);
        notice
    });
    assert!(admitted.is_ok());
    assert_eq!(releases.load(Ordering::SeqCst), 0);
    drop((control, user));
    assert_eq!(releases.load(Ordering::SeqCst), 1);
}

#[test]
fn consumer_drain_during_mapping_excludes_post_cut_item_from_drained_and_drops_at_lane_drop() {
    let Channel {
        control,
        user,
        consumer,
    } = channel::<(u32, ReleaseNotice), ()>(Config::new(1));
    let pre_releases = Arc::new(AtomicUsize::new(0));
    let in_flight_releases = Arc::new(AtomicUsize::new(0));

    control
        .send((
            1,
            ReleaseNotice {
                releases: Arc::clone(&pre_releases),
            },
        ))
        .unwrap();

    let mut drained_batch = None;
    let admitted = control.send_map(
        ReleaseNotice {
            releases: Arc::clone(&in_flight_releases),
        },
        |in_flight| {
            drained_batch = Some(consumer.drain());
            (2, in_flight)
        },
    );
    assert!(admitted.is_ok());

    let drained = drained_batch.expect("drain ran inside mapping");
    assert_eq!(drained.control.len(), 1);
    assert_eq!(drained.control[0].0, 1);
    assert_eq!(pre_releases.load(Ordering::SeqCst), 0);
    assert_eq!(in_flight_releases.load(Ordering::SeqCst), 0);
    drop(drained);
    assert_eq!(pre_releases.load(Ordering::SeqCst), 1);
    assert_eq!(in_flight_releases.load(Ordering::SeqCst), 0);

    // Subsequent `send_map` calls after `drain` reject before invoking `map`.
    let post_report: Box<[u8]> = Box::from([43, 47]);
    let post_ptr = post_report.as_ptr();
    let Err(ControlClosed(returned)) = control.send_map(post_report, |_| {
        panic!("mapping must not run after consumer drain")
    }) else {
        panic!("post-drain send_map must return ControlClosed");
    };
    assert_eq!(returned.as_ptr(), post_ptr);
    assert_eq!(&*returned, &[43, 47]);

    drop((control, user));
    assert_eq!(in_flight_releases.load(Ordering::SeqCst), 1);
}

#[test]
fn panicking_mapping_reserves_no_unpublished_control_slot() {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let Channel {
            control,
            user,
            mut consumer,
        } = channel::<u64, ()>(Config::new(1));
        let input: Box<[u8]> = Box::from([31, 37]);
        let mapping = catch_unwind(AssertUnwindSafe(|| {
            control.send_map(input, |input| {
                drop(input);
                panic!("conversion stopped before enqueue");
            })
        }));
        assert!(mapping.is_err());
        let admitted = control.send(41);
        assert!(admitted.is_ok());
        let received = timeout(Duration::from_secs(2), consumer.recv_control()).await;
        assert_eq!(received.unwrap(), Some(41));
        drop((control, user));
    });
}
