//! Verify durable queue ordering, quotas, and crash recovery.

#![allow(clippy::unwrap_used)]

use super::*;

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("dbpulse-spool-{}", uuid::Uuid::new_v4())))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn write(queue: &mut Queue, timestamp: i64, bodies: &[u8], bytes: usize) {
    let batches: Vec<_> = bodies
        .iter()
        .map(|&value| wire::Batch {
            body: vec![value; bytes],
            count: 1,
        })
        .collect();
    queue
        .commit(
            timestamp,
            vec![vec![("__name__".into(), "pulse".into())]],
            &batches,
            u64::try_from(bodies.len()).unwrap(),
        )
        .unwrap();
}

#[test]
fn acknowledges_only_the_resolved_frame_across_restart() {
    let directory = Directory::new();
    {
        let mut queue = Queue::open(&directory.0, "instance", 32_768).unwrap();
        assert!(Queue::open(&directory.0, "instance", 32_768).is_err());
        write(&mut queue, 1, &[1, 2], 40);
        let first = queue.next(i64::MAX).unwrap().unwrap();
        assert_eq!(first.body, vec![1; 40]);
        queue.finish(first.position, None).unwrap();
        assert_eq!(queue.next(i64::MAX).unwrap().unwrap().body, vec![2; 40]);
    }
    assert!(Queue::open(&directory.0, "other", 32_768).is_err());
    let mut queue = Queue::open(&directory.0, "instance", 32_768).unwrap();
    let second = queue.next(i64::MAX).unwrap().unwrap();
    assert_eq!(second.body, vec![2; 40]);
    queue.finish(second.position, None).unwrap();
    assert!(queue.next(i64::MAX).unwrap().is_none());
    drop(queue);
    let mut queue = Queue::open(&directory.0, "instance", 32_768).unwrap();
    assert!(queue.next(i64::MAX).unwrap().is_none());
    assert_eq!(queue.timestamp, 1);
    assert_eq!(queue.live.len(), 1);
}

#[test]
fn reclaims_a_completed_segment_after_interruption_between_ack_and_remove() {
    let directory = Directory::new();
    let removed = {
        let mut queue = Queue::open(&directory.0, "instance", 32_768).unwrap();
        write(&mut queue, 1, &[1], 40);
        write(&mut queue, 2, &[2], 40);
        let first = queue.next(i64::MAX).unwrap().unwrap();
        queue.save(next_segment(first.position.sequence)).unwrap();
        let path = queue.path(first.position.sequence);
        assert!(path.exists());
        path
    };
    let mut queue = Queue::open(&directory.0, "instance", 32_768).unwrap();
    assert!(!removed.exists());
    assert_eq!(queue.pending, 1);
    assert_eq!(queue.next(i64::MAX).unwrap().unwrap().body, vec![2; 40]);
}

#[test]
fn defers_future_batches_after_a_backward_clock_step_and_restart() {
    let directory = Directory::new();
    let corrected_clock = 1_000;
    let future_snapshot = 86_401_000;
    {
        let mut queue = Queue::open(&directory.0, "instance", 32_768).unwrap();
        write(&mut queue, corrected_clock - 1, &[1], 40);
        write(&mut queue, future_snapshot, &[2], 40);
    }
    let mut queue = Queue::open(&directory.0, "instance", 32_768).unwrap();
    let earlier = queue.next(corrected_clock).unwrap().unwrap();
    assert_eq!(earlier.body, vec![1; 40]);
    queue.finish(earlier.position, None).unwrap();

    assert!(queue.next(corrected_clock).unwrap().is_none());
    assert_eq!(queue.pending, 1);
    queue.capture(corrected_clock, &Vec::new(), 1).unwrap();
    assert_eq!(queue.timestamp, future_snapshot);
    assert_eq!(queue.pending, 1);

    let resumed = queue.next(future_snapshot).unwrap().unwrap();
    assert_eq!(resumed.body, vec![2; 40]);
    queue.finish(resumed.position, None).unwrap();
    assert!(queue.next(future_snapshot).unwrap().is_none());
}

#[test]
fn retry_deadline_and_failure_count_survive_reopening_the_queue() {
    let directory = Directory::new();
    {
        let queue = Queue::open(&directory.0, "instance", 32_768).unwrap();
        assert_eq!(queue.retry_state().unwrap().not_before_ms, 0);
        queue
            .save_retry_state(RetryState {
                transport_failures: 3,
                auth_failures: 2,
                auth_backoff: true,
                not_before_ms: 123_456,
                cooldown_ms: Some(12_000),
            })
            .unwrap();
    }
    let queue = Queue::open(&directory.0, "instance", 32_768).unwrap();
    let retry = queue.retry_state().unwrap();
    assert_eq!(retry.transport_failures, 3);
    assert_eq!(retry.auth_failures, 2);
    assert!(retry.auth_backoff);
    assert_eq!(retry.not_before_ms, 123_456);
    assert_eq!(retry.cooldown_ms, Some(12_000));
}

#[test]
fn quota_keeps_latest_and_late_ack_cannot_remove_it() {
    let directory = Directory::new();
    let mut queue = Queue::open(&directory.0, "instance", 16_384).unwrap();
    write(&mut queue, 1, &[1], 5000);
    let old = queue.next(i64::MAX).unwrap().unwrap();
    write(&mut queue, 2, &[2], 5000);
    write(&mut queue, 3, &[3], 5000);
    assert!(queue.bytes + CONTROL_RESERVE <= 16_384);
    assert_eq!(queue.pending, 2);
    queue.finish(old.position, None).unwrap();
    assert_eq!(queue.next(i64::MAX).unwrap().unwrap().body, vec![2; 5000]);
}

#[test]
fn keeps_readable_frames_after_a_torn_tail_and_cursor() {
    let directory = Directory::new();
    let mut queue = Queue::open(&directory.0, "instance", 32_768).unwrap();
    write(&mut queue, 1, &[1], 40);
    write(&mut queue, 2, &[2, 3], 40);
    let path = queue.path(2);
    drop(queue);
    let length = fs::metadata(&path).unwrap().len();
    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(length - 10)
        .unwrap();
    fs::write(directory.0.join("cursor"), b"partial metadata").unwrap();
    let mut queue = Queue::open(&directory.0, "instance", 32_768).unwrap();
    for value in [1, 2] {
        let pending = queue.next(i64::MAX).unwrap().unwrap();
        assert_eq!(pending.body, vec![value; 40]);
        queue.finish(pending.position, None).unwrap();
    }
    assert!(queue.next(i64::MAX).unwrap().is_none());
}
