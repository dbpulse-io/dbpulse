use super::{
    config::MAX_REQUEST_BYTES,
    wire::{self, Labels},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::Instant,
};

const MAX_HEADER: usize = 2 * 1024 * 1024;
const MAX_SEGMENT: u64 = 8 * 1024 * 1024;
const CONTROL_RESERVE: u64 = 4096;
const MAGIC: &[u8] = b"DBPULSE-RW1\n";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub(super) struct Position {
    sequence: u64,
    batch: usize,
}

#[derive(Serialize, Deserialize)]
struct Segment {
    timestamp: i64,
    batches: Vec<Frame>,
    live: Vec<Labels>,
}

#[derive(Serialize, Deserialize)]
struct Frame {
    length: usize,
    count: u64,
    checksum: u32,
}

pub(super) struct Pending {
    pub position: Position,
    pub body: Vec<u8>,
}

pub(super) struct Queue {
    root: PathBuf,
    _lock: File,
    directory: File,
    limit: u64,
    bytes: u64,
    pending: u64,
    cursor: Position,
    latest: u64,
    timestamp: i64,
    live: Vec<Labels>,
}

impl Queue {
    pub fn open(root: &Path, identity: &str, quota: u64) -> Result<Self> {
        create_queue_directory(root)?;
        let mut lock_options = OpenOptions::new();
        lock_options
            .read(true)
            .write(true)
            .create(true)
            .truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            lock_options.mode(0o600);
        }
        let lock = lock_options.open(root.join("lock"))?;
        lock.try_lock()
            .context("remote write queue is already in use or cannot be locked")?;
        let directory = File::open(root)?;
        remove_if_present(&root.join("stage"))?;
        let owner = root.join("identity");
        match File::open(&owner) {
            Ok(owner) => {
                let saved: String = read_header(owner)?;
                ensure!(identity == saved, "remote write queue identity mismatch");
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                for entry in fs::read_dir(root)? {
                    ensure!(
                        sequence(&entry?.file_name()).is_none(),
                        "remote write queue identity is missing"
                    );
                }
                write_atomic(root, &directory, &owner, &header(&identity)?, &[])?;
            }
            Err(error) => return Err(error.into()),
        }
        let cursor = match File::open(root.join("cursor")) {
            Ok(file) => {
                if let Ok(cursor) = read_header(file) {
                    cursor
                } else {
                    super::metrics::drop_event("cursor_corrupt", 0);
                    Position::default()
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Position::default(),
            Err(error) => return Err(error.into()),
        };
        let mut queue = Self {
            root: root.into(),
            _lock: lock,
            directory,
            limit: quota.saturating_sub(CONTROL_RESERVE),
            bytes: 0,
            pending: 0,
            cursor,
            latest: 0,
            timestamp: 0,
            live: Vec::new(),
        };
        queue.recover()?;
        Ok(queue)
    }

    fn recover(&mut self) -> Result<()> {
        let mut first = None;
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let Some(sequence) = sequence(&entry.file_name()) else {
                continue;
            };
            let file = File::open(entry.path())?;
            let length = file.metadata()?.len();
            let Ok(segment) = read_header::<Segment>(&file) else {
                self.discard_corrupt(&entry.path())?;
                continue;
            };
            if sequence >= self.latest {
                self.latest = sequence;
                self.timestamp = segment.timestamp;
                self.live = segment.live;
            }
            let start = self.first_batch(sequence);
            if start < segment.batches.len() {
                first = Some(first.map_or(sequence, |old: u64| old.min(sequence)));
                self.pending += sample_count(&segment.batches, start);
            }
            self.bytes += length;
        }
        let sequence = first.unwrap_or(self.latest.max(self.cursor.sequence).max(1));
        if sequence != self.cursor.sequence {
            self.cursor = Position { sequence, batch: 0 };
        }
        // An acknowledged tail retains the last snapshot's labels. All earlier
        // acknowledged segments can be reclaimed even after an interrupted delete.
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            if sequence_of_obsolete(&entry, self.cursor.sequence, self.latest) {
                self.remove(&entry.path())?;
            }
        }
        while self.bytes > self.limit && self.cursor.sequence <= self.latest {
            self.evict()?;
        }
        self.publish()
    }

    fn first_batch(&self, sequence: u64) -> usize {
        match sequence.cmp(&self.cursor.sequence) {
            std::cmp::Ordering::Less => usize::MAX,
            std::cmp::Ordering::Equal => self.cursor.batch,
            std::cmp::Ordering::Greater => 0,
        }
    }

    pub fn capture(&mut self, labels: &Labels, max_samples: usize) -> Result<()> {
        let timestamp = super::now_millis();
        if timestamp <= self.timestamp {
            super::metrics::drop_event("clock", 0);
            return Ok(());
        }
        let Ok((values, live)) = wire::capture(labels, &self.live, timestamp) else {
            super::metrics::drop_event("snapshot_limit", 0);
            return Ok(());
        };
        let count = u64::try_from(values.len())?;
        let Ok(batches) = wire::encode(values, max_samples) else {
            super::metrics::drop_event("snapshot_limit", count);
            return Ok(());
        };
        if batches.is_empty() {
            return Ok(());
        }
        self.commit(timestamp, live, &batches, count)
    }

    fn commit(
        &mut self,
        timestamp: i64,
        live: Vec<Labels>,
        batches: &[wire::Batch],
        count: u64,
    ) -> Result<()> {
        let segment = Segment {
            timestamp,
            live,
            batches: batches
                .iter()
                .map(|batch| Frame {
                    length: batch.body.len(),
                    count: batch.count,
                    checksum: crc32fast::hash(&batch.body),
                })
                .collect(),
        };
        let Ok(prefix) = header(&segment) else {
            super::metrics::drop_event("snapshot_limit", count);
            return Ok(());
        };
        let length = u64::try_from(
            prefix.len() + batches.iter().map(|batch| batch.body.len()).sum::<usize>(),
        )?;
        if length > MAX_SEGMENT.min(self.limit / 2) {
            super::metrics::drop_event("snapshot_limit", count);
            return Ok(());
        }
        while self.bytes.saturating_add(length) > self.limit {
            self.evict()?;
        }
        let sequence = self
            .latest
            .saturating_add(1)
            .max(self.cursor.sequence)
            .max(1);
        let tick = Instant::now();
        let result = write_atomic(
            &self.root,
            &self.directory,
            &self.path(sequence),
            &prefix,
            batches,
        );
        super::metrics::disk_sync(tick.elapsed());
        if let Err(error) = result {
            super::metrics::drop_event("disk", count);
            return Err(error);
        }
        let old_tail = self.latest;
        self.latest = sequence;
        self.timestamp = timestamp;
        self.live = segment.live;
        self.bytes += length;
        self.pending += count;
        if old_tail > 0 && old_tail < self.cursor.sequence {
            self.remove(&self.path(old_tail))?;
        }
        self.publish()
    }

    fn path(&self, sequence: u64) -> PathBuf {
        self.root.join(format!("{sequence:020}.batch"))
    }

    pub fn next(&mut self) -> Result<Option<Pending>> {
        while self.cursor.sequence <= self.latest && self.pending != 0 {
            let path = self.path(self.cursor.sequence);
            let Some(mut file) = open_optional(&path)? else {
                self.cursor = next_segment(self.cursor.sequence);
                continue;
            };
            let segment: Segment = read_header(&mut file)?;
            let Some(frame) = segment.batches.get(self.cursor.batch) else {
                self.cursor = next_segment(self.cursor.sequence);
                continue;
            };
            let offset = segment
                .batches
                .iter()
                .take(self.cursor.batch)
                .try_fold(0_i64, |sum, item| {
                    i64::try_from(item.length).map(|len| sum.saturating_add(len))
                })?;
            file.seek(SeekFrom::Current(offset))?;
            let mut body = vec![
                0;
                frame
                    .length
                    .min(snap::raw::max_compress_len(MAX_REQUEST_BYTES))
            ];
            let truncated = match file.read_exact(&mut body) {
                Ok(()) => false,
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => true,
                Err(error) => return Err(error.into()),
            };
            if truncated || crc32fast::hash(&body) != frame.checksum || body.len() != frame.length {
                drop(file);
                self.finish(self.cursor, Some("corrupt"))?;
                continue;
            }
            return Ok(Some(Pending {
                position: self.cursor,
                body,
            }));
        }
        Ok(None)
    }

    pub fn finish(&mut self, position: Position, reason: Option<&'static str>) -> Result<()> {
        // The sampler may evict an in-flight request while the sender is waiting.
        if position != self.cursor {
            return Ok(());
        }
        let path = self.path(position.sequence);
        let segment: Segment = read_header(File::open(&path)?)?;
        let frame = segment
            .batches
            .get(position.batch)
            .context("invalid remote write cursor")?;
        let batch = position.batch + 1;
        let complete = batch == segment.batches.len();
        let cursor = if complete {
            next_segment(position.sequence)
        } else {
            Position { batch, ..position }
        };
        self.save(cursor)?;
        self.pending = self.pending.saturating_sub(frame.count);
        if let Some(reason) = reason {
            super::metrics::drop_event(reason, frame.count);
        }
        if complete && position.sequence != self.latest {
            self.remove(&path)?;
        }
        self.publish()
    }

    fn save(&mut self, cursor: Position) -> Result<()> {
        write_atomic(
            &self.root,
            &self.directory,
            &self.root.join("cursor"),
            &header(&cursor)?,
            &[],
        )?;
        self.cursor = cursor;
        Ok(())
    }

    fn evict(&mut self) -> Result<()> {
        // The latest segment may already be acknowledged and precede the cursor.
        while self.cursor.sequence <= self.latest {
            let sequence = self.cursor.sequence;
            let path = self.path(sequence);
            let Some(file) = open_optional(&path)? else {
                self.cursor = next_segment(sequence);
                continue;
            };
            let segment: Segment = read_header(file)?;
            let count = sample_count(&segment.batches, self.cursor.batch);
            self.save(next_segment(sequence))?;
            self.pending = self.pending.saturating_sub(count);
            if count != 0 {
                super::metrics::drop_event("quota", count);
            }
            self.remove(&path)?;
            return Ok(());
        }
        ensure!(self.latest > 0, "remote write queue cannot reclaim space");
        let path = self.path(self.latest);
        ensure!(path.exists(), "remote write queue byte accounting mismatch");
        self.remove(&path)
    }

    fn remove(&mut self, path: &Path) -> Result<()> {
        if let Some(file) = open_optional(path)? {
            let length = file.metadata()?.len();
            drop(file);
            fs::remove_file(path)?;
            self.directory.sync_all()?;
            self.bytes = self.bytes.saturating_sub(length);
        }
        Ok(())
    }

    fn discard_corrupt(&self, path: &Path) -> Result<()> {
        fs::remove_file(path)?;
        self.directory.sync_all()?;
        super::metrics::drop_event("corrupt_header", 0);
        Ok(())
    }

    fn publish(&self) -> Result<()> {
        let mut oldest = 0;
        if self.pending > 0 {
            for sequence in self.cursor.sequence..=self.latest {
                if let Some(file) = open_optional(&self.path(sequence))? {
                    let segment: Segment = read_header(file)?;
                    if self.first_batch(sequence) < segment.batches.len() {
                        oldest = segment.timestamp;
                        break;
                    }
                }
            }
        }
        super::metrics::queue(self.bytes, self.pending, oldest);
        Ok(())
    }
}

fn next_segment(sequence: u64) -> Position {
    Position {
        sequence: sequence.saturating_add(1),
        batch: 0,
    }
}

fn sequence(name: &std::ffi::OsStr) -> Option<u64> {
    let prefix = name.to_str()?.strip_suffix(".batch")?;
    (prefix.len() == 20).then_some(prefix)?.parse().ok()
}

fn sequence_of_obsolete(entry: &fs::DirEntry, cursor: u64, latest: u64) -> bool {
    sequence(&entry.file_name()).is_some_and(|sequence| sequence < cursor && sequence != latest)
}

fn sample_count(frames: &[Frame], start: usize) -> u64 {
    frames
        .iter()
        .skip(start)
        .fold(0_u64, |count, frame| count.saturating_add(frame.count))
}

fn header<T: Serialize>(metadata: &T) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(metadata)?;
    ensure!(
        bytes.len() <= MAX_HEADER,
        "remote write metadata exceeds limit"
    );
    let mut prefix = MAGIC.to_vec();
    prefix.extend(u32::try_from(bytes.len())?.to_le_bytes());
    prefix.extend(crc32fast::hash(&bytes).to_le_bytes());
    prefix.extend(bytes);
    Ok(prefix)
}

fn read_header<T: DeserializeOwned>(mut file: impl Read) -> Result<T> {
    let mut magic = [0; MAGIC.len()];
    file.read_exact(&mut magic)?;
    ensure!(magic == MAGIC, "unrecognized remote write segment");
    let mut field = [0; 4];
    file.read_exact(&mut field)?;
    let size = usize::try_from(u32::from_le_bytes(field))?;
    ensure!(size <= MAX_HEADER, "invalid remote write segment length");
    file.read_exact(&mut field)?;
    let checksum = u32::from_le_bytes(field);
    let mut bytes = vec![0; size];
    file.read_exact(&mut bytes)?;
    ensure!(
        crc32fast::hash(&bytes) == checksum,
        "corrupt remote write metadata"
    );
    Ok(serde_json::from_slice(&bytes)?)
}

fn write_atomic(
    root: &Path,
    directory: &File,
    path: &Path,
    prefix: &[u8],
    batches: &[wire::Batch],
) -> Result<()> {
    let stage = root.join("stage");
    remove_if_present(&stage)?;
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let result = (|| -> Result<()> {
        let mut file = options.open(&stage)?;
        file.write_all(prefix)?;
        for batch in batches {
            file.write_all(&batch.body)?;
        }
        file.sync_all()?;
        drop(file);
        fs::rename(&stage, path)?;
        directory.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = remove_if_present(&stage);
    }
    result
}

fn create_queue_directory(root: &Path) -> Result<()> {
    if root.is_dir() {
        return Ok(());
    }
    let parent = root
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    create_queue_directory(parent)?;
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(root) {
        Ok(()) => File::open(parent)?.sync_all()?,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists && root.is_dir() => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

fn open_optional(path: &Path) -> io::Result<Option<File>> {
    match File::open(path) {
        Ok(file) => Ok(Some(file)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

#[cfg(test)]
mod tests {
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
            let first = queue.next().unwrap().unwrap();
            assert_eq!(first.body, vec![1; 40]);
            queue.finish(first.position, None).unwrap();
            assert_eq!(queue.next().unwrap().unwrap().body, vec![2; 40]);
        }
        assert!(Queue::open(&directory.0, "other", 32_768).is_err());
        let mut queue = Queue::open(&directory.0, "instance", 32_768).unwrap();
        let second = queue.next().unwrap().unwrap();
        assert_eq!(second.body, vec![2; 40]);
        queue.finish(second.position, None).unwrap();
        assert!(queue.next().unwrap().is_none());
        drop(queue);
        let mut queue = Queue::open(&directory.0, "instance", 32_768).unwrap();
        assert!(queue.next().unwrap().is_none());
        assert_eq!(queue.timestamp, 1);
        assert_eq!(queue.live.len(), 1);
    }

    #[test]
    fn quota_keeps_latest_and_late_ack_cannot_remove_it() {
        let directory = Directory::new();
        let mut queue = Queue::open(&directory.0, "instance", 16_384).unwrap();
        write(&mut queue, 1, &[1], 5000);
        let old = queue.next().unwrap().unwrap();
        write(&mut queue, 2, &[2], 5000);
        write(&mut queue, 3, &[3], 5000);
        assert!(queue.bytes + CONTROL_RESERVE <= 16_384);
        assert_eq!(queue.pending, 2);
        queue.finish(old.position, None).unwrap();
        assert_eq!(queue.next().unwrap().unwrap().body, vec![2; 5000]);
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
            let pending = queue.next().unwrap().unwrap();
            assert_eq!(pending.body, vec![value; 40]);
            queue.finish(pending.position, None).unwrap();
        }
        assert!(queue.next().unwrap().is_none());
    }
}
