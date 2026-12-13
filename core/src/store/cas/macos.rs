//! Darwin fcntl(2) guarantees that F_FULLFSYNC persists all data previously
//! fsync'd on the same device. Sync each staged file, then flush once per
//! device before publishing any blob in the group. No SQLite row can refer
//! to a pending file.

use super::{BlobHash, FileCas};
use crate::error::Result;
use parking_lot::Mutex;
use rustix::io::retry_on_intr;
use std::borrow::Cow;
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;

const MAX_PENDING: usize = 128;

struct Staged {
    path: PathBuf,
    destination: PathBuf,
}

impl Drop for Staged {
    fn drop(&mut self) {
        // Covers write, sync and rename failures as well as cancellation.
        if !self.path.as_os_str().is_empty() {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[derive(Default)]
struct Pending {
    files: Vec<Staged>,
    // Retain just one handle per device, not one per resource.
    barriers: HashMap<u64, File>,
}

impl Pending {
    async fn commit(self) -> Result<()> {
        if self.files.is_empty() {
            return Ok(());
        }
        tokio::task::spawn_blocking(move || {
            self.commit_with(|file| {
                retry_on_intr(|| rustix::fs::fcntl_fullfsync(file)).map_err(io::Error::from)
            })
        })
        .await?
    }

    fn commit_with(self, flush: impl Fn(&File) -> io::Result<()>) -> Result<()> {
        for file in self.barriers.values() {
            flush(file)?;
        }
        for mut staged in self.files {
            match fs::rename(&staged.path, &staged.destination) {
                Ok(()) => staged.path.clear(),
                Err(_) if staged.destination.is_file() => {} // Concurrent identical insert.
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
}

pub(crate) struct WriteGroup<'a> {
    cas: &'a FileCas,
    pending: Mutex<Pending>,
}

impl<'a> WriteGroup<'a> {
    pub(crate) fn new(cas: &'a FileCas) -> Self {
        Self {
            cas,
            pending: Mutex::default(),
        }
    }

    pub(crate) async fn insert_bytes(&self, bytes: Cow<'_, [u8]>) -> Result<BlobHash> {
        if !self.cas.durable {
            return self.cas.insert_bytes(&bytes).await;
        }
        let hash = BlobHash::from_bytes(&bytes);
        let destination = self.cas.path_for(&hash);
        let tmp = self.cas.paths.tmp();
        let bytes = bytes.into_owned();
        let staged = tokio::task::spawn_blocking(move || -> io::Result<_> {
            if destination.is_file() {
                return Ok(None);
            }
            if let Some(parent) = destination.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::create_dir_all(&tmp)?;
            let path = tmp.join(format!("blob-{}.part", uuid::Uuid::new_v4()));
            let mut file = File::create_new(&path)?;
            let staged = Staged { path, destination };
            file.write_all(&bytes)?;
            retry_on_intr(|| rustix::fs::fsync(&file))?;
            Ok(Some((staged, file.metadata()?.dev(), file)))
        })
        .await??;

        if let Some((staged, device, file)) = staged {
            let full = {
                let mut pending = self.pending.lock();
                pending.barriers.entry(device).or_insert(file);
                pending.files.push(staged);
                (pending.files.len() >= MAX_PENDING).then(|| std::mem::take(&mut *pending))
            };
            if let Some(group) = full {
                group.commit().await?;
            }
        }
        Ok(hash)
    }

    pub(crate) async fn finish(self) -> Result<()> {
        self.pending.into_inner().commit().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::StorePaths;

    #[tokio::test]
    async fn full_group_commits_before_finish_then_flushes_tail() {
        let root = tempfile::tempdir().unwrap();
        let cas = FileCas::new(StorePaths::with_root(root.path()));
        let group = WriteGroup::new(&cas);
        for n in 0..MAX_PENDING {
            group
                .insert_bytes(Cow::Owned(n.to_le_bytes().to_vec()))
                .await
                .unwrap();
        }
        let first = BlobHash::from_bytes(&0usize.to_le_bytes());
        assert!(cas.contains(&first).await);
        let last = group.insert_bytes(Cow::Borrowed(b"last")).await.unwrap();
        assert!(!cas.contains(&last).await);
        group.finish().await.unwrap();
        assert_eq!(cas.read(&last).await.unwrap(), b"last");
        assert_eq!(fs::read_dir(cas.paths.tmp()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn failed_barrier_publishes_nothing_and_cleans_staging() {
        let root = tempfile::tempdir().unwrap();
        let cas = FileCas::new(StorePaths::with_root(root.path()));
        let group = WriteGroup::new(&cas);
        let first = group.insert_bytes(Cow::Borrowed(b"a")).await.unwrap();
        let second = group.insert_bytes(Cow::Borrowed(b"b")).await.unwrap();
        let pending = group.pending.into_inner();
        assert_eq!(pending.barriers.len(), 1);
        assert!(
            pending
                .commit_with(|_| Err(io::Error::other("flush failed")))
                .is_err()
        );
        assert!(!cas.contains(&first).await);
        assert!(!cas.contains(&second).await);
        assert_eq!(fs::read_dir(cas.paths.tmp()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn disabled_durability_and_existing_blobs_do_not_queue_writes() {
        let root = tempfile::tempdir().unwrap();
        let paths = StorePaths::with_root(root.path());
        let relaxed = FileCas::new_with_durability(paths.clone(), false);
        let group = WriteGroup::new(&relaxed);
        let first = group.insert_bytes(Cow::Borrowed(b"same")).await.unwrap();
        assert!(relaxed.contains(&first).await);
        assert!(group.pending.lock().files.is_empty());
        let durable = FileCas::new(paths);
        let group = WriteGroup::new(&durable);
        let second = group.insert_bytes(Cow::Borrowed(b"same")).await.unwrap();
        assert_eq!(first, second);
        assert!(group.pending.lock().files.is_empty());
    }

    #[tokio::test]
    async fn dropping_group_discards_unpublished_files() {
        let root = tempfile::tempdir().unwrap();
        let cas = FileCas::new(StorePaths::with_root(root.path()));
        let group = WriteGroup::new(&cas);
        let hash = group.insert_bytes(Cow::Borrowed(b"pending")).await.unwrap();
        drop(group);
        assert!(!cas.contains(&hash).await);
        assert_eq!(fs::read_dir(cas.paths.tmp()).unwrap().count(), 0);
    }
}
