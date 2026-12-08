use std::io::{self, SeekFrom, Write};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use error::VeinError;

use crate::spill::{SpillErrorResolver, SpillStream};

use super::SpillRunInner;

/// Seekable spill output that charges file growth to the owning query.
pub(crate) struct SpillWriteHandle {
    pub(super) state: Arc<SpillRunInner>,
    pub(super) stream: Box<dyn SpillStream>,
    pub(super) failure: Arc<Mutex<Option<(u64, u64)>>>,
}

impl SpillWriteHandle {
    pub(crate) fn error_resolver(&self) -> SpillErrorResolver {
        let failure = Arc::clone(&self.failure);
        let cancellation = self.state.manager.cancellation.clone();
        Arc::new(move || {
            if cancellation.is_cancelled() {
                return Some(VeinError::cancelled());
            }
            let (requested, limit) = failure.lock().ok().and_then(|failure| *failure)?;
            Some(VeinError::resource_exhausted(
                "query spill disk",
                requested.into(),
                limit.into(),
            ))
        })
    }

    fn remember_limit_error(&self, requested: u64, limit: u64) {
        if let Ok(mut failure) = self.failure.lock() {
            *failure = Some((requested, limit));
        }
    }
}

impl Write for SpillWriteHandle {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if self.state.manager.cancellation.is_cancelled() {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "query cancelled",
            ));
        }
        let position = self.stream.stream_position()?;
        let proposed_end = position
            .checked_add(buffer.len() as u64)
            .ok_or_else(|| io::Error::other("spill run size overflow"))?;
        let current_size = self.state.bytes.load(Ordering::Acquire);
        let reserved = proposed_end.saturating_sub(current_size);
        if reserved > 0 && !self.state.manager.reserve_disk(reserved) {
            self.remember_limit_error(proposed_end, self.state.manager.disk_limit);
            return Err(io::Error::other(VeinError::resource_exhausted(
                "query spill disk",
                proposed_end.into(),
                self.state.manager.disk_limit.into(),
            )));
        }
        match self.stream.write(buffer) {
            Ok(written) => {
                let actual_end = position.saturating_add(written as u64);
                let new_size = current_size.max(actual_end);
                let actual_growth = new_size - current_size;
                if reserved > actual_growth {
                    self.state.manager.release_disk(reserved - actual_growth);
                }
                if actual_growth > 0 {
                    self.state.bytes.store(new_size, Ordering::Release);
                }
                Ok(written)
            }
            Err(error) => {
                self.state.manager.release_disk(reserved);
                Err(error)
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

impl std::io::Seek for SpillWriteHandle {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.stream.seek(position)
    }
}
