use std::io::{Error, ErrorKind, Result, Write};

/// Rejects writes before the logical packet length can exceed its configured bound.
pub(super) struct LimitedBuffer {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl LimitedBuffer {
    pub(super) fn new(limit: usize) -> Self {
        Self { bytes: Vec::new(), limit, exceeded: false }
    }

    pub(super) fn exceeded(&self) -> bool { self.exceeded }

    pub(super) fn into_bytes(self) -> Vec<u8> { self.bytes }
}

impl Write for LimitedBuffer {
    fn write(&mut self, bytes: &[u8]) -> Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            self.exceeded = true;
            return Err(Error::new(ErrorKind::OutOfMemory, "IPC packet limit exceeded"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> Result<()> { Ok(()) }
}
