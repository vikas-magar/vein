use std::sync::Arc;

use common::{Result, VeinError};
use engine::query::{QueryControl, QueryHandle, QueryStatus, ResultBatch};
use result_encoding::arrow_ipc::ArrowIpcCursor;

/// One query owner and its bounded pending IPC packet cursor.
pub(in crate::browser) struct ActiveQuery {
    pub(super) execution_id: String,
    handle: QueryHandle,
    pub(super) control: QueryControl,
    schema: arrow::datatypes::SchemaRef,
    packet_limit: usize,
    packet_cursor: Option<ArrowIpcCursor>,
    _pending_batch: Option<ResultBatch>,
    complete: bool,
    emitted: bool,
}

impl ActiveQuery {
    pub(super) fn new(execution_id: String, handle: QueryHandle, control: QueryControl,
                      schema: arrow::datatypes::SchemaRef, packet_limit: usize) -> Self {
        Self {
            execution_id,
            handle,
            control,
            schema,
            packet_limit,
            packet_cursor: None,
            _pending_batch: None,
            complete: false,
            emitted: false,
        }
    }

    pub(super) async fn next_packet(&mut self) -> Result<Option<Vec<u8>>> {
        loop {
            if let Some(cursor) = self.packet_cursor.as_mut() {
                if let Some(packet) = cursor.next_packet()? {
                    self.emitted = true;
                    self.control.record_encoding_ns(packet.encode_ns);
                    self.control.record_output_materialized_buffer_bytes(
                        packet.materialization.gathered_output_buffer_bytes,
                    );
                    return Ok(Some(packet.bytes));
                }
                self.packet_cursor = None;
                self._pending_batch = None;
            }
            if self.complete {
                if self.emitted { return Ok(None); }
                let mut empty = ArrowIpcCursor::empty(Arc::clone(&self.schema), self.packet_limit)?;
                self.emitted = true;
                let packet = empty.next_packet()?.ok_or_else(|| {
                    VeinError::internal("empty query result did not encode a schema packet")
                })?;
                self.control.record_encoding_ns(packet.encode_ns);
                return Ok(Some(packet.bytes));
            }
            match self.handle.fetch().await.map_err(VeinError::from_shared)? {
                Some(batch) => {
                    self.packet_cursor = Some(ArrowIpcCursor::from_view(
                        batch.view(), Arc::clone(&self.schema), self.packet_limit,
                    )?);
                    self._pending_batch = Some(batch);
                }
                None => self.complete = true,
            }
        }
    }

    pub(super) fn close(&mut self) { self.handle.close(); }

    pub(super) fn is_cancelled(&self) -> bool { self.control.status() == QueryStatus::Cancelled }
}
