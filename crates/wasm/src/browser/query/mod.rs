//! Browser-facing start/fetch/cancel operations over the shared query cursor.

mod active;
pub(super) use active::ActiveQuery;
use std::sync::Arc;

use common::time::Instant;
use common::VeinError;
use engine::query::{QueryControl, QueryKind};
use wasm_bindgen::prelude::*;

use super::BrowserEngine;

#[wasm_bindgen]
impl BrowserEngine {
    /// Prepares and retains a row query; result calls advance it one IPC packet at a time.
    #[wasm_bindgen(js_name = startQuery)]
    pub async fn start_query(&mut self, query: &str, packet_limit: u32) -> Result<String, JsValue> {
        if packet_limit == 0 { return Err(js_error(VeinError::invalid_input("IPC packet limit must be positive"))); }
        if self.active_control.borrow().is_some() { return Err(js_error(VeinError::invalid_input("a browser query is already active"))); }
        let engine = self.query_engine()?;
        let handle = match engine.prepare_statement(query).await.map_err(js_error)? {
            engine::local::PreparedStatement::Connection(handle) => handle,
            engine::local::PreparedStatement::Query(prepared) => {
                prepared.start().map_err(js_error)?
            }
        };
        if handle.kind() == QueryKind::Write {
            return Err(js_error(VeinError::unsupported("browser query transport supports row results only", None)));
        }
        let control = handle.control();
        let execution_id = control.query_id().to_string();
        let schema = Arc::new(handle.schema().to_arrow());
        let active = ActiveQuery::new(execution_id.clone(), handle, control.clone(), schema, packet_limit as usize);
        self.active_query.replace(Some(active));
        self.active_control.replace(Some((execution_id.clone(), control)));
        Ok(execution_id)
    }

    /// Returns one bounded packet, or `null` after the cursor is exhausted.
    #[wasm_bindgen(js_name = fetchQueryPacket)]
    pub async fn fetch_query_packet(&self, execution_id: &str) -> Result<JsValue, JsValue> {
        let Some(mut active) = self.active_query.borrow_mut().take() else {
            return Err(js_error(VeinError::invalid_input("there is no active browser query")));
        };
        if active.execution_id != execution_id {
            self.active_query.replace(Some(active));
            return Err(js_error(VeinError::invalid_input("stale browser query execution id")));
        }
        let packet = active.next_packet().await;
        if active.is_cancelled() {
            active.close();
            self.clear_active_control(execution_id);
            return Err(js_error(VeinError::cancelled()));
        }
        match packet {
            Ok(Some(bytes)) => {
                let started = Instant::now();
                let packet = js_sys::Uint8Array::from(bytes.as_slice());
                active.control.record_transport_ns(
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
                self.active_query.replace(Some(active));
                Ok(packet.into())
            }
            Ok(None) => {
                active.close();
                self.clear_active_control(execution_id);
                Ok(JsValue::NULL)
            }
            Err(error) => {
                active.close();
                self.clear_active_control(execution_id);
                Err(js_error(error))
            }
        }
    }

    /// Cancels the active execution without discarding the browser engine/session.
    #[wasm_bindgen(js_name = cancelQuery)]
    pub fn cancel_query(&self, execution_id: &str) -> Result<(), JsValue> {
        if let Some(control) = self.active_query_control(execution_id)? {
            control.cancel();
            if let Some(mut active) = self.active_query.borrow_mut().take() { active.close(); }
            self.clear_active_control(execution_id);
        }
        Ok(())
    }

    /// Releases a completed or abandoned query cursor; active work is cancelled first.
    #[wasm_bindgen(js_name = closeQuery)]
    pub fn close_query(&self, execution_id: &str) -> Result<(), JsValue> {
        if let Some(control) = self.active_query_control(execution_id)? {
            control.cancel();
            if let Some(mut active) = self.active_query.borrow_mut().take() { active.close(); }
            self.clear_active_control(execution_id);
        }
        Ok(())
    }
}

impl BrowserEngine {
    fn active_query_control(&self, execution_id: &str) -> Result<Option<QueryControl>, JsValue> {
        let Some((active_id, control)) = self.active_control.borrow().as_ref()
            .map(|(id, control)| (id.clone(), control.clone())) else { return Ok(None); };
        if active_id != execution_id { return Err(js_error(VeinError::invalid_input("stale browser query execution id"))); }
        Ok(Some(control))
    }

    fn clear_active_control(&self, execution_id: &str) {
        let matches = self.active_control.borrow().as_ref().is_some_and(|(id, _)| id == execution_id);
        if matches { self.active_control.borrow_mut().take(); }
    }
}

fn js_error(error: VeinError) -> JsValue { JsValue::from_str(&error.to_string()) }
