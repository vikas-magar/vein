use std::sync::{Arc, Mutex, mpsc};
use std::thread;

use arrow::datatypes::SchemaRef;
use common::{Result, VeinError};

use crate::memory::QueryMemoryTracker;
use crate::pipeline::DataChunkView;
use super::super::relation::IntermediateRelationSource;

pub(super) fn worker_count(source: &IntermediateRelationSource) -> usize {
    if cfg!(target_arch = "wasm32") { return 1; }
    let available = thread::available_parallelism().map_or(1, |count| count.get());
    source.batch_count_hint().map_or(available, |batches| available.min(batches)).max(1)
}

pub(super) fn collect_from_source(
    source: &mut IntermediateRelationSource,
    schema: SchemaRef,
    expected_rows: u64,
    tracker: &QueryMemoryTracker,
    workers: usize,
) -> Result<(catalog::TableStatistics, usize)> {
    if cfg!(target_arch = "wasm32") || workers <= 1 {
        let mut collector = common::statistics::StatisticsCollector::new(
            schema, common::statistics::StatisticsConfig::default(),
        )?;
        let mut batches = 0;
        source.for_each_batch(|view| {
            tracker.check_cancelled()?;
            batches += 1;
            collector.update_input(&view)
        })?;
        return finish_collection(collector, expected_rows, batches);
    }
    collect_parallel(source, schema, expected_rows, tracker, workers)
}

fn collect_parallel(
    source: &mut IntermediateRelationSource,
    schema: SchemaRef,
    expected_rows: u64,
    tracker: &QueryMemoryTracker,
    workers: usize,
) -> Result<(catalog::TableStatistics, usize)> {
    let (sender, receiver) = mpsc::sync_channel::<DataChunkView>(workers);
    let receiver = Arc::new(Mutex::new(receiver));
    thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            let receiver = Arc::clone(&receiver);
            let schema = Arc::clone(&schema);
            let tracker = tracker.clone();
            match thread::Builder::new().spawn_scoped(scope, move || {
                let mut collector = common::statistics::StatisticsCollector::new(
                    schema, common::statistics::StatisticsConfig::default(),
                )?;
                let mut failure = None;
                loop {
                    let batch = match receiver.lock() {
                        Ok(receiver) => receiver.recv(),
                        Err(_) => return Err(VeinError::internal("statistics worker queue poisoned")),
                    };
                    let Ok(batch) = batch else { break };
                    if failure.is_none()
                        && let Err(error) = tracker.check_cancelled()
                        .and_then(|()| collector.update_input(&batch))
                    {
                        failure = Some(error);
                    }
                }
                failure.map_or(Ok(collector), Err)
            }) {
                Ok(handle) => handles.push(handle),
                Err(error) => {
                    drop(sender);
                    for handle in handles { let _ = handle.join(); }
                    return Err(VeinError::internal(format!(
                        "could not start checkpoint statistics worker: {error}",
                    )));
                }
            }
        }
        let mut batches = 0;
        let produced = source.for_each_batch(|view| {
            tracker.check_cancelled()?;
            batches += 1;
            sender.send(view).map_err(|_| {
                VeinError::internal("checkpoint statistics workers disconnected")
            })
        });
        drop(sender);
        let mut combined: Option<common::statistics::StatisticsCollector> = None;
        let mut worker_error = None;
        for handle in handles {
            match handle.join() {
                Ok(Ok(partial)) => {
                    if let Some(collector) = &mut combined {
                        if let Err(error) = collector.merge(&partial) { worker_error.get_or_insert(error); }
                    } else { combined = Some(partial); }
                }
                Ok(Err(error)) => { worker_error.get_or_insert(error); }
                Err(_) => { worker_error.get_or_insert_with(|| {
                    VeinError::internal("checkpoint statistics worker panicked")
                }); }
            }
        }
        produced?;
        if let Some(error) = worker_error { return Err(error); }
        let collector = combined.ok_or_else(|| {
            VeinError::internal("checkpoint statistics produced no worker summaries")
        })?;
        finish_collection(collector, expected_rows, batches)
    })
}

fn finish_collection(
    collector: common::statistics::StatisticsCollector,
    expected_rows: u64,
    batches: usize,
) -> Result<(catalog::TableStatistics, usize)> {
    let statistics = collector.finish();
    if statistics.num_rows != Some(expected_rows) {
        return Err(VeinError::internal(
            "checkpoint synopsis does not cover its complete population",
        ));
    }
    Ok((statistics, batches))
}
