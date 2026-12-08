use common::time::Instant;

use cli::local::build_local_engine;
use common::{Result, VeinError};
use exec::pipeline::DataChunkView;
use futures::StreamExt;

mod query_timing;
mod query_config;
mod query_profile;
mod result_format;
mod view_pretty;
#[cfg(test)]
mod tests;

#[tokio::main]
async fn main() -> Result<()> {
    let args = std::env::args().skip(1);

    common::logging::init("cli")?;
    let output_format = result_format::OutputFormat::from_env()?;
    let profile_enabled = query_profile::enabled();

    let input = query_config::query_input(args.collect())?;
    let statements = parser::split_statements(&input.query)?;
    if statements.is_empty() {
        return Err(VeinError::invalid_input(query_config::QUERY_USAGE));
    }

    let configured_data_root = std::env::var_os("VEIN_DATA_DIR");
    let data_root_source = if configured_data_root.is_some() {
        "environment"
    } else {
        "default"
    };
    let data_root = configured_data_root
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            let default = std::path::PathBuf::from("./data");
            if default.is_dir() { default } else { std::path::PathBuf::from(".") }
        });
    tracing::info!(
        target: "vein.audit",
        event = "cli_started",
        data_root_source,
        "cli_started"
    );

    let engine = build_local_engine(data_root)?;
    for (name, value) in query_config::resolve_secret_envs(&input.secret_envs)? {
        engine.set_secret(&name, &value)?;
    }
    for statement in statements {
        run_statement(&engine, statement, output_format, profile_enabled).await?;
    }
    Ok(())
}

async fn run_statement(
    engine: &engine::local::LocalQueryEngine,
    statement: &str,
    output_format: result_format::OutputFormat,
    profile_enabled: bool,
) -> Result<()> {
    let started = Instant::now();
    let (mut query, profile) = match engine.prepare_statement(statement).await? {
        engine::local::PreparedStatement::Connection(handle) => (handle, None),
        engine::local::PreparedStatement::Query(prepared) => {
            let profile = profile_enabled.then(|| {
                query_profile::Capture::new(
                    prepared.physical_plan(0).cloned(),
                    prepared.statistics_context().clone(),
                )
            });
            (prepared.start()?, profile)
        }
    };
    let prepare_us = started.elapsed().as_micros() as u64;
    let control = query.control();
    let request_id = control.request_id();
    let query_id = control.query_id();
    let is_write = query.kind() == engine::query::QueryKind::Write;

    if is_write {
        let write_started = Instant::now();
        if query.fetch().await.map_err(VeinError::from_shared)?.is_some() {
            return Err(VeinError::internal("WRITE query unexpectedly returned rows"));
        }
        let receipt = control
            .write_receipt()
            .ok_or_else(|| VeinError::internal("WRITE completed without a commit receipt"))?;
        let execute_us = write_started.elapsed().as_micros() as u64;
        let total_us = started.elapsed().as_micros() as u64;
        tracing::info!(
            target: "vein.audit",
            event = "query_finished",
            request_id = %request_id,
            query_id = %query_id,
            mode = "write",
            prepare_us,
            execute_us,
            format_us = 0u64,
            rows = receipt.row_count,
            batches = 0u64,
            total_us,
            "query_finished"
        );
        if let Some(profile) = &profile {
            eprintln!("{}", profile.render(control.progress().output_materialized_buffer_bytes));
        }
        println!(
            "WRITE OK: table '{}' ({} rows)",
            receipt.destination, receipt.row_count
        );
        eprintln!("Query completed in {} ms", started.elapsed().as_millis());
        return Ok(());
    }

    let mut row_count = 0u64;
    let mut batch_count = 0u64;
    let display_rows = query_config::display_row_limit();
    // Keep only the handle: a stdout guard must never span query execution awaits.
    let stdout = std::io::stdout();
    let mut format_us = 0u64;
    let mut json_writer = if output_format.is_json_lines() {
        let schema = std::sync::Arc::new(query.schema().to_arrow());
        let mut writer = result_format::JsonRowsWriter::new(stdout);
        let format_started = Instant::now();
        writer.begin_result(&schema)?;
        format_us = format_us.saturating_add(format_started.elapsed().as_micros() as u64);
        Some(writer)
    } else {
        None
    };
    let mut batches = query.into_stream();

    // Keep the rendered prefix as row mappings into the original Arrow buffers.
    let mut shown: Vec<DataChunkView> = Vec::new();
    let mut shown_rows = 0usize;

    let mut delivery_timing = query_timing::DeliveryTiming::new();
    while let Some(batch) = batches.next().await {
        let batch = batch.map_err(VeinError::from_shared)?;
        delivery_timing.observe_batch();
        let batch_rows = batch.view().num_rows();
        row_count += batch_rows as u64;
        batch_count += 1;
        if let Some(writer) = json_writer.as_mut() {
            let format_started = Instant::now();
            writer.write_view_batch(batch.view())?;
            format_us = format_us.saturating_add(format_started.elapsed().as_micros() as u64);
        } else if !output_format.is_timing_only()
            && display_rows.is_none_or(|limit| shown_rows < limit)
        {
            let take = display_rows.map_or(batch_rows, |limit| {
                (limit - shown_rows).min(batch_rows)
            });
            if take > 0 {
                shown.push(batch.view().slice_rows(0, take)?);
                shown_rows += take;
            }
        }
    }

    let delivery = delivery_timing.finish();
    let query_progress = control.progress();
    let format_started = Instant::now();
    if let Some(writer) = json_writer.as_mut() {
        writer.finish()?;
    } else if !output_format.is_timing_only() {
        if shown_rows == 0 {
            println!("Query returned 0 rows");
        } else {
            println!("{}", view_pretty::pretty_format_views(&shown)?);
            if row_count > shown_rows as u64 {
                println!("({shown_rows} of {row_count} rows shown)");
            }
        }
    }
    format_us = format_us.saturating_add(format_started.elapsed().as_micros() as u64);

    let total_us = started.elapsed().as_micros() as u64;
    let execute_us = total_us.saturating_sub(prepare_us).saturating_sub(format_us);
    if let Some(profile) = &profile {
        eprintln!("{}", profile.render(query_progress.output_materialized_buffer_bytes));
    }
    tracing::info!(
        target: "vein.audit",
        event = "query_finished",
        request_id = %request_id,
        query_id = %query_id,
        mode = "read",
        prepare_us,
        execute_us,
        format_us,
        rows = row_count,
        rows_shown = if output_format.is_json_lines() { row_count } else { shown_rows as u64 },
        batches = batch_count,
        total_us,
        "query_finished"
    );
    eprintln!(
        "Query completed: {row_count} rows in {} ms",
        total_us / 1000
    );
    if output_format.emits_timing() {
        eprintln!(
            "{}",
            query_timing::machine_timing_line(
                prepare_us,
                execute_us,
                format_us,
                total_us,
                delivery,
                query_progress.memory_peak_bytes,
                query_progress.spill_used_bytes,
                query_progress.output_materialized_buffer_bytes,
            )
        );
    }
    Ok(())
}
