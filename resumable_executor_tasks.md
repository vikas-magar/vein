# DuckDB-style resumable executor task plan

## Goal and accepted direction

Build one extensible, single-node execution runtime shared by CLI, WASM and future clients such as JDBC.
Follow the local DuckDB reference's pipeline scheduling and suspension semantics while preserving DataChunkView ownership.
Keep one authoritative physical plan, one executable pipeline model and one query/result lifecycle.
Do not introduce query-specific shortcuts, client switches inside operators, duplicate runtimes or distributed execution.

## Implementation rules

- Every task remains incomplete until its acceptance criteria and relevant regression tests pass.
- Reuse the existing function registries, scan providers, metadata cache, statistics context, memory tracker and spill manager.
- Use traits at extension boundaries and generics for typed implementations; resolve registrations during construction.
- Keep ordinary computation synchronous and batch-oriented; suspend execution at explicit scheduling boundaries.
- Preserve Arrow payload ownership across pauses; distinguish computed output allocation from payload copying.
- Use module/mod.rs and module/tests/mod.rs; keep every new or changed implementation file within 200 lines.
- Explain dependency/type changes before implementation and follow the workspace's approval and IDE tooling requirements.
- Use existing Test, Check, Build and Query configurations; do not add run configurations.
- Preserve unrelated staged/unstaged work; do not reset the branch, commit or create branches without instruction.
- Temporary comparison harnesses belong in tests; the final production runtime must have one execution path.

## Current-state baseline

Existing: canonical plan, derived dependency graph, recursive execution, local-state combine, memory/spill services and provider injection.
Existing: bounded batch channels and acknowledged browser IPC packets, but JavaScript retains decoded results until completion.
In progress: async PipelineNode push/flush migration; this is not the selected final architecture.
Previously observed: 1,413 workspace tests passed; WASM check still had an unawaited pipeline.finish() call.
Those observations are historical evidence, not a fresh validation of the eventual resumable executor.
Q10 previously deadlocked when sorted output exceeded two 8,192-row batches on a single browser Worker.

## Tasks and acceptance criteria

### T00 — Establish a reproducible baseline
- [x] Inventory affected files, public contracts, extension points and the unfinished async migration; preserve unrelated worktree changes.
- [x] Native baseline: workspace Test and Check passed; incremental build passed. The existing Build run configuration failed to start.
- [x] Native Q10-shaped baseline: 43,838 rows; observed runs ranged from 563–717 ms. The audited run reported 620.651 ms total (70.376 ms prepare, 550.097 ms execute); the full result was drained while one row was displayed.
- [x] `wasm32-unknown-unknown` check passes after awaiting `pipeline.finish()` in the WASM scan path; the initial cross-target check exposed that missing await.
- [x] Rebuilt the release WASM package and ran a current-source Q10-shaped browser regression producing 43,838 rows in Chromium and WebKit. Chromium: 360.6 ms, 2.0 MB read, 29 ranges, 5.1 MB Arrow result; WebKit: 306.0 ms, 2.0 MB read, 27 ranges, 5.1 MB Arrow result.
- [x] Native audit captured 102,216,788 bytes peak execution memory, 52,616,384 bytes reserved, and 130,049,771 bytes read for the Q10-shaped run. Existing audit events do not expose complete payload-copy counters or browser peak memory; track those as T24 visibility work rather than infer them from Arrow result size.
- [x] Workspace Test and Check passed; incremental IDE build passed. The existing Build run configuration failed to start, so `build_project(rebuild: false)` supplied native build validation.
- [x] Done: failures and available measurements are reproducible, observability gaps are explicit, and the selective migration/cleanup map is recorded below.

### T01 — Specify execution and ownership contracts
- [x] Define one shared stage contract: sources are step-driven, transforms and sinks accept owned input events, combine is an optional owned-state capability, and EOF starts finalization before `Finished`.
- [x] Define `Output`, `Runnable`, `NeedsInput`, `Blocked`, and `Finished`; distinguish empty batches from EOF and return ownership on retry.
- [x] Contract tests cover each scheduling state, Arrow buffer identity across retry, duplicate EOF, error propagation, combine, and illegal re-entry without depending on a client.
- Role-specific factories and object-safe extension adapters remain T02; this task defines their shared execution protocol only.

### T02 — Define extension and capability contracts
- [x] Define immutable operator definitions, global/local state and typed factories with object-safe execution adapters.
- [x] Cover source/operator/sink roles, child schemas, ordering/partitioning requirements and guarantees, and safe local-state combination.
- [x] Add a client-independent test extension that registers and drives a source stage without scheduler or physical-plan edits.
- [x] Validate role transitions, output acknowledgement, EOF/finalization, factory lookup, capability column bounds, and Arrow value-buffer identity.
- [x] Workspace Test and Check passed; incremental IDE build passed. The existing Build run configuration failed to start, so `build_project(rebuild: false)` supplied build validation.
- [x] Done: typed extension construction and one-time type-erasure contracts are ready for T03 canonical-plan integration. No physical-plan or scheduler dispatch was changed.

### T03 — Connect extensions to canonical planning
- [x] Add one serializable canonical `Extension` node; retain explicit built-in semantics and shared child ownership.
- [x] Move shared identities, metadata and capabilities into `common::protocol::extension`; re-export them from `exec` without duplicate definitions.
- [x] Add registered typed configuration codecs, factory-owned roles and dependency modes, logical lowering hooks, and canonical stage construction.
- [x] Address input events by port and finalize only after every child port accepts EOF; reject missing ports and repeated EOF.
- [x] Derive source, streaming, blocking and terminal extension boundaries from canonical nodes. The linear graph explicitly rejects multiple simultaneous streaming inputs.
- [x] Prepare all definitions and validate schemas, roles, codec versions and dependencies before allocating operator state. Bind factory owners once per query node; stage execution performs no registry lookup.
- [x] Regression tests cover descriptor round trips, schema/dependency rejection, lowering, input ports, retained factories and Arrow buffer identity across worker instances.
- [x] Workspace Test diagnostics confirm 1,439 passed and zero failures across 35 suites. Native and WASM Check passed; incremental IDE build passed. The existing Build configuration still fails to start. WASM reports warnings in the existing statistics runtime.
- [x] Q10-shaped CLI joins, aggregation and ordering with `LIMIT 5` completed successfully through the existing Query configuration (exit code 0).
- [x] Keep changed Rust files below 200 lines; extract affected protocol, validation, tracing and recursive execution responsibilities into focused modules.
- [x] Done: lowering, graph derivation and prepared factory construction are connected. T04-T08 still supply executable pipelines, resumable driving, scheduling and host integration; the current production executor rejects extensions before scans rather than introducing a temporary second execution loop.

### T04 — Build executable pipelines from the existing graph
- [x] Derive executable source/operator/sink phase bindings from the existing graph, retaining canonical node, schema and computed-key program owners.
- [x] Bind one shared operator state per canonical node, with independent worker-local phases and explicit input ports; combine completed local state once when declared.
- [x] Preserve join-build dependencies and blocking boundaries; validate graph IDs, dependency cycles, canonical child edges and schema continuity.
- [x] Validate ordering and partitioning requirements conservatively, including direction, NULL placement and complete hash keys. Unknown guarantees never satisfy stronger requirements.
- [x] Reuse registered extension factories through a generic provider contract; prepare builtin state through ExecutorBuilder without introducing another production execution loop.
- [x] Cover deterministic construction, nested blockers, shared build/probe state, terminal extension finalization, schema/program ownership and Arrow buffer identity. Reject repeated phase consumption until explicit replay/multicast exists.
- [x] Workspace Test: 1,456 passed, zero failed across 35 suites; focused resumable Test: 30 passed. Native/WASM Check and incremental IDE build passed. WASM retains existing statistics warnings; the Build run configuration fails to start.
- [x] CLI join/aggregate/sort/LIMIT validation query completed with exit code 0. Every changed Rust file remains below 200 lines.
- [x] Done: executable construction is ready. T05 supplies the driving loop and later tasks migrate builtin kernels; production execution is not yet resumable.

### T05 — Implement the resumable pipeline executor
- [x] Retain the active-stage cursor, worker-local operators, pending DataChunkView events and EOF/finalization progress. Drain downstream before advancing producers; retain at most one pending event per edge.
- [x] Execute bounded turns and return Finished/Runnable/Blocked. Acknowledge output only after acceptance; preserve rejected input for retry without replaying accepted events.
- [x] Use executor-owned, generation-specific resume tokens to reject stale, duplicate and foreign wakeups. Stage failures are terminal; drop pending views on failure and release retained operators when the executor is dropped.
- [x] Combine completed local state once; propagate EOF only after upstream completion. Cover output during finalization and the terminal extension finalizer through the actual driver.
- [x] Eleven new regressions cover budgets 1–12, repeated suspension, batch/EOF retries, multiple outputs, deep chains, empty batches, duplicates, NULLs, sparse mappings and Arrow buffer identity. Focused resumable Test: 41 passed, zero failed.
- [x] Native/WASM Check and incremental IDE build passed; changed Rust files are below 200 lines. Existing WASM statistics warnings remain; the Build configuration still fails to start.
- [x] CLI Q12 regression query completed with exit code 0 and the expected two rows. This uses the existing production path and does not measure the new driver.
- [x] Workspace Test rerun completed with exit code 0 through the existing Test configuration. The IDE returned the final status directly; no excluded console-log read was needed.
- T06 supplies scheduling/readiness integration; later tasks migrate builtin kernels. The new driver is tested over canonical stage bindings but is not yet the production query runtime.

### T06 — Implement race-safe scheduling and wake-ups
- [x] Schedule canonical pipeline worker slots with a FIFO ready queue; requeue exhausted turns and park blocked tasks. Construct local stages lazily after graph prerequisites complete.
- [x] Respect serial capabilities and release a pipeline's dependents only after every worker finishes local-state combination through T05.
- [x] Move each running executor out of shared state under an exclusive lease. Concurrent callers cannot run the same local state; an unwound worker turn stops the scheduler instead of orphaning work.
- [x] Add a generic WaitRegistrar with owned unsubscription guards and standard Rust Wakers. Record synchronous readiness before parking; coalesce repeated wakeups and reject callbacks from old wait generations.
- [x] Keep operator calls, registration, host notifications, tracing callbacks and guard destruction outside scheduler locks. Cancellation retires queued/parked executors and unstarted definitions; in-flight bounded turns release their state on return.
- [x] Sixteen deterministic regressions cover wake-before-park, repeated/late wakes, callback re-entry, concurrent worker claims, FIFO fairness, serial workers, multi-worker join dependencies, extension finalization, cancellation races, registration/operator errors and unwind cleanup.
- [x] Workspace Test completed with exit code 0; focused scheduler Test: 16 passed. Native/WASM Check and incremental IDE build passed. Existing WASM statistics warnings remain; the Build configuration still fails to start.
- [x] CLI Q12 returned its expected two rows with exit code 0 (235 ms, existing production path; not a scheduler performance comparison). Every changed Rust file remains below 200 lines.
- [x] Done: host-independent scheduling is ready. T07 adds bounded output and T08 supplies host drivers; later tasks migrate builtin kernels and replace the recursive production runtime.

### T07 — Implement the shared result buffer
- [x] Add one shared client-neutral DataChunkView result buffer with producer admission permits, accounted pending output, publication/fetch ownership and explicit unordered/producer-ordered policies.
- [x] Reuse QueryMemoryTracker and retained-array leases. Deduplicate ArrayRef identities across pending/queued views; returned result handles retain query array/metadata leases after output capacity is released.
- [x] Include retained selections and full row maps in footprint estimates. Sparse views cannot evade their pinned-array or row-map footprint; zero-column rows still consume nonzero metadata credit.
- [x] Reserve configured ordered headroom so later read-ahead cannot occupy the earliest producer's output capacity. Oversized batches and hard query-memory failures return resource errors instead of indefinite waits.
- [x] Connect atomic subscribe-and-check readiness through T06's WaitRegistrar. Unsubscribe guards, close/cancel/failure wakeups and array/lease destruction occur outside buffer locks.
- [x] Add a reusable resumable ResultSink that acquires admission before requesting upstream input. Real canonical executor/scheduler tests verify single-batch backpressure, exactly-once source output and cancellation cleanup.
- [x] Add 24 regressions across buffer ownership/accounting, ordering, readiness, sparse metadata and scheduler integration. Workspace Test completed with exit code 0; native/WASM Check and incremental IDE build passed.
- [x] CLI Q12 returned its expected two rows with exit code 0 (240 ms, existing production path; not a buffer performance comparison). Changed Rust files remain below 200 lines. Existing WASM statistics warnings and the Build configuration launch failure remain.
- [x] Done: buffer contracts and scheduler integration are validated. These are explicit engine footprint estimates, not allocator/RSS telemetry; distinct arrays sharing internal buffers may be conservatively counted more than once. T08 and later host/client/operator migrations replace the existing production channels.

### T08 — Add native and cooperative host drivers
- [x] Add HostDriver over the existing scheduler. T11 replaces native scoped threads and condition variables with persistent Tokio async workers: runnable CPU bursts use `spawn_blocking`, and idle workers asynchronously await versioned Tokio notifications. The cooperative WASM host uses the same scheduler and readiness signal.
- [x] Keep host policy outside operators using a generic CooperativeHost interface and the existing WaitRegistrar. Driver drop, explicit cancellation, worker failure and panic stop scheduling and unregister parked I/O.
- [x] Add a reusable browser MessageChannel adapter. Yield messages contain only tickets; stale or abandoned messages cannot complete later yields. Release callback/port resources on drop and wake outside mutable borrows.
- [x] Add 17 regressions for host semantics, worker combination/dependencies, bounded turns, idle I/O, cancellation, failure, readiness races, slow-consumer backpressure and browser-ticket lifecycle. The same source Arrow value-buffer addresses survive both native and cooperative delivery.
- [x] Focused resumable Test: 94 passed; browser-ticket Test: 3 passed. Native/WASM Check and incremental IDE build passed. Changed Rust files are below 200 lines; existing WASM statistics warnings remain and the Build configuration still fails to start.
- [x] CLI Q12 returned the expected two rows with exit code 0 (248 ms, existing production executor). This is a regression check, not a performance measurement of the new host drivers.
- [x] Workspace Test rerun with explicit wait-for-exit completed with exit code 0. The IDE returned its final status directly; no excluded diagnostic logs were read.
- The browser adapter compiles for WASM and its ticket lifecycle is tested natively. Live browser query integration remains T22; builtin kernel migration remains T11-T19. Production queries still use the existing executor.
- [x] Done: workspace validation and one-thread/multi-thread host semantics pass, including actual pending scheduling boundaries. Later operator/client migrations connect these drivers to production queries.

### T09 — Introduce one query execution scope
- [x] Extend QueryExecutionResources as the authority for request/query identity, statistics, cancellation and memory/spill ownership. Reject foreign task identities/statistics contexts before execution and emit bounded scope lifecycle diagnostics.
- [x] Generalize the existing adaptive lifetime guard for prepared queries, streaming and writes. Construct one scope during preparation, transfer its guard through adaptive execution, and remove fresh cancellation tokens from final tasks.
- [x] Extend the existing CancellationToken with race-safe RAII subscriptions. Invoke callbacks and release captured owners outside locks; preserve existing async waits without monitor tasks or a second cancellation system.
- [x] Bind resumable host drivers and result buffers through query-resource factories. Cancellation wakes parked hosts and data/capacity waiters; close/failure releases queued output while fetched DataChunkView leases remain valid. Successful computation preserves unread output.
- [x] Retain checkpoint registrations through query cancellation subscriptions. Pruning drops them normally; cancellation unregisters them immediately even if the stream/cleanup handle remains alive. Spill runs and reservations retain their existing RAII cleanup.
- [x] Interrupt pending asynchronous task execution on the same cancellation root. Final task failures cancel sibling work; on unwind-enabled hosts task panics report an outcome instead of silently disconnecting.
- [x] Add 20 regressions for cancellation subscriptions, query identity, memory/spill cleanup, checkpoint unregistration, native/cooperative idle waits, output ownership and prepared/nonadaptive stream lifetimes. Extend the WRITE commit regression to check scope closure.
- [x] Focused validation passed: 13 scope-related executor tests, 10 cancellation tests and 8 CLI adaptive/lifecycle tests. Native/WASM Check and incremental IDE build passed; the Build configuration still fails to start. All changed Rust files stay below 200 lines.
- [x] Query validation passed: Q12 returned the expected two rows (238 ms); Q3 with LIMIT 5 completed (352 ms), checkpointed 48,315 customer rows and replanned its continuation. These are regression observations, not scheduler performance claims.
- [x] Confirm full workspace Test outcome: the approved bounded diagnostic read during T10 validation reported 1,568 passing tests, zero failures and no unfinished tests after correcting the coordinator cancellation race.
- IDE inspections retain unresolved cancellation-module diagnostics after the file-to-directory move; native and WASM compiler checks pass. The IDE scripting engine is unavailable, so no cache workaround was added to source.
- T09 validation is complete. Builtin execution migration remains subsequent work; the client query-handle API is covered by T10.

### T10 — Evolve the client-neutral query API
- [x] Evolve LocalQuery into prepared execution plus a query handle exposing schema, status, progress, incremental fetch, cancel and close.
- Specify session ownership, active-query/concurrency policy, repeated terminal fetches, early close and already-returned batch lifetimes.
- Done when fake CLI/browser/native consumers exercise one API without execution branches based on client type.

Implementation status: the client-neutral `engine::query` API now provides a single owning `QueryHandle`, stable schema, incremental leased `DataChunkView` results, shareable cancellation/status/progress controls, and confirmed write receipts. Typed backends may be thread-local; the erased native adapter remains `Send`. Independent queries have independent cancellation and cursor ownership. Future ODBC/JDBC adapters can use this contract; no driver or foreign ABI is claimed here.

Validation: the focused engine contract tests passed, along with three real-query handle integration tests and two shared-error identity tests. The full resumable test run passed; separate scheduler (18), host (15), and result-buffer (21) runs passed. Native workspace Check, WASM Check and incremental build passed. Full workspace Test exposed two scan cancellation/error-propagation failures: task-level cancellation dropped the coordinator before its worker-drain cleanup. The approved correction keeps cancellation at source waits, including checkpoint replay. All three multi-file scan tests and eight query-scope tests passed after that correction; the workspace rerun reported 1,568 passed, zero failures, and no unfinished tests across 20 suite summaries.

Migration boundary: `LocalQuery::start` adapts the existing production execution path. CLI/WASM adoption, production operator migration, and old API deletion remain their explicitly planned later tasks; T10 does not claim those migrations are finished.

Final regression query: Q12 returned MAIL (9,883 / 14,894) and SHIP (9,953 / 14,906), two rows in 223 ms. WASM Check passed again after the cancellation correction. This validates existing production behavior, not a resumable-scheduler speedup.

### T11 — Migrate generic scans and connector execution
- [x] Replace provider-owned push loops with one lazy `ScanCursor` (`Stream<Result<DataChunkView>>`). The transitional push adapter drains this same cursor, without a second decoding path or batch channel. Owned scan cursors retain configuration and pending I/O without self-referential structs.
- [x] Add `ScanStage`, race-safe I/O subscriptions and a composable wait registrar. Bind source phases through `ScanPipelineProvider`/`ScanWorkQueue`; workers claim provider-planned units once and retain worker-local adaptive state and query statistics.
- [x] Preserve projection, pruning, runtime filters, shared metadata, row-group assignments and scan statistics. Parquet prepares each file lazily and does not publish partition completion when its cursor is dropped before EOF.
- [x] Use Tokio throughout the native resumable host: an async entry point awaits worker cleanup, CPU bursts stay off async threads, and idle workers release blocking-pool slots. Remove the temporary worker-context hook. Cancellation of an abandoned async owner stops outstanding work.
- [x] Validate pending I/O, wake-before-subscription, stale registration guards, error terminality, empty batches, buffer identity, early stop, unopened later files, assigned ranges/runtime filters and exactly-once morsels. Native/cooperative integration passes, including a one-thread blocking pool with nested asynchronous I/O.
- [x] Workspace Test: 1,576 passed, zero failures, no unfinished tests in the final suite diagnostics. Native Check, WASM Check and incremental IDE build passed. Q12 retained expected MAIL (9,883 / 14,894) and SHIP (9,953 / 14,906) results, 278 ms in one validation run; this is not a performance comparison.
- Migration boundary: production scans now consume the canonical cursor through the push adapter. Full production scheduler activation awaits T12-T19. Fused scan expressions explicitly require T12; joins, aggregation, sinks and client migration remain their planned tasks. WASM retains its cooperative browser host, not native blocking workers.

### T12 — Migrate expression and LIMIT operators
- [x] Add a worker-local `BatchProcessor` contract and resumable transform stage; return output/status to the pipeline executor rather than owning a downstream node.
- [x] Reuse expression kernels and the functions registry for fused scan programs and standalone transforms; preserve mapped inputs, selection-only filtering and computed-column ownership.
- [x] Bind LIMIT through the canonical transform state, including zero-count completion after EOF and upstream stop for early completion.
- [x] Cover registered scalar functions, injected kernels, casts, NULLs, all-true/all-false filters, empty output, early stop and unchanged Arrow source-buffer identity.
- [x] Workspace Test and Check passed; incremental IDE build passed. WASM package Check also passed for the operator implementation. The Build run configuration still fails to start; IDE incremental build supplied build validation.
- [x] Done: expression and LIMIT operator states are resumable and covered; production runtime activation and removal of the legacy driver remain T26 work after T13–T19.

### T13 — Migrate join build and probe execution
- [x] Separate build, publish/combine, probe and unmatched-output phases; adapt the existing bounded hash-probe machinery.
- [x] Persist cursor position, accepted matches, residual state and output mappings safely without self-referential borrowed state.
- [x] Inner/outer/semi/anti/single/cross joins resume correctly, preserve multiplicity and emit unmatched build rows once. Validation: 114 join tests and the workspace Test suite passed; Check and incremental IDE build passed. The Build run configuration did not start, so `build_project(rebuild: false)` provided build validation.

### T14 — Preserve runtime-filter lifecycle and placement
- [x] Publish exact build feedback and safe runtime filters before dependent probe work becomes runnable. The resumable join publishes at its single build-combine barrier, before the scheduler releases the dependent scan.
- [x] Preserve legality across join kinds, source-column lineage, provider pushdown and filter memory ownership. One shared runtime-filter planner now serves recursive and resumable execution; scan lineage resolves to canonical node identity, and the immutable filter set remains Arc-owned through partition planning and reader setup.
- [x] Bind scans without partitioning early. The worker stage lazily creates its work queue after dependencies complete, then uses the same filter handle for provider work planning and source construction. The queue is cached so a resumed worker does not repeat work planning.
- [x] Cover exact scan identity, idempotent/conflicting publication, safe lineage, and late publication reaching both scan planning and the reader. Join-state and scheduler completion guards retain the build/filter result across suspension and reject duplicate completion.
- Validation: workspace Test passed with exit code 0; workspace Check passed; `build_project(rebuild: false)` passed. The separate Build run configuration failed to start, so its result is unavailable.
- Migration boundary: this wires lifecycle into the resumable path. The recursive runtime remains active until T26; this task does not claim production cutover or performance parity.

### T15 — Migrate aggregation and DISTINCT
- [x] Separate accumulation, local combination, DISTINCT finalization and bounded output cursor state in the resumable aggregate stages.
- [x] Reuse the existing aggregate sink, registered accumulators and grouping machinery; retain source-backed group keys and exact result types. Worker-local sinks inherit the canonical hash builders so equal keys combine consistently.
- [x] Cover empty/scalar/grouped aggregates, grouping sets, dictionary NULLs, COUNT(DISTINCT), bounded output, and Decimal256 SUM across worker states.
- Validation: workspace Test passed (exit code 0); workspace Check passed; `build_project(rebuild: false)` passed.
- Migration boundary: production provider selection remains scheduled for T26; T15 validates the resumable aggregate implementation without claiming the active recursive runtime has been switched.

### T16 — Migrate sort and top-N
- [x] Separate input retention, ordering finalization and bounded sorted-output cursors; preserve helper-column projection.
- [x] Split indexing and merge ordering into resumable phases. Each merge step respects the configured work quantum; scratch rows are allocated once and filled incrementally without cloning the full row-reference vector.
- [x] Cover Q10's 43,838-row output cardinality in 171 batches of at most 257 rows, plus ties, NULL ordering, top-N offset/count, zero limit, helper-column projection, Arrow buffer identity, early input release and repeated suspension.
- [x] Split the existing sort implementation and regression suite into focused modules; all sort Rust files remain within the 200-line limit.
- Validation: workspace Test and Check passed; incremental `build_project(rebuild: false)` passed. The separate Build run configuration failed to start in RustRover.
- Migration boundary: T16 validates the resumable sort path without switching production execution. Sort spill migration remains T17; production provider cutover remains T26.

### T17 — Migrate spill execution
- [x] Make join repartitioning and sort spill-merge state resumable without duplicating algorithms.
- [x] Add a bounded join partition cursor over the existing saved-hash and IPC writer path; keep the synchronous runtime adapter on that shared implementation until T26.
- [x] Make sort spill merging resumable without duplicating its merge algorithm. A query-owned cursor now advances run opening, batch reads, bounded heap work, and reference-backed output in separate steps; the existing async path drains that same cursor.
- [x] Make aggregate spill merging and recursive repartition resumable with a configurable per-step group quantum, retaining decoded-batch leases and existing spill ownership/accounting.
- [x] Add low-budget aggregate spill tests for suspension, exactly-once merge/partitioning, cancellation, reservation release and run cleanup.
- [x] Preserve join spill memory and disk accounting, bounded row-index workspace, RAII parent/child run ownership and cancellation cleanup.
- [x] Preserve sort spill memory/disk accounting, bounded workspace, RAII run ownership and cleanup. The cursor reserves its workspace before allocation, leases decoded Arrow arrays, owns run handles through completion, and releases state on drop/cancellation.
- [x] Add a limited-memory regression that repeatedly suspends/resumes the sort merge, checks bounded output and stable duplicate ordering, then confirms retained-array reservations release. Existing sort tests cover multi-pass runs, multi-batch reads, NULL ordering, cancellation and spill-file cleanup.
- [x] Verify bounded suspension/resumption and cleanup across join, aggregate and sort spill paths; successful and cancelled runs release memory reservations and spill files.
- Join validation: focused spill tests and workspace Test/Check passed; incremental `build_project(rebuild: false)` passed. The separate Build run configuration failed to start in RustRover.
- Sort validation: all 22 sort tests and workspace Test/Check passed; incremental `build_project(rebuild: false)` passed. The separate Build run configuration failed to start in RustRover.
- Migration boundary: legacy sort callers still use the async adapter, which drains the same cursor and yields between bounded steps. Scheduler-owned production activation remains T26.

### T18 — Migrate storage and discard sinks
- [x] Add one generic resumable sink kernel, query-owned pipeline state, and sink stage for terminal input and EOF finalization.
- [x] Reuse the existing storage/discard kernels from both the legacy adapter and resumable stage; keep batch input borrowed and reference-backed.
- [x] Commit storage exactly once after EOF. Publish a receipt only after commit succeeds; a failed write or commit cannot produce a successful completion.
- [x] Specify drop-before-commit as transaction abort for storage backends. Write errors release the pending transaction immediately; cancellation/drop releases any unfinished transaction.
- [x] Use checked discard row accounting and preserve zero-column row counts without materializing payloads.
- [x] Add regression coverage for input suspension/resumption, sparse-view buffer identity, commit-after-EOF, duplicate EOF, one-time commit, write/commit failure, abort on cancellation, and discard completion.
- [x] Workspace Test and Check passed; incremental IDE build passed. The Build run configuration failed to start in RustRover.
- The resumable sink implementation is validated independently; production provider selection remains scheduled for T26.

### T19 — Preserve checkpoints and adaptive continuations
- [x] Execute checkpoint producers through the resumable pipeline plan and host driver using the same `QueryExecutionResources`, memory tracker, cancellation token and statistics context.
- [x] Bind checkpoint replay sources through the shared resumable source provider; keep checkpoint-specific behavior at the terminal relation sink rather than duplicating source execution.
- [x] Preserve output schema, reference-backed Arrow arrays and exact row counts. The adaptive coordinator collects checkpoint synopses into the query statistics context once, then replans only the remaining continuation after the completed boundary.
- [x] Add regressions for checkpoint replay/buffer identity, DISTINCT producer output, cancellation during blocked replay and query-scope cleanup; correlated-domain and adaptive integration regressions pass with the workspace suite.
- [x] Workspace Test (`test --workspace --quiet`) and Check (`check --workspace`) passed; incremental IDE `build_project(rebuild: false)` passed. RustRover's separate Build run configuration failed to start.
- Remaining telemetry limit: resumable scan byte counts are not exposed to `CheckpointTaskResult` yet, so `TaskMetrics.bytes_read` is currently zero; track this under T24. Browser-specific cooperative host scheduling remains T22, and production runtime cutover remains T26.

### T20 — Separate encoding from execution and transport
- [x] Add client-neutral `result-encoding`; move JSON Lines and bounded Arrow IPC codecs out of CLI/WASM while leaving execution and transport APIs separate.
- [x] Encode Arrow IPC from row-sliced `DataChunkView`s. Contiguous slices share Arrow buffers; sparse selections gather only the current packet window and report that work.
- [x] Preserve empty-result schemas, JSON scalar semantics, dictionary arrays, long variable-width rows, independent packet decoding, byte bounds and output errors with codec tests.
- [x] Workspace Test, Check, `build_project(rebuild: false)`, WASM-target Check and zero-row/populated JSONL CLI Queries passed. The full suite passed after tightening the sparse packet test limit.
- RustRover's separate Build run configuration failed to start; the incremental IDE build completed successfully.

### T21 — Adapt CLI and prove the native-client boundary
- [x] Consume the shared query handle for CLI display, JSON streaming and writes without retaining unused output. Pretty output still retains only its bounded display prefix; JSON Lines writes each fetched batch immediately, and writes read only the confirmed commit receipt.
- [x] Test a native row-cursor consumer suitable for a future JDBC adapter: batch fetch, schema metadata, NULL access, cancellation and close. The consumer reads values through the leased `DataChunkView`; no row arrays are built by the engine.
- [x] CLI clients require no operator changes. Workspace Test and Check, incremental IDE Build, and a Query-config CLI aggregate smoke query all completed successfully. This task does not claim to ship a JDBC driver or stable foreign ABI.

### T22 — Adapt WASM and the Worker lifecycle
- [x] Expose `startQuery`, one-packet `fetchQueryPacket`, `cancelQuery` and `closeQuery` over the shared `QueryHandle`; release `RefCell` borrows before awaiting and retain each reference-backed batch only while its IPC cursor is active.
- [x] Make each Worker fetch wait for the previous packet ACK. Correlate start, packet, ACK, cancel and completion messages with request and execution IDs; cancel/close only that query and retain the loaded Worker session.
- [x] Fix the WASM checkpoint panic by using `common::time::Instant` (`performance.now()` in the browser) instead of unsupported `std::time::Instant`.
- [x] Add lifecycle regressions for ACK gating, slow-ACK cancellation, retry on the same Worker, stale execution identity and retained Arrow view ownership. Improve the Q10 browser assertion so execution failures surface their engine error immediately.
- [x] Workspace Test and Check passed; incremental `build_project(rebuild: false)` passed; WASM-target Check, locked release WASM build and pinned `wasm-bindgen` packaging passed. Website worker tests passed 62/62, and the full Chromium/WebKit browser suite passed 62/62 serially. The Q10-shaped 43,838-row result completed, exported, and repeated; withheld-ACK cancellation and same-session retry passed.
- RustRover's separate Build run configuration failed to start; `build_project` and the direct locked WASM release build completed successfully. T23 still owns decoded-result retention accounting; this task bounds packet delivery, not total collected UI result memory.

### T23 — Bound browser result retention and fix control ownership
- [x] Distinguish streamed consumption from explicit collection; account active packet buffers and completed Arrow results in one shared 64 MiB budget. Stream consumers are awaited before ACK and retain no tables; collection fails clearly when one result exceeds the budget.
- [x] Evict completed results oldest-first and release their owning Arrow table references. Document stores adopt completed-result reservations; standalone clients retain and release their own unclaimed results.
- [x] Anchor Stop to the owning request/execution identity; closing its tab cancels that query, while closing another tab cannot cancel it. Directory changes stop the previous worker and release pending result reservations.
- [x] Cover byte accounting, eviction, oversized packets, decode/consumer cancellation, document ownership transfer, tab-close cancellation and stale request isolation.
- [x] Validation: website worker suite passed (73/73); website typecheck and production website build passed; workspace Test/Check passed earlier in T23; final incremental Rust IDE build passed.
- Done: retained and active browser result buffers are bounded by one shared budget; streaming remains non-collecting and owner-tab closure cannot leave its execution orphaned.

### T24 — Add execution visibility without payload logging
- [x] Report query/pipeline/operator IDs, phases, rows, retained bytes, pending bytes, yields, block reasons and wake counts.
- [x] Separate compute, I/O wait, consumer wait, encoding and transport timings; avoid double-counting nested wall time as CPU time.
- [ ] Done when Q10 logs explain progress and memory ownership using bounded structured fields without printing data or giant plans.
- The resumable scheduler remains opt-in until T26, so production-path Q10 log validation is pending that cutover.

### T25 — Complete semantic and lifecycle regression coverage
- [x] Scheduler/host tests cover one-thread and concurrent worker ownership, repeated block/resume, wake-before-park and stale wake races, early close/cancellation, failure propagation and cleanup (`crates/exec/src/pipeline/resumable/executable/tests/scheduling/readiness.rs`, `hosts/native.rs`, `hosts/cooperative.rs`).
- [x] Result and operator tests cover ordered output, duplicate multiplicity, outer-join NULL extension, empty and zero-column results, schema mismatch rejection, spill lifecycle, and returned-view validity after close (`result/tests/{ordering,lifecycle}.rs`, `operators/join/hash_join/resumable/tests/{lifecycle,residual}.rs`, `pipeline/view/schema_tests.rs`, operator spill suites).
- [x] Shared host semantics pass through native and cooperative drivers with NULLs, duplicates, EOF, and Arrow payload identity (`crates/exec/src/pipeline/resumable/executable/tests/hosts/semantics.rs`).
- [x] Addressed supplied 2026-10-31 diagnostics: terminal sinks now declare serial combination so finalized WRITE receipts and discard row counts are published. Client result stages attach their canonical input schema without copying Arrow payloads. Added capability and schema/buffer-identity regressions.
- [x] Updated spill-quota assertions to inspect the original typed error through the shared query-error wrapper. The constrained spill comparison now drains bounded streaming output rather than retaining every returned partition view within the execution budget.
- [x] Fixed the constrained spill execution failure: persisted IPC batches now respect the existing spill row quantum, and partition rebuilds reserve probe/output headroom so an oversized build repartitions before consuming the remaining query budget. The exact full-join regression passes with its original 48 KB memory and 1 MB disk limits.
- [x] Revalidation on 2026-10-31: incremental IDE Build succeeded with no problems; workspace Check and the existing full workspace Test configuration both completed with exit code 0. No excluded diagnostic logs were read.
- [x] Done: semantic and lifecycle regressions pass under the current production executor, including the full workspace Test run.

### T26 — Remove superseded code and enforce module boundaries
- [x] Migrate hash-join spilling into the active resumable lifecycle. Finite-budget resumable joins use spill-capable build sinks; the production probe coordinator consumes `BuildResult::Spilled` and resumably partitions both inputs. Duplicate, outer-join, cancellation, and disk-quota behavior remains covered by regression tests.
- [x] Retire superseded join and sort execution adapters after migrating their operator algorithms and unique regression coverage to resumable contracts.
- [x] Remove verified dead plumbing: the old trace observer/guard and unused per-operator attribution metrics, plus the unused synchronous `partition_runs` and `remove_run` wrappers. Query-level memory reservations and spill quota accounting remain active.
- [x] Remove obsolete join/sort compatibility tests and wrappers, retaining the shared production helpers and the canonical resumable operator tests.
- [x] Deleted the duplicate client collector, discard/storage push adapters, legacy `Sink` trait and checkpoint sink adapter/constructor. Schema, selection, NULL, zero-column, buffer-identity and checkpoint lifecycle regressions now exercise the production result stages and sink kernels.
- [x] Deleted aggregate shared push handles and their exports. Migrated worker cardinality reservations, retained key ownership and direct accumulator combination tests onto the canonical aggregate state. Existing resumable DISTINCT and NULL grouping tests cover the removed duplicate legacy fan-in tests.
- [x] Preserve failed checkpoint cleanup in the production kernel: dropping an unfinished producer marks its relation failed and releases retained state immediately.
- [x] Production implementation search confirms the remaining push-node implementations are gated behind `cfg(test)` or test-only modules; the resumable pipeline remains the production execution path.
- [x] Refreshed stale pipeline and hash-join module comments to describe the active resumable build/probe path.
- [x] Removed the legacy join probe/collector compatibility tree and wrapper. The resumable join build/probe stages retain duplicate, outer, semi/anti, residual, cancellation, spill, and zero-copy regression coverage.
- [x] Production resumable sort accounts for retained source arrays and workspace, moves views and spill runs through worker-local sinks, writes bounded sorted IPC runs under pressure, and performs bounded multi-pass k-way merge with output LIMIT. The run writer is now used by the production spill queue through the canonical `SortOutputCursor`.
- [x] Removed the duplicate legacy sort algorithm and its compatibility test hooks. Sort ordering, LIMIT, finite-budget spill, cancellation, cleanup, and output-buffer behavior remain covered under the resumable implementation.
- [x] Focused resumable join regressions passed, including the scalar-oracle matrix for NULLs, duplicates, empty inputs, and join kinds, plus residual semantics, zero-column cardinality, and source-buffer identity.
- [x] Final validation: workspace Test and Check passed; incremental IDE `build_project(rebuild: false)` passed with no reported problems. The named Build run configuration still fails to start.
- [x] Audited the affected join and sort implementation/test files; each is at or below the 200-line source-file limit.
- [x] The full workspace Test configuration passed after fixing NULL-aware sort test decoding and adaptive merge fan-in under the 16 KiB memory cap.
- [x] Final source search confirms legacy join probe/collector and sort transform wrappers are absent; remaining `PipelineNode` implementations are gated by `cfg(test)`. The join spill lifecycle passes in the full workspace run.
- [x] Done: one production resumable execution path, no legacy join/sort dispatch, affected join/sort modules within 200 lines, and workspace Test/Check plus incremental build validation passed.

### T27 — Final correctness, performance and release validation
- [x] Incremental `build_project(rebuild: false)`, workspace Check and workspace Test completed successfully on 2026-10-31. The workspace Test run exited 0.
- [ ] The named Build run configuration failed to start on five attempts (`Execution failed: The process has failed to start.`). `build_project` and Check succeeded, but this does not count as a successful Build run configuration.
- [x] Website validation: TypeScript check, 79 Worker tests, and production Next.js build passed. This includes the generated Q1–Q22 website query package.
- [x] Browser-served WASM validation executed Q1–Q22 sequentially against the matching ANSI DuckDB queries using the same generated TPC-H SF=.001 Parquet files. Full output values, row multiplicity, output columns and logical types matched; ordered output matched by order keys while allowing arbitrary order among tied keys. Float64 Arrow normalization and Vein Int128 extension metadata are covered by comparator tests. Comparator tests: 6 passed.
- [x] Q10 completed in the WASM validation. Earlier full-data CLI validation also completed Q10 without hanging.
- [x] Full-data Q1–Q22 comparison completed through the Query run configuration against DuckDB over the same configured TPC-H Parquet data: all 22 queries matched every output column name/order, logical type, row count, duplicate-preserving row multiset and value (103,875 rows total). Decimal values matched exactly; floating values used a relative tolerance of 1e-9. This pass compared result multisets; full-data ORDER BY sequencing is not claimed here.
- [x] Added `VEIN_OUTPUT_FORMAT=timing`: the CLI drains the query stream and reports timing and tracked memory without retaining, formatting, or printing result rows. This avoids letting large JSONL output dominate high-row-count query measurements.
- [x] Recorded controlled full-data release measurements for Q1–Q22. Each Vein query used one warm-up then three serial measured runs with `RUST_LOG=error` and timing-only output. DuckDB v1.5.6 used three serial `EXPLAIN ANALYZE` runs over the same Parquet files with 8 threads. The machine reported 8 logical CPUs; Vein's default maximum parallelism follows `available_parallelism()`.

  Median milliseconds; Vein's first-batch/drain/execution are separate phases. Tracked memory is the engine's query reservation peak, not process RSS. Ratios compare Vein engine execution with DuckDB's total profile time.

  | Query | Vein prepare | First batch | Drain | Vein execution | Tracked peak | DuckDB | Duck read | Ratio |
  |---|---:|---:|---:|---:|---:|---:|---:|---:|
  | Q1 | 18.9 | 640.7 | 0.14 | 640.9 | 952.5 MB | 73.4 ms | 102.5 MB | 8.7x |
  | Q2 | 68.9 | 81.1 | 0.53 | 81.6 | 39.2 MB | 18.1 ms | 28.6 MB | 4.5x |
  | Q3 | 45.0 | 316.8 | 4.78 | 323.9 | 96.5 MB | 76.9 ms | 148.3 MB | 4.2x |
  | Q4 | 35.4 | 409.3 | 0.19 | 409.6 | 41.1 MB | 34.7 ms | 84.9 MB | 11.8x |
  | Q5 | 115.0 | 236.9 | 0.48 | 237.5 | 47.6 MB | 55.3 ms | 154.5 MB | 4.3x |
  | Q6 | 16.8 | 47.1 | 0.13 | 47.2 | 0.7 MB | 30.1 ms | 96.2 MB | 1.6x |
  | Q7 | 109.6 | 190.2 | 1.13 | 191.3 | 32.7 MB | 56.1 ms | 171.2 MB | 3.4x |
  | Q8 | 167.4 | 266.3 | 12.55 | 278.9 | 450.0 MB | 66.2 ms | 217.0 MB | 4.2x |
  | Q9 | 119.9 | 969.1 | 21.27 | 989.5 | 755.2 MB | 155.0 ms | 224.9 MB | 6.4x |
  | Q10 | 70.2 | 585.3 | 10.75 | 595.9 | 118.7 MB | 83.1 ms | 153.8 MB | 7.2x |
  | Q11 | 42.5 | 73.4 | 0.18 | 73.6 | 22.2 MB | 19.0 ms | 31.9 MB | 3.9x |
  | Q12 | 34.3 | 91.2 | 0.32 | 91.5 | 205.0 MB | 41.7 ms | 91.3 MB | 2.2x |
  | Q13 | 28.0 | 421.2 | 0.23 | 421.5 | 145.9 MB | 116.0 ms | 77.7 MB | 3.6x |
  | Q14 | 33.7 | 85.1 | 0.18 | 85.3 | 26.4 MB | 50.6 ms | 149.1 MB | 1.7x |
  | Q15 | 52.9 | 101.6 | 0.12 | 101.8 | 94.0 MB | 36.1 ms | 113.3 MB | 2.8x |
  | Q16 | 39.1 | 1044.4 | 1.00 | 1045.5 | 121.0 MB | 24.6 ms | 10.4 MB | 42.5x |
  | Q17 | 58.6 | 440.9 | 0.14 | 441.0 | 5.1 MB | 59.5 ms | 208.0 MB | 7.4x |
  | Q18 | 53.4 | 973.5 | 0.25 | 973.9 | 978.6 MB | 72.4 ms | 110.4 MB | 13.5x |
  | Q19 | 32.0 | 121.0 | 0.18 | 121.2 | 2.8 MB | 59.4 ms | 146.9 MB | 2.0x |
  | Q20 | 77.8 | 400.6 | 0.65 | 401.3 | 187.9 MB | 47.0 ms | 122.6 MB | 8.5x |
  | Q21 | 108.5 | 1194.1 | 4.53 | 1198.6 | 118.6 MB | 121.0 ms | 236.1 MB | 9.9x |
  | Q22 | 30.2 | 325.3 | 0.24 | 325.5 | 18.1 MB | 23.8 ms | 24.7 MB | 13.7x |

  Query elapsed values and peak-memory values are medians of the three Vein runs; DuckDB time and data-read are medians of its three profiles. Q10's separate JSONL run took 10.49 s end-to-end, of which 9.73 s was formatting/printing 60,971 rows; its timing-only median total was 0.67 s. Q6's scan/filter execution is 1.6x DuckDB, while join, aggregation, and correlated-subquery cases range up to 42.5x. Q16 is a clear outlier: DuckDB reports 10.4 MB read and 24.6 ms total, while Vein takes 1.05 s and reaches 121.0 MB tracked peak; per-operator and Vein I/O counters are needed to isolate pruning versus DISTINCT aggregation.

- [ ] Copied-byte counts remain uninstrumented (`copied_bytes=unmeasured`), and DuckDB peak memory was not captured. Vein tracked peak is query reservation accounting, not process RSS; no end-to-end zero-copy claim is supported. Vein timing-only execution excludes row serialization, while DuckDB uses its query profile total, so these ratios are directional rather than claims of identical timing boundaries.
- [ ] Playwright browser UI tests were not run in this validation pass; the Node Worker tests and static website build passed.

Earlier full-data CLI timing snapshot (Vein ms / DuckDB ms; one run, end-to-end, uncontrolled cache/thread settings):

| Query | Vein | DuckDB | Query | Vein | DuckDB |
|---|---:|---:|---|---:|---:|
| Q1 | 1309 | 173 | Q12 | 926 | 47 |
| Q2 | 299 | 41 | Q13 | 6288 | 93 |
| Q3 | 1470 | 86 | Q14 | 820 | 55 |
| Q4 | 1141 | 76 | Q15 | 477 | 56 |
| Q5 | 1922 | 71 | Q16 | 1654 | 39 |
| Q6 | 265 | 37 | Q17 | 1238 | 63 |
| Q7 | 1055 | 70 | Q18 | 1651 | 93 |
| Q8 | 1726 | 117 | Q19 | 1675 | 73 |
| Q9 | 4928 | 160 | Q20 | 819 | 51 |
| Q10 | 1766 | 164 | Q21 | 2588 | 164 |
| Q11 | 174 | 14 | Q22 | 413 | 20 |

- Done only after the Build run configuration succeeds, full-data value/type/order comparison is complete, and controlled phase/resource measurements are recorded. Current validation proves the SF=.001 correctness pass, not full-data performance or parity.
- Done when regressions are resolved, Q10 no longer hangs and measured results are recorded without claiming unproven DuckDB parity.

## Dependencies and completion policy

- T00 → T01–T03 → T04–T06 establishes the execution contract and scheduler.
- T07–T10 establishes output, host scheduling and query lifetime; integrate these before claiming bounded streaming.
- T11–T19 migrates all existing operator paths; dependencies such as probe-before-build remain enforced by T04–T06.
- T20–T24 completes client delivery, retention and visibility; T25 runs throughout every migration task.
- T26 follows successful operator/client migration; T27 is the final gate.
- Do not keep both old/new production runtimes as a permanent compatibility design.
- No task is complete solely because it compiles; document tests, remaining limits and actual measurements.
- Full JDBC driver, remote protocols, distributed execution and browser persistent spill implementation are separate deliverables.
- Browser spill capability must remain explicit: a missing backend produces a resource/capability error, never unlimited buffering.

## Source anchors

- Vein contracts: crates/exec/src/pipeline/node.rs; canonical plan: crates/common/src/protocol/task/mod.rs.
- Vein graph: crates/common/src/protocol/pipeline_graph/mod.rs; current driver: crates/exec/src/runtime/execution.rs.
- Vein client scope: crates/engine/src/local/query/mod.rs; delivery: crates/engine/src/local/stream.rs.
- DuckDB scheduling: reference_code/duckdb/src/parallel/pipeline_executor.cpp and pipeline.cpp.
- DuckDB backpressure: reference_code/duckdb/src/main/buffered_data/simple_buffered_data.cpp and batched_buffered_data.cpp.
- DuckDB result lifecycle: reference_code/duckdb/src/main/query_result_stream.cpp and execution/operator/helper/physical_result_sink.cpp.
