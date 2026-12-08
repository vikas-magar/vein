/* tslint:disable */
/* eslint-disable */

/**
 * Query engine backed by lazily read browser files, without a dataset preload.
 */
export class BrowserEngine {
    free(): void;
    [Symbol.dispose](): void;
    /**
     * Cancels the active execution without discarding the browser engine/session.
     */
    cancelQuery(execution_id: string): void;
    /**
     * Releases a completed or abandoned query cursor; active work is cancelled first.
     */
    closeQuery(execution_id: string): void;
    /**
     * Returns one bounded packet, or `null` after the cursor is exhausted.
     */
    fetchQueryPacket(execution_id: string): Promise<any>;
    /**
     * Number of registered files, independent of how many bytes have been read.
     */
    fileCount(): number;
    /**
     * Inspect syntax, semantic validity, prefix schema and real function signatures.
     * Only catalog metadata may be read; query execution and optimization are not invoked.
     */
    inspect(query: string, prefix: string): Promise<string>;
    /**
     * Creates a file registry. Register selected files before executing queries.
     */
    constructor();
    /**
     * Registers a root-relative file and its metadata without reading its payload.
     */
    registerFile(path: string, file: File): void;
    /**
     * Version of the acknowledged, packet-oriented query transport contract.
     */
    resultProtocol(): number;
    /**
     * Prepares and retains a row query; result calls advance it one IPC packet at a time.
     */
    startQuery(query: string, packet_limit: number): Promise<string>;
    /**
     * Returns and resets counters for browser file reads, excluding OS cache behavior.
     */
    takeIoStatistics(): any;
}

/**
 * Reports a fatal Rust failure before its WASM trap obscures the cause.
 */
export function setPanicReporter(reporter: Function): void;

export type InitInput = RequestInfo | URL | Response | BufferSource | WebAssembly.Module;

export interface InitOutput {
    readonly memory: WebAssembly.Memory;
    readonly __wbg_browserengine_free: (a: number, b: number) => void;
    readonly browserengine_cancelQuery: (a: number, b: number, c: number, d: number) => void;
    readonly browserengine_closeQuery: (a: number, b: number, c: number, d: number) => void;
    readonly browserengine_fetchQueryPacket: (a: number, b: number, c: number) => number;
    readonly browserengine_fileCount: (a: number) => number;
    readonly browserengine_inspect: (a: number, b: number, c: number, d: number, e: number) => number;
    readonly browserengine_new: (a: number) => void;
    readonly browserengine_registerFile: (a: number, b: number, c: number, d: number, e: number) => void;
    readonly browserengine_resultProtocol: (a: number) => number;
    readonly browserengine_startQuery: (a: number, b: number, c: number, d: number) => number;
    readonly browserengine_takeIoStatistics: (a: number, b: number) => void;
    readonly setPanicReporter: (a: number) => void;
    readonly __wasm_bindgen_func_elem_18074: (a: number, b: number, c: number, d: number) => void;
    readonly __wasm_bindgen_func_elem_18087: (a: number, b: number, c: number, d: number) => void;
    readonly __wbindgen_export: (a: number, b: number) => number;
    readonly __wbindgen_export2: (a: number, b: number, c: number, d: number) => number;
    readonly __wbindgen_export3: (a: number) => void;
    readonly __wbindgen_export4: (a: number, b: number) => void;
    readonly __wbindgen_add_to_stack_pointer: (a: number) => number;
}

export type SyncInitInput = BufferSource | WebAssembly.Module;

/**
 * Instantiates the given `module`, which can either be bytes or
 * a precompiled `WebAssembly.Module`.
 *
 * @param {{ module: SyncInitInput }} module - Passing `SyncInitInput` directly is deprecated.
 *
 * @returns {InitOutput}
 */
export function initSync(module: { module: SyncInitInput } | SyncInitInput): InitOutput;

/**
 * If `module_or_path` is {RequestInfo} or {URL}, makes a request and
 * for everything else, calls `WebAssembly.instantiate` directly.
 *
 * @param {{ module_or_path: InitInput | Promise<InitInput> }} module_or_path - Passing `InitInput` directly is deprecated.
 *
 * @returns {Promise<InitOutput>}
 */
export default function __wbg_init (module_or_path?: { module_or_path: InitInput | Promise<InitInput> } | InitInput | Promise<InitInput>): Promise<InitOutput>;
