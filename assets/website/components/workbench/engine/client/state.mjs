export function initialEngineState() {
  return {
    phase: "idle",
    message: "Open a data directory to begin",
    error: "",
    operation: null,
    dataset: null,
    result: null,
    secretNames: [],
    progress: null,
  };
}
