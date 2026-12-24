# Runtime measurements

Attach a `RuntimeMeasurements` handle when constructing a match to collect runtime attribution locally. For example, an application that builds a durable host can retain one aggregate and attach a scope to each runtime it inserts into its `MatchHost`:

```rust
use game_server::runtime_measurements::{RuntimeMeasurements, RuntimeTiming};
use game_server::{DemoSimulation, MatchRuntime};

let host_measurements = RuntimeMeasurements::default();
let match_measurements = host_measurements.match_scope();
let runtime = MatchRuntime::new_with_replay_capture(DemoSimulation::new(), 30)
    .with_measurements(match_measurements.clone());
// Insert runtime into the application's MatchHost.
for window in host_measurements.snapshot() {
    let tick = window.timing(RuntimeTiming::SimulationTick);
    let commit = window.timing(RuntimeTiming::CommitElapsed);
    // Export window.second, tick.count, tick.total_ns and commit.total_ns numerically.
}
```

`LiveMatchHost::match_measurements` retrieves the scope of an active match. Standalone WebTransport applications can pass the handle to `SingleMatchServer::measurements`. A handle holds up to five one-second windows on a monotonic clock. The current window can still change and empty windows are omitted. Use a completed window's second to avoid double-counting when polling. The timing histograms, event counts and depth samples are fixed in number. They contain no match or player IDs, connection tokens, payloads, or replay data. Construct and retain handles only for the workloads you opt into measuring.

Elapsed times include scheduling and waiting where the operation crosses them. On Linux, synchronous adapter, encoding and checkpoint operations also report separate thread CPU samples. A zero CPU sample count indicates unavailable or elapsed-only measurement. For a missed deadline, the tick is at least one full period late when it can attempt its runtime lock. Durable ticks include commit backpressure in that lag. Runtime lock waiting is measured separately. Commit elapsed time covers the storage future, queue age counts time from the first pending snapshot until batch capture, and queue depth counts uncommitted ticks. Snapshot queue depth reports the subscription backlog and can include lagged entries. A successful transport enqueue measures work through the local transport API. Client delivery is a separate boundary. Some timings are nested, so their totals can overlap.

See the [local overhead comparison](../benchmarks/README.md#runtime-measurement-overhead) for a repeatable measurement. Runtime measurements are disabled unless an application attaches a handle and do not enter replay, wire or recovery data.
