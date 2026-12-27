# Project record

## Objective

Provide typed processing pipelines over System.Threading.Channels with parallel stages, backpressure, ordered output, error propagation and metrics, so that callers write only the stages while the library handles channel closing, error forwarding and cancellation.

## Scope

- In scope: the public API documented in [README.md](../README.md): `Pipeline`, `Pipeline<T>`, `StageOptions`, `PipelineException`, `PipelineMetrics`, with their tests.
- Out of scope: pipelines across processes, saving state, retries, graphs with cycles, and any dependency beyond the .NET base class library.

## Timeline

| Date | Event                                                 |
| ---- | ----------------------------------------------------- |
| 2026 | Repository created from the factory utility template. |

## Effort metrics

Measured values only; a value that has not been measured stays "pending measurement".

| Metric                  | Value               |
| ----------------------- | ------------------- |
| Tokens (input / output) | 443685 / 86043      |
| Hours (human)           | pending measurement |
| Cost (USD)              | 0.6680              |
