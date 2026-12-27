# Stages own their input channel and the source is pulled lazily

Status: accepted (generated, pending human review)

## Context

A pipeline over channels must bound memory, stop cleanly on error or cancellation, and never leave workers running after the call returns. Stage-owned output channels would make the buffered total hard to state.

## Decision

Each stage creates a bounded input channel of its capacity; start functions are composed by the fluent calls and run by a Run object that tracks every task. The source calls WaitToWriteAsync before MoveNext, the terminal channel has capacity 1, and the ordered mode uses a dispatcher, a bounded queue of in-flight tasks and an emitter. All stage tasks are awaited before a terminal call returns.

## Consequences

Buffered items are bounded by capacity + degree + 1 with a stopped consumer. Broadcast is limited by the slowest branch. PipelineMetrics owns a Meter and must be disposed by the caller. Cancellation wins over stage errors that happen after the caller canceled.
