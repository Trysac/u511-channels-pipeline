# Architecture

`Pipeline.From(source)` returns a `Pipeline<T>`: a context (metrics, skipped handlers, run-once flag) plus a start function `(Run, ChannelWriter<T>) -> void`. Each fluent call wraps the previous start function, so building a pipeline allocates nothing until it runs.

## Channels and backpressure

Every stage owns a bounded input channel (`capacity`). The source asks `WaitToWriteAsync` before pulling, so it is asked for an item only when there is room. The terminal output channel has capacity 1. With a stopped consumer the source is therefore asked for at most `capacity + degree + 1` items.

## Ordering

Unordered stages run `degree` worker loops. Ordered stages with degree above 1 use a dispatcher, a bounded queue of in-flight tasks and an emitter that awaits them in order; a slot is released only after the result is written, so at most `degree` items are in flight.

## Errors and cancellation

`Run` holds a linked `CancellationTokenSource`, the first error and every stage task. A failure stores a `PipelineException` and cancels the run. Terminal calls wait for all stage tasks, then throw the first error, or `OperationCanceledException` with the caller's token. Cancellation that comes after a stored error never replaces it.

## Batch and Broadcast

Batch flushes a batch when it reaches the size, or when the `maxWait` deadline fires; the deadline is a `CancellationTokenSource` built with the supplied `TimeProvider`. Broadcast writes each item to every branch channel in turn, so the slowest branch limits the source.

## Metrics

Observable instruments read per-stage counters; `Waiting` is the input channel count.
