# Trysac.ChannelsPipeline

Typed processing pipelines over `System.Threading.Channels` with parallel stages, backpressure, ordered output, error propagation and metrics. Closing channels in order, passing errors on and not losing items on cancellation is handled once by the library; you write only the stages.

## Install

The package is not published on NuGet. Reference the project from a clone of this repository:

```
dotnet add reference path/to/u511-channels-pipeline/src/Library.csproj
```

## Usage

```csharp
using Trysac.ChannelsPipeline;

var result = await Pipeline.From(new[] { 1, 2, 3 })
    .Transform(x => x * 2, degree: 4)
    .RunAsync();
Console.WriteLine(string.Join(", ", result)); // 2, 4, 6
```

## Public API

- `Pipeline.From(source)` starts a pipeline from an `IEnumerable<T>` or `IAsyncEnumerable<T>`.
- `Transform` / `TransformAsync` add a stage with `StageOptions`: `name`, `degree`, `capacity` (items waiting in front of the stage), `ordered`, `onError` (`ErrorMode.Fail` or `ErrorMode.Skip`).
- `Skipped(handler)` receives the items dropped by `ErrorMode.Skip`.
- `Batch(size, maxWait, timeProvider)` groups items by size or elapsed time.
- `Broadcast(branch1, branch2, ...)` sends each item to every branch; a slow branch holds back the source.
- `RunAsync`, `ForEachAsync` and `ToAsyncEnumerable` consume the output.
- `PipelineMetrics` publishes `Processed`, `Failed`, `Waiting` and `Busy` per stage through `System.Diagnostics.Metrics` (meter `Trysac.ChannelsPipeline`); dispose it when finished.

### Errors

- A failing stage throws `PipelineException` with `Code`, `StageName`, `Item` and `InnerException`.
- A pipeline runs once; a second run throws `InvalidOperationException` (`the pipeline already ran`).
- When a terminal call returns or throws, every stage task has ended.
- Cancellation throws `OperationCanceledException` with the caller's token.

### Limits

- Bounded channels: a stage asks its source only when it has room, so a stalled consumer bounds the number of pulled items to `capacity + degree + 1`.
- Ordered output with `degree` above 1 keeps at most `degree` items in flight.

## Why not System.Threading.Channels alone

Raw channels leave the caller to close writers in the right order, forward failures to every consumer and avoid losing items on cancellation. This library implements those steps once and exposes stages instead.

## How to verify

```bash
dotnet restore Library.sln --locked-mode
dotnet test Library.sln
dotnet run --project scripts/Check --
```

The last command runs every gate that the pull request runs.

## Security

See [docs/SECURITY.md](docs/SECURITY.md) for the threat model and the limits of the library.

## License

MIT.
