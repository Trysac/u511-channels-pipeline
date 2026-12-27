# Testing

## Running

```sh
dotnet test Library.sln                # xUnit and FsCheck tests
dotnet run --project scripts/Check --  # gates
```

## Test files

All tests live in `tests/` in the namespace `Trysac.ChannelsPipeline.Tests`:

- `PipelineTests.cs`: basic transforms, run-once behaviour and terminal calls.
- `OrderingAndBackpressureTests.cs`: ordered and unordered output, and the bound on pulled items with a stopped consumer.
- `BatchAndBroadcastTests.cs`: batch sizes and time-based flushes with a fake `TimeProvider`, and broadcast to several branches.
- `MetricsTests.cs`: per-stage metrics read through `MeterListener`.
- `PipelinePropertiesTests.cs`: FsCheck properties comparing random stage sequences with a LINQ model.
- `TestSupport.cs` and `FakeTimeProvider.cs`: shared helpers and a controllable time provider.

## Policy

- Tests exercise the public API and assert returned values and thrown exceptions with their messages.
- Tests are deterministic: no network, no dependence on test order.
