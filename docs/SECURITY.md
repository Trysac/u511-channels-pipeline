# Security notes

## Threat model

`Trysac.ChannelsPipeline` is a pure library without I/O.

Defended:

- **Unhandled stage failures** are captured, stop the run and surface as `PipelineException` with the stage name and the original exception as `InnerException`; no stage task is left running when a terminal call returns.
- **Run-once misuse** is rejected with `InvalidOperationException`, so a pipeline cannot be started twice by accident.
- **Unbounded memory from a slow consumer** is limited by bounded channels: each stage pulls from its source only when it has room.

Not defended:

- **Hostile user delegates**: the library runs the stage functions passed by the caller and does not sandbox them; a stage that blocks or consumes memory affects the process.
- **Hostile input data**: items are passed through unchanged; validation is the caller's responsibility.
- **Supply chain**: the library has no dependency beyond the .NET base class library; dependency and SDK pinning are described in [STACK.md](STACK.md).
- **Secrets**: the library handles no credentials and reads no configuration.

To report a vulnerability, see [SECURITY.md](../SECURITY.md).
