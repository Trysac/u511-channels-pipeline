using System.Diagnostics.Metrics;

namespace Trysac.ChannelsPipeline;

/// <summary>Counters of one stage at a point in time.</summary>
/// <param name="Stage">The stage name.</param>
/// <param name="Processed">Items processed successfully.</param>
/// <param name="Failed">Items that raised an exception.</param>
/// <param name="Waiting">Items waiting in the stage input channel.</param>
/// <param name="Busy">Items being processed now.</param>
public readonly record struct StageSnapshot(string Stage, long Processed, long Failed, long Waiting, long Busy);

internal sealed class StageCounters(string name)
{
    internal long Processed;
    internal long Failed;
    internal long Busy;

    public string Name { get; } = name;

    public Func<long> WaitingProbe { get; set; } = static () => 0L;
}

/// <summary>Per-stage metrics published through System.Diagnostics.Metrics. Dispose it when done with the pipeline.</summary>
public sealed class PipelineMetrics : IDisposable
{
    /// <summary>Name of the meter.</summary>
    public const string MeterName = "Trysac.ChannelsPipeline";

    /// <summary>Instrument counting processed items.</summary>
    public const string ProcessedInstrument = "channels_pipeline.processed";

    /// <summary>Instrument counting failed items.</summary>
    public const string FailedInstrument = "channels_pipeline.failed";

    /// <summary>Instrument reporting waiting items.</summary>
    public const string WaitingInstrument = "channels_pipeline.waiting";

    /// <summary>Instrument reporting busy workers.</summary>
    public const string BusyInstrument = "channels_pipeline.busy";

    private readonly object gate = new();
    private readonly List<StageCounters> stages = [];

    internal PipelineMetrics()
    {
        Meter = new Meter(MeterName);
        Meter.CreateObservableCounter<long>(ProcessedInstrument, () => Observe(static s => Interlocked.Read(ref s.Processed)), "{item}", "Items processed");
        Meter.CreateObservableCounter<long>(FailedInstrument, () => Observe(static s => Interlocked.Read(ref s.Failed)), "{item}", "Items failed");
        Meter.CreateObservableGauge<long>(WaitingInstrument, () => Observe(static s => s.WaitingProbe()), "{item}", "Items waiting");
        Meter.CreateObservableGauge<long>(BusyInstrument, () => Observe(static s => Interlocked.Read(ref s.Busy)), "{item}", "Items being processed");
    }

    /// <summary>Gets the meter that owns the instruments of this pipeline.</summary>
    public Meter Meter { get; }

    /// <summary>Returns the current counters of every stage.</summary>
    /// <returns>One snapshot per stage, in creation order.</returns>
    public IReadOnlyList<StageSnapshot> Snapshot()
    {
        return Copy().Select(static s => new StageSnapshot(
            s.Name,
            Interlocked.Read(ref s.Processed),
            Interlocked.Read(ref s.Failed),
            s.WaitingProbe(),
            Interlocked.Read(ref s.Busy))).ToArray();
    }

    /// <summary>Disposes the meter.</summary>
    public void Dispose()
    {
        Meter.Dispose();
    }

    internal StageCounters AddStage(string name)
    {
        var counters = new StageCounters(name);
        lock (gate)
        {
            stages.Add(counters);
        }
        return counters;
    }

    private StageCounters[] Copy()
    {
        lock (gate)
        {
            return [.. stages];
        }
    }

    private Measurement<long>[] Observe(Func<StageCounters, long> pick)
    {
        return Copy().Select(s => new Measurement<long>(pick(s), new KeyValuePair<string, object?>("stage", s.Name))).ToArray();
    }
}
