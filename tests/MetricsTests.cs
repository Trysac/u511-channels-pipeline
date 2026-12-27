using System.Diagnostics.Metrics;
using Xunit;

namespace Trysac.ChannelsPipeline.Tests;

public sealed class MetricsTests
{
    private static readonly int[] One = [1];

    [Fact]
    public async Task StageMetricsAreObservable()
    {
        var pipeline = Pipeline.From(Enumerable.Range(0, 10))
            .Transform(x => x == 2 ? throw new InvalidOperationException("bad") : x, name: "m", onError: ErrorMode.Skip);
        await pipeline.RunAsync();
        var metrics = pipeline.Metrics;
        var seen = new Dictionary<string, long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (ReferenceEquals(instrument.Meter, metrics.Meter))
            {
                l.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, state) =>
        {
            foreach (var tag in tags)
            {
                if (tag.Key == "stage" && (string?)tag.Value == "m")
                {
                    seen[instrument.Name] = value;
                }
            }
        });
        listener.Start();
        listener.RecordObservableInstruments();
        Assert.Equal(9, seen[PipelineMetrics.ProcessedInstrument]);
        Assert.Equal(1, seen[PipelineMetrics.FailedInstrument]);
        Assert.Equal(0, seen[PipelineMetrics.WaitingInstrument]);
        Assert.Equal(0, seen[PipelineMetrics.BusyInstrument]);
        var snapshot = Assert.Single(metrics.Snapshot());
        Assert.Equal(new StageSnapshot("m", 9, 1, 0, 0), snapshot);
        metrics.Dispose();
    }

    [Fact]
    public void GeneratedStageNamesAreNumbered()
    {
        var pipeline = Pipeline.From(One).Transform(x => x).Transform(x => x);
        Assert.Equal("stage-1", pipeline.Metrics.Snapshot()[0].Stage);
        Assert.Equal("stage-2", pipeline.Metrics.Snapshot()[1].Stage);
    }
}
