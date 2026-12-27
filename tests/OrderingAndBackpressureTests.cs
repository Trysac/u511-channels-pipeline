using Xunit;

namespace Trysac.ChannelsPipeline.Tests;

public sealed class OrderingAndBackpressureTests
{
    [Fact]
    public async Task OrderedOutputKeepsInputOrder()
    {
        var delays = TestSupport.Delays(1000);
        var result = await Pipeline.From(Enumerable.Range(0, 1000))
            .TransformAsync(
                async (x, ct) =>
                {
                    await Task.Delay(delays[x], ct);
                    return x;
                },
                degree: 4,
                ordered: true)
            .RunAsync();
        Assert.Equal(Enumerable.Range(0, 1000), result);
    }

    [Fact]
    public async Task UnorderedOutputHasTheSameItems()
    {
        var delays = TestSupport.Delays(1000);
        var result = await Pipeline.From(Enumerable.Range(0, 1000))
            .TransformAsync(
                async (x, ct) =>
                {
                    await Task.Delay(delays[x], ct);
                    return x;
                },
                degree: 4,
                ordered: false)
            .RunAsync();
        Assert.Equal(1000, result.Count);
        Assert.Equal(Enumerable.Range(0, 1000), result.OrderBy(x => x));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StoppedConsumerBoundsTheSource(bool ordered)
    {
        var asked = new Counter();
        var pipeline = Pipeline.From(TestSupport.Counting(1000, asked))
            .Transform(x => x, name: "bounded", degree: 2, capacity: 5, ordered: ordered);
        await using var enumerator = pipeline.ToAsyncEnumerable().GetAsyncEnumerator();
        await TestSupport.SettleAsync(asked);
        Assert.True(asked.Value <= 5 + 2 + 1, "asked " + asked.Value);
        Assert.True(asked.Value >= 5);
        Assert.All(pipeline.Metrics.Snapshot(), s => Assert.True(s.Waiting <= 5));
    }

    [Fact]
    public async Task SourceIsAskedAtMostCapacityPlusDegreePlusOne()
    {
        const int capacity = 5;
        const int degree = 2;
        var asked = new Counter();
        var pipeline = Pipeline.From(TestSupport.Counting(1000, asked))
            .Transform(x => x, degree: degree, capacity: capacity);
        await using var enumerator = pipeline.ToAsyncEnumerable().GetAsyncEnumerator();
        await TestSupport.SettleAsync(asked);
        Assert.True(asked.Value <= capacity + degree + 1, "capacity + degree + 1");
    }

    [Fact]
    public async Task BlockedConsumerHoldsBackTheSourceThenDrains()
    {
        var asked = new Counter();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var seen = new Counter();
        var task = Pipeline.From(TestSupport.Counting(500, asked))
            .Transform(x => x, capacity: 3)
            .ForEachAsync(async (x, ct) =>
            {
                await gate.Task.WaitAsync(ct);
                seen.Increment();
            });
        await TestSupport.SettleAsync(asked);
        Assert.True(asked.Value < 20);
        gate.SetResult();
        await task;
        Assert.Equal(500, seen.Value);
    }
}
