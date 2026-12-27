using Xunit;

namespace Trysac.ChannelsPipeline.Tests;

public sealed class BatchAndBroadcastTests
{
    private static readonly int[] Sizes = [100, 100, 50];
    private static readonly int[] Expected = [1, 2, 3];

    [Fact]
    public async Task BatchesOfHundredThenTheRest()
    {
        var fake = new FakeTimeProvider();
        var result = await Pipeline.From(Enumerable.Range(0, 250)).Batch(100, TimeSpan.FromSeconds(1), fake).RunAsync();
        Assert.Equal(Sizes, result.Select(b => b.Count));
        Assert.Equal(Enumerable.Range(0, 250), result.SelectMany(b => b));
    }

    [Fact]
    public async Task TimeEndFlushesASmallerBatch()
    {
        var fake = new FakeTimeProvider();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pipeline = Pipeline.From(Slow()).Batch(100, TimeSpan.FromSeconds(1), fake);
        await using var enumerator = pipeline.ToAsyncEnumerable().GetAsyncEnumerator();
        var seen = new List<int>();
        while (seen.Count < 3)
        {
            var move = enumerator.MoveNextAsync().AsTask();
            while (!move.IsCompleted)
            {
                fake.Advance(TimeSpan.FromSeconds(1));
                await Task.Delay(5);
            }
            Assert.True(await move.WaitAsync(TimeSpan.FromSeconds(30)));
            Assert.True(enumerator.Current.Count < 100);
            seen.AddRange(enumerator.Current);
        }
        Assert.Equal(Expected, seen);
        gate.SetResult();
        Assert.False(await enumerator.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30)));

        async IAsyncEnumerable<int> Slow()
        {
            yield return 1;
            yield return 2;
            yield return 3;
            await gate.Task;
        }
    }

    [Fact]
    public void BatchRejectsBadArguments()
    {
        var pipeline = Pipeline.From(Expected);
        Assert.Throws<ArgumentOutOfRangeException>(() => pipeline.Batch(0, TimeSpan.FromSeconds(1)));
        Assert.Throws<ArgumentOutOfRangeException>(() => pipeline.Batch(1, TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => pipeline.Batch(1, TimeSpan.FromSeconds(1), null, 0));
    }

    [Fact]
    public async Task BatchWithSystemClockWorks()
    {
        var result = await Pipeline.From(Expected).Batch(2, TimeSpan.FromMinutes(1)).RunAsync();
        Assert.Equal(2, result.Count);
    }

    [Fact]
    public async Task BroadcastSlowBranchHoldsBackSourceWithoutLoss()
    {
        var asked = new Counter();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var task = Pipeline.From(TestSupport.Counting(1000, asked))
            .Broadcast(
                fast => fast.Transform(x => x),
                slow => slow.TransformAsync(async (x, ct) =>
                {
                    await gate.Task.WaitAsync(ct);
                    return x;
                }))
            .RunAsync();
        await TestSupport.SettleAsync(asked);
        Assert.True(asked.Value < 1000);
        gate.SetResult();
        var result = await task;
        Assert.Equal(2000, result.Count);
        var groups = result.GroupBy(x => x).ToList();
        Assert.Equal(1000, groups.Count);
        Assert.All(groups, g => Assert.Equal(2, g.Count()));
    }

    [Fact]
    public async Task BroadcastBranchWithoutStagesPassesItems()
    {
        var result = await Pipeline.From(Expected).Broadcast(p => p, p => p.Transform(x => x * 10)).RunAsync();
        Assert.Equal(6, result.Count);
    }

    [Fact]
    public void BroadcastRejectsBadArguments()
    {
        var pipeline = Pipeline.From(Expected);
        Assert.Throws<ArgumentNullException>(() => pipeline.Broadcast<int>(null!));
        Assert.Throws<ArgumentOutOfRangeException>(() => pipeline.Broadcast<int>());
        Assert.Throws<ArgumentException>(() => pipeline.Broadcast<int>(p => null!));
    }
}
