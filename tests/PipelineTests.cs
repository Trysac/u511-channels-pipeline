using Xunit;

namespace Trysac.ChannelsPipeline.Tests;

public sealed class PipelineTests
{
    private static readonly int[] Input = [1, 2, 3];
    private static readonly int[] Doubled = [2, 4, 6];

    [Fact]
    public async Task TransformDoublesInOrder()
    {
        var result = await Pipeline.From(Input).Transform(x => x * 2).RunAsync();
        Assert.Equal(Doubled, result);
    }

    [Fact]
    public async Task AsyncSourceAndAsyncStageWork()
    {
        var result = await Pipeline.From(TestSupport.AsyncRange(5))
            .TransformAsync(async (x, ct) =>
            {
                await Task.Yield();
                return x + 1;
            }, name: "inc")
            .RunAsync();
        Assert.Equal(Enumerable.Range(1, 5), result);
    }

    [Fact]
    public async Task StageErrorThrowsPipelineExceptionAndEndsEveryWorker()
    {
        var active = new Counter();
        var pipeline = Pipeline.From(Enumerable.Range(0, 100))
            .TransformAsync(
                async (x, ct) =>
                {
                    active.Increment();
                    try
                    {
                        await Task.Delay(1, ct);
                        if (x == 5)
                        {
                            throw new FormatException("bad");
                        }
                        return x;
                    }
                    finally
                    {
                        active.Decrement();
                    }
                },
                name: "parse",
                degree: 3)
            .Transform(x => x);
        var error = await Assert.ThrowsAsync<PipelineException>(() => pipeline.RunAsync());
        Assert.Equal("parse", error.StageName);
        Assert.Equal(5, error.Item);
        Assert.IsType<FormatException>(error.InnerException);
        Assert.Equal(PipelineException.FailureCode, error.Code);
        Assert.Equal(0, active.Value);
    }

    [Fact]
    public async Task UnorderedStageErrorAlsoReports()
    {
        var pipeline = Pipeline.From(Input).Transform<int>(x => throw new InvalidOperationException("boom"), name: "parse");
        var error = await Assert.ThrowsAsync<PipelineException>(() => pipeline.RunAsync());
        Assert.Equal("parse", error.StageName);
    }

    [Fact]
    public async Task SourceFailureIsReportedAsSource()
    {
        var pipeline = Pipeline.From(Failing()).Transform(x => x);
        var error = await Assert.ThrowsAsync<PipelineException>(() => pipeline.RunAsync());
        Assert.Equal("source", error.StageName);

        static IEnumerable<int> Failing()
        {
            yield return 1;
            throw new InvalidOperationException("source broke");
        }
    }

    [Fact]
    public async Task CancellationThrowsAndDisposesTheSourceOnce()
    {
        var disposed = new Counter();
        var active = new Counter();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        var task = Pipeline.From(TestSupport.Endless(disposed))
            .TransformAsync(async (x, ct) =>
            {
                active.Increment();
                try
                {
                    started.TrySetResult();
                    await Task.Delay(1, ct);
                    return x;
                }
                finally
                {
                    active.Decrement();
                }
            }, degree: 2)
            .RunAsync(cts.Token);
        await started.Task;
        await cts.CancelAsync();
        var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => task);
        Assert.Equal(cts.Token, error.CancellationToken);
        Assert.Equal(1, disposed.Value);
        Assert.Equal(0, active.Value);
    }

    [Fact]
    public async Task AlreadyCanceledTokenThrows()
    {
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Pipeline.From(Input).RunAsync(cts.Token));
    }

    [Fact]
    public async Task SkipModeDropsBadItemsAndReportsThem()
    {
        var skipped = new List<SkippedItem>();
        var pipeline = Pipeline.From(Enumerable.Range(0, 10))
            .Transform(
                x => x == 3 || x == 7 ? throw new InvalidOperationException("bad") : x,
                name: "s",
                onError: ErrorMode.Skip)
            .Skipped(item =>
            {
                lock (skipped)
                {
                    skipped.Add(item);
                }
            });
        var result = await pipeline.RunAsync();
        Assert.Equal(8, result.Count);
        Assert.Equal(2, skipped.Count);
        Assert.All(skipped, s => Assert.Equal("s", s.StageName));
    }

    [Fact]
    public async Task SecondRunThrows()
    {
        var pipeline = Pipeline.From(Input);
        await pipeline.RunAsync();
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => pipeline.RunAsync());
        Assert.Equal("the pipeline already ran", error.Message);
        await Assert.ThrowsAsync<InvalidOperationException>(() => pipeline.ForEachAsync((x, ct) => ValueTask.CompletedTask));
    }

    [Fact]
    public async Task ForEachVisitsEveryItem()
    {
        var seen = new List<int>();
        await Pipeline.From(Input).Transform(x => x * 2).ForEachAsync((x, ct) =>
        {
            seen.Add(x);
            return ValueTask.CompletedTask;
        });
        Assert.Equal(Doubled, seen);
    }

    [Fact]
    public async Task ConsumerFailureIsReportedAsSink()
    {
        var pipeline = Pipeline.From(Input);
        var error = await Assert.ThrowsAsync<PipelineException>(() => pipeline.ForEachAsync((x, ct) => throw new InvalidOperationException("consumer")));
        Assert.Equal("sink", error.StageName);
    }

    [Fact]
    public async Task AsyncEnumerableYieldsEverythingAndCompletes()
    {
        var seen = new List<int>();
        await foreach (var item in Pipeline.From(Input).Transform(x => x * 2).ToAsyncEnumerable())
        {
            seen.Add(item);
        }
        Assert.Equal(Doubled, seen);
    }

    [Fact]
    public async Task AsyncEnumerableReportsStageErrors()
    {
        var pipeline = Pipeline.From(Input).Transform<int>(x => throw new InvalidOperationException("x"), name: "p");
        await Assert.ThrowsAsync<PipelineException>(async () =>
        {
            await foreach (var item in pipeline.ToAsyncEnumerable())
            {
                Assert.True(item > 0);
            }
        });
    }

    [Fact]
    public async Task AsyncEnumerableSecondUseThrows()
    {
        var pipeline = Pipeline.From(Input);
        var sequence = pipeline.ToAsyncEnumerable();
        await using (sequence.GetAsyncEnumerator())
        {
        }
        Assert.Throws<InvalidOperationException>(() => sequence.GetAsyncEnumerator());
    }

    [Fact]
    public async Task AsyncEnumerableCancellationThrows()
    {
        var disposed = new Counter();
        using var cts = new CancellationTokenSource();
        await using var enumerator = Pipeline.From(TestSupport.Endless(disposed)).ToAsyncEnumerable().GetAsyncEnumerator(cts.Token);
        Assert.True(await enumerator.MoveNextAsync());
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
        {
            while (await enumerator.MoveNextAsync())
            {
            }
        });
    }

    [Fact]
    public void InvalidArgumentsAreRejected()
    {
        var pipeline = Pipeline.From(Input);
        Assert.Throws<ArgumentNullException>(() => Pipeline.From((IEnumerable<int>)null!));
        Assert.Throws<ArgumentNullException>(() => Pipeline.From((IAsyncEnumerable<int>)null!));
        Assert.Throws<ArgumentNullException>(() => pipeline.Transform((Func<int, int>)null!));
        Assert.Throws<ArgumentNullException>(() => pipeline.Transform(x => x, (StageOptions)null!));
        Assert.Throws<ArgumentNullException>(() => pipeline.Skipped(null!));
        Assert.Throws<ArgumentException>(() => pipeline.Transform(x => x, degree: 0));
        Assert.Throws<ArgumentException>(() => pipeline.Transform(x => x, degree: PipelineLimits.MaxDegree + 1));
        Assert.Throws<ArgumentException>(() => pipeline.Transform(x => x, capacity: 0));
        Assert.Throws<ArgumentException>(() => pipeline.Transform(x => x, name: new string('n', 101)));
    }

    [Fact]
    public void PipelineExceptionKeepsItsShape()
    {
        var cause = new InvalidOperationException("cause");
        Assert.Equal("unknown", new PipelineException().StageName);
        Assert.Equal("custom", new PipelineException("custom").Message);
        Assert.Same(cause, new PipelineException("custom", cause).InnerException);
        var long1 = new PipelineException(new string('x', 500), 1, cause);
        Assert.True(long1.Message.Length < 200);
        Assert.Equal(1, long1.Item);
    }

    [Fact]
    public void StageOptionsDefaults()
    {
        var options = new StageOptions();
        Assert.Equal(1, options.Degree);
        Assert.Equal(16, options.Capacity);
        Assert.True(options.Ordered);
        Assert.Equal(ErrorMode.Fail, options.OnError);
    }
}
