using System.Threading.Channels;

namespace Trysac.ChannelsPipeline;

/// <summary>A typed processing pipeline. A pipeline instance, with every stage derived from it, runs once.</summary>
/// <typeparam name="T">Type of the items it produces.</typeparam>
public sealed class Pipeline<T>
{
    private const int DefaultCapacity = 16;

    private readonly PipelineContext context;
    private readonly Action<Run, ChannelWriter<T>> start;

    internal Pipeline(PipelineContext context, Action<Run, ChannelWriter<T>> start)
    {
        this.context = context;
        this.start = start;
    }

    /// <summary>Gets the metrics of every stage of this pipeline.</summary>
    public PipelineMetrics Metrics => context.Metrics;

    /// <summary>Registers a handler for items dropped by stages running with <see cref="ErrorMode.Skip"/>.</summary>
    /// <param name="handler">The handler, called from worker threads.</param>
    /// <returns>This pipeline.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="handler"/> is null.</exception>
    public Pipeline<T> Skipped(Action<SkippedItem> handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        context.AddSkipped(handler);
        return this;
    }

    /// <summary>Adds a synchronous transform stage.</summary>
    /// <typeparam name="TOut">Output type.</typeparam>
    /// <param name="map">The function applied to each item.</param>
    /// <param name="name">Stage name.</param>
    /// <param name="degree">Parallel workers.</param>
    /// <param name="capacity">Items allowed to wait in front of the stage.</param>
    /// <param name="ordered">Keep the input order.</param>
    /// <param name="onError">Behavior when an item fails.</param>
    /// <returns>The extended pipeline.</returns>
    /// <exception cref="ArgumentException">An option is out of range.</exception>
    public Pipeline<TOut> Transform<TOut>(
        Func<T, TOut> map,
        string? name = null,
        int degree = 1,
        int capacity = DefaultCapacity,
        bool ordered = true,
        ErrorMode onError = ErrorMode.Fail)
    {
        return Transform(map, new StageOptions { Name = name, Degree = degree, Capacity = capacity, Ordered = ordered, OnError = onError });
    }

    /// <summary>Adds a synchronous transform stage.</summary>
    /// <typeparam name="TOut">Output type.</typeparam>
    /// <param name="map">The function applied to each item.</param>
    /// <param name="options">Stage options.</param>
    /// <returns>The extended pipeline.</returns>
    /// <exception cref="ArgumentException">An option is out of range.</exception>
    public Pipeline<TOut> Transform<TOut>(Func<T, TOut> map, StageOptions options)
    {
        ArgumentNullException.ThrowIfNull(map);
        return TransformAsync<TOut>((item, _) => ValueTask.FromResult(map(item)), options);
    }

    /// <summary>Adds an asynchronous transform stage.</summary>
    /// <typeparam name="TOut">Output type.</typeparam>
    /// <param name="map">The function applied to each item; it must observe the token.</param>
    /// <param name="name">Stage name.</param>
    /// <param name="degree">Parallel workers.</param>
    /// <param name="capacity">Items allowed to wait in front of the stage.</param>
    /// <param name="ordered">Keep the input order.</param>
    /// <param name="onError">Behavior when an item fails.</param>
    /// <returns>The extended pipeline.</returns>
    /// <exception cref="ArgumentException">An option is out of range.</exception>
    public Pipeline<TOut> TransformAsync<TOut>(
        Func<T, CancellationToken, ValueTask<TOut>> map,
        string? name = null,
        int degree = 1,
        int capacity = DefaultCapacity,
        bool ordered = true,
        ErrorMode onError = ErrorMode.Fail)
    {
        return TransformAsync(map, new StageOptions { Name = name, Degree = degree, Capacity = capacity, Ordered = ordered, OnError = onError });
    }

    /// <summary>Adds an asynchronous transform stage.</summary>
    /// <typeparam name="TOut">Output type.</typeparam>
    /// <param name="map">The function applied to each item; it must observe the token.</param>
    /// <param name="options">Stage options.</param>
    /// <returns>The extended pipeline.</returns>
    /// <exception cref="ArgumentException">An option is out of range.</exception>
    public Pipeline<TOut> TransformAsync<TOut>(Func<T, CancellationToken, ValueTask<TOut>> map, StageOptions options)
    {
        ArgumentNullException.ThrowIfNull(map);
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        var name = string.IsNullOrWhiteSpace(options.Name) ? $"stage-{context.NextStage()}" : options.Name;
        var resolved = options with { Name = name };
        var counters = context.Metrics.AddStage(name);
        var parent = start;
        var shared = context;
        return new Pipeline<TOut>(context, (run, output) =>
        {
            var input = Channel.CreateBounded<T>(new BoundedChannelOptions(resolved.Capacity)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleWriter = true,
            });
            counters.WaitingProbe = () => input.Reader.Count;
            parent(run, input.Writer);
            new Stage<T, TOut>(shared, run, name, resolved, counters, map, input.Reader, output).Launch();
        });
    }

    /// <summary>Groups items into batches of <paramref name="size"/>, or fewer when <paramref name="maxWait"/> passes after the first item of a batch.</summary>
    /// <param name="size">Maximum batch size.</param>
    /// <param name="maxWait">Maximum time a batch waits for more items.</param>
    /// <param name="timeProvider">Clock; the system clock when null.</param>
    /// <param name="capacity">Items allowed to wait in front of the batcher.</param>
    /// <returns>A pipeline of batches.</returns>
    /// <exception cref="ArgumentOutOfRangeException">An argument is out of range.</exception>
    public Pipeline<IReadOnlyList<T>> Batch(int size, TimeSpan maxWait, TimeProvider? timeProvider = null, int capacity = DefaultCapacity)
    {
        if (size < 1 || size > PipelineLimits.MaxBatchSize)
        {
            throw new ArgumentOutOfRangeException(nameof(size), "size must be between 1 and 100000");
        }
        if (maxWait <= TimeSpan.Zero || maxWait > TimeSpan.FromDays(1))
        {
            throw new ArgumentOutOfRangeException(nameof(maxWait), "maxWait must be positive and at most one day");
        }
        if (capacity < 1 || capacity > PipelineLimits.MaxCapacity)
        {
            throw new ArgumentOutOfRangeException(nameof(capacity), "capacity must be between 1 and 1000000");
        }
        var time = timeProvider ?? TimeProvider.System;
        var parent = start;
        return new Pipeline<IReadOnlyList<T>>(context, (run, output) =>
        {
            var input = Channel.CreateBounded<T>(new BoundedChannelOptions(capacity) { SingleWriter = true });
            parent(run, input.Writer);
            BatchStage.Launch(run, input.Reader, output, size, maxWait, time);
        });
    }

    /// <summary>Sends every item to each branch and merges the branch outputs. A slow branch holds back the source; no item is lost.</summary>
    /// <typeparam name="TOut">Output type of the branches.</typeparam>
    /// <param name="branches">Functions that build each branch from a pipeline of the same items.</param>
    /// <returns>A pipeline of the merged branch outputs (no order between branches).</returns>
    /// <exception cref="ArgumentNullException">An argument is null.</exception>
    /// <exception cref="ArgumentOutOfRangeException">The number of branches is out of range.</exception>
    /// <exception cref="ArgumentException">A branch returned null.</exception>
    public Pipeline<TOut> Broadcast<TOut>(params Func<Pipeline<T>, Pipeline<TOut>>[] branches)
    {
        ArgumentNullException.ThrowIfNull(branches);
        if (branches.Length < 1 || branches.Length > PipelineLimits.MaxBranches)
        {
            throw new ArgumentOutOfRangeException(nameof(branches), "between 1 and 64 branches are required");
        }
        var count = branches.Length;
        var holders = new System.Runtime.CompilerServices.StrongBox<ChannelWriter<T>?>[count];
        var built = new Pipeline<TOut>[count];
        for (var i = 0; i < count; i++)
        {
            var holder = new System.Runtime.CompilerServices.StrongBox<ChannelWriter<T>?>();
            holders[i] = holder;
            var source = new Pipeline<T>(context, (_, writer) => holder.Value = writer);
            built[i] = branches[i](source) ?? throw new ArgumentException("a branch returned null");
        }
        var parent = start;
        return new Pipeline<TOut>(context, (run, output) =>
        {
            var input = Channel.CreateBounded<T>(new BoundedChannelOptions(DefaultCapacity) { SingleWriter = true });
            parent(run, input.Writer);
            var remaining = new System.Runtime.CompilerServices.StrongBox<int>(count);
            for (var i = 0; i < count; i++)
            {
                var branchOut = Channel.CreateBounded<TOut>(1);
                built[i].start(run, branchOut.Writer);
                var reader = branchOut.Reader;
                run.Start("broadcast", async () =>
                {
                    try
                    {
                        await foreach (var item in reader.ReadAllAsync(run.Token).ConfigureAwait(false))
                        {
                            await output.WriteAsync(item, run.Token).ConfigureAwait(false);
                        }
                    }
                    finally
                    {
                        if (Interlocked.Decrement(ref remaining.Value) == 0)
                        {
                            output.TryComplete();
                        }
                    }
                });
            }
            var writers = holders.Select(static h => h.Value ?? throw new InvalidOperationException("a branch has no source")).ToArray();
            run.Start("broadcast", async () =>
            {
                try
                {
                    await foreach (var item in input.Reader.ReadAllAsync(run.Token).ConfigureAwait(false))
                    {
                        foreach (var writer in writers)
                        {
                            await writer.WriteAsync(item, run.Token).ConfigureAwait(false);
                        }
                    }
                }
                finally
                {
                    foreach (var writer in writers)
                    {
                        writer.TryComplete();
                    }
                }
            });
        });
    }

    /// <summary>Runs the pipeline and collects its output (at most <see cref="PipelineLimits.MaxResults"/> items).</summary>
    /// <param name="cancellationToken">Cancels the run.</param>
    /// <returns>The items produced.</returns>
    /// <exception cref="PipelineException">A stage failed.</exception>
    /// <exception cref="OperationCanceledException">The token was canceled.</exception>
    /// <exception cref="InvalidOperationException">The pipeline already ran.</exception>
    public async Task<IReadOnlyList<T>> RunAsync(CancellationToken cancellationToken = default)
    {
        var results = new List<T>();
        await ExecuteAsync(
            async (reader, token) =>
            {
                await foreach (var item in reader.ReadAllAsync(token).ConfigureAwait(false))
                {
                    if (results.Count >= PipelineLimits.MaxResults)
                    {
                        throw new PipelineException("sink", null, new InvalidOperationException("result limit exceeded"));
                    }
                    results.Add(item);
                }
            },
            cancellationToken).ConfigureAwait(false);
        return results;
    }

    /// <summary>Runs the pipeline and calls <paramref name="action"/> for every item, one at a time.</summary>
    /// <param name="action">The consumer. An exception it throws is reported as a PipelineException with stage name sink.</param>
    /// <param name="cancellationToken">Cancels the run.</param>
    /// <returns>A task that ends when every stage task has ended.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="action"/> is null.</exception>
    /// <exception cref="InvalidOperationException">The pipeline already ran.</exception>
    public async Task ForEachAsync(Func<T, CancellationToken, ValueTask> action, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(action);
        await ExecuteAsync(
            async (reader, token) =>
            {
                await foreach (var item in reader.ReadAllAsync(token).ConfigureAwait(false))
                {
                    await action(item, token).ConfigureAwait(false);
                }
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Exposes the output as an async sequence. The run starts when the enumerator is created and stops when it is disposed.</summary>
    /// <returns>The output sequence.</returns>
    /// <exception cref="InvalidOperationException">The pipeline already ran (raised when enumeration starts).</exception>
    public IAsyncEnumerable<T> ToAsyncEnumerable() => new RunEnumerable<T>(context, start);

    private async Task ExecuteAsync(Func<ChannelReader<T>, CancellationToken, ValueTask> consume, CancellationToken cancellationToken)
    {
        context.MarkRan();
        cancellationToken.ThrowIfCancellationRequested();
        using var run = new Run(cancellationToken);
        var channel = Channel.CreateBounded<T>(1);
        var completed = false;
        try
        {
            start(run, channel.Writer);
            try
            {
                await consume(channel.Reader, run.Token).ConfigureAwait(false);
                completed = true;
            }
            catch (OperationCanceledException) when (run.Token.IsCancellationRequested)
            {
                run.MarkInterrupted();
            }
            catch (Exception ex)
            {
                run.Fail(ex, "sink");
            }
        }
        finally
        {
            if (!completed)
            {
                run.Cancel();
            }
            await run.WaitAsync().ConfigureAwait(false);
        }
        run.ThrowIfFailed(cancellationToken);
    }
}
