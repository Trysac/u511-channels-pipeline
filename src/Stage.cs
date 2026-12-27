using System.Runtime.CompilerServices;
using System.Threading.Channels;

namespace Trysac.ChannelsPipeline;

/// <summary>The workers of one transform stage.</summary>
internal sealed class Stage<TIn, TOut>(
    PipelineContext context,
    Run run,
    string name,
    StageOptions options,
    StageCounters counters,
    Func<TIn, CancellationToken, ValueTask<TOut>> map,
    ChannelReader<TIn> input,
    ChannelWriter<TOut> output)
{
    public void Launch()
    {
        if (options.Ordered && options.Degree > 1)
        {
            LaunchOrdered();
        }
        else
        {
            LaunchUnordered();
        }
    }

    private async ValueTask<(bool Ok, TOut Value)> ProcessAsync(TIn item)
    {
        Interlocked.Increment(ref counters.Busy);
        try
        {
            var value = await map(item, run.Token).ConfigureAwait(false);
            Interlocked.Increment(ref counters.Processed);
            return (true, value);
        }
        catch (OperationCanceledException) when (run.Token.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            Interlocked.Increment(ref counters.Failed);
            if (options.OnError == ErrorMode.Skip)
            {
                context.Notify(new SkippedItem(name, item, ex));
                return (false, default!);
            }
            throw new PipelineException(name, item, ex);
        }
        finally
        {
            Interlocked.Decrement(ref counters.Busy);
        }
    }

    private void LaunchUnordered()
    {
        var remaining = new StrongBox<int>(options.Degree);
        for (var i = 0; i < options.Degree; i++)
        {
            run.Start(name, async () =>
            {
                try
                {
                    await foreach (var item in input.ReadAllAsync(run.Token).ConfigureAwait(false))
                    {
                        var (ok, value) = await ProcessAsync(item).ConfigureAwait(false);
                        if (ok)
                        {
                            await output.WriteAsync(value, run.Token).ConfigureAwait(false);
                        }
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
    }

    private void LaunchOrdered()
    {
        var token = run.Token;
        var slots = new SemaphoreSlim(options.Degree, options.Degree);
        var pending = Channel.CreateBounded<Task<(bool Ok, TOut Value)>>(options.Degree);

        var dispatcher = run.Spawn(name, async () =>
        {
            try
            {
                while (true)
                {
                    await slots.WaitAsync(token).ConfigureAwait(false);
                    if (!await input.WaitToReadAsync(token).ConfigureAwait(false))
                    {
                        break;
                    }
                    if (!input.TryRead(out var item))
                    {
                        slots.Release();
                        continue;
                    }
                    var task = Task.Run(() => ProcessAsync(item).AsTask(), CancellationToken.None);
                    try
                    {
                        await pending.Writer.WriteAsync(task, token).ConfigureAwait(false);
                    }
                    catch
                    {
                        await Task.WhenAny(task).ConfigureAwait(false);
                        throw;
                    }
                }
            }
            finally
            {
                pending.Writer.TryComplete();
            }
        });

        var emitter = run.Spawn(name, async () =>
        {
            await foreach (var task in pending.Reader.ReadAllAsync(token).ConfigureAwait(false))
            {
                var (ok, value) = await task.ConfigureAwait(false);
                if (ok)
                {
                    await output.WriteAsync(value, token).ConfigureAwait(false);
                }
                slots.Release();
            }
        });

        run.Start(name, async () =>
        {
            await Task.WhenAll(dispatcher, emitter).ConfigureAwait(false);
            output.TryComplete();
            while (pending.Reader.TryRead(out var left))
            {
                await Task.WhenAny(left).ConfigureAwait(false);
            }
            slots.Dispose();
        });
    }
}
