namespace Trysac.ChannelsPipeline;

/// <summary>Entry point: creates pipelines from a source.</summary>
public static class Pipeline
{
    /// <summary>Starts a pipeline from a synchronous sequence. The source is pulled lazily, one item at a time, as the first stage has room.</summary>
    /// <typeparam name="T">Item type.</typeparam>
    /// <param name="source">The items.</param>
    /// <returns>A pipeline that has not started yet.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="source"/> is null.</exception>
    public static Pipeline<T> From<T>(IEnumerable<T> source)
    {
        ArgumentNullException.ThrowIfNull(source);
        return new Pipeline<T>(new PipelineContext(), (run, output) => run.Start("source", async () =>
        {
            try
            {
                using var enumerator = source.GetEnumerator();
                while (await output.WaitToWriteAsync(run.Token).ConfigureAwait(false))
                {
                    if (!enumerator.MoveNext())
                    {
                        break;
                    }
                    await output.WriteAsync(enumerator.Current, run.Token).ConfigureAwait(false);
                }
            }
            finally
            {
                output.TryComplete();
            }
        }));
    }

    /// <summary>Starts a pipeline from an asynchronous sequence. The enumerator is disposed exactly once when the run ends.</summary>
    /// <typeparam name="T">Item type.</typeparam>
    /// <param name="source">The items.</param>
    /// <returns>A pipeline that has not started yet.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="source"/> is null.</exception>
    public static Pipeline<T> From<T>(IAsyncEnumerable<T> source)
    {
        ArgumentNullException.ThrowIfNull(source);
        return new Pipeline<T>(new PipelineContext(), (run, output) => run.Start("source", async () =>
        {
            try
            {
                var enumerator = source.GetAsyncEnumerator(run.Token);
                await using (enumerator.ConfigureAwait(false))
                {
                    while (await output.WaitToWriteAsync(run.Token).ConfigureAwait(false))
                    {
                        if (!await enumerator.MoveNextAsync().ConfigureAwait(false))
                        {
                            break;
                        }
                        await output.WriteAsync(enumerator.Current, run.Token).ConfigureAwait(false);
                    }
                }
            }
            finally
            {
                output.TryComplete();
            }
        }));
    }
}
