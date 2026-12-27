using System.Threading.Channels;

namespace Trysac.ChannelsPipeline;

internal static class BatchStage
{
    internal static void Launch<T>(
        Run run,
        ChannelReader<T> input,
        ChannelWriter<IReadOnlyList<T>> output,
        int size,
        TimeSpan maxWait,
        TimeProvider time)
    {
        run.Start("batch", async () =>
        {
            var token = run.Token;
            var batch = new List<T>(Math.Min(size, 1024));
            CancellationTokenSource? deadline = null;
            CancellationTokenSource? linked = null;

            void Release()
            {
                linked?.Dispose();
                deadline?.Dispose();
                linked = null;
                deadline = null;
            }

            async Task FlushAsync()
            {
                IReadOnlyList<T> chunk = batch.ToArray();
                batch.Clear();
                Release();
                await output.WriteAsync(chunk, token).ConfigureAwait(false);
            }

            try
            {
                while (true)
                {
                    bool more;
                    try
                    {
                        more = await input.WaitToReadAsync(linked?.Token ?? token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (!token.IsCancellationRequested)
                    {
                        await FlushAsync().ConfigureAwait(false);
                        continue;
                    }
                    if (!more)
                    {
                        break;
                    }
                    while (batch.Count < size
                        && !(deadline?.IsCancellationRequested ?? false)
                        && input.TryRead(out var item))
                    {
                        if (batch.Count == 0)
                        {
                            deadline = new CancellationTokenSource(maxWait, time);
                            linked = CancellationTokenSource.CreateLinkedTokenSource(token, deadline.Token);
                        }
                        batch.Add(item);
                    }
                    if (batch.Count >= size || (batch.Count > 0 && (deadline?.IsCancellationRequested ?? false)))
                    {
                        await FlushAsync().ConfigureAwait(false);
                    }
                }
                if (batch.Count > 0)
                {
                    await FlushAsync().ConfigureAwait(false);
                }
            }
            finally
            {
                output.TryComplete();
                Release();
            }
        });
    }
}
