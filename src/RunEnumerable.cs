using System.Threading.Channels;

namespace Trysac.ChannelsPipeline;

/// <summary>Pull-based consumption of a pipeline; the run starts when the enumerator is created.</summary>
internal sealed class RunEnumerable<T>(PipelineContext context, Action<Run, ChannelWriter<T>> start) : IAsyncEnumerable<T>
{
    public IAsyncEnumerator<T> GetAsyncEnumerator(CancellationToken cancellationToken = default)
    {
        context.MarkRan();
        var run = new Run(cancellationToken);
        var channel = Channel.CreateBounded<T>(1);
        start(run, channel.Writer);
        return new Enumerator(run, channel.Reader, cancellationToken);
    }

    private sealed class Enumerator(Run run, ChannelReader<T> reader, CancellationToken caller) : IAsyncEnumerator<T>
    {
        private int disposed;

        public T Current { get; private set; } = default!;

        public async ValueTask<bool> MoveNextAsync()
        {
            try
            {
                if (await reader.WaitToReadAsync(run.Token).ConfigureAwait(false) && reader.TryRead(out var item))
                {
                    Current = item;
                    return true;
                }
            }
            catch (OperationCanceledException) when (run.Token.IsCancellationRequested)
            {
                run.MarkInterrupted();
            }
            await run.WaitAsync().ConfigureAwait(false);
            run.ThrowIfFailed(caller);
            return false;
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref disposed, 1) != 0)
            {
                return;
            }
            run.Cancel();
            await run.WaitAsync().ConfigureAwait(false);
            run.Dispose();
        }
    }
}
