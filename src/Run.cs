using System.Runtime.ExceptionServices;

namespace Trysac.ChannelsPipeline;

/// <summary>State of one execution: cancellation, first error and the stage tasks.</summary>
internal sealed class Run : IDisposable
{
    private readonly CancellationTokenSource cts;
    private readonly CancellationToken caller;
    private readonly List<Task> tasks = [];
    private readonly object gate = new();
    private Exception? error;
    private int interrupted;

    public Run(CancellationToken caller)
    {
        this.caller = caller;
        cts = CancellationTokenSource.CreateLinkedTokenSource(caller);
    }

    public CancellationToken Token => cts.Token;

    public Exception? Error => Volatile.Read(ref error);

    public void MarkInterrupted() => Volatile.Write(ref interrupted, 1);

    public void Cancel() => cts.Cancel();

    public void Start(string stage, Func<Task> body) => _ = Spawn(stage, body);

    public Task Spawn(string stage, Func<Task> body)
    {
        var task = Task.Run(async () =>
        {
            try
            {
                await body().ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cts.IsCancellationRequested)
            {
                MarkInterrupted();
            }
            catch (Exception ex)
            {
                Fail(ex, stage);
            }
        });
        lock (gate)
        {
            tasks.Add(task);
        }
        return task;
    }

    public void Fail(Exception ex, string stage)
    {
        if (caller.IsCancellationRequested)
        {
            MarkInterrupted();
            return;
        }
        var wrapped = ex as PipelineException ?? new PipelineException(stage, null, ex);
        Interlocked.CompareExchange(ref error, wrapped, null);
        cts.Cancel();
    }

    public Task WaitAsync()
    {
        Task[] snapshot;
        lock (gate)
        {
            snapshot = [.. tasks];
        }
        return Task.WhenAll(snapshot);
    }

    public void ThrowIfFailed(CancellationToken callerToken)
    {
        var failure = Error;
        if (failure is not null)
        {
            ExceptionDispatchInfo.Throw(failure);
        }
        if (Volatile.Read(ref interrupted) != 0)
        {
            throw new OperationCanceledException(callerToken);
        }
    }

    public void Dispose() => cts.Dispose();
}
