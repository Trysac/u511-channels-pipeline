namespace Trysac.ChannelsPipeline;

internal sealed class PipelineContext
{
    private readonly object gate = new();
    private int ran;
    private int stageSequence;
    private Action<SkippedItem>[] handlers = [];

    public PipelineMetrics Metrics { get; } = new();

    public void MarkRan()
    {
        if (Interlocked.Exchange(ref ran, 1) != 0)
        {
            throw new InvalidOperationException("the pipeline already ran");
        }
    }

    public int NextStage() => Interlocked.Increment(ref stageSequence);

    public void AddSkipped(Action<SkippedItem> handler)
    {
        lock (gate)
        {
            handlers = [.. handlers, handler];
        }
    }

    public void Notify(SkippedItem item)
    {
        Action<SkippedItem>[] current;
        lock (gate)
        {
            current = handlers;
        }
        foreach (var handler in current)
        {
            handler(item);
        }
    }
}
