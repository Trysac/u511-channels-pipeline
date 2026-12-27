namespace Trysac.ChannelsPipeline;

/// <summary>Options of a transform stage.</summary>
public sealed record StageOptions
{
    /// <summary>Gets the stage name; a name is generated when null or blank.</summary>
    public string? Name { get; init; }

    /// <summary>Gets the number of items processed in parallel (1 to <see cref="PipelineLimits.MaxDegree"/>).</summary>
    public int Degree { get; init; } = 1;

    /// <summary>Gets the capacity of the stage input channel (1 to <see cref="PipelineLimits.MaxCapacity"/>).</summary>
    public int Capacity { get; init; } = 16;

    /// <summary>Gets a value indicating whether output keeps the input order.</summary>
    public bool Ordered { get; init; } = true;

    /// <summary>Gets the behavior when an item fails.</summary>
    public ErrorMode OnError { get; init; } = ErrorMode.Fail;

    internal void Validate()
    {
        if (Degree < 1 || Degree > PipelineLimits.MaxDegree)
        {
            throw new ArgumentException("degree must be between 1 and 1024");
        }
        if (Capacity < 1 || Capacity > PipelineLimits.MaxCapacity)
        {
            throw new ArgumentException("capacity must be between 1 and 1000000");
        }
        if (Name is { Length: > PipelineLimits.MaxNameLength })
        {
            throw new ArgumentException("stage name is too long");
        }
    }
}
