namespace Trysac.ChannelsPipeline;

/// <summary>Named size limits enforced by the library.</summary>
public static class PipelineLimits
{
    /// <summary>Maximum degree of parallelism of a stage.</summary>
    public const int MaxDegree = 1024;

    /// <summary>Maximum capacity of a stage input channel.</summary>
    public const int MaxCapacity = 1_000_000;

    /// <summary>Maximum length of a stage name.</summary>
    public const int MaxNameLength = 100;

    /// <summary>Maximum size of a batch.</summary>
    public const int MaxBatchSize = 100_000;

    /// <summary>Maximum number of broadcast branches.</summary>
    public const int MaxBranches = 64;

    /// <summary>Maximum number of items collected by RunAsync.</summary>
    public const int MaxResults = 10_000_000;
}
