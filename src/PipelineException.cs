namespace Trysac.ChannelsPipeline;

/// <summary>Base error of the library: a pipeline stage failed.</summary>
public class PipelineException : Exception
{
    /// <summary>Stable machine-readable code of this error.</summary>
    public const string FailureCode = "pipeline_stage_failed";

    /// <summary>Creates an error without stage information.</summary>
    public PipelineException()
        : this("unknown", null, null)
    {
    }

    /// <summary>Creates an error with a message.</summary>
    /// <param name="message">The message.</param>
    public PipelineException(string message)
        : base(message)
    {
        StageName = "unknown";
    }

    /// <summary>Creates an error with a message and a cause.</summary>
    /// <param name="message">The message.</param>
    /// <param name="innerException">The cause.</param>
    public PipelineException(string message, Exception innerException)
        : base(message, innerException)
    {
        StageName = "unknown";
    }

    /// <summary>Creates the error of a failed stage.</summary>
    /// <param name="stageName">The failed stage.</param>
    /// <param name="item">The item being processed, if any.</param>
    /// <param name="innerException">The original exception.</param>
    public PipelineException(string stageName, object? item, Exception? innerException)
        : base(BuildMessage(stageName), innerException)
    {
        StageName = stageName;
        Item = item;
    }

    /// <summary>Gets the stable machine-readable code.</summary>
    public string Code => StageName is null ? string.Empty : FailureCode;

    /// <summary>Gets the name of the failed stage.</summary>
    public string StageName { get; }

    /// <summary>Gets the item being processed when the stage failed, if any.</summary>
    public object? Item { get; }

    private static string BuildMessage(string? stageName)
    {
        var name = stageName ?? string.Empty;
        if (name.Length > PipelineLimits.MaxNameLength)
        {
            name = name[..PipelineLimits.MaxNameLength];
        }
        return $"pipeline stage '{name}' failed";
    }
}
