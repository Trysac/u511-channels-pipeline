namespace Trysac.ChannelsPipeline;

/// <summary>What a stage does when processing an item throws.</summary>
public enum ErrorMode
{
    /// <summary>Stop the pipeline and throw <see cref="PipelineException"/>.</summary>
    Fail = 0,

    /// <summary>Drop the item, report it to the Skipped handlers and go on.</summary>
    Skip = 1,
}
