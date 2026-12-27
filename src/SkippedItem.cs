namespace Trysac.ChannelsPipeline;

/// <summary>An item dropped by a stage running with <see cref="ErrorMode.Skip"/>.</summary>
/// <param name="StageName">The stage that dropped the item.</param>
/// <param name="Item">The input item.</param>
/// <param name="Error">The exception raised while processing it.</param>
public sealed record SkippedItem(string StageName, object? Item, Exception Error);
