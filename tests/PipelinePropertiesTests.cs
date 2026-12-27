using FsCheck.Xunit;

namespace Trysac.ChannelsPipeline.Tests;

public sealed class PipelinePropertiesTests
{
    [Property(MaxTest = 200)]
    public bool RandomStagesMatchLinq(int[]? items, byte[]? spec)
    {
        var input = (items ?? []).Take(100).ToArray();
        var stages = (spec ?? []).Take(5).ToArray();
        var pipeline = Pipeline.From(input);
        IEnumerable<int> expected = input;
        foreach (var b in stages)
        {
            var degree = 1 + (b & 3);
            var capacity = 1 + ((b >> 2) & 7);
            var ordered = (b & 0x20) != 0;
            var k = b & 0x1F;
            if ((b & 0x40) == 0)
            {
                pipeline = pipeline.Transform(x => unchecked(x + k), degree: degree, capacity: capacity, ordered: ordered);
                expected = expected.Select(x => unchecked(x + k));
            }
            else
            {
                pipeline = pipeline.Transform(x => x ^ k, degree: degree, capacity: capacity, ordered: ordered);
                expected = expected.Select(x => x ^ k);
            }
        }
        var actual = Execute(pipeline);
        return actual.OrderBy(x => x).SequenceEqual(expected.OrderBy(x => x));
    }

    private static IReadOnlyList<int> Execute(Pipeline<int> pipeline)
    {
        return Task.Run(() => pipeline.RunAsync()).GetAwaiter().GetResult();
    }
}
