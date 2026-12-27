using System.Runtime.CompilerServices;

namespace Trysac.ChannelsPipeline.Tests;

internal sealed class Counter
{
    private int value;

    public int Value => Volatile.Read(ref value);

    public void Increment() => Interlocked.Increment(ref value);

    public void Decrement() => Interlocked.Decrement(ref value);
}

internal static class TestSupport
{
    public static IEnumerable<int> Counting(int count, Counter asked)
    {
        for (var i = 0; i < count; i++)
        {
            asked.Increment();
            yield return i;
        }
    }

    public static async IAsyncEnumerable<int> AsyncRange(int count, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        for (var i = 0; i < count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await Task.Yield();
            yield return i;
        }
    }

    public static async IAsyncEnumerable<int> Endless(Counter disposed, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        try
        {
            var i = 0;
            while (true)
            {
                await Task.Delay(1, cancellationToken);
                yield return i++;
            }
        }
        finally
        {
            disposed.Increment();
        }
    }

    public static async Task SettleAsync(Counter counter)
    {
        var last = -1;
        while (counter.Value != last)
        {
            last = counter.Value;
            await Task.Delay(100);
        }
    }

    public static int[] Delays(int count)
    {
        var state = 12345u;
        var result = new int[count];
        for (var i = 0; i < count; i++)
        {
            state = unchecked((state * 1664525u) + 1013904223u);
            result[i] = (int)(state >> 16) % 3;
        }
        return result;
    }
}
