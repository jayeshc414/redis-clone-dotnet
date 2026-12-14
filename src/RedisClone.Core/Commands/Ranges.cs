namespace RedisClone.Commands;

internal static class Ranges
{
    /// <summary>Redis' index normalisation for LRANGE/ZRANGE/LTRIM. Returns false for an empty range.</summary>
    public static bool Normalize(long start, long end, long length, out long s, out long e)
    {
        if (start < 0) start = length + start;
        if (end < 0) end = length + end;
        if (start < 0) start = 0;
        s = start;
        e = end;
        if (start > end || start >= length) return false;
        if (end >= length) e = length - 1;
        return true;
    }
}
