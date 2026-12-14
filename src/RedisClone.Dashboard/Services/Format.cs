using System.Globalization;

namespace RedisClone.Dashboard.Services;

/// <summary>Number formatting shared by the screens.</summary>
public static class Format
{
    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    public static string Bytes(long n)
    {
        string[] units = ["B", "KB", "MB", "GB", "TB"];
        double v = n;
        int u = 0;
        while (v >= 1024 && u < units.Length - 1)
        {
            v /= 1024;
            u++;
        }

        return u == 0 ? $"{n.ToString(Inv)} B" : $"{v.ToString(v >= 100 ? "F0" : "F1", Inv)} {units[u]}";
    }

    public static string Count(double n) =>
        n >= 1_000_000 ? (n / 1_000_000).ToString(n >= 10_000_000 ? "F1" : "F2", Inv) + "M"
        : n >= 100_000 ? (n / 1000).ToString("F0", Inv) + "k"
        : n >= 10_000 ? (n / 1000).ToString(n % 1000 == 0 ? "F0" : "F1", Inv) + "k"
        : Math.Round(n).ToString("N0", Inv);

    public static string Ms(double ms) =>
        ms >= 100 ? ms.ToString("F0", Inv) + " ms" : ms >= 1 ? ms.ToString("F2", Inv) + " ms" : (ms * 1000).ToString("F0", Inv) + " µs";

    public static string Duration(long seconds)
    {
        var t = TimeSpan.FromSeconds(seconds);
        return t.TotalDays >= 1 ? $"{(int)t.TotalDays}d {t.Hours}h" : t.TotalHours >= 1 ? $"{(int)t.TotalHours}h {t.Minutes}m" : $"{(int)t.TotalMinutes}m {t.Seconds}s";
    }
}
