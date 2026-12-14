using System.Globalization;

namespace RedisClone.Persistence;

/// <summary>"save 3600 1 300 100": snapshot after N seconds if at least M changes happened.</summary>
public readonly record struct SaveRule(int Seconds, long Changes)
{
    public static SaveRule[] Parse(string rules)
    {
        var parts = rules.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length % 2 != 0) throw new FormatException("save rules must be pairs of <seconds> <changes>");
        var result = new SaveRule[parts.Length / 2];
        for (int i = 0; i < result.Length; i++)
        {
            if (!int.TryParse(parts[2 * i], NumberStyles.None, CultureInfo.InvariantCulture, out int s) ||
                !long.TryParse(parts[(2 * i) + 1], NumberStyles.None, CultureInfo.InvariantCulture, out long c))
            {
                throw new FormatException("Invalid save parameters");
            }

            result[i] = new SaveRule(s, c);
        }

        return result;
    }

    /// <summary>Validates and canonicalises the CONFIG value (empty string disables snapshots).</summary>
    public static string Normalize(string rules) => string.Join(' ', Parse(rules).Select(r => $"{r.Seconds} {r.Changes}"));
}
