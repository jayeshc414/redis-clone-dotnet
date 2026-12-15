using System.Globalization;
using RedisClone.Protocol;

namespace RedisClone.Dashboard.Services;

/// <summary>A row of the key table.</summary>
public sealed record KeyRow(string Key, string Type, long Ttl);

/// <summary>A page of SCAN results; <see cref="Cursor"/> is "0" when the scan is complete.</summary>
public sealed record ScanPage(string Cursor, IReadOnlyList<KeyRow> Keys);

/// <summary>A field/value or member/score pair shown in the detail panel.</summary>
public sealed record Entry(string Name, string Value);

/// <summary>A stream consumer group as XINFO GROUPS reports it; Lag is null when the server cannot know it.</summary>
public sealed record StreamGroupRow(string Name, long Consumers, long Pending, string LastDeliveredId, long? Lag);

/// <summary>A key's value, loaded according to its type.</summary>
public sealed class KeyDetail
{
    public required string Key { get; init; }
    public required string Type { get; init; }
    public long Ttl { get; init; }
    public long Length { get; init; }
    public string? StringValue { get; init; }

    /// <summary>
    /// List items (Name = index), hash fields, set members (Value empty), zset members (Value = score) or
    /// stream entries, newest first (Name = ID, Value = "field=value" pairs).
    /// </summary>
    public IReadOnlyList<Entry> Entries { get; init; } = [];

    /// <summary>Stream consumer groups (streams only).</summary>
    public IReadOnlyList<StreamGroupRow> Groups { get; init; } = [];

    /// <summary>True when only the first <see cref="KeyBrowser.MaxItems"/> elements were loaded.</summary>
    public bool Truncated => Length > Entries.Count && Type != "string";
}

/// <summary>
/// Key-space operations for the Keys screen, written against plain commands any Redis-compatible
/// server supports: SCAN to page through keys, TYPE and TTL pipelined per page, and the per-type
/// read and write commands.
/// </summary>
public static class KeyBrowser
{
    public const int MaxItems = 500;
    public const int PageSize = 50;

    /// <summary>
    /// Scans until a page has at least <paramref name="pageSize"/> keys or the cursor wraps.
    /// SCAN may return few or no keys per call when the pattern is selective, so one call is not enough.
    /// </summary>
    public static async Task<ScanPage> ScanAsync(IRedisClient client, string pattern, string cursor = "0", int pageSize = PageSize, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(pattern)) pattern = "*";
        var keys = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        // COUNT is a hint for how many slots to visit per call: a few pages' worth keeps round trips low
        // for selective patterns without making one call walk a huge keyspace.
        var count = (pageSize * 4).ToString(CultureInfo.InvariantCulture);
        for (int round = 0; round < 100; round++)
        {
            var reply = await client.ExecuteAsync(["SCAN", cursor, "MATCH", pattern, "COUNT", count], ct);
            ThrowIfError(reply);
            cursor = reply.Items![0].AsString() ?? "0";
            foreach (var k in reply.Items[1].Items ?? [])
            {
                var key = k.AsString();
                if (key is not null && seen.Add(key)) keys.Add(key);
            }

            if (cursor == "0" || keys.Count >= pageSize) break;
        }

        if (keys.Count == 0) return new ScanPage(cursor, []);
        var commands = new List<IReadOnlyList<string>>(keys.Count * 2);
        foreach (var k in keys)
        {
            commands.Add(["TYPE", k]);
            commands.Add(["TTL", k]);
        }

        var replies = await client.PipelineAsync(commands, ct);
        var rows = new List<KeyRow>(keys.Count);
        for (int i = 0; i < keys.Count; i++)
        {
            var type = replies[2 * i].AsString() ?? "none";
            if (type == "none") continue; // expired or deleted between SCAN and TYPE
            rows.Add(new KeyRow(keys[i], type, replies[2 * i + 1].Integer));
        }

        rows.Sort((a, b) => string.CompareOrdinal(a.Key, b.Key));
        return new ScanPage(cursor, rows);
    }

    public static async Task<KeyDetail?> LoadAsync(IRedisClient client, string key, CancellationToken ct = default)
    {
        var head = await client.PipelineAsync([["TYPE", key], ["TTL", key]], ct);
        var type = head[0].AsString() ?? "none";
        long ttl = head[1].Integer;
        string max = (MaxItems - 1).ToString(CultureInfo.InvariantCulture);
        switch (type)
        {
            case "none":
                return null;
            case "string":
            {
                var v = await client.ExecuteAsync(["GET", key], ct);
                return new KeyDetail { Key = key, Type = type, Ttl = ttl, StringValue = v.AsString() ?? "", Length = v.Bytes?.Length ?? 0 };
            }

            case "list":
            {
                var r = await client.PipelineAsync([["LLEN", key], ["LRANGE", key, "0", max]], ct);
                var items = (r[1].Items ?? []).Select((v, i) => new Entry(i.ToString(CultureInfo.InvariantCulture), v.AsString() ?? "")).ToList();
                return new KeyDetail { Key = key, Type = type, Ttl = ttl, Length = r[0].Integer, Entries = items };
            }

            case "hash":
            {
                var r = await client.PipelineAsync([["HLEN", key], ["HGETALL", key]], ct);
                var entries = Pairs(r[1]).OrderBy(e => e.Name, StringComparer.Ordinal).Take(MaxItems).ToList();
                return new KeyDetail { Key = key, Type = type, Ttl = ttl, Length = r[0].Integer, Entries = entries };
            }

            case "set":
            {
                var r = await client.PipelineAsync([["SCARD", key], ["SMEMBERS", key]], ct);
                var entries = (r[1].Items ?? []).Select(v => v.AsString() ?? "").Order(StringComparer.Ordinal).Take(MaxItems).Select(m => new Entry(m, "")).ToList();
                return new KeyDetail { Key = key, Type = type, Ttl = ttl, Length = r[0].Integer, Entries = entries };
            }

            case "zset":
            {
                var r = await client.PipelineAsync([["ZCARD", key], ["ZRANGE", key, "0", max, "WITHSCORES"]], ct);
                return new KeyDetail { Key = key, Type = type, Ttl = ttl, Length = r[0].Integer, Entries = Pairs(r[1]) };
            }

            case "stream":
            {
                var r = await client.PipelineAsync([["XLEN", key], ["XREVRANGE", key, "+", "-", "COUNT", MaxItems.ToString(CultureInfo.InvariantCulture)], ["XINFO", "GROUPS", key]], ct);
                var entries = (r[1].Items ?? []).Select(e => new Entry(e.Items![0].AsString() ?? "", FormatFields(e.Items[1]))).ToList();
                var groups = (r[2].Items ?? []).Select(ParseGroup).ToList();
                return new KeyDetail { Key = key, Type = type, Ttl = ttl, Length = r[0].Integer, Entries = entries, Groups = groups };
            }

            default:
                return new KeyDetail { Key = key, Type = type, Ttl = ttl };
        }
    }

    private static string FormatFields(RespValue fields)
    {
        var items = fields.Items ?? [];
        var parts = new List<string>(items.Length / 2);
        for (int i = 0; i + 1 < items.Length; i += 2) parts.Add($"{items[i].AsString()}={items[i + 1].AsString()}");
        return string.Join("  ", parts);
    }

    private static StreamGroupRow ParseGroup(RespValue group)
    {
        var map = new Dictionary<string, RespValue>(StringComparer.Ordinal);
        var items = group.Items ?? [];
        for (int i = 0; i + 1 < items.Length; i += 2) map[items[i].AsString() ?? ""] = items[i + 1];
        long Int(string name) => map.TryGetValue(name, out var v) ? v.Integer : 0;
        long? lag = map.TryGetValue("lag", out var l) && !l.IsNull ? l.Integer : null;
        return new StreamGroupRow(map.GetValueOrDefault("name")?.AsString() ?? "", Int("consumers"), Int("pending"),
            map.GetValueOrDefault("last-delivered-id")?.AsString() ?? "", lag);
    }

    /// <summary>Flat [a, b, c, d] or RESP3 map → [(a, b), (c, d)].</summary>
    private static List<Entry> Pairs(RespValue reply)
    {
        var items = reply.Items ?? [];
        var list = new List<Entry>(items.Length / 2);
        for (int i = 0; i + 1 < items.Length; i += 2) list.Add(new Entry(items[i].AsString() ?? "", items[i + 1].AsString() ?? items[i + 1].ToString()));
        return list;
    }

    public static Task SetStringAsync(IRedisClient client, string key, string value) =>
        Run(client, "SET", key, value, "KEEPTTL");

    /// <summary>
    /// Adds an element: list → RPUSH, hash → HSET, set → SADD, zset → ZADD (name = member, value = score),
    /// stream → XADD with a generated ID (name = field).
    /// </summary>
    public static Task AddAsync(IRedisClient client, string type, string key, string name, string value) => type switch
    {
        "list" => Run(client, "RPUSH", key, value),
        "hash" => Run(client, "HSET", key, name, value),
        "set" => Run(client, "SADD", key, name),
        "zset" => Run(client, "ZADD", key, ParseScore(value), name),
        "stream" => Run(client, "XADD", key, "*", name, value),
        _ => throw new InvalidOperationException($"Cannot add to a {type}"),
    };

    /// <summary>Changes an element's value: list item by index, hash field, or zset score.</summary>
    public static Task UpdateAsync(IRedisClient client, string type, string key, string name, string value) => type switch
    {
        "list" => Run(client, "LSET", key, name, value),
        "hash" => Run(client, "HSET", key, name, value),
        "zset" => Run(client, "ZADD", key, ParseScore(value), name),
        _ => throw new InvalidOperationException($"Cannot edit elements of a {type}"),
    };

    /// <summary>
    /// Removes an element. Lists have no remove-by-index, so the item is first replaced by a
    /// unique marker with LSET and the marker is removed with LREM, which keeps equal values elsewhere.
    /// </summary>
    public static async Task RemoveAsync(IRedisClient client, string type, string key, string name)
    {
        switch (type)
        {
            case "list":
                var marker = "__dashboard_deleted__" + Guid.NewGuid().ToString("N");
                await Run(client, "LSET", key, name, marker);
                await Run(client, "LREM", key, "1", marker);
                break;
            case "hash":
                await Run(client, "HDEL", key, name);
                break;
            case "set":
                await Run(client, "SREM", key, name);
                break;
            case "zset":
                await Run(client, "ZREM", key, name);
                break;
            case "stream":
                await Run(client, "XDEL", key, name);
                break;
            default:
                throw new InvalidOperationException($"Cannot remove elements of a {type}");
        }
    }

    /// <summary>Sets a TTL in seconds; zero or less removes it (PERSIST).</summary>
    public static Task SetTtlAsync(IRedisClient client, string key, long seconds) =>
        seconds > 0 ? Run(client, "EXPIRE", key, seconds.ToString(CultureInfo.InvariantCulture)) : Run(client, "PERSIST", key);

    public static Task DeleteAsync(IRedisClient client, string key) => Run(client, "DEL", key);

    /// <summary>Creates a key of the given type with one element.</summary>
    public static Task CreateAsync(IRedisClient client, string type, string key, string name, string value) => type switch
    {
        "string" => Run(client, "SET", key, value),
        _ => AddAsync(client, type, key, name, value),
    };

    private static string ParseScore(string value) =>
        double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out var d) && double.IsFinite(d)
            ? d.ToString("R", CultureInfo.InvariantCulture)
            : throw new FormatException($"'{value}' is not a valid score");

    private static async Task Run(IRedisClient client, params string[] args) => await client.CheckedAsync(args);

    private static void ThrowIfError(RespValue reply)
    {
        if (reply.Type is RespPrefix.Error or RespPrefix.BlobError) throw new RedisErrorException(reply.AsString() ?? "ERR");
    }

    /// <summary>"no expiry", "45 s", "3 m 20 s", "2 h 5 m", "3 d 4 h".</summary>
    public static string FormatTtl(long ttl)
    {
        if (ttl < 0) return ttl == -2 ? "gone" : "—";
        var t = TimeSpan.FromSeconds(ttl);
        return t.TotalDays >= 1 ? $"{(int)t.TotalDays} d {t.Hours} h"
            : t.TotalHours >= 1 ? $"{(int)t.TotalHours} h {t.Minutes} m"
            : t.TotalMinutes >= 1 ? $"{(int)t.TotalMinutes} m {t.Seconds} s"
            : $"{t.Seconds} s";
    }
}
