using RedisClone.Dashboard.Components.Shared;
using RedisClone.Dashboard.Services;
using RedisClone.Dashboard.Tests.Support;
using RedisClone.Protocol;

namespace RedisClone.Dashboard.Tests.Services;

public class InfoSnapshotTests
{
    [Fact]
    public void Parses_typed_fields_from_every_section()
    {
        var info = InfoSnapshot.Parse(SampleInfo.Primary);
        Assert.Equal("7.2.4", info.Version);
        Assert.Equal("redis-clone-dotnet", info.Implementation);
        Assert.Equal("sharded ×4", info.ExecutionMode);
        Assert.Equal(12, info.ConnectedClients);
        Assert.Equal(15728640, info.UsedMemory);
        Assert.Equal(250, info.OpsPerSec);
        Assert.Equal(1534, info.KeyCount);
        Assert.Equal(1000, info.ReplicationOffset);
        Assert.False(info.IsReplica);
        Assert.Equal(["get", "set", "hset"], info.CommandStats.Select(c => c.Name));
        Assert.Equal(3.0, info.CommandStats[1].UsecPerCall);
        var replica = Assert.Single(info.Replicas);
        Assert.Equal(new ReplicaInfo("127.0.0.1", 7002, "online", 900, 1), replica);
        Assert.Equal("127.0.0.1:7002", replica.Endpoint);
    }

    [Fact]
    public void Replica_fields_and_missing_values()
    {
        var info = InfoSnapshot.Parse(SampleInfo.Replica);
        Assert.True(info.IsReplica);
        Assert.Equal("127.0.0.1", info.MasterHost);
        Assert.Equal(7001, info.MasterPort);
        Assert.True(info.MasterLinkUp);
        Assert.Equal(800, info.ReplicationOffset);
        Assert.Equal("single", info.ExecutionMode);
        Assert.Equal(0, info.KeyCount);
        Assert.Empty(info.CommandStats);
        Assert.Equal("", info.Get("nope"));
    }

    [Fact]
    public void Real_redis_without_clone_fields_still_renders()
    {
        var info = InfoSnapshot.Parse("txt:# Server\nredis_version:7.0.15\n# Keyspace\ndb0:keys=3,expires=0,avg_ttl=0\n");
        Assert.Equal("redis", info.Implementation);
        Assert.Equal("single-threaded", info.ExecutionMode);
        Assert.Equal("master", info.Role);
        Assert.Equal(3, info.KeyCount);
        Assert.Empty(InfoSnapshot.Empty.Section("x"));
        Assert.Equal("", InfoSnapshot.Parse(null).Version);
    }
}

public class CommandLineTests
{
    [Theory]
    [InlineData("SET k v", new[] { "SET", "k", "v" })]
    [InlineData("  get   key  ", new[] { "get", "key" })]
    [InlineData("SET greeting \"hello world\"", new[] { "SET", "greeting", "hello world" })]
    [InlineData("SET k 'it''s'", null)]
    [InlineData("SET k 'a \\' b'", new[] { "SET", "k", "a ' b" })]
    [InlineData("SET k \"line\\nnext\\t\\x41\\\"\"", new[] { "SET", "k", "line\nnext\tA\"" })]
    [InlineData("SET k \"\"", new[] { "SET", "k", "" })]
    [InlineData("", new string[0])]
    public void Splits_like_redis_cli(string line, string[]? expected)
    {
        bool ok = CommandLine.TrySplit(line, out var args, out var error);
        if (expected is null)
        {
            Assert.False(ok);
            Assert.NotNull(error);
            return;
        }

        Assert.True(ok, error);
        Assert.Equal(expected, args);
    }

    [Fact]
    public void Unbalanced_quotes_are_an_error()
    {
        Assert.False(CommandLine.TrySplit("SET k \"open", out _, out var error));
        Assert.Contains("unbalanced", error);
    }

    [Theory]
    [InlineData("SUBSCRIBE news", true)]
    [InlineData("monitor", true)]
    [InlineData("CLIENT REPLY OFF", true)]
    [InlineData("CLIENT LIST", false)]
    [InlineData("GET k", false)]
    public void Streaming_commands_are_rejected(string line, bool rejected)
    {
        CommandLine.TrySplit(line, out var args, out _);
        Assert.Equal(rejected, CommandLine.Rejection(args) is not null);
        Assert.Null(CommandLine.Rejection([]));
    }
}

public class ReplyFormatterTests
{
    [Fact]
    public void Formats_scalars_like_redis_cli()
    {
        Assert.Equal("OK", ReplyFormatter.Format(Resp.Ok));
        Assert.Equal("(integer) 42", ReplyFormatter.Format(Resp.Int(42)));
        Assert.Equal("(nil)", ReplyFormatter.Format(Resp.Bulk(null)));
        Assert.Equal("\"a \\\"b\\\"\\n\\x01\"", ReplyFormatter.Format(Resp.Bulk("a \"b\"\n\u0001")));
        Assert.Equal("(error) ERR boom", ReplyFormatter.Format(Resp.Error("ERR boom")));
        Assert.Equal("(empty array)", ReplyFormatter.Format(Resp.Array()));
        Assert.Equal("(double) 1.5", ReplyFormatter.Format(new() { Type = RespPrefix.Double, Double = 1.5 }));
        Assert.Equal("(true)", ReplyFormatter.Format(new() { Type = RespPrefix.Boolean, Boolean = true }));
        Assert.Equal("(nil)", ReplyFormatter.Format(new() { Type = RespPrefix.Null }));
        Assert.Equal("(nil)", ReplyFormatter.Format(new() { Type = RespPrefix.Array }));
    }

    [Fact]
    public void Nested_arrays_are_numbered_and_indented()
    {
        var reply = Resp.Array(Resp.Bulk("a"), Resp.Array(Resp.Int(1), Resp.Bulk("x")), Resp.Bulk(null));
        Assert.Equal("1) \"a\"\n2) 1) (integer) 1\n   2) \"x\"\n3) (nil)", ReplyFormatter.Format(reply));

        var ten = Resp.Array([.. Enumerable.Range(1, 10).Select(i => Resp.Int(i))]);
        var lines = ReplyFormatter.Format(ten).Split('\n');
        Assert.Equal(" 1) (integer) 1", lines[0]);
        Assert.Equal("10) (integer) 10", lines[9]);
    }

    [Fact]
    public void Long_text_is_printed_raw()
    {
        var text = string.Join("\r\n", Enumerable.Range(0, 10).Select(i => $"field_{i}:value"));
        Assert.Equal(text, ReplyFormatter.Format(Resp.Bulk(text)));
        Assert.Equal("hello", ReplyFormatter.Format(new() { Type = RespPrefix.VerbatimString, Bytes = "txt:hello"u8.ToArray() }));
    }
}

public class FormatTests
{
    [Theory]
    [InlineData("localhost:6380", "localhost", 6380)]
    [InlineData("10.0.0.5", "10.0.0.5", 6379)]
    [InlineData("[::1]:7000", "::1", 7000)]
    [InlineData("::1", "::1", 6379)]
    [InlineData(":7000", "localhost", 7000)]
    public void Endpoints_parse(string text, string host, int port) => Assert.Equal((host, port), Endpoints.Parse(text));

    [Theory]
    [InlineData("")]
    [InlineData("host:0")]
    [InlineData("host:99999")]
    [InlineData("host:abc")]
    public void Invalid_endpoints_are_rejected(string text) => Assert.False(Endpoints.TryNormalize(text, out _));

    [Fact]
    public void Endpoints_format_ipv6_in_brackets() => Assert.Equal("[::1]:6379", Endpoints.Format("::1", 6379));

    [Fact]
    public void Formats_numbers()
    {
        Assert.Equal("512 B", Format.Bytes(512));
        Assert.Equal("1.5 KB", Format.Bytes(1536));
        Assert.Equal("150 MB", Format.Bytes(150L * 1024 * 1024));
        Assert.Equal("999", Format.Count(999));
        Assert.Equal("12.3k", Format.Count(12_345));
        Assert.Equal("200k", Format.Count(200_000));
        Assert.Equal("1.50M", Format.Count(1_500_000));
        Assert.Equal("15.0M", Format.Count(15_000_000));
        Assert.Equal("250 µs", Format.Ms(0.25));
        Assert.Equal("1.25 ms", Format.Ms(1.25));
        Assert.Equal("150 ms", Format.Ms(150));
        Assert.Equal("1d 2h", Format.Duration(93_600));
        Assert.Equal("1h 2m", Format.Duration(3_720));
        Assert.Equal("2m 5s", Format.Duration(125));
    }

    [Theory]
    [InlineData(-2, "gone")]
    [InlineData(-1, "—")]
    [InlineData(45, "45 s")]
    [InlineData(200, "3 m 20 s")]
    [InlineData(7500, "2 h 5 m")]
    [InlineData(273600, "3 d 4 h")]
    public void Formats_ttl(long ttl, string expected) => Assert.Equal(expected, KeyBrowser.FormatTtl(ttl));

    [Theory]
    [InlineData(0, 4)]
    [InlineData(3, 4)]
    [InlineData(9, 20)]
    [InlineData(86_600, 100_000)]
    [InlineData(1_000, 1_000)]
    [InlineData(1_001, 2_000)]
    [InlineData(4_100, 8_000)]
    public void Chart_axis_has_four_clean_steps(double peak, double expected)
    {
        Assert.Equal(expected, ThroughputChart.NiceMax(peak));
        Assert.Equal(0, expected / 4 % 1);
    }

    [Fact]
    public void Percentile_is_nearest_rank()
    {
        double[] sorted = [.. Enumerable.Range(1, 100).Select(i => (double)i)];
        Assert.Equal(50, DashboardSession.Percentile(sorted, 0.5));
        Assert.Equal(99, DashboardSession.Percentile(sorted, 0.99));
        Assert.Equal(7, DashboardSession.Percentile([7], 0.99));
        Assert.Equal(0, DashboardSession.Percentile([], 0.5));
    }
}
