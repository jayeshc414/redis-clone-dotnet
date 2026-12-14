using System.Buffers;
using System.Text;
using RedisClone.Protocol;
using RedisClone.Server;

namespace RedisClone.Tests.Support;

/// <summary>
/// Runs commands directly against a shard (no sockets, no threads) and parses the reply.
/// Fast and deterministic: the clock is fake.
/// </summary>
public sealed class CommandHarness
{
    public CommandHarness(ServerConfig? config = null)
    {
        Time = new FakeTime();
        State = new ServerState(config ?? new ServerConfig(), Time);
        State.Executor = new SingleThreadExecutor(State); // never started: we call the shard directly
        Shard = State.Executor.Shards[0];
        Client = NewClient();
    }

    public FakeTime Time { get; }
    public ServerState State { get; }
    public Shard Shard { get; }
    public ClientSession Client { get; }

    public ClientSession NewClient()
    {
        var c = new ClientSession("test:1");
        State.OnClientConnected(c);
        return c;
    }

    public RespValue Exec(params string[] args) => Exec(Client, args);

    public RespValue Exec(ClientSession client, params string[] args)
    {
        var values = Run(client, Encode(args));
        Assert.Single(values);
        return values[0];
    }

    /// <summary>Runs a raw RESP/inline payload and returns every reply frame.</summary>
    public List<RespValue> Run(ClientSession client, byte[] payload)
    {
        var seq = new ReadOnlySequence<byte>(payload);
        var batch = new RequestBatch();
        while (!seq.IsEmpty && CommandParser.TryParse(ref seq, batch, out var err) == ParseStatus.Complete) { }
        Shard.ExecuteBatch(client, batch);
        return Drain(client);
    }

    public static List<RespValue> Drain(ClientSession client)
    {
        byte[] bytes;
        lock (client.OutputLock)
        {
            bytes = client.Output.WrittenSpan.ToArray();
            client.Output.Reset();
        }

        var result = new List<RespValue>();
        var seq = new ReadOnlySequence<byte>(bytes);
        while (!seq.IsEmpty)
        {
            Assert.Equal(ParseStatus.Complete, RespReader.TryRead(ref seq, out var v));
            result.Add(v!);
        }

        return result;
    }

    public static byte[] Encode(params string[] args)
    {
        var sb = new StringBuilder();
        sb.Append('*').Append(args.Length).Append("\r\n");
        foreach (var a in args) sb.Append('$').Append(Encoding.UTF8.GetByteCount(a)).Append("\r\n").Append(a).Append("\r\n");
        return Encoding.UTF8.GetBytes(sb.ToString());
    }

    public void Cron() => Shard.Cron();
}

public static class RespAssert
{
    public static void Ok(RespValue v) => Assert.Equal("OK", Simple(v));

    public static string Simple(RespValue v)
    {
        Assert.True(v.Type == RespPrefix.SimpleString, $"expected simple string, got {v.Type}: {v}");
        return v.AsString()!;
    }

    public static string? Bulk(RespValue v)
    {
        if (v.IsNull) return null;
        Assert.True(v.Type == RespPrefix.BulkString, $"expected bulk, got {v.Type}: {v}");
        return v.AsString();
    }

    public static long Int(RespValue v)
    {
        Assert.True(v.Type == RespPrefix.Integer, $"expected integer, got {v.Type}: {v}");
        return v.Integer;
    }

    public static string Error(RespValue v)
    {
        Assert.True(v.Type == RespPrefix.Error, $"expected error, got {v.Type}: {v}");
        return v.AsString()!;
    }

    public static string?[] Array(RespValue v)
    {
        Assert.True(v.Items is not null, $"expected aggregate, got {v.Type}: {v}");
        return v.Items!.Select(i => i.IsNull ? null : i.Type == RespPrefix.Integer ? i.Integer.ToString() : i.AsString()).ToArray();
    }

    public static void Nil(RespValue v) => Assert.True(v.IsNull, $"expected nil, got {v.Type}: {v}");
}
