using System.Buffers;
using RedisClone.Protocol;
using RedisClone.Server;
using RedisClone.Tests.Support;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Commands;

public class PubSubCommandTests
{
    private readonly CommandHarness h = new();

    private static List<RespValue> Pushes(ClientSession c)
    {
        var w = new ArrayBufferWriter<byte>();
        lock (c.OutputLock) c.DrainPushes(w);
        var seq = new ReadOnlySequence<byte>(w.WrittenMemory);
        var list = new List<RespValue>();
        while (!seq.IsEmpty)
        {
            Assert.Equal(ParseStatus.Complete, RespReader.TryRead(ref seq, out var v));
            list.Add(v!);
        }

        return list;
    }

    [Fact]
    public void Subscribe_confirms_each_channel_with_running_count()
    {
        var sub = h.NewClient();
        var replies = h.Run(sub, CommandHarness.Encode("SUBSCRIBE", "a", "b"));
        Assert.Equal(["subscribe", "a", "1"], Array(replies[0]));
        Assert.Equal(["subscribe", "b", "2"], Array(replies[1]));
        Assert.Equal(1, Int(h.Exec("PUBLISH", "a", "hello")));
        Assert.Equal(0, Int(h.Exec("PUBLISH", "nobody", "x")));
        var msgs = Pushes(sub);
        Assert.Equal(["message", "a", "hello"], Array(Assert.Single(msgs)));
    }

    [Fact]
    public void Pattern_subscribers_get_pmessage()
    {
        var sub = h.NewClient();
        h.Run(sub, CommandHarness.Encode("PSUBSCRIBE", "news.*"));
        Assert.Equal(1, Int(h.Exec("PUBLISH", "news.tech", "x")));
        Assert.Equal(["pmessage", "news.*", "news.tech", "x"], Array(Assert.Single(Pushes(sub))));
        Assert.Equal(1, Int(h.Exec("PUBSUB", "NUMPAT")));
    }

    [Fact]
    public void Client_subscribed_to_channel_and_matching_pattern_gets_both()
    {
        var sub = h.NewClient();
        h.Run(sub, CommandHarness.Encode("SUBSCRIBE", "c"));
        h.Run(sub, CommandHarness.Encode("PSUBSCRIBE", "*"));
        Assert.Equal(2, Int(h.Exec("PUBLISH", "c", "m")));
        Assert.Equal(2, Pushes(sub).Count);
    }

    [Fact]
    public void Resp2_subscribe_mode_restricts_commands()
    {
        var sub = h.NewClient();
        h.Run(sub, CommandHarness.Encode("SUBSCRIBE", "a"));
        Assert.StartsWith("ERR Can't execute 'get'", Error(h.Exec(sub, "GET", "k")));
        Assert.Equal(["pong", ""], Array(h.Exec(sub, "PING")));
        Assert.Equal(["unsubscribe", "a", "0"], Array(h.Exec(sub, "UNSUBSCRIBE")));
        Assert.Null(Bulk(h.Exec(sub, "GET", "k"))); // back to normal
    }

    [Fact]
    public void Unsubscribe_all_with_no_subscriptions_replies_nil_channel()
    {
        Assert.Equal(["unsubscribe", null, "0"], Array(h.Exec("UNSUBSCRIBE")));
        Assert.Equal(["punsubscribe", null, "0"], Array(h.Exec("PUNSUBSCRIBE")));
    }

    [Fact]
    public void Pubsub_introspection()
    {
        var s1 = h.NewClient();
        var s2 = h.NewClient();
        h.Run(s1, CommandHarness.Encode("SUBSCRIBE", "x", "y"));
        h.Run(s2, CommandHarness.Encode("SUBSCRIBE", "x"));
        Assert.Equal(["x", "y"], Array(h.Exec("PUBSUB", "CHANNELS")).Order());
        Assert.Equal(["x"], Array(h.Exec("PUBSUB", "CHANNELS", "x*")));
        Assert.Equal(["x", "2", "y", "1", "z", "0"], Array(h.Exec("PUBSUB", "NUMSUB", "x", "y", "z")));
        h.State.PubSub.UnsubscribeAll(s1, notify: false);
        Assert.Equal(["x", "1"], Array(h.Exec("PUBSUB", "NUMSUB", "x")));
        Assert.Equal(["x"], Array(h.Exec("PUBSUB", "CHANNELS")));
    }

    [Fact]
    public void Resp3_client_receives_push_type_and_can_run_commands()
    {
        var sub = h.NewClient();
        h.Exec(sub, "HELLO", "3");
        var confirm = h.Exec(sub, "SUBSCRIBE", "a");
        Assert.Equal(RespPrefix.Push, confirm.Type);
        Assert.Null(Bulk(h.Exec(sub, "GET", "k")));
        h.Exec("PUBLISH", "a", "m");
        Assert.Equal(RespPrefix.Push, Assert.Single(Pushes(sub)).Type);
    }
}

public class TransactionCommandTests
{
    private readonly CommandHarness h = new();

    [Fact]
    public void Multi_queues_then_exec_runs_atomically()
    {
        Ok(h.Exec("MULTI"));
        Assert.Equal("QUEUED", Simple(h.Exec("SET", "k", "1")));
        Assert.Equal("QUEUED", Simple(h.Exec("INCR", "k")));
        Assert.Equal("QUEUED", Simple(h.Exec("LPUSH", "k", "x")));
        var result = h.Exec("EXEC");
        Assert.Equal(3, result.Items!.Length);
        Ok(result.Items[0]);
        Assert.Equal(2, Int(result.Items[1]));
        Assert.StartsWith("WRONGTYPE", Error(result.Items[2])); // runtime errors do not roll back
        Assert.Equal("2", Bulk(h.Exec("GET", "k")));
    }

    [Fact]
    public void Queue_time_errors_abort_the_transaction()
    {
        h.Exec("MULTI");
        Assert.StartsWith("ERR unknown command", Error(h.Exec("NOPE")));
        Assert.StartsWith("ERR wrong number", Error(h.Exec("GET")));
        h.Exec("SET", "k", "v");
        Assert.Equal("EXECABORT Transaction discarded because of previous errors.", Error(h.Exec("EXEC")));
        Assert.Null(Bulk(h.Exec("GET", "k")));
    }

    [Fact]
    public void Misuse_errors()
    {
        Assert.Equal("ERR EXEC without MULTI", Error(h.Exec("EXEC")));
        Assert.Equal("ERR DISCARD without MULTI", Error(h.Exec("DISCARD")));
        h.Exec("MULTI");
        Assert.Equal("ERR MULTI calls can not be nested", Error(h.Exec("MULTI")));
        Assert.Equal("ERR WATCH inside MULTI is not allowed", Error(h.Exec("WATCH", "k")));
        Ok(h.Exec("DISCARD"));
        Assert.Equal("ERR EXEC without MULTI", Error(h.Exec("EXEC")));
    }

    [Fact]
    public void Discard_drops_queued_commands()
    {
        h.Exec("MULTI");
        h.Exec("SET", "k", "v");
        Ok(h.Exec("DISCARD"));
        Assert.Null(Bulk(h.Exec("GET", "k")));
    }

    [Fact]
    public void Watch_aborts_exec_when_another_client_writes()
    {
        var other = h.NewClient();
        h.Exec("SET", "balance", "100");
        Ok(h.Exec("WATCH", "balance"));
        h.Exec(other, "INCRBY", "balance", "5");
        h.Exec("MULTI");
        h.Exec("DECRBY", "balance", "10");
        Nil(h.Exec("EXEC"));
        Assert.Equal("105", Bulk(h.Exec("GET", "balance")));
    }

    [Fact]
    public void Watch_without_conflict_commits_and_is_cleared_after_exec()
    {
        h.Exec("WATCH", "k");
        h.Exec("MULTI");
        h.Exec("SET", "k", "mine");
        Assert.Single(h.Exec("EXEC").Items!);
        // EXEC unwatched everything: a later write by someone else does not poison the next transaction.
        h.Exec(h.NewClient(), "SET", "k", "theirs");
        h.Exec("MULTI");
        h.Exec("GET", "k");
        Assert.Equal("theirs", Bulk(Assert.Single(h.Exec("EXEC").Items!)));
    }

    [Fact]
    public void Unwatch_forgets_watched_keys()
    {
        h.Exec("WATCH", "k");
        Ok(h.Exec("UNWATCH"));
        h.Exec(h.NewClient(), "SET", "k", "x");
        h.Exec("MULTI");
        h.Exec("PING");
        Assert.NotNull(h.Exec("EXEC").Items);
    }

    [Fact]
    public void Watch_is_triggered_by_flushdb_delete_and_expire()
    {
        foreach (var write in new[] { new[] { "FLUSHDB" }, ["DEL", "k"], ["EXPIRE", "k", "100"], ["RENAME", "k", "k2"] })
        {
            h.Exec("SET", "k", "v");
            h.Exec("WATCH", "k");
            h.Exec(h.NewClient(), write);
            h.Exec("MULTI");
            h.Exec("PING");
            Assert.True(h.Exec("EXEC").IsNull, string.Join(' ', write));
            h.Exec("DEL", "k", "k2");
        }
    }

    [Fact]
    public void Watch_in_other_db_is_independent()
    {
        h.Exec("WATCH", "k");
        var other = h.NewClient();
        h.Exec(other, "SELECT", "1");
        h.Exec(other, "SET", "k", "v");
        h.Exec("MULTI");
        h.Exec("PING");
        Assert.NotNull(h.Exec("EXEC").Items);
    }

    [Fact]
    public void Exec_propagates_wrapped_in_multi_exec()
    {
        var log = new RecordingPropagator();
        h.State.Propagator = log;
        h.Exec("MULTI");
        h.Exec("SET", "a", "1");
        h.Exec("GET", "a");
        h.Exec("INCR", "a");
        h.Exec("EXEC");
        Assert.Equal(["MULTI", "SET a 1", "INCR a", "EXEC"], log.Lines);

        log.Lines.Clear();
        h.Exec("MULTI");
        h.Exec("GET", "a");
        h.Exec("EXEC");
        Assert.Empty(log.Lines); // read-only transaction propagates nothing
    }

    [Fact]
    public void Reset_clears_transaction_and_watches()
    {
        h.Exec("WATCH", "k");
        h.Exec("MULTI");
        Assert.Equal("RESET", Simple(h.Exec("RESET")));
        Assert.Equal("ERR EXEC without MULTI", Error(h.Exec("EXEC")));
    }

    private sealed class RecordingPropagator : ICommandPropagator
    {
        public List<string> Lines { get; } = [];

        public void Propagate(int db, ReadOnlySpan<ReadOnlyMemory<byte>> args)
        {
            var parts = new string[args.Length];
            for (int i = 0; i < args.Length; i++) parts[i] = System.Text.Encoding.UTF8.GetString(args[i].Span);
            Lines.Add(string.Join(' ', parts));
        }
    }
}
