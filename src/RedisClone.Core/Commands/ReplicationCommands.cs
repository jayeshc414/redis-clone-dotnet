using System.Globalization;
using static RedisClone.Commands.CommandFlags;

namespace RedisClone.Commands;

/// <summary>REPLICAOF/SLAVEOF, the primary side of the sync protocol (PSYNC, SYNC, REPLCONF), ROLE and WAIT.</summary>
public static class ReplicationCommands
{
    public static void Register(CommandTable t)
    {
        t.Add("replicaof", 3, Admin | NoMulti | Global, 0, 0, 0, ReplicaOf);
        t.Add("slaveof", 3, Admin | NoMulti | Global, 0, 0, 0, ReplicaOf);
        t.Add("psync", -3, Admin | NoMulti | Global, 0, 0, 0, Psync);
        t.Add("sync", 1, Admin | NoMulti | Global, 0, 0, 0, Sync);
        t.Add("replconf", -1, Admin | NoMulti, 0, 0, 0, ReplConf);
        t.Add("role", 1, Fast | NoAuth, 0, 0, 0, Role);
        t.Add("wait", 3, None, 0, 0, 0, Wait);
    }

    private static void ReplicaOf(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var m = ctx.Server.Replication;
        if (m is null)
        {
            ctx.Writer.WriteError("ERR replication is not available");
            return;
        }

        if (Args.Is(a[1], "NO"u8) && Args.Is(a[2], "ONE"u8))
        {
            m.Promote();
            ctx.Writer.WriteOk();
            return;
        }

        if (!Args.TryLong(a[2], out long port) || port is < 1 or > 65535)
        {
            ctx.Writer.WriteError("ERR Invalid master port");
            return;
        }

        string host = Args.Text(a[1]);
        if (m.Link is { } link && link.Target == (host, (int)port) && ctx.Config.ReplicaOf is not null)
        {
            ctx.Writer.WriteSimpleString("OK Already connected to specified master");
            return;
        }

        m.BecomeReplicaOf(host, (int)port);
        ctx.Writer.WriteOk();
    }

    private static void Psync(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (ctx.Server.Replication is not { } m)
        {
            ctx.Writer.WriteError("ERR replication is not available");
            return;
        }

        if (!Args.TryLong(a[2], out long offset))
        {
            ctx.Writer.WriteError("ERR value is not an integer or out of range");
            return;
        }

        m.HandlePsync(ctx, Args.Text(a[1]), offset, legacySync: false);
    }

    private static void Sync(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (ctx.Server.Replication is { } m) m.HandlePsync(ctx, "?", -1, legacySync: true);
        else ctx.Writer.WriteError("ERR replication is not available");
    }

    private static void ReplConf(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (a.Length % 2 == 0)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        for (int i = 1; i < a.Length; i += 2)
        {
            if (Args.Is(a[i], "ACK"u8))
            {
                // Sent by a replica on the replication link: never answered.
                if (Args.TryLong(a[i + 1], out long acked)) ctx.Server.Replication?.OnAck(ctx.Client, acked);
                return;
            }

            if (Args.Is(a[i], "GETACK"u8)) return; // only meaningful from a primary; the replica link handles it

            if (Args.Is(a[i], "LISTENING-PORT"u8))
            {
                if (!Args.TryLong(a[i + 1], out long port) || port is < 0 or > 65535)
                {
                    ctx.Writer.WriteError("ERR value is not an integer or out of range");
                    return;
                }

                ctx.Client.ReplicaListeningPort = (int)port;
            }
            else if (!Args.Is(a[i], "CAPA"u8) && !Args.Is(a[i], "IP-ADDRESS"u8) && !Args.Is(a[i], "RDB-ONLY"u8) && !Args.Is(a[i], "RDB-FILTER-ONLY"u8))
            {
                ctx.Writer.WriteError($"ERR Unrecognized REPLCONF option: {Args.Text(a[i])}");
                return;
            }
        }

        ctx.Writer.WriteOk();
    }

    private static void Role(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (ctx.Server.Replication is { } m)
        {
            m.WriteRole(ctx.Writer);
            return;
        }

        ctx.Writer.WriteArrayHeader(3);
        ctx.Writer.WriteBulkString("master"u8);
        ctx.Writer.WriteInteger(0);
        ctx.Writer.WriteArrayHeader(0);
    }

    /// <summary>
    /// WAIT numreplicas timeout. The executor only records the target offset; the connection then
    /// awaits the acknowledgements (WAIT is always the last command of its batch), so no executor thread
    /// ever blocks. Inside EXEC it answers immediately, as Redis does.
    /// </summary>
    private static void Wait(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.TryLong(a[1], out long replicas) || replicas < 0 || replicas > int.MaxValue
            || !Args.TryLong(a[2], out long timeout))
        {
            ctx.Writer.WriteError("ERR value is not an integer or out of range");
            return;
        }

        if (timeout < 0)
        {
            ctx.Writer.WriteError("ERR timeout is negative");
            return;
        }

        if (ctx.Server.IsReplica)
        {
            ctx.Writer.WriteError("ERR WAIT cannot be used with replica instances. Please also note that since Redis 4.0 if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.");
            return;
        }

        if (ctx.Server.Replication is not { } m)
        {
            ctx.Writer.WriteInteger(0);
            return;
        }

        long target = m.OffsetForWait();
        if (ctx.Client.InExec || m.CountAcked(target) >= replicas)
        {
            ctx.Writer.WriteInteger(m.CountAcked(target));
            return;
        }

        ctx.Client.PendingWait = (target, (int)replicas, timeout);
    }

}
