using System.Collections.Concurrent;
using RedisClone.Buffers;
using RedisClone.Protocol;
using RedisClone.Storage;

namespace RedisClone.Server;

/// <summary>
/// Channel and pattern subscriptions, shared by every executor thread.
/// <list type="bullet">
/// <item>PUBLISH is lock-free: subscriber lists are immutable arrays replaced on (un)subscribe
/// (copy-on-write), so the hot path is a dictionary read plus an array walk.</item>
/// <item>A message is serialised once per protocol version and the same byte[] is queued to every
/// subscriber: fan-out to N clients costs N queue operations and zero copies.</item>
/// <item>Delivery never takes another client's output lock, so two executors publishing to each
/// other's clients cannot deadlock.</item>
/// </list>
/// </summary>
public sealed class PubSubHub
{
    private readonly object _writeLock = new();
    private readonly ConcurrentQueue<ClientSession> _pendingWrite = new();
    private readonly ConcurrentDictionary<byte[], ClientSession[]> _channels = new(ByteArrayComparer.Instance);
    private readonly ConcurrentDictionary<byte[], ClientSession[]>.AlternateLookup<ReadOnlySpan<byte>> _channelLookup;
    private volatile (byte[] Pattern, ClientSession[] Subscribers)[] _patterns = [];

    public PubSubHub() => _channelLookup = _channels.GetAlternateLookup<ReadOnlySpan<byte>>();

    public int ChannelCount => _channels.Count;

    public int PatternCount => _patterns.Length;

    public IEnumerable<byte[]> Channels => _channels.Keys;

    public int SubscriberCount(ReadOnlySpan<byte> channel) => _channelLookup.TryGetValue(channel, out var subs) ? subs.Length : 0;

    /// <summary>Returns the client's subscription count after the call.</summary>
    public int Subscribe(ClientSession client, ReadOnlySpan<byte> channel)
    {
        lock (_writeLock)
        {
            if (client.Channels.Contains(channel.ToArray())) return client.SubscriptionCount;
            var key = channel.ToArray();
            client.Channels.Add(key);
            _channels.AddOrUpdate(key, [client], (_, old) => [.. old, client]);
            return client.SubscriptionCount;
        }
    }

    public int Unsubscribe(ClientSession client, ReadOnlySpan<byte> channel)
    {
        lock (_writeLock)
        {
            var key = channel.ToArray();
            if (client.Channels.Remove(key) && _channels.TryGetValue(key, out var subs))
            {
                var next = Array.FindAll(subs, s => s != client);
                if (next.Length == 0) _channels.TryRemove(key, out _);
                else _channels[key] = next;
            }

            return client.SubscriptionCount;
        }
    }

    public int PSubscribe(ClientSession client, ReadOnlySpan<byte> pattern)
    {
        lock (_writeLock)
        {
            var key = pattern.ToArray();
            if (!client.Patterns.Add(key)) return client.SubscriptionCount;
            var list = _patterns;
            int i = Array.FindIndex(list, p => p.Pattern.AsSpan().SequenceEqual(key));
            if (i < 0) _patterns = [.. list, (key, [client])];
            else
            {
                var copy = ((byte[] Pattern, ClientSession[] Subscribers)[])list.Clone();
                copy[i] = (copy[i].Pattern, [.. copy[i].Subscribers, client]);
                _patterns = copy;
            }

            return client.SubscriptionCount;
        }
    }

    public int PUnsubscribe(ClientSession client, ReadOnlySpan<byte> pattern)
    {
        lock (_writeLock)
        {
            var key = pattern.ToArray();
            if (client.Patterns.Remove(key))
            {
                var next = new List<(byte[], ClientSession[])>();
                foreach (var (p, subs) in _patterns)
                {
                    var remaining = p.AsSpan().SequenceEqual(key) ? Array.FindAll(subs, s => s != client) : subs;
                    if (remaining.Length > 0) next.Add((p, remaining));
                }

                _patterns = [.. next];
            }

            return client.SubscriptionCount;
        }
    }

    /// <summary>Drops every subscription of a client (disconnect, RESET).</summary>
    public void UnsubscribeAll(ClientSession client, bool notify)
    {
        foreach (var ch in client.Channels.ToArray()) Unsubscribe(client, ch);
        foreach (var p in client.Patterns.ToArray()) PUnsubscribe(client, p);
    }

    /// <summary>Delivers a message; returns the number of receivers (channel + pattern matches).</summary>
    public int Publish(ReadOnlySpan<byte> channel, ReadOnlySpan<byte> message)
    {
        int receivers = 0;
        byte[]? resp2 = null, resp3 = null;
        if (_channelLookup.TryGetValue(channel, out var subs))
        {
            foreach (var s in subs)
            {
                byte[] frame = s.Writer.IsResp3
                    ? resp3 ??= Frame(3, "message"u8, default, channel, message)
                    : resp2 ??= Frame(2, "message"u8, default, channel, message);
                if (s.EnqueuePush(frame)) _pendingWrite.Enqueue(s);
                receivers++;
            }
        }

        var patterns = _patterns;
        foreach (var (pattern, psubs) in patterns)
        {
            if (!GlobMatcher.IsMatch(pattern, channel)) continue;
            byte[]? p2 = null, p3 = null;
            foreach (var s in psubs)
            {
                byte[] frame = s.Writer.IsResp3
                    ? p3 ??= Frame(3, "pmessage"u8, pattern, channel, message)
                    : p2 ??= Frame(2, "pmessage"u8, pattern, channel, message);
                if (s.EnqueuePush(frame)) _pendingWrite.Enqueue(s);
                receivers++;
            }
        }

        return receivers;
    }

    /// <summary>Serialises ["message", channel, payload] or ["pmessage", pattern, channel, payload].</summary>
    private static byte[] Frame(int protocol, ReadOnlySpan<byte> kind, ReadOnlySpan<byte> pattern, ReadOnlySpan<byte> channel, ReadOnlySpan<byte> message)
    {
        using var buf = new PooledBufferWriter(64 + channel.Length + message.Length);
        var w = new RespWriter(buf) { Protocol = protocol };
        bool isPattern = kind.Length == 8;
        w.WritePushHeader(isPattern ? 4 : 3);
        w.WriteBulkString(kind);
        if (isPattern) w.WriteBulkString(pattern);
        w.WriteBulkString(channel);
        w.WriteBulkString(message);
        return buf.WrittenSpan.ToArray();
    }

    /// <summary>
    /// Schedules one flush per subscriber that received messages since the last call. Called after
    /// each executed batch: a burst of N publishes costs one wake-up per subscriber, not N.
    /// </summary>
    public void FlushPending()
    {
        while (_pendingWrite.TryDequeue(out var client)) client.RequestPushFlush();
    }
}
