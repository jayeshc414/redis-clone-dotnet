using RedisClone.Storage;

namespace RedisClone.Server;

/// <summary>
/// WATCH bookkeeping for one shard (owned by its executor thread). Like Redis' watched_keys dict:
/// key → watching clients. When nothing is watched the databases have no KeyTouched handler at all,
/// so the write path pays nothing for the feature.
/// </summary>
public sealed class WatchRegistry
{
    private readonly Database[] _databases;
    private readonly Dictionary<byte[], List<ClientSession>>?[] _watched;

    public WatchRegistry(Database[] databases)
    {
        _databases = databases;
        _watched = new Dictionary<byte[], List<ClientSession>>?[databases.Length];
    }

    public void Watch(ClientSession client, int db, ReadOnlySpan<byte> key)
    {
        var tx = client.Transaction ??= new TransactionState();
        var map = _watched[db];
        if (map is null)
        {
            map = _watched[db] = new Dictionary<byte[], List<ClientSession>>(ByteArrayComparer.Instance);
            _databases[db].KeyTouched = OnTouched;
        }

        var lookup = map.GetAlternateLookup<ReadOnlySpan<byte>>();
        if (!lookup.TryGetValue(key, out var clients))
        {
            clients = [];
            map[key.ToArray()] = clients;
        }

        if (!clients.Contains(client))
        {
            clients.Add(client);
            tx.Watched.Add((db, key.ToArray()));
        }
    }

    public void UnwatchAll(ClientSession client)
    {
        var tx = client.Transaction;
        if (tx is null) return;
        foreach (var (db, key) in tx.Watched)
        {
            var map = _watched[db];
            if (map is null || !map.TryGetValue(key, out var clients)) continue;
            clients.Remove(client);
            if (clients.Count == 0) map.Remove(key);
            if (map.Count == 0)
            {
                _watched[db] = null;
                _databases[db].KeyTouched = null;
            }
        }

        tx.Watched.Clear();
        tx.Dirty = false;
    }

    private void OnTouched(Database db, ReadOnlySpan<byte> key)
    {
        var map = _watched[db.Index];
        if (map is null) return;
        if (map.GetAlternateLookup<ReadOnlySpan<byte>>().TryGetValue(key, out var clients))
        {
            foreach (var c in clients) c.Transaction!.Dirty = true;
        }
    }

    /// <summary>FLUSHDB/FLUSHALL invalidate every watch on the database.</summary>
    public void TouchAll(int db)
    {
        var map = _watched[db];
        if (map is null) return;
        foreach (var clients in map.Values)
        {
            foreach (var c in clients) c.Transaction!.Dirty = true;
        }
    }
}
