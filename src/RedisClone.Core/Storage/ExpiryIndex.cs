namespace RedisClone.Storage;

/// <summary>
/// The set of keys that have a TTL, stored densely so active expiry can sample uniformly at random in
/// O(1) (a Dictionary cannot be sampled). Removal is O(1) swap-with-last, using the slot number each
/// entry remembers. This plays the role of Redis' separate "expires" dict.
/// </summary>
internal sealed class ExpiryIndex
{
    private RedisEntry[] _items = new RedisEntry[16];
    private int _count;

    public int Count => _count;

    public RedisEntry this[int index] => _items[index];

    public void Add(RedisEntry entry)
    {
        if (entry.ExpirySlot >= 0) return;
        if (_count == _items.Length) Array.Resize(ref _items, _items.Length * 2);
        entry.ExpirySlot = _count;
        _items[_count++] = entry;
    }

    public void Remove(RedisEntry entry)
    {
        int slot = entry.ExpirySlot;
        if (slot < 0) return;
        int last = --_count;
        if (slot != last)
        {
            var moved = _items[last];
            _items[slot] = moved;
            moved.ExpirySlot = slot;
        }

        _items[last] = null!;
        entry.ExpirySlot = -1;

        // Shrink after mass expiry so memory is actually returned.
        if (_items.Length > 64 && _count < _items.Length / 4) Array.Resize(ref _items, _items.Length / 2);
    }

    public void Clear()
    {
        for (int i = 0; i < _count; i++) _items[i].ExpirySlot = -1;
        _items = new RedisEntry[16];
        _count = 0;
    }
}
