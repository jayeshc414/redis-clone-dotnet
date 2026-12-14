using System.Collections;
using RedisClone.Storage;

namespace RedisClone.DataStructures;

/// <summary>
/// A set of byte strings with O(1) add, remove, membership <i>and random access</i>.
/// <para>
/// <see cref="HashSet{T}"/> cannot return "a random element" without enumerating, so SPOP and
/// SRANDMEMBER were O(n): 2k SPOP/s on a 100k-member set (M9 benchmark). Here members live in a dense
/// list and a dictionary maps each member to its slot; removal moves the last member into the hole
/// (swap-with-last), so the list stays dense and <c>this[random.Next(Count)]</c> is uniform. Redis gets
/// the same property from its dict's random-bucket sampling.
/// </para>
/// <para>Enumeration order is insertion order, perturbed by removals: unspecified, as in Redis.</para>
/// </summary>
public sealed class IndexedSet : IReadOnlyCollection<byte[]>
{
    private readonly Dictionary<byte[], int> _slots;
    private readonly Dictionary<byte[], int>.AlternateLookup<ReadOnlySpan<byte>> _bySpan;
    private readonly List<byte[]> _items;

    public IndexedSet(int capacity = 0)
    {
        _slots = new Dictionary<byte[], int>(capacity, ByteArrayComparer.Instance);
        _bySpan = _slots.GetAlternateLookup<ReadOnlySpan<byte>>();
        _items = new List<byte[]>(capacity);
    }

    public int Count => _items.Count;

    /// <summary>Member at a dense position in [0, Count): the basis of uniform random picks.</summary>
    public byte[] this[int index] => _items[index];

    /// <summary>Adds <paramref name="member"/> (taking ownership of the array); false if already present.</summary>
    public bool Add(byte[] member)
    {
        if (!_slots.TryAdd(member, _items.Count)) return false;
        _items.Add(member);
        return true;
    }

    public bool Contains(ReadOnlySpan<byte> member) => _bySpan.ContainsKey(member);

    public bool Contains(byte[] member) => _slots.ContainsKey(member);

    public bool Remove(ReadOnlySpan<byte> member)
    {
        if (!_bySpan.Remove(member, out _, out int slot)) return false;
        Fill(slot);
        return true;
    }

    public bool Remove(byte[] member) => Remove(member.AsSpan());

    /// <summary>Removes and returns the member at <paramref name="index"/> (SPOP).</summary>
    public byte[] RemoveAt(int index)
    {
        var member = _items[index];
        _slots.Remove(member);
        Fill(index);
        return member;
    }

    // Move the last member into the freed slot so positions stay dense.
    private void Fill(int slot)
    {
        int last = _items.Count - 1;
        if (slot != last)
        {
            var moved = _items[last];
            _items[slot] = moved;
            _slots[moved] = slot;
        }

        _items.RemoveAt(last);
    }

    public byte[][] ToArray() => [.. _items];

    public List<byte[]>.Enumerator GetEnumerator() => _items.GetEnumerator();

    IEnumerator<byte[]> IEnumerable<byte[]>.GetEnumerator() => _items.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => _items.GetEnumerator();
}
