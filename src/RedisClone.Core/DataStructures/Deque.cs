using System.Runtime.CompilerServices;

namespace RedisClone.DataStructures;

/// <summary>
/// Growable ring buffer: O(1) push/pop at both ends and O(1) random access.
/// <para>
/// Chosen over <see cref="LinkedList{T}"/> for lists: one contiguous array instead of a 48-byte node
/// per element, cache-friendly iteration for LRANGE, and LINDEX in O(1) instead of O(n). Redis'
/// quicklist (linked list of packed arrays) attacks the same problems; middle inserts/removals here are
/// O(n) memmoves, which are fast for the sizes lists usually have.
/// </para>
/// </summary>
public sealed class Deque<T>
{
    private T[] _items;
    private int _head; // index of the first element
    private int _count;

    public Deque(int capacity = 4) => _items = new T[Math.Max(1, capacity)];

    public int Count => _count;

    public T this[int index]
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if ((uint)index >= (uint)_count) throw new ArgumentOutOfRangeException(nameof(index));
            return _items[Physical(index)];
        }
        set
        {
            if ((uint)index >= (uint)_count) throw new ArgumentOutOfRangeException(nameof(index));
            _items[Physical(index)] = value;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int Physical(int index)
    {
        int i = _head + index;
        return i >= _items.Length ? i - _items.Length : i;
    }

    public void PushFront(T item)
    {
        if (_count == _items.Length) Grow();
        _head = _head == 0 ? _items.Length - 1 : _head - 1;
        _items[_head] = item;
        _count++;
    }

    public void PushBack(T item)
    {
        if (_count == _items.Length) Grow();
        _items[Physical(_count)] = item;
        _count++;
    }

    public T PopFront()
    {
        if (_count == 0) throw new InvalidOperationException("empty");
        var item = _items[_head];
        _items[_head] = default!; // let the GC reclaim it
        _head = _head + 1 == _items.Length ? 0 : _head + 1;
        _count--;
        ShrinkIfSparse();
        return item;
    }

    public T PopBack()
    {
        if (_count == 0) throw new InvalidOperationException("empty");
        int tail = Physical(_count - 1);
        var item = _items[tail];
        _items[tail] = default!;
        _count--;
        ShrinkIfSparse();
        return item;
    }

    /// <summary>Inserts before position <paramref name="index"/> (0..Count), shifting the shorter side.</summary>
    public void Insert(int index, T item)
    {
        if ((uint)index > (uint)_count) throw new ArgumentOutOfRangeException(nameof(index));
        if (index == 0) { PushFront(item); return; }
        if (index == _count) { PushBack(item); return; }
        if (_count == _items.Length) Grow();
        if (index < _count / 2)
        {
            PushFront(this[0]);
            for (int i = 1; i < index; i++) this[i] = this[i + 1];
            this[index] = item;
        }
        else
        {
            PushBack(this[_count - 1]);
            for (int i = _count - 2; i > index; i--) this[i] = this[i - 1];
            this[index] = item;
        }
    }

    public void RemoveAt(int index)
    {
        if ((uint)index >= (uint)_count) throw new ArgumentOutOfRangeException(nameof(index));
        if (index < _count / 2)
        {
            for (int i = index; i > 0; i--) this[i] = this[i - 1];
            PopFront();
        }
        else
        {
            for (int i = index; i < _count - 1; i++) this[i] = this[i + 1];
            PopBack();
        }
    }

    /// <summary>Keeps only [start, end] (inclusive), used by LTRIM.</summary>
    public void Trim(int start, int end)
    {
        if (start > end || start >= _count)
        {
            Clear();
            return;
        }

        int keep = end - start + 1;
        var next = new T[Math.Max(4, keep)];
        for (int i = 0; i < keep; i++) next[i] = this[start + i];
        _items = next;
        _head = 0;
        _count = keep;
    }

    public void Clear()
    {
        _items = new T[4];
        _head = 0;
        _count = 0;
    }

    private void Grow() => Resize(_items.Length * 2);

    private void ShrinkIfSparse()
    {
        if (_items.Length > 64 && _count < _items.Length / 4) Resize(_items.Length / 2);
    }

    private void Resize(int size)
    {
        var next = new T[size];
        if (_count > 0)
        {
            int first = Math.Min(_count, _items.Length - _head);
            Array.Copy(_items, _head, next, 0, first);
            Array.Copy(_items, 0, next, first, _count - first);
        }

        _items = next;
        _head = 0;
    }

    public IEnumerable<T> Enumerate()
    {
        for (int i = 0; i < _count; i++) yield return this[i];
    }
}
