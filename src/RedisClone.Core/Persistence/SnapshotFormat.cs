using System.Buffers.Binary;
using System.IO.Hashing;
using System.Text;
using RedisClone.Storage;

namespace RedisClone.Persistence;

/// <summary>
/// The ".rcdb" snapshot format (an RDB-like, self-describing binary dump).
/// <code>
/// "RCDB" version:u8
/// ( 0xFA aux-key aux-value                          metadata
/// | 0xFE db:varint                                  switch database
/// | [0xFC expires-at-ms:i64] type:u8 key value )*  one key
/// 0xFF crc64:u64le                                  CRC-64 of every preceding byte
/// </code>
/// Strings and lengths are LEB128 varints followed by bytes. The checksum catches torn writes and bit rot;
/// the atomic rename on save means readers never see a half-written file under the final name.
/// </summary>
public static class SnapshotFormat
{
    public static ReadOnlySpan<byte> Magic => "RCDB"u8;
    public const byte Version = 1;

    public const byte OpAux = 0xFA;
    public const byte OpSelectDb = 0xFE;
    public const byte OpExpireMs = 0xFC;
    public const byte OpEof = 0xFF;

    public const byte TypeStringRaw = 0;
    public const byte TypeStringInt = 1;
    public const byte TypeList = 2;
    public const byte TypeHash = 3;
    public const byte TypeSet = 4;
    public const byte TypeSortedSet = 5;
    public const byte TypeStream = 6;
}

/// <summary>Streams a <see cref="SnapshotCapture"/> to disk, computing the CRC as it goes.</summary>
public sealed class SnapshotWriter : IDisposable
{
    private readonly Stream _stream;
    private readonly Crc64 _crc = new();
    private readonly byte[] _buffer = new byte[64 * 1024];
    private int _pos;

    public SnapshotWriter(Stream stream) => _stream = stream;

    public long BytesWritten { get; private set; }

    public static void Write(Stream stream, SnapshotCapture capture, string serverVersion)
    {
        using var w = new SnapshotWriter(stream);
        w.WriteHeader(serverVersion, capture.CapturedAtMs);
        for (int db = 0; db < capture.Databases.Length; db++)
        {
            var entries = capture.Databases[db];
            if (entries.Count == 0) continue;
            w.WriteByte(SnapshotFormat.OpSelectDb);
            w.WriteVarint((ulong)db);
            foreach (var e in entries) w.WriteEntry(e);
        }

        w.Finish();
    }

    public void WriteHeader(string serverVersion, long ctimeMs)
    {
        WriteRaw(SnapshotFormat.Magic);
        WriteByte(SnapshotFormat.Version);
        WriteAux("redis-ver", serverVersion);
        WriteAux("ctime", (ctimeMs / 1000).ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    private void WriteAux(string key, string value)
    {
        WriteByte(SnapshotFormat.OpAux);
        WriteString(Encoding.UTF8.GetBytes(key));
        WriteString(Encoding.UTF8.GetBytes(value));
    }

    public void WriteEntry(in CapturedEntry e)
    {
        if (e.ExpiresAt > 0)
        {
            WriteByte(SnapshotFormat.OpExpireMs);
            WriteInt64(e.ExpiresAt);
        }

        switch (e.Type)
        {
            case RedisType.String when e.Value is null:
                WriteByte(SnapshotFormat.TypeStringInt);
                WriteString(e.Key);
                WriteVarint(ZigZag(e.Integer));
                break;
            case RedisType.String:
                WriteByte(SnapshotFormat.TypeStringRaw);
                WriteString(e.Key);
                WriteString((byte[])e.Value);
                break;
            case RedisType.List or RedisType.Set:
            {
                var items = (byte[][])e.Value!;
                WriteByte(e.Type == RedisType.List ? SnapshotFormat.TypeList : SnapshotFormat.TypeSet);
                WriteString(e.Key);
                WriteVarint((ulong)items.Length);
                foreach (var item in items) WriteString(item);
                break;
            }

            case RedisType.Hash:
                var pairs = (KeyValuePair<byte[], byte[]>[])e.Value!;
                WriteByte(SnapshotFormat.TypeHash);
                WriteString(e.Key);
                WriteVarint((ulong)pairs.Length);
                foreach (var kv in pairs)
                {
                    WriteString(kv.Key);
                    WriteString(kv.Value);
                }

                break;
            case RedisType.SortedSet:
                var scored = ((byte[] Member, double Score)[])e.Value!;
                WriteByte(SnapshotFormat.TypeSortedSet);
                WriteString(e.Key);
                WriteVarint((ulong)scored.Length);
                foreach (var (member, score) in scored)
                {
                    WriteString(member);
                    WriteInt64(BitConverter.DoubleToInt64Bits(score)); // exact, including ±inf
                }

                break;
            case RedisType.Stream:
                WriteByte(SnapshotFormat.TypeStream);
                WriteString(e.Key);
                WriteStream((RedisStream)e.Value!);
                break;
        }
    }

    /// <summary>
    /// entries (id, field/value pairs), then last-id, max-deleted-id, entries-added, then each group with its
    /// consumers and pending entries (owner by name): everything XINFO STREAM FULL can show.
    /// </summary>
    private void WriteStream(RedisStream s)
    {
        WriteVarint((ulong)s.Length);
        foreach (var entry in s.Log.All())
        {
            WriteId(entry.Id);
            WriteVarint((ulong)entry.Fields.Length);
            foreach (var f in entry.Fields) WriteString(f);
        }

        WriteId(s.LastId);
        WriteId(s.MaxDeletedId);
        WriteVarint((ulong)s.EntriesAdded);
        WriteVarint((ulong)s.Groups.Count);
        foreach (var g in s.Groups)
        {
            WriteString(g.Name);
            WriteId(g.LastDelivered);
            WriteVarint(ZigZag(g.EntriesRead));
            WriteVarint((ulong)g.Consumers.Count);
            foreach (var c in g.Consumers.Values)
            {
                WriteString(c.Name);
                WriteInt64(c.SeenTime);
                WriteInt64(c.ActiveTime);
            }

            WriteVarint((ulong)g.PendingOrder.Count);
            foreach (var id in g.PendingOrder)
            {
                var p = g.Pending[id];
                WriteId(id);
                WriteString(p.Owner?.Name ?? []);
                WriteInt64(p.DeliveryTime);
                WriteVarint((ulong)p.DeliveryCount);
            }
        }
    }

    private void WriteId(StreamId id)
    {
        WriteVarint(id.Ms);
        WriteVarint(id.Seq);
    }

    public void Finish()
    {
        WriteByte(SnapshotFormat.OpEof);
        FlushBuffer();
        Span<byte> crc = stackalloc byte[8];
        BinaryPrimitives.WriteUInt64LittleEndian(crc, _crc.GetCurrentHashAsUInt64());
        _stream.Write(crc);
        BytesWritten += 8;
        _stream.Flush();
    }

    private static ulong ZigZag(long v) => (ulong)((v << 1) ^ (v >> 63));

    private void WriteString(ReadOnlySpan<byte> s)
    {
        WriteVarint((ulong)s.Length);
        WriteRaw(s);
    }

    private void WriteVarint(ulong v)
    {
        Ensure(10);
        while (v >= 0x80)
        {
            _buffer[_pos++] = (byte)(v | 0x80);
            v >>= 7;
        }

        _buffer[_pos++] = (byte)v;
    }

    private void WriteInt64(long v)
    {
        Ensure(8);
        BinaryPrimitives.WriteInt64LittleEndian(_buffer.AsSpan(_pos), v);
        _pos += 8;
    }

    private void WriteByte(byte b)
    {
        Ensure(1);
        _buffer[_pos++] = b;
    }

    private void WriteRaw(ReadOnlySpan<byte> data)
    {
        if (data.Length > _buffer.Length)
        {
            FlushBuffer();
            _crc.Append(data);
            _stream.Write(data);
            BytesWritten += data.Length;
            return;
        }

        Ensure(data.Length);
        data.CopyTo(_buffer.AsSpan(_pos));
        _pos += data.Length;
    }

    private void Ensure(int n)
    {
        if (_buffer.Length - _pos < n) FlushBuffer();
    }

    private void FlushBuffer()
    {
        if (_pos == 0) return;
        var span = _buffer.AsSpan(0, _pos);
        _crc.Append(span);
        _stream.Write(span);
        BytesWritten += _pos;
        _pos = 0;
    }

    public void Dispose() => FlushBuffer();
}

public sealed class SnapshotFormatException(string message) : Exception(message);

/// <summary>Reads a snapshot and inserts it into databases; validates the trailing CRC.</summary>
public sealed class SnapshotReader
{
    private readonly Stream _stream;
    private readonly Crc64 _crc = new();
    private readonly byte[] _buffer = new byte[64 * 1024];
    private int _pos;
    private int _len;

    private SnapshotReader(Stream stream) => _stream = stream;

    public sealed record LoadResult(long Keys, long ExpiredSkipped, Dictionary<string, string> Aux);

    /// <param name="resolve">Maps (db, key) to the database that owns it (the shard, once sharded).</param>
    public static LoadResult Load(Stream stream, Func<int, byte[], Database> resolve, long nowMs)
    {
        var r = new SnapshotReader(stream);
        if (!r.ReadRaw(4).AsSpan().SequenceEqual(SnapshotFormat.Magic)) throw new SnapshotFormatException("not a snapshot file (bad magic)");
        byte version = r.ReadByte();
        if (version != SnapshotFormat.Version) throw new SnapshotFormatException($"unsupported snapshot version {version}");

        var aux = new Dictionary<string, string>();
        long keys = 0, skipped = 0;
        int db = 0;
        long expiresAt = 0;
        while (true)
        {
            byte op = r.ReadByte();
            switch (op)
            {
                case SnapshotFormat.OpAux:
                    aux[Encoding.UTF8.GetString(r.ReadString())] = Encoding.UTF8.GetString(r.ReadString());
                    continue;
                case SnapshotFormat.OpSelectDb:
                    db = checked((int)r.ReadVarint());
                    continue;
                case SnapshotFormat.OpExpireMs:
                    expiresAt = r.ReadInt64();
                    continue;
                case SnapshotFormat.OpEof:
                    r.VerifyChecksum();
                    return new LoadResult(keys, skipped, aux);
            }

            var key = r.ReadString();
            var value = r.ReadValue(op);
            if (expiresAt > 0 && expiresAt <= nowMs)
            {
                skipped++; // a primary drops keys that expired while it was down
            }
            else
            {
                var target = resolve(db, key);
                if (target.Peek(key) is not null) throw new SnapshotFormatException($"duplicate key '{Encoding.UTF8.GetString(key)}' in db {db}");
                var entry = target.Add(key, value);
                if (expiresAt > 0) target.SetExpiry(entry, expiresAt);
                keys++;
            }

            expiresAt = 0;
        }
    }

    private RedisObject ReadValue(byte type)
    {
        switch (type)
        {
            case SnapshotFormat.TypeStringRaw:
                return new RedisString(ReadString());
            case SnapshotFormat.TypeStringInt:
            {
                ulong z = ReadVarint();
                return new RedisString((long)(z >> 1) ^ -(long)(z & 1));
            }

            case SnapshotFormat.TypeList:
            {
                var l = new RedisList();
                for (ulong n = ReadVarint(); n > 0; n--) l.Items.PushBack(ReadString());
                return l;
            }

            case SnapshotFormat.TypeSet:
            {
                var s = new RedisSet();
                for (ulong n = ReadVarint(); n > 0; n--) s.Members.Add(ReadString());
                return s;
            }

            case SnapshotFormat.TypeHash:
            {
                var h = new RedisHash();
                for (ulong n = ReadVarint(); n > 0; n--) h.Fields[ReadString()] = ReadString();
                return h;
            }

            case SnapshotFormat.TypeSortedSet:
            {
                var z = new RedisSortedSet();
                for (ulong n = ReadVarint(); n > 0; n--)
                {
                    var member = ReadString();
                    z.Set(member, BitConverter.Int64BitsToDouble(ReadInt64()));
                }

                return z;
            }

            case SnapshotFormat.TypeStream:
                return ReadStream();

            default:
                throw new SnapshotFormatException($"unknown value type 0x{type:x2}");
        }
    }

    private RedisStream ReadStream()
    {
        var s = new RedisStream();
        for (ulong n = ReadVarint(); n > 0; n--)
        {
            var id = ReadId();
            var fields = new byte[ReadVarint()][];
            for (int i = 0; i < fields.Length; i++) fields[i] = ReadString();
            s.Log.Append(new StreamEntry(id, fields));
        }

        s.LastId = ReadId();
        s.MaxDeletedId = ReadId();
        s.EntriesAdded = (long)ReadVarint();
        for (ulong groups = ReadVarint(); groups > 0; groups--)
        {
            var name = ReadString();
            var last = ReadId();
            ulong z = ReadVarint();
            var g = new ConsumerGroup(name, last, (long)(z >> 1) ^ -(long)(z & 1));
            for (ulong n = ReadVarint(); n > 0; n--)
            {
                var cname = ReadString();
                long seen = ReadInt64();
                g.Consumers[cname] = new StreamConsumer(cname, seen) { ActiveTime = ReadInt64() };
            }

            for (ulong n = ReadVarint(); n > 0; n--)
            {
                var id = ReadId();
                var owner = ReadString();
                long time = ReadInt64();
                long count = (long)ReadVarint();
                g.AddPending(new PendingEntry(id, g.Consumers.GetValueOrDefault(owner), time, count));
            }

            s.Groups.Add(g);
        }

        return s;
    }

    private StreamId ReadId()
    {
        ulong ms = ReadVarint();
        return new StreamId(ms, ReadVarint());
    }

    private void VerifyChecksum()
    {
        ulong expected = _crc.GetCurrentHashAsUInt64();
        var tail = new byte[8];
        int got = 0;
        // The checksum itself is not part of the checksummed data: read it without updating the CRC.
        while (got < 8)
        {
            if (_pos == _len && !Fill()) throw new SnapshotFormatException("truncated snapshot (missing checksum)");
            int n = Math.Min(8 - got, _len - _pos);
            _buffer.AsSpan(_pos, n).CopyTo(tail.AsSpan(got));
            _pos += n;
            got += n;
        }

        if (BinaryPrimitives.ReadUInt64LittleEndian(tail) != expected) throw new SnapshotFormatException("snapshot checksum mismatch");
    }

    // ---- primitive reads; CRC is updated on consumption so it covers exactly the bytes before the checksum ----

    private bool Fill()
    {
        int remaining = _len - _pos;
        if (remaining > 0) _buffer.AsSpan(_pos, remaining).CopyTo(_buffer);
        _len = remaining;
        _pos = 0;
        int n = _stream.Read(_buffer, _len, _buffer.Length - _len);
        _len += n;
        return n > 0;
    }

    private byte ReadByte()
    {
        if (_pos == _len && !Fill()) throw new SnapshotFormatException("truncated snapshot");
        byte b = _buffer[_pos++];
        _crc.Append([b]);
        return b;
    }

    private ulong ReadVarint()
    {
        ulong result = 0;
        for (int shift = 0; shift < 64; shift += 7)
        {
            byte b = ReadByte();
            result |= (ulong)(b & 0x7F) << shift;
            if (b < 0x80) return result;
        }

        throw new SnapshotFormatException("varint too long");
    }

    private long ReadInt64() => BinaryPrimitives.ReadInt64LittleEndian(ReadRaw(8));

    private byte[] ReadString()
    {
        ulong len = ReadVarint();
        if (len > (ulong)Protocol.RespLimits.MaxBulkLength) throw new SnapshotFormatException("string too long");
        return ReadRaw((int)len);
    }

    private byte[] ReadRaw(int count)
    {
        var result = new byte[count];
        int copied = 0;
        while (copied < count)
        {
            if (_pos == _len && !Fill()) throw new SnapshotFormatException("truncated snapshot");
            int n = Math.Min(count - copied, _len - _pos);
            _buffer.AsSpan(_pos, n).CopyTo(result.AsSpan(copied));
            _pos += n;
            copied += n;
        }

        _crc.Append(result);
        return result;
    }
}
