using System.Buffers;
using System.Buffers.Text;
using Microsoft.Win32.SafeHandles;
using RedisClone.Buffers;
using RedisClone.Server;

namespace RedisClone.Persistence;

/// <summary>
/// Appends propagated write commands, as RESP, to the current INCR file.
/// <para>Threading: <see cref="Propagate"/> and <see cref="FlushBatch"/> run on the executor thread.
/// Commands accumulate in memory during a batch and hit the file once per batch, before any reply of
/// that batch is sent (Redis does the same in beforeSleep). With <c>appendfsync always</c> the fsync
/// happens there too, so an acknowledged write is on disk. With <c>everysec</c> a background thread
/// fsyncs once a second, so a crash loses at most ~1 s of acknowledged writes.</para>
/// </summary>
public sealed class AofWriter : ICommandPropagator, IDisposable
{
    private readonly PooledBufferWriter _buffer = new(64 * 1024, 4 * 1024 * 1024);
    private readonly Func<AppendFsync> _policy;
    private readonly object _handleLock = new();
    private readonly object _bufferLock = new(); // shards propagate from their own threads
    private readonly Thread _syncThread;
    private readonly ManualResetEventSlim _stop = new();
    private SafeFileHandle _handle;
    private long _offset;
    private int _selectedDb = -1;
    private int _needsSync;
    private bool _disposed;

    public AofWriter(string path, Func<AppendFsync> policy)
    {
        _policy = policy;
        (_handle, _offset) = Open(path);
        Path = path;
        _syncThread = new Thread(SyncLoop) { IsBackground = true, Name = "aof-fsync" };
        _syncThread.Start();
    }

    public string Path { get; private set; }

    /// <summary>Bytes in the current INCR file.</summary>
    public long Size => Interlocked.Read(ref _offset);

    /// <summary>Set when the last write failed; Redis then refuses writes (MISCONF) until a write succeeds.</summary>
    public string? LastError { get; private set; }

    public long FsyncCount { get; private set; }

    public bool WantsGroupCommit => _policy() == AppendFsync.Always;

    private static (SafeFileHandle, long) Open(string path)
    {
        var h = File.OpenHandle(path, FileMode.OpenOrCreate, FileAccess.Write, FileShare.Read);
        return (h, RandomAccess.GetLength(h));
    }

    public void Propagate(int db, ReadOnlySpan<ReadOnlyMemory<byte>> args)
    {
        lock (_bufferLock) PropagateLocked(db, args);
    }

    private void PropagateLocked(int db, ReadOnlySpan<ReadOnlyMemory<byte>> args)
    {
        if (db != _selectedDb)
        {
            Span<byte> num = stackalloc byte[11];
            Utf8Formatter.TryFormat(db, num, out int n);
            WriteCommand(["SELECT"u8.ToArray(), num[..n].ToArray()]);
            _selectedDb = db;
        }

        WriteCommand(args);
    }

    private void WriteCommand(ReadOnlySpan<ReadOnlyMemory<byte>> args)
    {
        WriteHeader((byte)'*', args.Length);
        foreach (var a in args)
        {
            WriteHeader((byte)'$', a.Length);
            _buffer.Write(a.Span);
            _buffer.Write("\r\n"u8);
        }
    }

    private void WriteHeader(byte prefix, int n)
    {
        var span = _buffer.GetSpan(16);
        span[0] = prefix;
        Utf8Formatter.TryFormat(n, span[1..], out int len);
        span[len + 1] = (byte)'\r';
        span[len + 2] = (byte)'\n';
        _buffer.Advance(len + 3);
    }

    /// <summary>Writes the batch's commands to the file (and fsyncs under <c>always</c>).</summary>
    public void FlushBatch()
    {
        lock (_bufferLock) FlushLocked();
    }

    private void FlushLocked()
    {
        if (_buffer.WrittenCount == 0) return;
        try
        {
            lock (_handleLock)
            {
                RandomAccess.Write(_handle, _buffer.WrittenSpan, _offset);
                Interlocked.Add(ref _offset, _buffer.WrittenCount);
                if (_policy() == AppendFsync.Always)
                {
                    RandomAccess.FlushToDisk(_handle);
                    FsyncCount++;
                }
                else
                {
                    Volatile.Write(ref _needsSync, 1);
                }
            }

            _buffer.Reset();
            LastError = null;
        }
        catch (IOException ex)
        {
            // Keep the buffer and retry on the next batch. A partial write may have reached the file:
            // cut it back so the file never ends in half a command written by us.
            LastError = ex.Message;
            try { lock (_handleLock) RandomAccess.SetLength(_handle, _offset); } catch (IOException) { }
        }
    }

    /// <summary>Starts appending to a new INCR file (rewrite start). The old file is fsynced and closed.</summary>
    public void SwitchTo(string path)
    {
        Monitor.Enter(_bufferLock);
        try
        {
            SwitchLocked(path);
        }
        finally
        {
            Monitor.Exit(_bufferLock);
        }
    }

    private void SwitchLocked(string path)
    {
        FlushLocked();
        var (h, off) = Open(path);
        SafeFileHandle old;
        lock (_handleLock)
        {
            old = _handle;
            _handle = h;
            Interlocked.Exchange(ref _offset, off);
            Path = path;
        }

        _selectedDb = -1; // a new file must re-establish the database
        RandomAccess.FlushToDisk(old);
        old.Dispose();
    }

    private void SyncLoop()
    {
        while (!_stop.Wait(TimeSpan.FromSeconds(1)))
        {
            if (_policy() != AppendFsync.EverySec || Interlocked.Exchange(ref _needsSync, 0) == 0) continue;
            SafeFileHandle h;
            lock (_handleLock) h = _handle;
            try
            {
                // Outside the lock: an fsync can take a long time on a busy disk and must not block appends.
                // SafeHandle ref-counting keeps the descriptor alive even if SwitchTo disposes it meanwhile.
                RandomAccess.FlushToDisk(h);
                FsyncCount++;
            }
            catch (ObjectDisposedException) { } // switched: SwitchTo already fsynced the old file
            catch (IOException ex) { LastError = ex.Message; }
        }
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        FlushBatch();
        _stop.Set();
        _syncThread.Join();
        lock (_handleLock)
        {
            RandomAccess.FlushToDisk(_handle);
            _handle.Dispose();
        }

        _buffer.Dispose();
        _stop.Dispose();
    }
}
