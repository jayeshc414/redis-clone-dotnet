using System.Buffers;
using RedisClone.Commands;
using RedisClone.Protocol;
using RedisClone.Server;

namespace RedisClone.Persistence;

public sealed class AofFormatException(string message) : Exception(message);

/// <summary>Replays an INCR file by feeding its commands through the normal execution path.</summary>
public static class AofLoader
{
    public sealed record Result(long Commands, long ValidBytes, bool Truncated);

    /// <param name="execute">Runs one command as the loader client (MULTI/EXEC queueing works as for any client).</param>
    /// <param name="allowTruncatedTail">Only for the last file: an incomplete final command (crash mid-write) is cut off.</param>
    public static Result Replay(string path, ClientSession client, Action<ClientSession, ReadOnlySpan<ReadOnlyMemory<byte>>> execute, bool allowTruncatedTail)
    {
        using var fs = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 1, FileOptions.SequentialScan);
        var buffer = new byte[256 * 1024];
        int filled = 0;
        long bufferStart = 0;     // file offset of buffer[0]
        long validEnd = 0;        // file offset just after the last applied command
        long multiStart = -1;     // offset of an open MULTI (an incomplete transaction is discarded as a unit)
        long commands = 0;
        using var batch = new RequestBatch();
        bool eof = false;

        while (true)
        {
            var seq = new ReadOnlySequence<byte>(buffer, 0, filled);
            while (!seq.IsEmpty)
            {
                long cmdStart = bufferStart + (filled - seq.Length);
                batch.Reset();
                var status = CommandParser.TryParse(ref seq, batch, out var error);
                if (status == ParseStatus.Incomplete) break;
                if (status == ParseStatus.Error) throw new AofFormatException($"{System.IO.Path.GetFileName(path)}: bad format at offset {cmdStart}: {error}");
                if (batch.Count == 0) continue; // blank line

                var args = batch[0];
                if (Args.Is(args[0], "MULTI"u8)) multiStart = cmdStart;
                execute(client, args);
                if (Args.Is(args[0], "EXEC"u8)) multiStart = -1;
                commands++;
                validEnd = bufferStart + (filled - seq.Length);
                lock (client.OutputLock) client.Output.Reset(); // nobody reads the loader's replies
            }

            int remaining = (int)seq.Length;
            if (eof)
            {
                if (remaining == 0 && multiStart < 0) return new Result(commands, validEnd, false);
                if (!allowTruncatedTail)
                {
                    throw new AofFormatException($"{System.IO.Path.GetFileName(path)}: unexpected end of file at offset {validEnd} (set aof-load-truncated yes to recover)");
                }

                if (multiStart >= 0)
                {
                    execute(client, [System.Text.Encoding.ASCII.GetBytes("DISCARD")]);
                    lock (client.OutputLock) client.Output.Reset();
                    validEnd = multiStart;
                }

                return new Result(commands, validEnd, true);
            }

            // Keep the unparsed tail and read more (grow if one command is bigger than the buffer).
            Buffer.BlockCopy(buffer, filled - remaining, buffer, 0, remaining);
            bufferStart += filled - remaining;
            filled = remaining;
            if (filled == buffer.Length) Array.Resize(ref buffer, buffer.Length * 2);
            int n = fs.Read(buffer, filled, buffer.Length - filled);
            if (n == 0) eof = true;
            filled += n;
        }
    }
}
