using System.Globalization;
using System.Text;
using RedisClone.Protocol;

namespace RedisClone.Dashboard.Services;

/// <summary>Splits a console line the way redis-cli does: spaces separate, quotes group, escapes in double quotes.</summary>
public static class CommandLine
{
    /// <summary>Commands that would take over the console connection or never return a single reply.</summary>
    public static readonly HashSet<string> Unsupported = new(StringComparer.OrdinalIgnoreCase)
    {
        "SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "MONITOR", "SYNC", "PSYNC", "HELLO", "CLIENT REPLY",
    };

    public static bool TrySplit(string line, out List<string> args, out string? error)
    {
        args = [];
        error = null;
        var current = new StringBuilder();
        bool inToken = false;
        int i = 0;
        while (i < line.Length)
        {
            char c = line[i];
            if (char.IsWhiteSpace(c))
            {
                if (inToken) args.Add(current.ToString());
                current.Clear();
                inToken = false;
                i++;
                continue;
            }

            if (c is '"' or '\'')
            {
                char quote = c;
                inToken = true;
                i++;
                bool closed = false;
                while (i < line.Length)
                {
                    c = line[i];
                    if (c == quote)
                    {
                        closed = true;
                        i++;
                        break;
                    }

                    if (c == '\\' && i + 1 < line.Length && (quote == '"' || line[i + 1] == '\''))
                    {
                        char n = line[i + 1];
                        if (quote == '"' && n == 'x' && i + 3 < line.Length &&
                            byte.TryParse(line.AsSpan(i + 2, 2), NumberStyles.HexNumber, CultureInfo.InvariantCulture, out var b))
                        {
                            current.Append((char)b);
                            i += 4;
                            continue;
                        }

                        current.Append(quote == '\'' ? n : n switch { 'n' => '\n', 'r' => '\r', 't' => '\t', 'b' => '\b', 'a' => '\a', _ => n });
                        i += 2;
                        continue;
                    }

                    current.Append(c);
                    i++;
                }

                if (!closed)
                {
                    error = "Invalid argument(s): unbalanced quotes";
                    return false;
                }

                if (i < line.Length && !char.IsWhiteSpace(line[i]))
                {
                    error = "Invalid argument(s): closing quote must be followed by a space";
                    return false;
                }

                continue;
            }

            inToken = true;
            current.Append(c);
            i++;
        }

        if (inToken) args.Add(current.ToString());
        return true;
    }

    /// <summary>Returns why a command cannot run in the console, or null when it can.</summary>
    public static string? Rejection(IReadOnlyList<string> args)
    {
        if (args.Count == 0) return null;
        var name = args[0];
        if (Unsupported.Contains(name) || (args.Count > 1 && Unsupported.Contains(name + " " + args[1])))
            return $"{name.ToUpperInvariant()} is not supported in the dashboard console: use redis-cli for streaming commands";
        return null;
    }
}

/// <summary>Formats replies like redis-cli: (integer) 1, "text", 1) nested arrays, (nil), (error) ...</summary>
public static class ReplyFormatter
{
    public static string Format(RespValue value)
    {
        var sb = new StringBuilder();
        Append(sb, value, 0);
        return sb.ToString();
    }

    private static void Append(StringBuilder sb, RespValue v, int indent)
    {
        switch (v.Type)
        {
            case RespPrefix.SimpleString:
                sb.Append(v.AsString());
                break;
            case RespPrefix.Error:
            case RespPrefix.BlobError:
                sb.Append("(error) ").Append(v.AsString());
                break;
            case RespPrefix.Integer:
                sb.Append("(integer) ").Append(v.Integer.ToString(CultureInfo.InvariantCulture));
                break;
            case RespPrefix.Double:
                sb.Append("(double) ").Append(v.Double.ToString("R", CultureInfo.InvariantCulture));
                break;
            case RespPrefix.Boolean:
                sb.Append(v.Boolean ? "(true)" : "(false)");
                break;
            case RespPrefix.Null:
                sb.Append("(nil)");
                break;
            case RespPrefix.BulkString:
            case RespPrefix.VerbatimString:
            case RespPrefix.BigNumber:
                if (v.Bytes is null) sb.Append("(nil)");
                else if (v.Type == RespPrefix.VerbatimString || (v.Bytes.Length > 64 && v.Bytes.Contains((byte)'\n'))) sb.Append(Strip(v.AsString()!));
                else Quote(sb, v.Bytes);
                break;
            case RespPrefix.Array:
            case RespPrefix.Set:
            case RespPrefix.Push:
            case RespPrefix.Map:
                if (v.Items is null)
                {
                    sb.Append("(nil)");
                    break;
                }

                if (v.Items.Length == 0)
                {
                    sb.Append("(empty array)");
                    break;
                }

                int width = v.Items.Length.ToString(CultureInfo.InvariantCulture).Length;
                for (int i = 0; i < v.Items.Length; i++)
                {
                    if (i > 0) sb.Append('\n').Append(' ', indent);
                    var label = (i + 1).ToString(CultureInfo.InvariantCulture).PadLeft(width) + ") ";
                    sb.Append(label);
                    Append(sb, v.Items[i], indent + label.Length);
                }

                break;
            default:
                sb.Append(v.ToString());
                break;
        }
    }

    /// <summary>RESP3 verbatim text carries a "txt:" format prefix.</summary>
    private static string Strip(string s) => s.Length > 4 && s[3] == ':' ? s[4..] : s;

    /// <summary>Quotes a bulk string, escaping control and non-ASCII bytes as \xHH (like redis-cli).</summary>
    private static void Quote(StringBuilder sb, byte[] bytes)
    {
        sb.Append('"');
        foreach (var b in bytes)
        {
            switch (b)
            {
                case (byte)'"': sb.Append("\\\""); break;
                case (byte)'\\': sb.Append("\\\\"); break;
                case (byte)'\n': sb.Append("\\n"); break;
                case (byte)'\r': sb.Append("\\r"); break;
                case (byte)'\t': sb.Append("\\t"); break;
                default:
                    if (b is < 0x20 or >= 0x7f) sb.Append("\\x").Append(b.ToString("x2", CultureInfo.InvariantCulture));
                    else sb.Append((char)b);
                    break;
            }
        }

        sb.Append('"');
    }
}
