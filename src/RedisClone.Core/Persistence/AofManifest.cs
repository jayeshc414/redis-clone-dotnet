using System.Globalization;
using System.Text;

namespace RedisClone.Persistence;

/// <summary>
/// Redis 7 multi-part AOF: a manifest names one BASE file (a snapshot) and the INCR files of commands
/// appended after it. Rewriting never edits a file in place: it opens a new INCR, writes a new BASE
/// in the background, then atomically swaps the manifest. Format (same as Redis):
/// <c>file appendonly.aof.3.base.rcdb seq 3 type b</c>.
/// </summary>
public sealed class AofManifest
{
    public sealed record FileEntry(string Name, long Seq, char Type);

    public FileEntry? Base { get; set; }

    public List<FileEntry> Incrs { get; } = [];

    public long LastIncrSeq => Incrs.Count == 0 ? 0 : Incrs[^1].Seq;

    public static string ManifestName(string prefix) => $"{prefix}.manifest";

    public static string BaseName(string prefix, long seq) => $"{prefix}.{seq}.base.rcdb";

    public static string IncrName(string prefix, long seq) => $"{prefix}.{seq}.incr.aof";

    public AofManifest Clone()
    {
        var m = new AofManifest { Base = Base };
        m.Incrs.AddRange(Incrs);
        return m;
    }

    public static AofManifest Parse(string text)
    {
        var m = new AofManifest();
        foreach (var raw in text.Split('\n'))
        {
            var line = raw.Trim();
            if (line.Length == 0 || line[0] == '#') continue;
            var parts = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
            string? name = null;
            long seq = -1;
            char type = '\0';
            for (int i = 0; i + 1 < parts.Length; i += 2)
            {
                switch (parts[i])
                {
                    case "file": name = parts[i + 1]; break;
                    case "seq": seq = long.Parse(parts[i + 1], CultureInfo.InvariantCulture); break;
                    case "type": type = parts[i + 1][0]; break;
                }
            }

            if (name is null || seq < 0 || name.Contains('/') || name.Contains('\\')) throw new FormatException($"invalid manifest line: {line}");
            var entry = new FileEntry(name, seq, type);
            switch (type)
            {
                case 'b':
                    if (m.Base is not null) throw new FormatException("manifest has two base files");
                    m.Base = entry;
                    break;
                case 'i':
                    if (m.Incrs.Count > 0 && seq <= m.Incrs[^1].Seq) throw new FormatException("incr files out of order");
                    m.Incrs.Add(entry);
                    break;
                case 'h':
                    break; // history: a leftover from an interrupted cleanup, safe to ignore
                default:
                    throw new FormatException($"unknown manifest file type '{type}'");
            }
        }

        return m;
    }

    public override string ToString()
    {
        var sb = new StringBuilder();
        if (Base is { } b) sb.Append(CultureInfo.InvariantCulture, $"file {b.Name} seq {b.Seq} type b\n");
        foreach (var i in Incrs) sb.Append(CultureInfo.InvariantCulture, $"file {i.Name} seq {i.Seq} type i\n");
        return sb.ToString();
    }

    public void Save(string dir, string prefix) =>
        DurableFile.WriteAtomic(Path.Combine(dir, ManifestName(prefix)), s => s.Write(Encoding.ASCII.GetBytes(ToString())));
}
