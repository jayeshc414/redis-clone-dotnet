namespace RedisClone.Storage;

/// <summary>
/// Glob matching with Redis' <c>stringmatchlen</c> semantics (KEYS, SCAN MATCH, PSUBSCRIBE):
/// <c>*</c>, <c>?</c>, <c>[abc]</c>, <c>[^a]</c>, <c>[a-z]</c> and <c>\x</c> escapes.
/// </summary>
public static class GlobMatcher
{
    public static bool IsMatch(ReadOnlySpan<byte> pattern, ReadOnlySpan<byte> text, bool ignoreCase = false)
    {
        int budget = 1_000_000; // bounds pathological patterns like "*a*a*a*...b" (ReDoS)
        return Match(pattern, text, ignoreCase, ref budget);
    }

    private static bool Match(ReadOnlySpan<byte> p, ReadOnlySpan<byte> s, bool nocase, ref int budget)
    {
        int pi = 0, si = 0;
        if (s.Length == 0)
        {
            while (pi < p.Length && p[pi] == (byte)'*') pi++;
            return pi == p.Length;
        }

        while (pi < p.Length && si < s.Length)
        {
            if (--budget < 0) return false;
            switch (p[pi])
            {
                case (byte)'*':
                    while (pi + 1 < p.Length && p[pi + 1] == (byte)'*') pi++;
                    if (pi + 1 == p.Length) return true;
                    for (int k = si; k < s.Length; k++)
                    {
                        if (Match(p[(pi + 1)..], s[k..], nocase, ref budget)) return true;
                        if (budget < 0) return false;
                    }

                    return false;

                case (byte)'?':
                    si++;
                    break;

                case (byte)'[':
                {
                    pi++;
                    bool not = pi < p.Length && p[pi] == (byte)'^';
                    if (not) pi++;
                    bool match = false;
                    while (true)
                    {
                        if (pi < p.Length && p[pi] == (byte)'\\' && p.Length - pi >= 2)
                        {
                            pi++;
                            if (p[pi] == s[si]) match = true;
                        }
                        else if (pi >= p.Length)
                        {
                            pi--; // unterminated class: step back so the outer increment ends the pattern
                            break;
                        }
                        else if (p[pi] == (byte)']')
                        {
                            break;
                        }
                        else if (p.Length - pi >= 3 && p[pi + 1] == (byte)'-')
                        {
                            byte start = p[pi], end = p[pi + 2], c = s[si];
                            if (start > end) (start, end) = (end, start);
                            if (nocase)
                            {
                                start = Lower(start);
                                end = Lower(end);
                                c = Lower(c);
                            }

                            pi += 2;
                            if (c >= start && c <= end) match = true;
                        }
                        else if (Eq(p[pi], s[si], nocase))
                        {
                            match = true;
                        }

                        pi++;
                    }

                    if (not) match = !match;
                    if (!match) return false;
                    si++;
                    break;
                }

                case (byte)'\\':
                    if (p.Length - pi >= 2) pi++;
                    if (!Eq(p[pi], s[si], nocase)) return false;
                    si++;
                    break;

                default:
                    if (!Eq(p[pi], s[si], nocase)) return false;
                    si++;
                    break;
            }

            pi++;
            if (si == s.Length)
            {
                while (pi < p.Length && p[pi] == (byte)'*') pi++;
                break;
            }
        }

        return pi == p.Length && si == s.Length;
    }

    private static bool Eq(byte a, byte b, bool nocase) => nocase ? Lower(a) == Lower(b) : a == b;

    private static byte Lower(byte b) => (uint)(b - 'A') <= 'Z' - 'A' ? (byte)(b | 0x20) : b;
}
