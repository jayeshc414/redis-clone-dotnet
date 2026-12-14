# M1 – RESP parser and writer (BenchmarkDotNet, ShortRun)

Machine: 4 vCPU Intel Xeon 2.30GHz cloud VM, .NET 10.0.16, Linux. ShortRun = 3 iterations, so treat the Error column seriously.

## Parser (after span fast path)

| Method                            | Mean      | Error      | StdDev    | Ratio | RatioSD | Allocated | Alloc Ratio |
|---------------------------------- |----------:|-----------:|----------:|------:|--------:|----------:|------------:|
| 'SET (1 segment)'                 |  78.31 ns | 113.084 ns |  6.198 ns |  1.00 |    0.10 |         - |          NA |
| 'SET (arg split across segments)' | 220.42 ns | 549.156 ns | 30.101 ns |  2.83 |    0.38 |         - |          NA |
| '100 pipelined GETs'              |  48.61 ns |   5.723 ns |  0.314 ns |  0.62 |    0.04 |         - |          NA |
| 'Inline SET'                      | 116.37 ns |  30.246 ns |  1.658 ns |  1.49 |    0.10 |         - |          NA |

Before the contiguous-span fast path (SequenceReader only) '100 pipelined GETs' measured 105 ns/command.

## Writer

| Method                | Mean      | Error     | StdDev    | Allocated |
|---------------------- |----------:|----------:|----------:|----------:|
| 'Bulk string 32B'     |  9.315 ns |  4.465 ns | 0.2447 ns |         - |
| 'Integer (cached)'    |  3.511 ns |  3.558 ns | 0.1950 ns |         - |
| 'Integer (formatted)' | 13.448 ns | 23.436 ns | 1.2846 ns |         - |
| Double                | 94.255 ns | 52.516 ns | 2.8786 ns |         - |
