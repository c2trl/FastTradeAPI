```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.8655/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i7-13700 2.10GHz, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.301
  [Host]     : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3
  DefaultJob : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3


```
| Method                          | Mean     | Error     | StdDev    | Ratio | RatioSD | Gen0   | Allocated | Alloc Ratio |
|-------------------------------- |---------:|----------:|----------:|------:|--------:|-------:|----------:|------------:|
| ProductionStore_RingBatchCommit | 5.258 ns | 0.0981 ns | 0.0964 ns |  1.00 |    0.03 | 0.0000 |       1 B |        1.00 |
| GoMirrorRing_PerMessageCommit   | 4.701 ns | 0.0927 ns | 0.1138 ns |  0.89 |    0.03 | 0.0000 |       1 B |        1.00 |
