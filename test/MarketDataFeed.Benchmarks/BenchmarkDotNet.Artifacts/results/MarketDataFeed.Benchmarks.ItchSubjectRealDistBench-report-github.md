```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.8655/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i7-13700 2.10GHz, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.301
  [Host]     : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3
  DefaultJob : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3


```
| Method                | Mean       | Error    | StdDev   | Ratio | RatioSD | Allocated | Alloc Ratio |
|---------------------- |-----------:|---------:|---------:|------:|--------:|----------:|------------:|
| Switch_Batch1000      | 2,050.9 ns | 40.65 ns | 51.41 ns |  1.00 |    0.03 |         - |          NA |
| IfChainFreq_Batch1000 |   619.6 ns |  2.52 ns |  2.10 ns |  0.30 |    0.01 |         - |          NA |
| Array_Batch1000       |   395.7 ns |  1.00 ns |  0.89 ns |  0.19 |    0.00 |         - |          NA |
