```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.8655/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i7-13700 2.10GHz, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.301
  [Host]     : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3
  DefaultJob : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3


```
| Method                 | Mean     | Error    | StdDev   | Ratio | RatioSD | Gen0     | Allocated | Alloc Ratio |
|----------------------- |---------:|---------:|---------:|------:|--------:|---------:|----------:|------------:|
| Current_ReadOnlyMemory | 56.85 ms | 1.124 ms | 1.295 ms |  1.00 |    0.03 | 100.0000 |   1.87 MB |        1.00 |
| OffsetLength           | 62.22 ms | 1.176 ms | 2.091 ms |  1.09 |    0.04 | 111.1111 |   1.88 MB |        1.01 |
