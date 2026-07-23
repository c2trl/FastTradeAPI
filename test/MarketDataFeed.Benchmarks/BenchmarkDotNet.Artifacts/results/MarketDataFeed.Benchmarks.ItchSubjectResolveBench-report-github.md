```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.8655/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i7-13700 2.10GHz, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.301
  [Host]     : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3
  DefaultJob : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3


```
| Method           | HitPercent | Mean       | Error     | StdDev    | Ratio | RatioSD | Allocated | Alloc Ratio |
|----------------- |----------- |-----------:|----------:|----------:|------:|--------:|----------:|------------:|
| **Switch_Batch1000** | **0**          | **1,400.5 ns** |  **14.48 ns** |  **12.83 ns** |  **1.00** |    **0.01** |         **-** |          **NA** |
| Array_Batch1000  | 0          |   306.2 ns |   6.14 ns |   5.74 ns |  0.22 |    0.00 |         - |          NA |
|                  |            |            |           |           |       |         |           |             |
| **Switch_Batch1000** | **30**         | **1,684.7 ns** |  **20.57 ns** |  **18.24 ns** |  **1.00** |    **0.01** |         **-** |          **NA** |
| Array_Batch1000  | 30         |   356.0 ns |   3.85 ns |   3.41 ns |  0.21 |    0.00 |         - |          NA |
|                  |            |            |           |           |       |         |           |             |
| **Switch_Batch1000** | **70**         | **3,651.0 ns** | **128.88 ns** | **380.00 ns** |  **1.01** |    **0.15** |         **-** |          **NA** |
| Array_Batch1000  | 70         |   393.3 ns |   2.03 ns |   1.70 ns |  0.11 |    0.01 |         - |          NA |
|                  |            |            |           |           |       |         |           |             |
| **Switch_Batch1000** | **100**        | **4,690.7 ns** |  **98.58 ns** | **290.68 ns** |  **1.00** |    **0.09** |         **-** |          **NA** |
| Array_Batch1000  | 100        |   395.6 ns |   1.47 ns |   1.23 ns |  0.08 |    0.01 |         - |          NA |
