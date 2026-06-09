```

BenchmarkDotNet v0.14.0, Windows 11 (10.0.26200.8457)
13th Gen Intel Core i7-13700, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.300
  [Host]   : .NET 10.0.8 (10.0.826.23019), X64 RyuJIT AVX2
  ShortRun : .NET 10.0.8 (10.0.826.23019), X64 RyuJIT AVX2

Job=ShortRun  InvocationCount=1  IterationCount=3  
LaunchCount=1  UnrollFactor=1  WarmupCount=3  

```
| Method                      | Capacity | Mean        | Error       | StdDev      | Ratio | RatioSD | Allocated | Alloc Ratio |
|---------------------------- |--------- |------------:|------------:|------------:|------:|--------:|----------:|------------:|
| **TryWrite_Empty**              | **1**        |  **1,200.0 ns** |  **4,826.8 ns** |   **264.58 ns** |  **1.04** |    **0.30** |         **-** |          **NA** |
| WriteAsync_Empty            | 1        |  1,883.3 ns | 10,047.9 ns |   550.76 ns |  1.63 |    0.55 |         - |          NA |
| TryWrite_Full               | 1        |    400.0 ns |  1,824.4 ns |   100.00 ns |  0.35 |    0.11 |         - |          NA |
| WriteAsync_FullWithConsumer | 1        | 22,900.0 ns | 51,471.9 ns | 2,821.35 ns | 19.81 |    4.78 |         - |          NA |
|                             |          |             |             |             |       |         |           |             |
| **TryWrite_Empty**              | **128**      |  **1,200.0 ns** |  **3,648.7 ns** |   **200.00 ns** |  **1.02** |    **0.21** |         **-** |          **NA** |
| WriteAsync_Empty            | 128      |  1,666.7 ns | 10,047.9 ns |   550.76 ns |  1.42 |    0.46 |         - |          NA |
| TryWrite_Full               | 128      |    233.3 ns |  1,053.3 ns |    57.74 ns |  0.20 |    0.05 |         - |          NA |
| WriteAsync_FullWithConsumer | 128      | 20,433.3 ns | 90,012.6 ns | 4,933.90 ns | 17.35 |    4.46 |         - |          NA |
