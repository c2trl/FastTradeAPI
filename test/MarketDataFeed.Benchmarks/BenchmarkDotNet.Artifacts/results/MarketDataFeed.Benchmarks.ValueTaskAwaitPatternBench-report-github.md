```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.8457/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i7-13700 2.10GHz, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.300
  [Host]     : .NET 10.0.8 (10.0.8, 10.0.826.23019), X64 RyuJIT x86-64-v3
  Job-CNUJVU : .NET 10.0.8 (10.0.8, 10.0.826.23019), X64 RyuJIT x86-64-v3

InvocationCount=1  UnrollFactor=1  Categories=AwaitPattern  

```
| Method                    | SyncRatio | Mean     | Error    | StdDev   | Median   | Ratio | RatioSD | Allocated | Alloc Ratio |
|-------------------------- |---------- |---------:|---------:|---------:|---------:|------:|--------:|----------:|------------:|
| **SimpleAwait**               | **0**         | **47.34 ms** | **0.944 ms** | **1.679 ms** | **46.70 ms** |  **1.00** |    **0.05** |   **9.92 MB** |        **1.00** |
| OptimizedIsCompletedCheck | 0         | 45.87 ms | 0.904 ms | 1.110 ms | 45.86 ms |  0.97 |    0.04 |   9.92 MB |        1.00 |
|                           |           |          |          |          |          |       |         |           |             |
| **SimpleAwait**               | **25**        | **34.67 ms** | **0.680 ms** | **1.357 ms** | **34.26 ms** |  **1.00** |    **0.05** |   **7.44 MB** |        **1.00** |
| OptimizedIsCompletedCheck | 25        | 35.48 ms | 0.697 ms | 1.064 ms | 35.31 ms |  1.02 |    0.05 |   7.44 MB |        1.00 |
|                           |           |          |          |          |          |       |         |           |             |
| **SimpleAwait**               | **50**        | **23.75 ms** | **0.378 ms** | **0.806 ms** | **23.53 ms** |  **1.00** |    **0.05** |   **4.96 MB** |        **1.00** |
| OptimizedIsCompletedCheck | 50        | 24.06 ms | 0.447 ms | 1.130 ms | 23.71 ms |  1.01 |    0.06 |   4.96 MB |        1.00 |
|                           |           |          |          |          |          |       |         |           |             |
| **SimpleAwait**               | **75**        | **12.75 ms** | **0.594 ms** | **1.616 ms** | **12.13 ms** |  **1.01** |    **0.16** |   **2.48 MB** |        **1.00** |
| OptimizedIsCompletedCheck | 75        | 13.45 ms | 0.910 ms | 2.582 ms | 12.27 ms |  1.07 |    0.23 |   2.48 MB |        1.00 |
