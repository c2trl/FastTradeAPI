```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.8457/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i7-13700 2.10GHz, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.300
  [Host]     : .NET 10.0.8 (10.0.8, 10.0.826.23019), X64 RyuJIT x86-64-v3
  Job-CNUJVU : .NET 10.0.8 (10.0.8, 10.0.826.23019), X64 RyuJIT x86-64-v3

InvocationCount=1  UnrollFactor=1  

```
| Method                    | Categories   | SyncRatio | Mean      | Error    | StdDev   | Ratio | RatioSD | Gen0      | Allocated   | Alloc Ratio |
|-------------------------- |------------- |---------- |----------:|---------:|---------:|------:|--------:|----------:|------------:|------------:|
| **SimpleAwait**               | **AwaitPattern** | **0**         | **477.03 ms** | **9.536 ms** | **8.920 ms** |  **1.00** |    **0.03** | **6000.0000** | **104000184 B** |        **1.00** |
| OptimizedIsCompletedCheck | AwaitPattern | 0         | 473.23 ms | 9.199 ms | 9.447 ms |  0.99 |    0.03 | 6000.0000 | 104000184 B |        1.00 |
|                           |              |           |           |          |          |       |         |           |             |             |
| **SimpleAwait**               | **AwaitPattern** | **25**        | **366.21 ms** | **3.445 ms** | **3.222 ms** |  **1.00** |    **0.01** | **5000.0000** |  **78000184 B** |        **1.00** |
| OptimizedIsCompletedCheck | AwaitPattern | 25        | 365.34 ms | 6.786 ms | 6.348 ms |  1.00 |    0.02 | 5000.0000 |  78000184 B |        1.00 |
|                           |              |           |           |          |          |       |         |           |             |             |
| **SimpleAwait**               | **AwaitPattern** | **50**        | **244.59 ms** | **4.838 ms** | **5.377 ms** |  **1.00** |    **0.03** | **3000.0000** |  **52000184 B** |        **1.00** |
| OptimizedIsCompletedCheck | AwaitPattern | 50        | 242.10 ms | 1.518 ms | 1.185 ms |  0.99 |    0.02 | 3000.0000 |  52000184 B |        1.00 |
|                           |              |           |           |          |          |       |         |           |             |             |
| **SimpleAwait**               | **AwaitPattern** | **75**        | **129.34 ms** | **1.521 ms** | **1.422 ms** |  **1.00** |    **0.02** | **1000.0000** |  **26000184 B** |        **1.00** |
| OptimizedIsCompletedCheck | AwaitPattern | 75        | 126.48 ms | 1.357 ms | 1.203 ms |  0.98 |    0.01 | 1000.0000 |  26000184 B |        1.00 |
|                           |              |           |           |          |          |       |         |           |             |             |
| **SimpleAwait**               | **AwaitPattern** | **100**       |  **11.50 ms** | **0.085 ms** | **0.076 ms** |  **1.00** |    **0.01** |         **-** |        **72 B** |        **1.00** |
| OptimizedIsCompletedCheck | AwaitPattern | 100       |  10.81 ms | 0.109 ms | 0.102 ms |  0.94 |    0.01 |         - |        72 B |        1.00 |
|                           |              |           |           |          |          |       |         |           |             |             |
| **Pipeline_SimpleAwait**      | **Pipeline**     | **0**         | **474.91 ms** | **4.083 ms** | **3.619 ms** |     **?** |       **?** | **6000.0000** | **104000184 B** |           **?** |
| Pipeline_Optimized        | Pipeline     | 0         | 495.03 ms | 8.993 ms | 8.412 ms |     ? |       ? | 6000.0000 | 104000184 B |           ? |
|                           |              |           |           |          |          |       |         |           |             |             |
| **Pipeline_SimpleAwait**      | **Pipeline**     | **25**        | **365.45 ms** | **3.301 ms** | **2.927 ms** |     **?** |       **?** | **5000.0000** |  **78000216 B** |           **?** |
| Pipeline_Optimized        | Pipeline     | 25        | 365.93 ms | 6.107 ms | 5.713 ms |     ? |       ? | 5000.0000 |  78000184 B |           ? |
|                           |              |           |           |          |          |       |         |           |             |             |
| **Pipeline_SimpleAwait**      | **Pipeline**     | **50**        | **243.22 ms** | **3.538 ms** | **3.136 ms** |     **?** |       **?** | **3000.0000** |  **52001328 B** |           **?** |
| Pipeline_Optimized        | Pipeline     | 50        | 251.60 ms | 1.456 ms | 1.216 ms |     ? |       ? | 3000.0000 |  52000184 B |           ? |
|                           |              |           |           |          |          |       |         |           |             |             |
| **Pipeline_SimpleAwait**      | **Pipeline**     | **75**        | **127.43 ms** | **1.890 ms** | **1.768 ms** |     **?** |       **?** | **1000.0000** |  **26000184 B** |           **?** |
| Pipeline_Optimized        | Pipeline     | 75        | 128.58 ms | 1.896 ms | 1.681 ms |     ? |       ? | 1000.0000 |  26000184 B |           ? |
|                           |              |           |           |          |          |       |         |           |             |             |
| **Pipeline_SimpleAwait**      | **Pipeline**     | **100**       |  **10.91 ms** | **0.156 ms** | **0.239 ms** |     **?** |       **?** |         **-** |        **72 B** |           **?** |
| Pipeline_Optimized        | Pipeline     | 100       |  10.82 ms | 0.093 ms | 0.083 ms |     ? |       ? |         - |        72 B |           ? |
