```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.8875/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i7-13700 2.10GHz, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.302
  [Host]     : .NET 10.0.10 (10.0.10, 10.0.1026.32716), X64 RyuJIT x86-64-v3
  Job-IJPESX : .NET 10.0.10 (10.0.10, 10.0.1026.32716), X64 RyuJIT x86-64-v3

IterationCount=5  LaunchCount=1  WarmupCount=3  

```
| Method       | RentalMode | Mean     | Error    | StdDev   | Allocated |
|------------- |----------- |---------:|---------:|---------:|----------:|
| **FullPipeline** | **0**          | **148.2 ns** | **29.90 ns** |  **4.63 ns** |         **-** |
| **FullPipeline** | **1**          | **153.5 ns** | **74.40 ns** | **11.51 ns** |         **-** |
