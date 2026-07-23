```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.8655/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i7-13700 2.10GHz, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.301
  [Host]   : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3
  ShortRun : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3

Job=ShortRun  IterationCount=3  LaunchCount=1  
WarmupCount=3  

```
| Method                | PeakRentals | Mean        | Error      | StdDev   | Ratio | RatioSD |
|---------------------- |------------ |------------:|-----------:|---------:|------:|--------:|
| **KeepBufferAfterIdle**   | **100**         |  **1,545.2 μs** | **1,803.1 μs** | **98.84 μs** |  **1.00** |    **0.08** |
| ReturnBufferAfterIdle | 100         |    587.2 μs |   482.8 μs | 26.46 μs |  0.38 |    0.03 |
|                       |             |             |            |          |       |         |
| **KeepBufferAfterIdle**   | **1000**        | **15,552.3 μs** | **1,404.9 μs** | **77.01 μs** |  **1.00** |    **0.01** |
| ReturnBufferAfterIdle | 1000        |  2,104.9 μs | 1,645.4 μs | 90.19 μs |  0.14 |    0.01 |
