```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.8655/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i7-13700 2.10GHz, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.301
  [Host]   : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3
  ShortRun : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3

Job=ShortRun  IterationCount=3  LaunchCount=1  
WarmupCount=3  

```
| Method      | Mean     | Error     | StdDev   | Ratio | RatioSD | Allocated | Alloc Ratio |
|------------ |---------:|----------:|---------:|------:|--------:|----------:|------------:|
| KeepViews   | 21.45 μs | 15.371 μs | 0.843 μs |  1.00 |    0.05 |         - |          NA |
| ReturnViews | 30.40 μs |  7.799 μs | 0.427 μs |  1.42 |    0.05 |         - |          NA |
