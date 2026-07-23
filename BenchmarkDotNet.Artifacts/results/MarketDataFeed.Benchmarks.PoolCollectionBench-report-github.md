```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.8655/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i7-13700 2.10GHz, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.301
  [Host]   : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3
  ShortRun : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3

Job=ShortRun  InvocationCount=1  IterationCount=3  
LaunchCount=1  UnrollFactor=1  WarmupCount=3  

```
| Method | Mean     | Error     | StdDev   | Ratio | RatioSD | Allocated | Alloc Ratio |
|------- |---------:|----------:|---------:|------:|--------:|----------:|------------:|
| Bag    | 29.13 μs |  5.574 μs | 0.306 μs |  1.00 |    0.01 |         - |          NA |
| Queue  | 24.47 μs | 39.733 μs | 2.178 μs |  0.84 |    0.07 |         - |          NA |
| Stack  | 33.35 μs | 11.097 μs | 0.608 μs |  1.14 |    0.02 |   32000 B |          NA |
