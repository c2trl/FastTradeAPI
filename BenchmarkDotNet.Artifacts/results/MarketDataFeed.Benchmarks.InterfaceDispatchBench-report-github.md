```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.8655/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i7-13700 2.10GHz, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.301
  [Host]   : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3
  ShortRun : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3

Job=ShortRun  IterationCount=3  LaunchCount=1  
WarmupCount=3  

```
| Method        | Mean     | Error    | StdDev  | Ratio | Allocated | Alloc Ratio |
|-------------- |---------:|---------:|--------:|------:|----------:|------------:|
| ConcreteCall  | 237.4 μs | 40.65 μs | 2.23 μs |  1.00 |         - |          NA |
| InterfaceCall | 354.7 μs | 41.80 μs | 2.29 μs |  1.49 |         - |          NA |
