```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.8655/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i7-13700 2.10GHz, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.301
  [Host]   : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3
  ShortRun : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3

Job=ShortRun  IterationCount=3  LaunchCount=1  
WarmupCount=3  

```
| Method                     | Mean        | Error     | StdDev    | Ratio | Gen0   | Allocated | Alloc Ratio |
|--------------------------- |------------:|----------:|----------:|------:|-------:|----------:|------------:|
| NewArrayPerRead            | 1,622.70 ns | 352.58 ns | 19.326 ns |  1.00 | 4.1656 |   65560 B |        1.00 |
| ArrayPoolRentReturnPerRead |    77.60 ns |  13.16 ns |  0.722 ns |  0.05 |      - |         - |        0.00 |
| RetainedArrayPerRead       |    69.86 ns |  13.44 ns |  0.737 ns |  0.04 |      - |         - |        0.00 |
