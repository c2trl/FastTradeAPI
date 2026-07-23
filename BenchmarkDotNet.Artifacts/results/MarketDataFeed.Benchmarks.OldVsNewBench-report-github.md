```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.8655/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i7-13700 2.10GHz, 1 CPU, 24 logical and 16 physical cores
.NET SDK 10.0.301
  [Host]   : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3
  ShortRun : .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3

Job=ShortRun  IterationCount=3  LaunchCount=1  
WarmupCount=3  

```
| Method               | Mean     | Error     | StdDev   | Ratio | Gen0     | Gen1     | Allocated | Alloc Ratio |
|--------------------- |---------:|----------:|---------:|------:|---------:|---------:|----------:|------------:|
| Old_PerSliceRefCount | 84.84 ms | 16.893 ms | 0.926 ms |  1.00 | 142.8571 |        - |   2.16 MB |        1.00 |
| New_BatchAppendView  | 12.22 ms |  8.695 ms | 0.477 ms |  0.14 | 421.8750 | 406.2500 |   6.35 MB |        2.93 |
