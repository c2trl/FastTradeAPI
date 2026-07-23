using BenchmarkDotNet.Analysers;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Exporters;
using BenchmarkDotNet.Loggers;
using BenchmarkDotNet.Reports;
using BenchmarkDotNet.Running;
using MarketDataFeed.Benchmarks;

if (args is ["--idle-retention", var mode, var count] && int.TryParse(count, out var peakRentals))
    BufferIdleRetentionBench.ReportIdleRetention(mode, peakRentals);
else
    BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
