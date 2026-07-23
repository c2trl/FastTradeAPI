using System.Runtime.CompilerServices;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Diagnosers;
using Perfolizer.Horology;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Prevent loop-alignment noise. Two approaches:
/// 1. DisassemblyDiagnoser shows same asm = same cost
/// 2. Long-running inner loop to amortize alignment overhead over many ops
/// </summary>
[ShortRunJob]
[DisassemblyDiagnoser(printSource: true, maxDepth: 3)]
[MemoryDiagnoser]
public class JitDevirtualizeBench
{
    public interface IService { int Process(int x); }
    public class ServiceImpl : IService { public int Process(int x) => x * 2 + 1; }

    // Non-inlineable wrapper prevents JIT from merging benchmark loops
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static int HotLoop<T>(T svc, int n) where T : IService
    {
        int sum = 0;
        for (int i = 0; i < n; i++)
            sum += svc.Process(i);
        return sum;
    }

    // Ctor-assigned interface field (NatsPublisher._js pattern)
    private sealed class ViaInterface
    {
        private readonly IService _svc;
        public ViaInterface() => _svc = new ServiceImpl();
        [MethodImpl(MethodImplOptions.NoInlining)]
        public int Call(int n) => HotLoop(_svc, n);
    }

    // Concrete-typed field (old code pattern)
    private sealed class ViaConcrete
    {
        private readonly ServiceImpl _svc;
        public ViaConcrete() => _svc = new ServiceImpl();
        [MethodImpl(MethodImplOptions.NoInlining)]
        public int Call(int n) => HotLoop(_svc, n);
    }

    private ViaInterface _iface = null!;
    private ViaConcrete _concrete = null!;
    private const int N = 10_000_000;

    [GlobalSetup]
    public void Setup()
    {
        _iface = new ViaInterface();
        _concrete = new ViaConcrete();
    }

    [Benchmark(Baseline = true)]
    public int InterfaceField() => _iface.Call(N);

    [Benchmark]
    public int ConcreteField() => _concrete.Call(N);
}
