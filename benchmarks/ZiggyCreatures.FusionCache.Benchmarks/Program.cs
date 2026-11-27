using BenchmarkDotNet.Running;

namespace ZiggyCreatures.Caching.Fusion.Benchmarks;

class Program
{
	public static void Main(string[] args)
	{
		BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
	}
}
