using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Toolchains.InProcess.Emit;

namespace ZiggyCreatures.Caching.Fusion.Benchmarks;

/// <summary>
/// Default job, in process, with allocation tracking. Allocated bytes are measured process-wide,
/// so work that FusionCache moves to background tasks during an operation is counted too.
/// </summary>
internal class InProcessMemoryConfig : ManualConfig
{
	public InProcessMemoryConfig()
		: this(Job.Default)
	{
	}

	// FOR BENCHMARKS THAT PREPARE STATE IN [IterationSetup]: THE JOB MUST FIX THE INVOCATION COUNT
	protected InProcessMemoryConfig(Job job)
	{
		AddJob(job.WithToolchain(InProcessEmitToolchain.Instance));
		AddDiagnoser(MemoryDiagnoser.Default);
	}
}
