using BenchmarkDotNet.Running;
using Open.Database.Extensions.Benchmarks;

// dotnet run -c Release --project Benchmarks/Open.Database.Extensions.Benchmarks -- --filter "*" [--job short]
//
// The synthetic suite (SyntheticBenchmarks) also takes --widths 1,5,20 --rows 1,1000 --row-cost 0 --extra-sets 0 --next-result-cost 0
// to narrow its parameters, and runs in process (--inprocess) to fill its ReaderOpen and Drain columns.
// Checks that are not benchmarks:
//   -- --verify                 equal final objects from every variant, the provider's switches and read paths
//   -- --selftest-open-time     a delay inside an open reader shows in reader-open time; after the close it does not
//   -- --selftest-pace          consumer pace (--pace N) grows reader-open for the inline variants, not for V5 and V6d
//   -- --selftest-alloc         the typed-getter loop allocates 0 B per row
//   -- --selftest-refill        the buffer boundary (--buffer-rows, --refill-us) and the thread-pool pressure (--pressure K|auto) behave as designed
//   -- --calibrate-spin         how many Spin iterations make one microsecond on this machine
//   -- --in6 [--help|--dry-run] sync Read against ReadAsync on SQL Server (LocalDB) and SQLite, a console probe (see In6Probe.cs)
//   -- --selftest-in6           the probe's timing wrappers and engine, against the synthetic provider (no database)
//   -- --selftest-s4            the large-value probe's cell runner, result line and checksum, on SQLite (--s4, --s4-setup, --s4-teardown: see S4Probe.cs)
//   -- --verify-rp --scratch <folder> [--sqlite-dir <folder>]   equal final objects from every real-provider variant (LocalDB and a SQLite file), see RealProviderBenchmarks.cs
//   -- --verify-gate            every gate case's rows and read modes (ODX_GATE_SOURCES, ODX_RP_SCRATCH), see GateBenchmarks.cs
//   -- --verify-copyout         every variant of the copy-out collector benchmarks gives the same rows (see CopyOutCollectorBenchmarks.cs)
//   -- --verify-onerow         every variant of the one-row lookup benchmarks gives the row of the hand-written read (see OneRowLookupBenchmarks.cs)
// The checks say which runtime and target framework they ran on (the build is multi-targeted).
if (args.Any(static a => a is "--verify" or "--verify-copyout" or "--verify-onerow" or "--selftest-open-time" or "--selftest-alloc" or "--selftest-pace" or "--selftest-refill" or "--selftest-in6" or "--verify-rp" or "--verify-gate" or "--calibrate-spin" or "--in6") || S4Probe.Handles(args))
{
	Console.WriteLine("runtime: " + System.Runtime.InteropServices.RuntimeInformation.FrameworkDescription
		+ ", built for: " + System.Reflection.Assembly.GetExecutingAssembly().GetCustomAttributes(typeof(System.Runtime.Versioning.TargetFrameworkAttribute), false)
			.Cast<System.Runtime.Versioning.TargetFrameworkAttribute>().First().FrameworkName);
}

if (S4Probe.Handles(args))
{
	Environment.ExitCode = S4Probe.Run(args);
	return;
}

if (args.Contains("--verify"))
{
	Environment.ExitCode = SyntheticChecks.Verify();
	return;
}

if (args.Contains("--verify-gate"))
{
	Environment.ExitCode = GateChecks.Verify();
	return;
}

if (args.Contains("--verify-copyout"))
{
	Environment.ExitCode = CopyOutChecks.Verify();
	return;
}

if (args.Contains("--verify-onerow"))
{
	Environment.ExitCode = OneRowChecks.Verify();
	return;
}

if (args.Contains("--selftest-open-time"))
{
	Environment.ExitCode = SyntheticChecks.SelfTestOpenTime();
	return;
}

if (args.Contains("--selftest-pace"))
{
	Environment.ExitCode = SyntheticChecks.SelfTestPace();
	return;
}

if (args.Contains("--selftest-alloc"))
{
	Environment.ExitCode = SyntheticChecks.SelfTestAlloc();
	return;
}

if (args.Contains("--selftest-refill"))
{
	Environment.ExitCode = SyntheticChecks.SelfTestRefill();
	return;
}

if (args.Contains("--verify-rp"))
{
	RealProviderParams.ApplyOptions(args);
	Environment.ExitCode = SyntheticChecks.VerifyRealProviders();
	return;
}

if (args.Contains("--selftest-in6"))
{
	Environment.ExitCode = In6Probe.SelfTest();
	return;
}

if (args.Contains("--calibrate-spin"))
{
	Environment.ExitCode = SpinCalibration.Run();
	return;
}

if (args.Contains("--in6"))
{
	Environment.ExitCode = In6Probe.Run(args);
	return;
}

if (args.Contains("--channel-study"))
{
	await ChannelStudy.RunAsync();
	return;
}

if (args.Contains("--map-memory"))
{
	MapMemoryStudy.Run();
	return;
}

// Our parameter options go to the parameter sources through environment variables; BenchmarkDotNet does not know them.
var rest = new List<string>();
for (int i = 0; i < args.Length; i++)
{
	if ((SyntheticParams.TryGetVariable(args[i], out string variable) || RealProviderParams.TryGetVariable(args[i], out variable)) && i + 1 < args.Length)
		Environment.SetEnvironmentVariable(variable, args[++i]);
	else
		rest.Add(args[i]);
}

BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run([.. rest]);
