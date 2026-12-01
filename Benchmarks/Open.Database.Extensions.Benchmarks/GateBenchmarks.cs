using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Columns;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Environments;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Order;
using BenchmarkDotNet.Running;
using BenchmarkDotNet.Toolchains.CsProj;
using BenchmarkDotNet.Toolchains.DotNetCli;
using Open.Database.Extensions.Benchmarks.Generated;
using Open.Database.Extensions.Synchronous;
using System.Collections;
using System.Collections.Immutable;
using System.Data;
using System.Data.Common;

namespace Open.Database.Extensions.Benchmarks;

// The gate: one table per read mode, and every row of a table reads in that mode. The synthetic reader and the real databases, widths 10
// and 20, 1, 1,000 and 10,000 rows. The hand-written, selector and unannotated rungs build GenRowT10/20; GenD_T builds its annotated twin
// GenRowDT10/20 (the same members).
//
//   CtlH_T    baseline: the hand-written reader, same entry as the generated one
//   CtlH_T2   A/A control: a separately compiled copy of CtlH_T. Its difference from the baseline is the noise and bias floor of the
//             harness, so a GenD_T result means something only inside it; an A/A verdict other than Same means the harness is broken.
//   GenD_T    the generated reader of the annotated model
//   Gen_T     the generated reader of the unannotated model
//   Selector  the selector a caller writes, Map(selector)
//   Dapper.AOT and Dapper: in both tables; unforced in the sequential one (their own mode), forced in the default one and labelled so.
//
// Every rung, forced or not, reads through ReadModeConnection (benchmarks only; library defaults are unchanged), so no rung pays a layer
// another does not, and setup checks the mode its rung read in. No gate table holds a cross-mode ratio; what the mode itself costs is
// ReadModeEffectBenchmarks, path by path.
// Over the synthetic reader the mode effect is that of the synthetic reader's own order check, not of a database; Microsoft.Data.Sqlite may
// ignore SequentialAccess, and then its two modes measure one thing twice.
//
// Every case runs in processes of its own (out of process), launched three times, the shapes and the rungs within each shuffled, with a
// verdict against the baseline (Mann-Whitney, 2% threshold). A process sets up and runs only its own rung (the oracle is plain ADO.NET),
// because a process that has run other shapes or rungs optimises the shared read loop for them. Never run these in process.
// A "Same" verdict is not proof of equivalence: read it with the A/A rung's spread.
//   ODX_GATE_SOURCES  synthetic,sqlite,sqlserver (default all; the databases also need ODX_RP_SCRATCH)
//   ODX_GATE_WIDTHS   to narrow: 10,20 (default both)
//   ODX_GATE_ROWS     to narrow: 1,1000,10000 (default all)
//   ODX_GATE_ORDER    the seed of the shuffled order (default: a new one, printed)
//   ODX_GATE_SMOKE    1: a short run that only shows that every case runs in processes of its own. Its numbers mean nothing.
// Before a timed run: -- --verify-gate in a -p:OdxGeneratorCounters=true build.

/// <summary>Not a benchmark (<c>--verify-gate</c>): runs every rung of every gate case once and checks it, before anything is timed.</summary>
/// <remarks>In a build with <c>-p:OdxGeneratorCounters=true</c> the checks also prove that every generated rung is served by generated code.</remarks>
public static class GateChecks
{
	public static int Verify()
	{
		int cases = 0;
		foreach (string source in GateShapes.SourceValues)
		{
			foreach (int width in GateShapes.WidthValues)
			{
				foreach (int rows in GateShapes.RowValues)
				{
					Run(new GateDefaultAccessBenchmarks());
					Run(new GateSequentialAccessBenchmarks());
					Run(new ReadModeEffectBenchmarks { Generated = false });
					Run(new ReadModeEffectBenchmarks { Generated = true });

					void Run(GateShapes gate)
					{
						gate.Source = source;
						gate.Width = width;
						gate.Rows = rows;
						gate.VerifyAll();
						gate.Cleanup();
						cases++;
					}
				}
			}
		}

		Console.WriteLine($"// GATE-VERIFY {cases} cases: every rung read the right rows in its table's mode.");
		return 0;
	}
}

/// <summary>Out of process on .NET 11, three launches, shuffled, with the median and the verdict against the baseline.</summary>
public sealed class GateConfig : ManualConfig
{
	public GateConfig()
	{
		bool smoke = Environment.GetEnvironmentVariable("ODX_GATE_SMOKE") == "1";
		Add(DefaultConfig.Instance);
		// BenchmarkDotNet 0.15.8 does not know .NET 11 and refuses an unknown runtime: the job names .NET 10 for its checks while the
		// toolchain builds and runs net11.0. Each process prints the runtime it is really on (GATE-PID).
		AddJob(Job.Default
			.WithRuntime(CoreRuntime.Core10_0)
			.WithToolchain(CsProjCoreToolchain.From(new NetCoreAppSettings("net11.0", null, ".NET 11.0")))
			.WithLaunchCount(smoke ? 2 : 3)
			.WithWarmupCount(smoke ? 1 : 5)
			.WithIterationCount(smoke ? 3 : 12));
		AddColumn(StatisticColumn.Median);
		AddColumn(StatisticalTestColumn.Create("2%", null));
		Orderer = new ShuffledOrderer();
	}
}

/// <summary>
/// Shuffles the shapes, then the rungs within each shape (seed ODX_GATE_ORDER, else a new one, printed once): no rung always runs first,
/// and a rung runs close to the baseline it is compared with, so drift over a long run stays out of their ratio.
/// </summary>
public sealed class ShuffledOrderer : DefaultOrderer
{
	static readonly int Seed = Choose();

	static int Choose()
	{
		int seed = int.TryParse(Environment.GetEnvironmentVariable("ODX_GATE_ORDER"), out int given) ? given : Random.Shared.Next();
		Console.WriteLine($"// GATE-ORDER seed {seed}");
		return seed;
	}

	public override IEnumerable<BenchmarkCase> GetExecutionOrder(ImmutableArray<BenchmarkCase> benchmarksCase, IEnumerable<BenchmarkLogicalGroupRule>? order = null)
	{
		var random = new Random(Seed);
		return
		[
			.. benchmarksCase
				.GroupBy(static c => (c.Descriptor.Type, c.Parameters.DisplayInfo))
				.OrderBy(_ => random.Next())
				.SelectMany(shape => shape.OrderBy(_ => random.Next())),
		];
	}
}

/// <summary>The case every gate table shares: where the rows come from, how wide and how many.</summary>
public abstract class GateShapes
{
	public const string Synthetic = "Synthetic";

	[ParamsSource(nameof(SourceValues), Priority = 0)]
	public string Source { get; set; } = "";

	[ParamsSource(nameof(WidthValues), Priority = 1)]
	public int Width { get; set; }

	[ParamsSource(nameof(RowValues), Priority = 2)]
	public int Rows { get; set; }

	public static IEnumerable<int> WidthValues => SyntheticParams.Parse(Environment.GetEnvironmentVariable("ODX_GATE_WIDTHS"), [10, 20]);

	public static IEnumerable<int> RowValues => SyntheticParams.Parse(Environment.GetEnvironmentVariable("ODX_GATE_ROWS"), [1, 1000, 10_000]);

	public static IEnumerable<string> SourceValues
		=> (Environment.GetEnvironmentVariable("ODX_GATE_SOURCES") is { Length: > 0 } list ? list : "synthetic,sqlite,sqlserver")
			.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
			.Select(static s => s.Equals(Synthetic, StringComparison.OrdinalIgnoreCase) ? Synthetic : RealProviderParams.ParseProviders(s)[0]);

	RealProviderCase? _case;
	DbConnection _connection = null!;
	List<SynRow> _expected = null!;

	protected void Open()
	{
		if (Source == Synthetic)
		{
			_connection = new SyntheticConnection(SyntheticTable.Create(Width, Rows), new SyntheticOptions());
			RealProviderVariants.PrepareDapper(RealProviderParams.SqlServer); // No type handlers.
		}
		else
		{
			_case = RealProviderCase.Create(Source, Width, Rows);
			_connection = _case.Real;
			RealProviderVariants.PrepareDapper(Source);
		}

		// The oracle, read with plain ADO.NET: a process times one rung, and no other reading may go through the library's shared read loop first.
		_expected = Oracle();
		if (_expected.Count != Rows) throw new InvalidOperationException($"{_expected.Count} rows, expected {Rows}.");
		GeneratedServesUnannotated = Source != RealProviderParams.Sqlite;

		// One line per process in the log: which case it ran.
		Console.WriteLine($"// GATE-PID {Environment.ProcessId} {System.Runtime.InteropServices.RuntimeInformation.FrameworkDescription} {GetType().Name} {Source} width={Width} rows={Rows}");
	}

	List<SynRow> Oracle()
	{
		Func<IDataRecord, SynRow> hand = SyntheticVariants.Hand(Width);
		using DbCommand command = _connection.CreateCommand();
		command.CommandText = RealProviderVariants.Sql;
		using DbDataReader reader = command.ExecuteReader();
		var rows = new List<SynRow>();
		while (reader.Read()) rows.Add(hand(reader));
		return rows;
	}

	/// <summary>Runs every rung of the case once and checks it (<c>--verify-gate</c>; a timed process checks only its own rung).</summary>
	public abstract void VerifyAll();

	/// <summary>The case's connection in the given read mode; <see langword="null"/> leaves each reader as its caller asks.</summary>
	protected ReadModeConnection In(bool? sequential) => new(_connection, sequential);

	// No case is timed over wrong rows or in another read mode than its table's; in a counters build a generated rung must be served by generated code.
	protected void Check(string rung, ReadModeConnection connection, bool sequential, Func<object> read, bool generated = false)
	{
		connection.Reset();
		IList rows = generated ? RealParityBenchmarks.Generated(rung, read) : (IList)read();
		if (connection.Last is not { } used || used.HasFlag(CommandBehavior.SequentialAccess) != sequential)
			throw new InvalidOperationException($"{rung} read with {connection.Last}, not in its table's mode.");
		RealParityBenchmarks.Same(rung, _expected, rows);
	}

	[GlobalCleanup]
	public void Cleanup() => _case?.Cleanup();

	// SQLite stores a Guid as text, which the generated reader of an undecorated model leaves to the runtime map.
	protected bool GeneratedServesUnannotated { get; private set; }

	static ExpressiveDbCommand Command(ReadModeConnection connection) => connection.Command(RealProviderVariants.Sql);

	protected object Hand(ReadModeConnection c)
		=> Width == 10 ? GeneratedControl.ControlHookedT10(Command(c)) : GeneratedControl.ControlHookedT20(Command(c));

	protected object HandCopy(ReadModeConnection c)
		=> Width == 10 ? GeneratedControl.ControlHookedCopyT10(Command(c)) : GeneratedControl.ControlHookedCopyT20(Command(c));

	protected object Annotated(ReadModeConnection c)
		=> Width == 10 ? GeneratedReads.GenDT10(Command(c)) : GeneratedReads.GenDT20(Command(c));

	protected object Unannotated(ReadModeConnection c)
	{
		if (!GeneratedServesUnannotated) throw new NotSupportedException("Gen_T is not served by generated code on SQLite.");
		return Width == 10 ? GeneratedReads.GenT10(Command(c)) : GeneratedReads.GenT20(Command(c));
	}

	protected object Written(ReadModeConnection c)
		=> Width == 10 ? GeneratedControl.ControlT10(Command(c)) : GeneratedControl.ControlT20(Command(c));
}

/// <summary>The rungs of a gate table, all reading in the table's mode. Each timed process sets up and checks only its own rung.</summary>
public abstract class GateRungs : GateShapes
{
	ReadModeConnection _mode = null!;

	/// <summary>The table's read mode.</summary>
	protected abstract bool Sequential { get; }

	protected void Prepare()
	{
		Open();
		_mode = In(Sequential);
	}

	// One rung's checks, after Prepare.
	protected void CheckRung(string rung, Func<object> read, bool generated = false)
		=> Check(rung, _mode, Sequential, read, generated);

	public override void VerifyAll()
	{
		Prepare();
		CheckRung(nameof(CtlH_T), CtlH_T);
		CheckRung(nameof(CtlH_T2), CtlH_T2);
		CheckRung(nameof(GenD_T), GenD_T, generated: true);
		if (GeneratedServesUnannotated) CheckRung(nameof(Gen_T), Gen_T, generated: true);
		CheckRung(nameof(Selector), Selector);
	}

	[GlobalSetup(Target = nameof(CtlH_T))]
	public void SetupCtlH_T() { Prepare(); CheckRung(nameof(CtlH_T), CtlH_T); }

	[GlobalSetup(Target = nameof(CtlH_T2))]
	public void SetupCtlH_T2() { Prepare(); CheckRung(nameof(CtlH_T2), CtlH_T2); }

	[GlobalSetup(Target = nameof(GenD_T))]
	public void SetupGenD_T() { Prepare(); CheckRung(nameof(GenD_T), GenD_T, generated: true); }

	[GlobalSetup(Target = nameof(Gen_T))]
	public void SetupGen_T()
	{
		Prepare();
		if (GeneratedServesUnannotated) CheckRung(nameof(Gen_T), Gen_T, generated: true);
	}

	[GlobalSetup(Target = nameof(Selector))]
	public void SetupSelector() { Prepare(); CheckRung(nameof(Selector), Selector); }

	[Benchmark(Baseline = true)]
	public object CtlH_T() => Hand(_mode);

	[Benchmark]
	public object CtlH_T2() => HandCopy(_mode);

	[Benchmark]
	public object GenD_T() => Annotated(_mode);

	[Benchmark]
	public object Gen_T() => Unannotated(_mode);

	[Benchmark]
	public object Selector() => Written(_mode);

	protected object ReadDapperAot(ReadModeConnection c) => Width == 10 ? RealProviderDapperAot.V7aT10(c) : RealProviderDapperAot.V7aT(c);

	protected object ReadDapper(ReadModeConnection c) => RealProviderVariants.V7T(c, Width);
}

/// <summary>The gate table of default access. Dapper.AOT and Dapper are forced into it: their own mode is sequential.</summary>
[MemoryDiagnoser]
[Config(typeof(GateConfig))]
public class GateDefaultAccessBenchmarks : GateRungs
{
	ReadModeConnection _forced = null!;

	protected override bool Sequential => false;

	void Force()
	{
		Prepare();
		_forced = In(false);
	}

	public override void VerifyAll()
	{
		base.VerifyAll();
		_forced = In(false);
		Check(nameof(DapperAot), _forced, sequential: false, DapperAot);
		Check(nameof(Dapper), _forced, sequential: false, Dapper);
	}

	[GlobalSetup(Target = nameof(DapperAot))]
	public void SetupDapperAot() { Force(); Check(nameof(DapperAot), _forced, sequential: false, DapperAot); }

	[GlobalSetup(Target = nameof(Dapper))]
	public void SetupDapper() { Force(); Check(nameof(Dapper), _forced, sequential: false, Dapper); }

	[Benchmark(Description = "Dapper.AOT (forced)")]
	public object DapperAot() => ReadDapperAot(_forced);

	[Benchmark(Description = "Dapper (forced)")]
	public object Dapper() => ReadDapper(_forced);
}

/// <summary>The gate table of sequential access. Dapper.AOT and Dapper use it themselves: nothing is forced on them.</summary>
[MemoryDiagnoser]
[Config(typeof(GateConfig))]
public class GateSequentialAccessBenchmarks : GateRungs
{
	ReadModeConnection _own = null!;

	protected override bool Sequential => true;

	void Unforced()
	{
		Prepare();
		_own = In(null);
	}

	public override void VerifyAll()
	{
		base.VerifyAll();
		_own = In(null);
		Check(nameof(DapperAot), _own, sequential: true, DapperAot);
		Check(nameof(Dapper), _own, sequential: true, Dapper);
	}

	[GlobalSetup(Target = nameof(DapperAot))]
	public void SetupDapperAot() { Unforced(); Check(nameof(DapperAot), _own, sequential: true, DapperAot); }

	[GlobalSetup(Target = nameof(Dapper))]
	public void SetupDapper() { Unforced(); Check(nameof(Dapper), _own, sequential: true, Dapper); }

	[Benchmark(Description = "Dapper.AOT")]
	public object DapperAot() => ReadDapperAot(_own);

	[Benchmark]
	public object Dapper() => ReadDapper(_own);
}

/// <summary>What the read mode itself costs, path by path: default access against sequential, the same reader code.</summary>
[MemoryDiagnoser]
[Config(typeof(GateConfig))]
public class ReadModeEffectBenchmarks : GateShapes
{
	ReadModeConnection _sequential = null!, _default = null!;

	[Params(false, true)]
	public bool Generated { get; set; }

	void Prepare()
	{
		Open();
		_sequential = In(true);
		_default = In(false);
	}

	public override void VerifyAll()
	{
		SetupSequential();
		Check(nameof(DefaultAccess), _default, sequential: false, DefaultAccess, Generated);
	}

	[GlobalSetup(Target = nameof(Sequential))]
	public void SetupSequential() { Prepare(); Check(nameof(Sequential), _sequential, sequential: true, Sequential, Generated); }

	[GlobalSetup(Target = nameof(DefaultAccess))]
	public void SetupDefaultAccess() { Prepare(); Check(nameof(DefaultAccess), _default, sequential: false, DefaultAccess, Generated); }

	[Benchmark(Baseline = true)]
	public object Sequential() => Generated ? Annotated(_sequential) : Hand(_sequential);

	[Benchmark]
	public object DefaultAccess() => Generated ? Annotated(_default) : Hand(_default);
}
