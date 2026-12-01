using BenchmarkDotNet.Attributes;
using Open.Database.Extensions.Benchmarks.Generated;
using Open.Database.Extensions.Generator.Models;
using Open.Database.Extensions.Synchronous;
using System.Collections;
using System.Reflection;

namespace Open.Database.Extensions.Benchmarks;

/// <summary>
/// The generated map against the hand-written reader and Dapper.AOT over the real databases, on one row type per width (10 and 20).
/// <c>GenD_T</c> (annotated) and <c>Gen_T</c> (not annotated; SQL Server only) are generated; <c>CtlH_T</c> is the same reads written by hand
/// with the same entry and access mode; <c>V2</c> is the hand-written selector; <c>V7a_T</c> is Dapper.AOT.
/// Setup reads each once and compares the rows with V2's, so no case is timed over wrong rows.
/// </summary>
[MemoryDiagnoser]
[Config(typeof(RealProviderConfig))]
public class RealParityBenchmarks
{
	static readonly int[] DefaultWidths = [10, 20], DefaultRows = [1, 1000, 10_000];

	[ParamsSource(nameof(ProviderValues), Priority = 0)]
	public string Provider { get; set; } = "";

	[ParamsSource(nameof(WidthValues), Priority = 1)]
	public int Width { get; set; }

	[ParamsSource(nameof(RowValues), Priority = 2)]
	public int Rows { get; set; }

	public static IEnumerable<string> ProviderValues => RealProviderParams.Providers;
	public static IEnumerable<int> WidthValues => SyntheticParams.Parse(Environment.GetEnvironmentVariable(RealProviderParams.WidthsVariable), DefaultWidths);
	public static IEnumerable<int> RowValues => SyntheticParams.Parse(Environment.GetEnvironmentVariable(RealProviderParams.RowsVariable), DefaultRows);

	RealProviderCase _case = null!;
	Func<System.Data.IDataRecord, SynRow> _hand = null!;

	[GlobalSetup]
	public void Setup()
	{
		if (Width is not (10 or 20)) throw new NotSupportedException($"Row types exist for widths 10 and 20 (this case has width {Width}).");
		_case = RealProviderCase.Create(Provider, Width, Rows);
		RealProviderVariants.PrepareDapper(Provider);
		_hand = SyntheticVariants.Hand(Width);

		List<SynRow> expected = V2();
		if (expected.Count != Rows) throw new InvalidOperationException($"V2 read {expected.Count} rows, expected {Rows}.");
		Same(nameof(GenD_T), expected, Generated(nameof(GenD_T), GenD_T));
		Same(nameof(CtlH_T), expected, (IList)CtlH_T());
		Same(nameof(V7a_T), expected, (IList)V7a_T());
		if (Provider == RealProviderParams.SqlServer) Same(nameof(Gen_T), expected, Generated(nameof(Gen_T), Gen_T));
	}

	// Present only in a build with -p:OdxGeneratorCounters=true (never a timed run): then a generated rung must be served by generated code.
	static readonly Type? Counters = typeof(GeneratedReads).Assembly.GetType("Open.Database.Extensions.Generated.OdxGeneratedCounters");

	static long Count(string name) => (long)Counters!.GetField(name)!.GetValue(null)!;

	public static IList Generated(string method, Func<object> read)
	{
		if (Counters is null) return (IList)read();

		long served = Count("Served"), declined = Count("Declined");
		var rows = (IList)read();
		if (Count("Served") == served || Count("Declined") != declined)
			throw new InvalidOperationException($"{method} was not served by generated code: this rung would measure the runtime map.");

		Console.WriteLine($"// REALPARITY {method}: served by generated code");
		return rows;
	}

	[GlobalCleanup]
	public void Cleanup()
	{
		if (_case is null) return;
		_case.Cleanup();
		Console.WriteLine($"// REALPARITY {Provider} width={Width} rows={Rows}: test data removed, files gone: {_case.FilesGone}");
	}

	// Every property of the row type against the same property of V2's row.
	public static void Same(string method, List<SynRow> expected, IList actual)
	{
		if (actual.Count != expected.Count) throw new InvalidOperationException($"{method}: {actual.Count} rows, expected {expected.Count}.");

		for (int i = 0; i < expected.Count; i++)
		{
			object row = actual[i]!;
			foreach (PropertyInfo p in row.GetType().GetProperties(BindingFlags.Public | BindingFlags.Instance))
			{
				object? want = typeof(SynRow).GetProperty(p.Name)!.GetValue(expected[i]);
				if (!SynRow.Same(want, p.GetValue(row))) throw new InvalidOperationException($"{method}: row {i}, {p.Name} differs from V2.");
			}
		}
	}

	[Benchmark(Baseline = true)]
	public List<SynRow> V2() => RealProviderVariants.V2(_case.Timed, _hand);

	[Benchmark]
	public object CtlH_T()
		=> Width == 10
			? GeneratedControl.ControlHookedT10(_case.Timed.Command(RealProviderVariants.Sql))
			: GeneratedControl.ControlHookedT20(_case.Timed.Command(RealProviderVariants.Sql));

	[Benchmark]
	public object GenD_T()
		=> Width == 10
			? GeneratedReads.GenDT10(_case.Timed.Command(RealProviderVariants.Sql))
			: GeneratedReads.GenDT20(_case.Timed.Command(RealProviderVariants.Sql));

	[Benchmark]
	public object Gen_T()
	{
		// SQLite stores a Guid as text, which the generated reader of an undecorated model leaves to the runtime map.
		if (Provider == RealProviderParams.Sqlite) throw new NotSupportedException("Gen_T is not served by generated code on SQLite.");
		return Width == 10
			? GeneratedReads.GenT10(_case.Timed.Command(RealProviderVariants.Sql))
			: GeneratedReads.GenT20(_case.Timed.Command(RealProviderVariants.Sql));
	}

	[Benchmark]
	public object V7a_T()
		=> Width == 10
			? RealProviderDapperAot.V7aT10(_case.Timed)
			: RealProviderDapperAot.V7aT(_case.Timed);
}
