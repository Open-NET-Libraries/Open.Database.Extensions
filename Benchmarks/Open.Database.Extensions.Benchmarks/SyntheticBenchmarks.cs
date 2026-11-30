using System.Collections.Concurrent;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Columns;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Engines;
using BenchmarkDotNet.Reports;
using BenchmarkDotNet.Running;

namespace Open.Database.Extensions.Benchmarks;

/// <summary>
/// Which parameter values a run uses. The defaults are the whole catalog; a staged run narrows them on the command line
/// (<c>--widths 1,5,20 --rows 1,1000 --row-cost 0 --extra-sets 0 --next-result-cost 0</c>, read by Program and passed on through these variables).
/// </summary>
public static class SyntheticParams
{
	public const string WidthsVariable = "ODX_SYN_WIDTHS", RowsVariable = "ODX_SYN_ROWS", RowCostVariable = "ODX_SYN_ROWCOST",
		ExtraSetsVariable = "ODX_SYN_EXTRASETS", NextResultCostVariable = "ODX_SYN_NRCOST", PaceVariable = "ODX_SYN_PACE",
		BufferRowsVariable = "ODX_SYN_BUFFER_ROWS", RefillUsVariable = "ODX_SYN_REFILL_US", PressureVariable = "ODX_SYN_PRESSURE";

	public static IEnumerable<int> Widths => Read(WidthsVariable, SyntheticCatalog.Widths);
	public static IEnumerable<int> Rows => Read(RowsVariable, SyntheticCatalog.RowCounts);
	public static IEnumerable<int> RowCosts => Read(RowCostVariable, [SyntheticOptions.DefaultRowCostIterations]);
	public static IEnumerable<int> ExtraSets => Read(ExtraSetsVariable, [0]);
	public static IEnumerable<int> NextResultCosts => Read(NextResultCostVariable, [SyntheticOptions.DefaultNextResultCostIterations]);
	// Consumer pace: Spin iterations per item, paid only by the variants that run caller code while the reader is open or stream. 0 = off.
	public static IEnumerable<int> Paces => Read(PaceVariable, [0]);
	// BS-SA: a buffer refill every N rows (0 = off), the refill time in microseconds, and K busy thread-pool items (0 = off; the word auto means twice the processor count).
	public static IEnumerable<int> BufferRows => Read(BufferRowsVariable, [SyntheticOptions.DefaultBufferRows]);
	public static IEnumerable<int> RefillUs => Read(RefillUsVariable, [SyntheticOptions.DefaultRefillCostUs]);
	public static IEnumerable<int> Pressures => ReadPressure(Environment.GetEnvironmentVariable(PressureVariable));

	/// <summary>Maps a command-line option to its variable; returns false when the option is not one of ours.</summary>
	public static bool TryGetVariable(string option, out string variable)
	{
		variable = option switch
		{
			"--widths" => WidthsVariable,
			"--rows" => RowsVariable,
			"--row-cost" => RowCostVariable,
			"--extra-sets" => ExtraSetsVariable,
			"--next-result-cost" => NextResultCostVariable,
			"--pace" => PaceVariable,
			"--buffer-rows" => BufferRowsVariable,
			"--refill-us" => RefillUsVariable,
			"--pressure" => PressureVariable,
			_ => "",
		};
		return variable.Length > 0;
	}

	public static int[] Parse(string? list, int[] fallback)
	{
		if (string.IsNullOrWhiteSpace(list)) return fallback;
		var values = new List<int>();
		foreach (string part in list.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
			values.Add(int.Parse(part, System.Globalization.CultureInfo.InvariantCulture));
		return values.Count == 0 ? fallback : [.. values];
	}

	static int[] Read(string variable, int[] fallback) => Parse(Environment.GetEnvironmentVariable(variable), fallback);

	static int[] ReadPressure(string? list)
	{
		if (string.IsNullOrWhiteSpace(list)) return [0];
		return [.. list.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).Select(ThreadPoolPressure.Parse)];
	}
}

/// <summary>
/// Adds the reader-open and drain columns. Total time is BenchmarkDotNet's own Mean. The numbers come from the recorder in this process,
/// so they exist only for an in-process run (<c>--inprocess</c>, as bench-guard.ps1 runs); out of process the cells say so.
/// </summary>
public sealed class SyntheticConfig : ManualConfig
{
	public SyntheticConfig()
	{
		Add(DefaultConfig.Instance);
		AddColumn(new OpenTimeColumn("ReaderOpen", "Reader-open: from ExecuteReader until the reader is closed, summed over the readers of one operation. MEAN per operation over the iterations BenchmarkDotNet's Mean is made of (WorkloadActual minus the outliers it removed); the drain is inside it", static s => s.OpenUs),
			new OpenTimeColumn("Drain", "Time inside NextResult/NextResultAsync, per operation: MEAN over the same iterations as ReaderOpen", static s => s.DrainUs));
	}
}

sealed class OpenTimeColumn(string name, string legend, Func<MeasuredOpenSummary, double> pick) : IColumn
{
	public string Id => "Synthetic." + name;
	public string ColumnName => name + " (us)";
	public string Legend => legend;
	public bool AlwaysShow => true;
	public ColumnCategory Category => ColumnCategory.Custom;
	public int PriorityInCategory => 0;
	public bool IsNumeric => true;
	public UnitType UnitType => UnitType.Time;
	public bool IsAvailable(Summary summary) => true;
	public bool IsDefault(Summary summary, BenchmarkCase benchmarkCase) => false;
	public string GetValue(Summary summary, BenchmarkCase benchmarkCase) => GetValue(summary, benchmarkCase, SummaryStyle.Default);

	// Three decimals: the check script compares this with Mean, and a case of 100 ns would lose 5% to two.
	public string GetValue(Summary summary, BenchmarkCase benchmarkCase, SummaryStyle style)
	{
		if (!SyntheticBenchmarks.Results.TryGetValue(SyntheticBenchmarks.Key(benchmarkCase.Descriptor.WorkloadMethod.Name, benchmarkCase.Parameters.Items.Select(static p => (p.Name, p.Value))), out var recorded))
			return "n/a (not in-process)";
		if (summary[benchmarkCase] is not { } report) return "n/a (no report)";
		var actual = report.AllMeasurements.Where(static m => m.Is(IterationMode.Workload, IterationStage.Actual)).ToList();
		return MeasuredOpenTime.TrySummarize(recorded, actual, report.GetResultRuns(), out var s, out string reason)
			? pick(s).ToString("F3", System.Globalization.CultureInfo.InvariantCulture)
			: "n/a (" + reason + ")";
	}
}

/// <summary>
/// V0, V0b, V1 and V2, sync and async where the path differs, over the synthetic provider.
/// Run it in process (<c>--inprocess</c>) to get the ReaderOpen and Drain columns; BenchmarkDotNet's Mean is the total.
/// </summary>
[MemoryDiagnoser]
[Config(typeof(SyntheticConfig))]
public class SyntheticBenchmarks
{
	/// <summary>The WorkloadActual iterations the recorder saw for every case run in this process, by <see cref="Key"/>. Filled when a case is cleaned up.</summary>
	public static readonly ConcurrentDictionary<string, MeasuredIteration[]> Results = new();

	/// <summary>Files the recorder's iterations under the case (appended, so a second launch of the same case adds to the first) and logs a line.</summary>
	internal static void FileResults(string key, SyntheticRecorder recorder)
	{
		SyntheticIterationListener.Detach(recorder);
		var iterations = recorder.MeasuredIterations;
		Results.AddOrUpdate(key, iterations, (_, earlier) => [.. earlier, .. iterations]);
		var all = MeasuredOpenTime.MeanOfAll(iterations);
		Console.WriteLine($"// SYNTHETIC {key} {recorder.Summary()} | WorkloadActual iterations={all.Iterations}, per operation, mean over all of them (outliers not yet removed): reader-open={all.OpenUs:F3}us drain={all.DrainUs:F3}us");
	}

	public static string Key(string method, IEnumerable<(string Name, object Value)> parameters)
		=> method + "|" + string.Join(",", parameters.OrderBy(static p => p.Name, StringComparer.Ordinal).Select(static p => p.Name + "=" + p.Value));

	[ParamsSource(nameof(WidthsValues), Priority = 0)]
	public int Width { get; set; }

	[ParamsSource(nameof(RowsValues), Priority = 1)]
	public int Rows { get; set; }

	[ParamsSource(nameof(RowCostsValues), Priority = 2)]
	public int RowCost { get; set; }

	[ParamsSource(nameof(ExtraSetsValues), Priority = 3)]
	public int ExtraSets { get; set; }

	[ParamsSource(nameof(NextResultCostsValues), Priority = 4)]
	public int NextResultCost { get; set; }

	/// <summary>Consumer pace: Spin iterations per item for the variants that run caller code while the reader is open or stream (V3, V3s, V4a, V4b, V6c and their Dapper twins). 0 = off.</summary>
	[ParamsSource(nameof(PacesValues), Priority = 5)]
	public int Pace { get; set; }

	/// <summary>BS-SA: the provider needs a refill every this many rows (0 = never). A sync Read blocks for the refill; ReadAsync returns an incomplete Task finished from another thread.</summary>
	[ParamsSource(nameof(BufferRowsValues), Priority = 6)]
	public int BufferRows { get; set; }

	/// <summary>BS-SA: microseconds one refill takes.</summary>
	[ParamsSource(nameof(RefillUsValues), Priority = 7)]
	public int RefillUs { get; set; }

	/// <summary>BS-SA: busy thread-pool items kept running while the case is measured (0 = none). ODX_SYN_PRESSURE=auto is twice the processor count.</summary>
	[ParamsSource(nameof(PressuresValues), Priority = 8)]
	public int Pressure { get; set; }

	public static IEnumerable<int> WidthsValues => SyntheticParams.Widths;
	public static IEnumerable<int> RowsValues => SyntheticParams.Rows;
	public static IEnumerable<int> RowCostsValues => SyntheticParams.RowCosts;
	public static IEnumerable<int> ExtraSetsValues => SyntheticParams.ExtraSets;
	public static IEnumerable<int> NextResultCostsValues => SyntheticParams.NextResultCosts;
	public static IEnumerable<int> PacesValues => SyntheticParams.Paces;
	public static IEnumerable<int> BufferRowsValues => SyntheticParams.BufferRows;
	public static IEnumerable<int> RefillUsValues => SyntheticParams.RefillUs;
	public static IEnumerable<int> PressuresValues => SyntheticParams.Pressures;

	// The connection of this case; --verify drives the benchmark methods through Setup and reads its recorder.
	internal SyntheticConnection Connection { get; private set; } = null!;
	Func<System.Data.IDataRecord, SynRow> _hand = null!;
	Func<System.Data.IDataRecord, SynItem> _handM = null!;
	Hands _hands = null!;
	FHands _f = null!;
	UnsealedSyntheticConnection _connU = null!;
	Func<SyntheticConnection, System.Collections.IList> _k = null!;
	string _label = "";

	[GlobalSetup]
	public void Setup()
	{
		Connection = new SyntheticConnection(
			SyntheticTable.Create(Width, Rows),
			new SyntheticOptions { RowCostIterations = RowCost, ExtraResultSets = ExtraSets, NextResultCostIterations = NextResultCost, BufferRows = BufferRows, RefillCostUs = RefillUs });
		_hand = SyntheticVariants.Hand(Width);
		_handM = SyntheticVariantsB.HandMassaged(Width);
		_hands = Hands.For(Width);
		_f = FHands.For(Width); // DS1b-F: the trees are compiled and the method emitted here, once per case
		Console.WriteLine($"// ENV DOTNET_TieredPGO={Environment.GetEnvironmentVariable("DOTNET_TieredPGO") ?? "(unset)"} DOTNET_TieredCompilation={Environment.GetEnvironmentVariable("DOTNET_TieredCompilation") ?? "(unset)"}");
		_connU = new UnsealedSyntheticConnection(Connection.Table, Connection.Options); // F2u: the unsealed copy of the provider path over the same table and options (same recorder)
		_k = SyntheticVariantsC.K(Width);
		SyntheticIterationListener.Attach(Connection.Options.Recorder);
		ThreadPoolPressure.Start(Pressure); // BS-SA: busy before the first iteration; Cleanup stops it. Pressure 0 does nothing.
	}

	// The label is the benchmark method that ran, so the recorder's numbers can be filed under the case the column asks about.
	[GlobalCleanup]
	public void Cleanup()
	{
		ThreadPoolPressure.Stop();
		if (_label.Length == 0) return;
		var key = Key(_label, [(nameof(Width), Width), (nameof(Rows), Rows), (nameof(RowCost), RowCost), (nameof(ExtraSets), ExtraSets), (nameof(NextResultCost), NextResultCost), (nameof(Pace), Pace), (nameof(BufferRows), BufferRows), (nameof(RefillUs), RefillUs), (nameof(Pressure), Pressure)]);
		FileResults(key, Connection.Options.Recorder);
		if (_label.StartsWith("V9a", StringComparison.Ordinal))
			Console.WriteLine($"// SYNTHETIC {key} BufferBytes={SyntheticVariantsC.LastBufferBytes} per operation (rented array lengths x element size, plus the null bitmaps; ArrayPool memory, so NOT in Allocated); pool tally rented={PoolTally.Rented} returned={PoolTally.Returned}");
	}

	[Benchmark]
	public List<object[]> V0_Sync() { _label = nameof(V0_Sync); return SyntheticVariants.V0(Connection); }

	[Benchmark]
	public ValueTask<List<object[]>> V0_Async() { _label = nameof(V0_Async); return SyntheticVariants.V0Async(Connection); }

	[Benchmark]
	public List<SynRow> V0b_Sync() { _label = nameof(V0b_Sync); return SyntheticVariants.V0b(Connection); }

	[Benchmark]
	public ValueTask<List<SynRow>> V0b_Async() { _label = nameof(V0b_Async); return SyntheticVariants.V0bAsync(Connection); }

	[Benchmark(Baseline = true)]
	public List<SynRow> V1_Sync() { _label = nameof(V1_Sync); return SyntheticVariants.V1(Connection); }

	// V1 with a NULL policy (SynRowPolicy.cs): the cost of testing members for NULL. Throw is on each non-nullable member, Default is on the class.
	[Benchmark]
	public List<SynRowThrow> V1_Throw_Sync() { _label = nameof(V1_Throw_Sync); return Connection.Command(SyntheticVariants.Sql).Map<SynRowThrow>().ToList(); }

	[Benchmark]
	public List<SynRowDefault> V1_Default_Sync() { _label = nameof(V1_Default_Sync); return Connection.Command(SyntheticVariants.Sql).Map<SynRowDefault>().ToList(); }

	// ---- The NULL-rule merge-gate ladder, width 20 x 1,000 rows (ODX_SYN_WIDTHS=20 ODX_SYN_ROWS=1000) ----
	// Buffered: V1_Sync (runtime map, no policy) against V2_Sync (hand-written, no NULL test but the nullable members' own); V1_Throw_Sync and V1_Default_Sync (the runtime map on
	// the policy rows) against their hand-written bars V2_Throw_Sync and V2_Default_Sync, which build the same row types over the same typed getters (SyntheticVariantsNull.cs).
	// Throw on every non-nullable member / Default on every member: the two twins test that many members for NULL, so the pairs are like-for-like.
	[Benchmark]
	public List<SynRowThrow> V2_Throw_Sync() { _label = nameof(V2_Throw_Sync); WidthTwenty(); return SyntheticVariantsNull.V2Throw(Connection); }

	[Benchmark]
	public List<SynRowDefault> V2_Default_Sync() { _label = nameof(V2_Default_Sync); WidthTwenty(); return SyntheticVariantsNull.V2Default(Connection); }

	// Streaming: the same four rungs through Map(...).Stream(Timeout.InfiniteTimeSpan), consumed whole (SyntheticVariantsStream.cs; the library's default reads, no AsyncReads()).
	// Each returns the checksum of its loop. V2_Stream_Async is the bar of the other three.
	[Benchmark]
	public ValueTask<long> V1_Stream_Async() { _label = nameof(V1_Stream_Async); return SyntheticVariantsStream.V1(Connection); }

	// The stream models (SyntheticVariantsStream.Models): fast consumer, then a consumer that awaits Task.Yield() per row.
	[Benchmark]
	public ValueTask<long> V1_Model_Stream_Async() { _label = nameof(V1_Model_Stream_Async); return SyntheticVariantsStream.Models(Connection, SyntheticVariantsStream.Model.Stream, false); }

	[Benchmark]
	public ValueTask<long> V1_Model_OneRowChannel_Async() { _label = nameof(V1_Model_OneRowChannel_Async); return SyntheticVariantsStream.Models(Connection, SyntheticVariantsStream.Model.OneRowChannel, false); }

	[Benchmark]
	public ValueTask<long> V1_Model_Buffered_Async() { _label = nameof(V1_Model_Buffered_Async); return SyntheticVariantsStream.Models(Connection, SyntheticVariantsStream.Model.Buffered, false); }

	[Benchmark]
	public ValueTask<long> V1_Model_Pooled_Async() { _label = nameof(V1_Model_Pooled_Async); return SyntheticVariantsStream.Models(Connection, SyntheticVariantsStream.Model.Pooled, false); }

	[Benchmark]
	public ValueTask<long> V1_Model_Stream_Yield_Async() { _label = nameof(V1_Model_Stream_Yield_Async); return SyntheticVariantsStream.Models(Connection, SyntheticVariantsStream.Model.Stream, true); }

	[Benchmark]
	public ValueTask<long> V1_Model_OneRowChannel_Yield_Async() { _label = nameof(V1_Model_OneRowChannel_Yield_Async); return SyntheticVariantsStream.Models(Connection, SyntheticVariantsStream.Model.OneRowChannel, true); }

	[Benchmark]
	public ValueTask<long> V1_Model_Buffered_Yield_Async() { _label = nameof(V1_Model_Buffered_Yield_Async); return SyntheticVariantsStream.Models(Connection, SyntheticVariantsStream.Model.Buffered, true); }

	[Benchmark]
	public ValueTask<long> V1_Model_Pooled_Yield_Async() { _label = nameof(V1_Model_Pooled_Yield_Async); return SyntheticVariantsStream.Models(Connection, SyntheticVariantsStream.Model.Pooled, true); }
	[Benchmark]
	public ValueTask<long> V1_Throw_Stream_Async() { _label = nameof(V1_Throw_Stream_Async); return SyntheticVariantsStream.V1Throw(Connection); }

	[Benchmark]
	public ValueTask<long> V1_Default_Stream_Async() { _label = nameof(V1_Default_Stream_Async); return SyntheticVariantsStream.V1Default(Connection); }

	[Benchmark]
	public ValueTask<long> V2_Stream_Async() { _label = nameof(V2_Stream_Async); return SyntheticVariantsStream.V2(Connection, _hand); }

	[Benchmark]
	public ValueTask<List<SynRow>> V1_Async() { _label = nameof(V1_Async); return SyntheticVariants.V1Async(Connection); }

	[Benchmark]
	public ValueTask<List<SynRow>> V1_AsyncRead() { _label = nameof(V1_AsyncRead); return SyntheticVariants.V1AsyncRead(Connection); }

	[Benchmark]
	public List<SynRow> V2_Sync() { _label = nameof(V2_Sync); return SyntheticVariants.V2(Connection, _hand); }

	[Benchmark]
	public ValueTask<List<SynRow>> V2_Async() { _label = nameof(V2_Async); return SyntheticVariants.V2Async(Connection, _hand); }

	// ---- Gen and GenD (SG.md 5f): the prototype source generator's plain Map<T>() on the undecorated and the decorated twin (SyntheticGenerated.cs) ----
	// Not a like-for-like of V2 even at width 20: Gen and GenD build a twin class (GenRow20, GenRowD20) whose Title, Body, Tag and Blob are nullable, so the generated
	// reader tests those four for NULL and V2 (SynRow.Title etc. are also nullable, but V2 reads them with no test) does not. The like-for-like bars are Gen_T and Ctl_T
	// (the non-nullable twin) against V2 (see Gen_T below), and Gen against Ctl (the hand-written selector of the same twin, tests included). At widths 1 to 10 the twins
	// also have fewer members than the SynRow V2 builds, so they allocate less: no comparison with V2 there.
	[Benchmark]
	public object Gen_Sync() { _label = nameof(Gen_Sync); return SyntheticGenerated.Gen(Connection, Width); }

	[Benchmark]
	public object GenD_Sync() { _label = nameof(GenD_Sync); return SyntheticGenerated.GenD(Connection, Width); }

	// ---- The control and the decomposition of Gen against V2 (GenParity.cs) ----
	// Ctl, V2n and GP2 to GP7c read the 20 catalog columns at fixed ordinals (width 20 only), so at the catalog's other widths (1, 3, 5, 10) the provider has fewer
	// columns and they cannot run: each throws NotSupportedException (WidthTwenty) there, which BenchmarkDotNet reports as a failed case. Run them as
	//   ODX_SYN_WIDTHS=20 and a method filter (the names above), e.g. --filter "*SyntheticBenchmarks.Ctl_Sync" "*SyntheticBenchmarks.V2n_Sync"
	// (GenParity.cs, "Running these", has the list). The verify sweep (--verify) skips them at the other widths on its own.
	// Gen_T, its two controls (Ctl_T, CtlH_T) and V7a_T have a twin of the row type at widths 10 and 20.
	void TenOrTwenty()
	{
		if (Width is not (10 or 20))
			throw new NotSupportedException($"This method has a row type for widths 10 and 20 only (this case has width {Width}). Run with ODX_SYN_WIDTHS=10,20 and a method filter.");
	}

	void WidthTwenty()
	{
		if (Width != 20)
			throw new NotSupportedException($"This method reads 20 columns at fixed ordinals: width 20 only (this case has width {Width}). Run with ODX_SYN_WIDTHS=20 and a method filter.");
	}

	[Benchmark]
	public object Ctl_Sync() { _label = nameof(Ctl_Sync); WidthTwenty(); return SyntheticGenerated.Ctl(Connection); }

	// Why can a COPY of V2 read slower? Three controls (width 20), each isolating one candidate, all measured with time AND allocation (MemoryDiagnoser):
	//   V2b_Sync   V2's exact code path a SECOND time under another name (same selector, same delegate): V2_Sync against V2b_Sync is the noise of the run itself
	//              (ordering, tiering, the JIT's profile data); a difference between Ctl and V2 inside that gap is not a finding.
	//   CtlB_Sync  V2's selector copied into THIS assembly, producing GenRow20, Map(static readonly delegate): isolates the ROW TYPE (GenRow20 against SynRow) from the assembly.
	//   CtlS_Sync  Ctl's selector in the Generated assembly through a static readonly Func field, not a method group at each call: isolates DELEGATE CREATION per call.
	// (A fourth, V2's selector in the Generated assembly on SynRow, is impossible: SynRow is not visible there, the Generated project does not reference this one.)
	[Benchmark]
	public List<SynRow> V2b_Sync() { _label = nameof(V2b_Sync); WidthTwenty(); return SyntheticVariants.V2(Connection, _hand); }

	[Benchmark]
	public object CtlB_Sync() { _label = nameof(CtlB_Sync); WidthTwenty(); return SyntheticGenerated.CtlB(Connection); }

	[Benchmark]
	public object CtlS_Sync() { _label = nameof(CtlS_Sync); WidthTwenty(); return SyntheticGenerated.CtlS(Connection); }

	// The ladder at widths 10 and 20: Gen_T is the generated reader on the twin with V2's member types (Title, Body, Tag and Blob non-nullable, read without a NULL
	// test, as V2 reads them), Ctl_T is the hand-written selector of that twin in the same assembly (GeneratedControl.cs), V2's reads cell for cell. They
	// build a GenRowT20, not a SynRow. Gen_T enters through Map(RowMap) (the GeneratedRowMap hook: one bind per result set, SequentialAccess), Ctl_T through
	// Map(Func) (Default). Expected: Gen_T = Ctl_T = V2, up to the row type, the access mode and interface (IDataRecord) versus virtual (DbDataReader) calls.
	// At width 10 do not compare them with V2: V2 builds the 20-member SynRow there, the twin has ten members.
	[Benchmark]
	public object Gen_T_Sync() { _label = nameof(Gen_T_Sync); TenOrTwenty(); return SyntheticGenerated.GenT(Connection, Width); }

	// GenD_T: Gen_T's twin decorated, so its reader is trusted (constant ordinals, no look at the result), the assumptions a hand-written selector makes.
	// Its bar is CtlH_T; Gen_T beside it shows what the per-result-set name and type check of an undecorated model costs.
	[Benchmark]
	public object GenD_T_Sync() { _label = nameof(GenD_T_Sync); TenOrTwenty(); return SyntheticGenerated.GenDT(Connection, Width); }

	[Benchmark]
	public object Ctl_T_Sync() { _label = nameof(Ctl_T_Sync); TenOrTwenty(); return SyntheticGenerated.CtlT(Connection, Width); }

	// CtlH_T: Ctl_T's reads, hand-written as a static lambda and entered through the hook, like Gen_T (diagnostic: separates the access mode and entry from the generated code).
	[Benchmark]
	public object CtlH_T_Sync() { _label = nameof(CtlH_T_Sync); TenOrTwenty(); return SyntheticGenerated.CtlHT(Connection, Width); }

	// V2 with its selector a `static` lambda in a static readonly field (SyntheticVariants.Hand20L) instead of V2's method group: the delegate form the
	// generator emits for its literal-ordinal reader. Same body as V2's Read20; V2_Sync against V2L_Sync is the cost of the lambda form alone.
	[Benchmark]
	public List<SynRow> V2L_Sync() { _label = nameof(V2L_Sync); WidthTwenty(); return SyntheticVariants.V2(Connection, SyntheticVariants.Hand20L); }

	// V2 with its seven nullable members set only on a non-NULL cell (SyntheticVariants.Hand20I). The generator does not emit this form (it stores
	// the null, as V2 does): V2I measures what skipping that store would be worth.
	[Benchmark]
	public List<SynRow> V2I_Sync() { _label = nameof(V2I_Sync); WidthTwenty(); return SyntheticVariants.V2(Connection, SyntheticVariants.Hand20I); }

	// V2 with IsDBNull on every member: the check-every-member reader (the generator's former NULL semantics, GP1 in the first decomposition run). The generator
	// now reads a non-nullable member without a NULL test, as V2 does, so V2 (with Ctl_T) is the bar for Gen_T and Ctl (not V2n) is the bar for Gen; V2n is the
	// bar of GP2 to GP5 and stays for comparison with earlier runs.
	[Benchmark]
	public List<SynRow> V2n_Sync() { _label = nameof(V2n_Sync); WidthTwenty(); return SyntheticVariants.V2(Connection, GenParity.V2n); }

	[Benchmark]
	public List<SynRow> GP2_Sync() { _label = nameof(GP2_Sync); WidthTwenty(); return SyntheticVariants.V2(Connection, GenParity.GP2); }

	[Benchmark]
	public List<SynRow> GP3_Sync() { _label = nameof(GP3_Sync); WidthTwenty(); return SyntheticVariants.V2(Connection, GenParity.GP3); }

	[Benchmark]
	public List<SynRow> GP4_Sync() { _label = nameof(GP4_Sync); WidthTwenty(); return SyntheticVariants.V2(Connection, GenParity.GP4()); }

	[Benchmark]
	public List<SynRow> GP5_Sync() { _label = nameof(GP5_Sync); WidthTwenty(); return SyntheticVariants.V2(Connection, GenParity.GP5); }

	// GP6/GP6r: V2's read in one try/catch per row, without and with the row counter (the generated reader's error shape); equal to V2 if a try is free.
	[Benchmark]
	public List<SynRow> GP6_Sync() { _label = nameof(GP6_Sync); WidthTwenty(); return SyntheticVariants.V2(Connection, GenParity.GP6); }

	[Benchmark]
	public List<SynRow> GP6r_Sync() { _label = nameof(GP6r_Sync); WidthTwenty(); return SyntheticVariants.V2(Connection, GenParity.GP6r); }

	// GP7/GP7c: the raw loop (as V10r) with one try around it, and without: the loop placement, measurable only (no Core hook for a selector).
	[Benchmark]
	public List<SynRow> GP7_Sync() { _label = nameof(GP7_Sync); WidthTwenty(); return GenParity.GP7(Connection); }

	[Benchmark]
	public List<SynRow> GP7c_Sync() { _label = nameof(GP7c_Sync); WidthTwenty(); return GenParity.GP7c(Connection); }
	// ---- V3 to V6 (BS-B): the domain object is SynItem; Pace applies to V3, V3s, V4a, V4b, V6c only ----------------------------------------------------------------
	[Benchmark]
	public List<SynItem> V3_Sync() { _label = nameof(V3_Sync); return SyntheticVariantsB.V3(Connection, Pace); }

	[Benchmark]
	public ValueTask<List<SynItem>> V3_Async() { _label = nameof(V3_Async); return SyntheticVariantsB.V3Async(Connection, Pace); }

	[Benchmark]
	public ValueTask<List<SynItem>> V3s_Async() { _label = nameof(V3s_Async); return SyntheticVariantsB.V3s(Connection, Pace); }

	[Benchmark]
	public List<SynItem> V4a_Sync() { _label = nameof(V4a_Sync); return SyntheticVariantsB.V4a(Connection, Width, Pace); }

	[Benchmark]
	public ValueTask<List<SynItem>> V4a_Async() { _label = nameof(V4a_Async); return SyntheticVariantsB.V4aAsync(Connection, Width, Pace); }

	[Benchmark]
	public List<SynItem> V4b_Sync() { _label = nameof(V4b_Sync); return SyntheticVariantsB.V4b(Connection, Width, Pace); }

	[Benchmark]
	public ValueTask<List<SynItem>> V4b_Async() { _label = nameof(V4b_Async); return SyntheticVariantsB.V4bAsync(Connection, Width, Pace); }

	[Benchmark]
	public List<SynItem> V5_Sync() { _label = nameof(V5_Sync); return SyntheticVariantsB.V5(Connection); }

	[Benchmark]
	public ValueTask<List<SynItem>> V5_Async() { _label = nameof(V5_Async); return SyntheticVariantsB.V5Async(Connection); }

	[Benchmark]
	public List<SynItem> V6a_Sync() { _label = nameof(V6a_Sync); return SyntheticVariantsB.V6a(Connection, _handM); }

	[Benchmark]
	public ValueTask<List<SynItem>> V6a_Async() { _label = nameof(V6a_Async); return SyntheticVariantsB.V6aAsync(Connection, _handM); }

	// V6b: RESERVED for DS1a. No method.

	[Benchmark]
	public List<SynItem> V6c_Sync() { _label = nameof(V6c_Sync); return SyntheticVariantsB.V6c(Connection, Width, Pace); }

	[Benchmark]
	public ValueTask<List<SynItem>> V6c_Async() { _label = nameof(V6c_Async); return SyntheticVariantsB.V6cAsync(Connection, Width, Pace); }

	[Benchmark]
	public List<SynItem> V6d_Sync() { _label = nameof(V6d_Sync); return SyntheticVariantsB.V6d(Connection, Width); }

	[Benchmark]
	public ValueTask<List<SynItem>> V6d_Async() { _label = nameof(V6d_Async); return SyntheticVariantsB.V6dAsync(Connection, Width); }

	// ---- BS-C: the DS1a candidates (SyntheticVariantsC). V6b-F, V6b-E, V6b-K, V9a-on, V9b, V9d-M produce the massaged SynItem; V9c, V9d, V9e and V9a-off produce SynRow like V1 ----------------
	[Benchmark]
	public List<SynRow> V1_Fresh_Sync() { _label = nameof(V1_Fresh_Sync); return SyntheticVariantsC.V1Fresh(Connection); }

	// ---- DS1b-F (SyntheticVariantsF): V2's selector logic as the simple tier with a row-level try/catch (F0), a compiled tree (F1), a compiled tree over the concrete reader (F2), an emitted static method (F3) ----
	[Benchmark]
	public List<SynRow> F0_Sync() { _label = nameof(F0_Sync); return SyntheticVariantsF.F0(Connection, _f); }

	[Benchmark]
	public List<SynRow> F1_Sync() { _label = nameof(F1_Sync); return SyntheticVariantsF.F1(Connection, _f); }

	[Benchmark]
	public List<SynRow> F2_Sync() { _label = nameof(F2_Sync); return SyntheticVariantsF.F2(Connection, _f); }

	[Benchmark]
	public List<SynRow> F3_Sync() { _label = nameof(F3_Sync); return SyntheticVariantsF.F3(Connection, _f); }

	[Benchmark]
	public List<SynRow> F3r_Sync() { _label = nameof(F3r_Sync); return SyntheticVariantsF.F3r(Connection, _f); }

	[Benchmark]
	public List<SynRow> F1f_Sync() { _label = nameof(F1f_Sync); return SyntheticVariantsF.F1f(Connection, _f); }

	[Benchmark]
	public List<SynRow> F2u_Sync() { _label = nameof(F2u_Sync); return SyntheticVariantsF.F2u(_connU, _f); }

	[Benchmark]
	public List<SynRow> F4_Sync() { _label = nameof(F4_Sync); return SyntheticVariantsF.F4(Connection, _f); }

	[Benchmark]
	public List<SynRow> V9c_Db_Sync() { _label = nameof(V9c_Db_Sync); return SyntheticVariantsC.V9cDb(Connection, _hands); }

	[Benchmark]
	public List<SynRow> V9c_Syn_Sync() { _label = nameof(V9c_Syn_Sync); return SyntheticVariantsC.V9cSyn(Connection, _hands); }

	[Benchmark]
	public List<SynRow> V9d_Sync() { _label = nameof(V9d_Sync); return SyntheticVariantsC.V9d(Connection, _hands); }

	[Benchmark]
	public List<SynItem> V9d_M_Sync() { _label = nameof(V9d_M_Sync); return SyntheticVariantsC.V9dM(Connection, _hands); }

	[Benchmark]
	public List<SynRow> V9e_Sync() { _label = nameof(V9e_Sync); return SyntheticVariantsC.V9e(Connection, _hands); }

	[Benchmark]
	public List<SynItem> V6b_F_Sync() { _label = nameof(V6b_F_Sync); return SyntheticVariantsC.V6bF(Connection, _hands); }

	[Benchmark]
	public List<SynItem> V6b_E_Sync() { _label = nameof(V6b_E_Sync); return SyntheticVariantsC.V6bE(Connection, _hands); }

	[Benchmark]
	public System.Collections.IList V6b_K_Sync() { _label = nameof(V6b_K_Sync); return _k(Connection); }

	[Benchmark]
	public List<SynItem> V9a_On_Sync() { _label = nameof(V9a_On_Sync); return SyntheticVariantsC.V9aOn(Connection, _hands); }

	[Benchmark]
	public List<SynRow> V9a_Off_Sync() { _label = nameof(V9a_Off_Sync); return SyntheticVariantsC.V9aOff(Connection, _hands); }

	[Benchmark]
	public List<SynItem> V9b_Sync() { _label = nameof(V9b_Sync); return SyntheticVariantsC.V9b(Connection, Width); }

	// ---- V7: Dapper, the shapes it can do (SyntheticDapper lists the ones it cannot) ----------------------------------------------------------------
	[Benchmark]
	public List<SynRow> V7_V1_Sync() { _label = nameof(V7_V1_Sync); return SyntheticDapper.V1(Connection); }

	// V7a: the V7_V1 call through Dapper.AOT's intercepted path (SyntheticDapperAot.cs)
	[Benchmark]
	public List<SynRow> V7a_V1_Sync() { _label = nameof(V7a_V1_Sync); return SyntheticDapperAot.V1(Connection); }

	// V7a_T: Dapper.AOT building Gen_T's row type, to compare with Gen_T (V7a_V1 builds a SynRow).
	[Benchmark]
	public object V7a_T_Sync() { _label = nameof(V7a_T_Sync); TenOrTwenty(); return SyntheticDapperAot.T(Connection, Width); }

	[Benchmark]
	public Task<List<SynRow>> V7_V1_Async() { _label = nameof(V7_V1_Async); return SyntheticDapper.V1Async(Connection); }

	[Benchmark]
	public List<SynItem> V7_V3_Sync() { _label = nameof(V7_V3_Sync); return SyntheticDapper.V3(Connection, Pace); }

	[Benchmark]
	public Task<List<SynItem>> V7_V3s_Async() { _label = nameof(V7_V3s_Async); return SyntheticDapper.V3s(Connection, Pace); }

	[Benchmark]
	public List<SynItem> V7_V5_Sync() { _label = nameof(V7_V5_Sync); return SyntheticDapper.V5(Connection); }

	[Benchmark]
	public Task<List<SynItem>> V7_V5_Async() { _label = nameof(V7_V5_Async); return SyntheticDapper.V5Async(Connection); }

	[Benchmark]
	public List<SynItem> V7_V6c_Sync() { _label = nameof(V7_V6c_Sync); return SyntheticDapper.V6c(Connection, Width, Pace); }

	[Benchmark]
	public List<SynItem> V7_V6d_Sync() { _label = nameof(V7_V6d_Sync); return SyntheticDapper.V6d(Connection, Width); }

	[Benchmark]
	public Task<List<SynItem>> V7_V6d_Async() { _label = nameof(V7_V6d_Async); return SyntheticDapper.V6dAsync(Connection, Width); }

	// ---- V10: the code a Map<T>() source generator would emit (GeneratorShaped.cs): ordinals once per result set by name, typed getters ----------------------------------------------------------------
	// V10 runs inside ODX's loop through Map(Func<IDataRecord,T>), the nearest public entry (not delegate-free); V10r is the raw loop on DbDataReader; V10c the raw loop on the sealed SyntheticReader.
	[Benchmark]
	public List<SynRow> V10_Sync() { _label = nameof(V10_Sync); return GeneratorShaped.V10(Connection, GeneratorShaped.Sql); }

	[Benchmark]
	public List<SynRow> V10r_Sync() { _label = nameof(V10r_Sync); return GeneratorShaped.V10r(Connection, GeneratorShaped.Sql); }

	[Benchmark]
	public List<SynRow> V10c_Sync() { _label = nameof(V10c_Sync); return GeneratorShaped.V10c(Connection, GeneratorShaped.Sql); }

	// V10i: V10 with the row method AggressiveInlining, called exactly as V10 calls it. V10L: the whole read loop generated for SynRow (ordinals once, the mapping inline in the loop), in ExecuteReader's callback.
	[Benchmark]
	public List<SynRow> V10i_Sync() { _label = nameof(V10i_Sync); return GeneratorShaped.V10i(Connection, GeneratorShaped.Sql); }

	[Benchmark]
	public List<SynRow> V10L_Sync() { _label = nameof(V10L_Sync); return GeneratorShaped.V10L(Connection, GeneratorShaped.Sql); }

	// V10ri / V10rn: the raw loop of V10r calling the AggressiveInlining / the NoInlining row method directly (hand-written: inlined / called, not inlined; V10L is the fused loop).
	[Benchmark]
	public List<SynRow> V10ri_Sync() { _label = nameof(V10ri_Sync); return GeneratorShaped.V10ri(Connection, GeneratorShaped.Sql); }

	[Benchmark]
	public List<SynRow> V10rn_Sync() { _label = nameof(V10rn_Sync); return GeneratorShaped.V10rn(Connection, GeneratorShaped.Sql); }

	// V10k / V10kri / V10kL: the required-members forms (no presence branch per row; a missing column throws at resolve time): NoInlining call like V10rn, AggressiveInlining call like V10ri, the fused loop like V10L.
	[Benchmark]
	public List<SynRow> V10k_Sync() { _label = nameof(V10k_Sync); return GeneratorShaped.V10k(Connection, GeneratorShaped.Sql, Width); }

	[Benchmark]
	public List<SynRow> V10kri_Sync() { _label = nameof(V10kri_Sync); return GeneratorShaped.V10kri(Connection, GeneratorShaped.Sql, Width); }

	[Benchmark]
	public List<SynRow> V10kL_Sync() { _label = nameof(V10kL_Sync); return GeneratorShaped.V10kL(Connection, GeneratorShaped.Sql, Width); }
}

/// <summary>
/// V8: the scalar (1 row x 1 column) variants, library and Dapper, over a width-1, 1-row table. No parameters (the shape is fixed).
/// Run in process for the ReaderOpen and Drain columns, as for <see cref="SyntheticBenchmarks"/>.
/// </summary>
[MemoryDiagnoser]
[Config(typeof(SyntheticConfig))]
public class SyntheticScalarBenchmarks
{
	SyntheticConnection _conn = null!;
	string _label = "";

	[GlobalSetup]
	public void Setup()
	{
		_conn = new SyntheticConnection(SyntheticTable.Create(1, 1), new SyntheticOptions());
		SyntheticIterationListener.Attach(_conn.Options.Recorder);
	}

	[GlobalCleanup]
	public void Cleanup()
	{
		if (_label.Length == 0) return;
		SyntheticBenchmarks.FileResults(SyntheticBenchmarks.Key(_label, []), _conn.Options.Recorder);
	}

	[Benchmark(Baseline = true)]
	public int V8a_Sync() { _label = nameof(V8a_Sync); return SyntheticVariantsB.V8a(_conn); }

	[Benchmark]
	public ValueTask<int> V8a_Async() { _label = nameof(V8a_Async); return SyntheticVariantsB.V8aAsync(_conn); }

	[Benchmark]
	public int V8b_Sync() { _label = nameof(V8b_Sync); return SyntheticVariantsB.V8b(_conn); }

	[Benchmark]
	public ValueTask<int> V8b_Async() { _label = nameof(V8b_Async); return SyntheticVariantsB.V8bAsync(_conn); }

	[Benchmark]
	public int V8c_Sync() { _label = nameof(V8c_Sync); return SyntheticVariantsB.V8c(_conn); }

	[Benchmark]
	public ValueTask<int> V8c_Async() { _label = nameof(V8c_Async); return SyntheticVariantsB.V8cAsync(_conn); }

	[Benchmark]
	public int V7_V8a_Sync() { _label = nameof(V7_V8a_Sync); return SyntheticDapper.V8a(_conn); }

	[Benchmark]
	public Task<int> V7_V8a_Async() { _label = nameof(V7_V8a_Async); return SyntheticDapper.V8aAsync(_conn); }

	[Benchmark]
	public int V7_V8b_Sync() { _label = nameof(V7_V8b_Sync); return SyntheticDapper.V8b(_conn); }

	[Benchmark]
	public Task<int> V7_V8b_Async() { _label = nameof(V7_V8b_Async); return SyntheticDapper.V8bAsync(_conn); }
}

/// <summary>
/// The DateTimeOffset scenario (DS1a 3.1 point 4), outside the width ladder: a three-column table (Id, Title, When), parameter Rows only.
/// <c>Dto_*</c> read When as a DateTimeOffset (no typed getter exists, so the plan reads it by GetValue, which boxes); <c>Dt_V1</c> is the control with a DateTime.
/// Run in process for the ReaderOpen and Drain columns, as for <see cref="SyntheticBenchmarks"/>.
/// </summary>
[MemoryDiagnoser]
[Config(typeof(SyntheticConfig))]
public class SyntheticShapeBenchmarks
{
	[ParamsSource(nameof(RowsValues))]
	public int Rows { get; set; }

	public static IEnumerable<int> RowsValues => SyntheticParams.Rows;

	SyntheticConnection _dto = null!, _dt = null!;
	string _label = "";

	[GlobalSetup]
	public void Setup()
	{
		_dto = new SyntheticConnection(SyntheticTable.Create(SyntheticCatalog.DateTimeOffsetColumns, Rows), new SyntheticOptions());
		_dt = new SyntheticConnection(SyntheticTable.Create(SyntheticCatalog.DateTimeColumns, Rows), new SyntheticOptions { Recorder = _dto.Options.Recorder });
		SyntheticIterationListener.Attach(_dto.Options.Recorder);
	}

	[GlobalCleanup]
	public void Cleanup()
	{
		if (_label.Length == 0) return;
		SyntheticBenchmarks.FileResults(SyntheticBenchmarks.Key(_label, [(nameof(Rows), Rows)]), _dto.Options.Recorder);
	}

	[Benchmark]
	public List<DtoRow> Dto_V1_Sync() { _label = nameof(Dto_V1_Sync); return SyntheticVariantsC.DtoV1(_dto); }

	[Benchmark]
	public List<DtRow> Dt_V1_Sync() { _label = nameof(Dt_V1_Sync); return SyntheticVariantsC.DtV1(_dt); }

	[Benchmark]
	public List<DtoRow> Dto_HandBoxed_Sync() { _label = nameof(Dto_HandBoxed_Sync); return SyntheticVariantsC.DtoHandBoxed(_dto); }

	[Benchmark]
	public List<DtoRow> Dto_HandTyped_Sync() { _label = nameof(Dto_HandTyped_Sync); return SyntheticVariantsC.DtoHandTyped(_dto); }
}

/// <summary>
/// Item 11: the one-off <c>Map&lt;T&gt;(pair)</c> and <c>Map&lt;T&gt;(params pairs)</c> overloads build a map on every call; a declared map is built once.
/// One row, width 3, no parameters. OneOff_* use the params overload with three pairs; Declared_* use a RowMap field. List and First of each.
/// </summary>
[MemoryDiagnoser]
[Config(typeof(SyntheticConfig))]
public class OneOffOverloadBenchmarks
{
	public const int Width = 3, Rows = 1;

	SyntheticConnection _conn = null!;
	string _label = "";

	[GlobalSetup]
	public void Setup()
	{
		_conn = new SyntheticConnection(SyntheticTable.Create(Width, Rows), new SyntheticOptions());
		SyntheticIterationListener.Attach(_conn.Options.Recorder);
	}

	[GlobalCleanup]
	public void Cleanup()
	{
		if (_label.Length == 0) return;
		SyntheticBenchmarks.FileResults(SyntheticBenchmarks.Key(_label, []), _conn.Options.Recorder);
	}

	[Benchmark]
	public List<SynRow> OneOff_List_Sync() { _label = nameof(OneOff_List_Sync); return SyntheticVariantsC.OneOffList(_conn); }

	[Benchmark]
	public SynRow OneOff_First_Sync() { _label = nameof(OneOff_First_Sync); return SyntheticVariantsC.OneOffFirst(_conn); }

	[Benchmark]
	public List<SynRow> Declared_List_Sync() { _label = nameof(Declared_List_Sync); return SyntheticVariantsC.DeclaredList(_conn); }

	[Benchmark]
	public SynRow Declared_First_Sync() { _label = nameof(Declared_First_Sync); return SyntheticVariantsC.DeclaredFirst(_conn); }
}
