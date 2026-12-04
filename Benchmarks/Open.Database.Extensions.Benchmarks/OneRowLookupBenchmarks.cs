using System.Data;
using System.Diagnostics.CodeAnalysis;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;

namespace Open.Database.Extensions.Benchmarks;

// The one-row terminals (First, FirstOrDefault, Single, SingleOrDefault, synchronous and asynchronous) of a
// mapped reader, over an in-memory DataTableReader (no database), against reading the one row by hand.
// A lookup by key is the typical use, so the cost that matters is the fixed cost of one call: time and
// allocated bytes at one row, and at 100 rows for the First pair, which must stop after the first.
//
// This is the BEFORE shape of the terminals: the change that would put the First/Single bodies onto the
// FirstOrDefault/SingleOrDefault ones (a private helper that returns found and the row) is measured against these.
//
//   Hand_One    read one row with the same selector: Read (or ReadAsync) once, build the row (the baseline).
//   Hand_Single_One  the same, then a second Read to check there is no more, as Single must: the like-for-like of Single_.
//   Every async variant has the same shape: one async method that creates, uses and disposes its reader.
//   First_ / FirstOrDefault_  on a table of 100 rows (the terminal must stop after the first) and on a table of one row.
//   Single_ / SingleOrDefault_  on a table of one row (more rows would throw).
//
// Every variant returns its row, so the harness consumes it. The selector is a delegate field, as in the
// copy-out benchmarks, so the library and the hand-written read pay for it alike. Row kinds: int, a class with a string.
// Filters: *OneRowInt*  *OneRowClass*, and within them *Sync_* or *Async_*.
// Not run by the change that added it: the timed run needs a quiet machine.
// OneRowChecks (--verify-onerow) checks, without BenchmarkDotNet, that every variant gives the row of the hand-written read.
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
public abstract class OneRowLookupBenchmarks<T>
{
	const int ManyRows = 100;

	DataTable _one = null!;
	DataTable _many = null!;
	Func<IDataRecord, T> _read = null!;

	protected abstract Func<IDataRecord, T> Selector { get; }

	[GlobalSetup]
	public void Setup()
	{
		_one = Table(1);
		_many = Table(ManyRows);
		_read = Selector;
	}

	[GlobalCleanup]
	public void Cleanup()
	{
		_one.Dispose();
		_many.Dispose();
	}

	static DataTable Table(int rows)
	{
		var table = new DataTable();
		table.Columns.Add("Id", typeof(int));
		table.Columns.Add("Name", typeof(string));
		for (int i = 0; i < rows; i++) table.Rows.Add(i + 1, "name");
		return table;
	}

	// ---- synchronous ------------------------------------------------------

	[Benchmark(Baseline = true), BenchmarkCategory("Sync")]
	public T Sync_Hand_One()
	{
		using DataTableReader reader = _one.CreateDataReader();
		return reader.Read() ? _read(reader) : throw new InvalidOperationException("no row");
	}

	// What Single does by contract: the one row, then a check that there is no second. Not the baseline: the row of Hand_One is.
	[Benchmark, BenchmarkCategory("Sync")]
	public T Sync_Hand_Single_One()
	{
		using DataTableReader reader = _one.CreateDataReader();
		if (!reader.Read()) throw new InvalidOperationException("no row");

		T row = _read(reader);
		return reader.Read() ? throw new InvalidOperationException("more than one row") : row;
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public T Sync_First_One()
	{
		using DataTableReader reader = _one.CreateDataReader();
		return reader.Map(_read).First();
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public T Sync_First_Many()
	{
		using DataTableReader reader = _many.CreateDataReader();
		return reader.Map(_read).First();
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public T? Sync_FirstOrDefault_One()
	{
		using DataTableReader reader = _one.CreateDataReader();
		return reader.Map(_read).FirstOrDefault();
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public T? Sync_FirstOrDefault_Many()
	{
		using DataTableReader reader = _many.CreateDataReader();
		return reader.Map(_read).FirstOrDefault();
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public T Sync_Single_One()
	{
		using DataTableReader reader = _one.CreateDataReader();
		return reader.Map(_read).Single();
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public T? Sync_SingleOrDefault_One()
	{
		using DataTableReader reader = _one.CreateDataReader();
		return reader.Map(_read).SingleOrDefault();
	}

	// ---- asynchronous -----------------------------------------------------

	[Benchmark(Baseline = true), BenchmarkCategory("Async")]
	[SuppressMessage("Roslynator", "RCS1261:Resource can be disposed asynchronously", Justification = SuppressionReasons.SyncDispose)]
	public async ValueTask<T> Async_Hand_One()
	{
		using DataTableReader reader = _one.CreateDataReader();
		return await reader.ReadAsync().ConfigureAwait(false) ? _read(reader) : throw new InvalidOperationException("no row");
	}

	[Benchmark, BenchmarkCategory("Async")]
	[SuppressMessage("Roslynator", "RCS1261:Resource can be disposed asynchronously", Justification = SuppressionReasons.SyncDispose)]
	public async ValueTask<T> Async_Hand_Single_One()
	{
		using DataTableReader reader = _one.CreateDataReader();
		if (!await reader.ReadAsync().ConfigureAwait(false)) throw new InvalidOperationException("no row");

		T row = _read(reader);
		return await reader.ReadAsync().ConfigureAwait(false) ? throw new InvalidOperationException("more than one row") : row;
	}

	[Benchmark, BenchmarkCategory("Async")]
	[SuppressMessage("Roslynator", "RCS1261:Resource can be disposed asynchronously", Justification = SuppressionReasons.SyncDispose)]
	public async ValueTask<T> Async_First_One()
	{
		using DataTableReader reader = _one.CreateDataReader();
		return await reader.Map(_read).FirstAsync().ConfigureAwait(false);
	}

	[Benchmark, BenchmarkCategory("Async")]
	[SuppressMessage("Roslynator", "RCS1261:Resource can be disposed asynchronously", Justification = SuppressionReasons.SyncDispose)]
	public async ValueTask<T> Async_First_Many()
	{
		using DataTableReader reader = _many.CreateDataReader();
		return await reader.Map(_read).FirstAsync().ConfigureAwait(false);
	}

	[Benchmark, BenchmarkCategory("Async")]
	[SuppressMessage("Roslynator", "RCS1261:Resource can be disposed asynchronously", Justification = SuppressionReasons.SyncDispose)]
	public async ValueTask<T?> Async_FirstOrDefault_One()
	{
		using DataTableReader reader = _one.CreateDataReader();
		return await reader.Map(_read).FirstOrDefaultAsync().ConfigureAwait(false);
	}

	[Benchmark, BenchmarkCategory("Async")]
	[SuppressMessage("Roslynator", "RCS1261:Resource can be disposed asynchronously", Justification = SuppressionReasons.SyncDispose)]
	public async ValueTask<T?> Async_FirstOrDefault_Many()
	{
		using DataTableReader reader = _many.CreateDataReader();
		return await reader.Map(_read).FirstOrDefaultAsync().ConfigureAwait(false);
	}

	[Benchmark, BenchmarkCategory("Async")]
	[SuppressMessage("Roslynator", "RCS1261:Resource can be disposed asynchronously", Justification = SuppressionReasons.SyncDispose)]
	public async ValueTask<T> Async_Single_One()
	{
		using DataTableReader reader = _one.CreateDataReader();
		return await reader.Map(_read).SingleAsync().ConfigureAwait(false);
	}

	[Benchmark, BenchmarkCategory("Async")]
	[SuppressMessage("Roslynator", "RCS1261:Resource can be disposed asynchronously", Justification = SuppressionReasons.SyncDispose)]
	public async ValueTask<T?> Async_SingleOrDefault_One()
	{
		using DataTableReader reader = _one.CreateDataReader();
		return await reader.Map(_read).SingleOrDefaultAsync().ConfigureAwait(false);
	}

	// The same calls, for the checks: every variant by name.
	internal object? Run(string variant) => variant switch
	{
		nameof(Sync_Hand_One) => Sync_Hand_One(),
		nameof(Sync_Hand_Single_One) => Sync_Hand_Single_One(),
		nameof(Sync_First_One) => Sync_First_One(),
		nameof(Sync_First_Many) => Sync_First_Many(),
		nameof(Sync_FirstOrDefault_One) => Sync_FirstOrDefault_One(),
		nameof(Sync_FirstOrDefault_Many) => Sync_FirstOrDefault_Many(),
		nameof(Sync_Single_One) => Sync_Single_One(),
		nameof(Sync_SingleOrDefault_One) => Sync_SingleOrDefault_One(),
		nameof(Async_Hand_One) => Async_Hand_One().AsTask().GetAwaiter().GetResult(),
		nameof(Async_Hand_Single_One) => Async_Hand_Single_One().AsTask().GetAwaiter().GetResult(),
		nameof(Async_First_One) => Async_First_One().AsTask().GetAwaiter().GetResult(),
		nameof(Async_First_Many) => Async_First_Many().AsTask().GetAwaiter().GetResult(),
		nameof(Async_FirstOrDefault_One) => Async_FirstOrDefault_One().AsTask().GetAwaiter().GetResult(),
		nameof(Async_FirstOrDefault_Many) => Async_FirstOrDefault_Many().AsTask().GetAwaiter().GetResult(),
		nameof(Async_Single_One) => Async_Single_One().AsTask().GetAwaiter().GetResult(),
		nameof(Async_SingleOrDefault_One) => Async_SingleOrDefault_One().AsTask().GetAwaiter().GetResult(),
		_ => throw new ArgumentException(variant, nameof(variant)),
	};
}

/// <summary>The names of every variant of the one-row benchmarks, for the checks.</summary>
static class OneRowVariants
{
	public static readonly string[] Names =
	[
		nameof(OneRowLookupBenchmarks<>.Sync_Hand_One),
		nameof(OneRowLookupBenchmarks<>.Sync_Hand_Single_One),
		nameof(OneRowLookupBenchmarks<>.Sync_First_One),
		nameof(OneRowLookupBenchmarks<>.Sync_First_Many),
		nameof(OneRowLookupBenchmarks<>.Sync_FirstOrDefault_One),
		nameof(OneRowLookupBenchmarks<>.Sync_FirstOrDefault_Many),
		nameof(OneRowLookupBenchmarks<>.Sync_Single_One),
		nameof(OneRowLookupBenchmarks<>.Sync_SingleOrDefault_One),
		nameof(OneRowLookupBenchmarks<>.Async_Hand_One),
		nameof(OneRowLookupBenchmarks<>.Async_Hand_Single_One),
		nameof(OneRowLookupBenchmarks<>.Async_First_One),
		nameof(OneRowLookupBenchmarks<>.Async_First_Many),
		nameof(OneRowLookupBenchmarks<>.Async_FirstOrDefault_One),
		nameof(OneRowLookupBenchmarks<>.Async_FirstOrDefault_Many),
		nameof(OneRowLookupBenchmarks<>.Async_Single_One),
		nameof(OneRowLookupBenchmarks<>.Async_SingleOrDefault_One),
	];
}

/// <summary>A row that is a class with a string.</summary>
public sealed class OneRowClassRow(int id, string name)
{
	public int Id { get; } = id;

	public string Name { get; } = name;
}

[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
public class OneRowInt : OneRowLookupBenchmarks<int>
{
	protected override Func<IDataRecord, int> Selector { get; } = static r => r.GetInt32(0);
}

[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
public class OneRowClass : OneRowLookupBenchmarks<OneRowClassRow>
{
	protected override Func<IDataRecord, OneRowClassRow> Selector { get; } = static r => new(r.GetInt32(0), r.GetString(1));
}
