using System.Buffers;
using System.Collections.Immutable;
using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using Open.Database.Extensions.Core;

namespace Open.Database.Extensions.Benchmarks;

// The copy-out collectors (the terminals that hand the caller a list, an array or an immutable array)
// against the ways a caller would write the same thing by hand, over an in-memory DataTableReader
// (no database, no provider: the read itself costs the same in every variant).
//
//   Chain_*       the library's terminal as shipped: rows into pooled chunks, one copy out, the chunks
//                 cleared on the way back (value rows too: the copy-out rule when no pool is offered).
//   RawChain_*    the same chunk chain and copy-out as Chain_*, in the same raw read loop as List_Grow: no Map view,
//                 no abandon, none of the terminal's plumbing, so the difference to List_Grow is the collection strategy alone.
//                 Chain_* minus RawChain_* is what the terminal path itself costs. Needs the benchmark assembly to see
//                 Core's internals (InternalsVisibleTo in the Core project).
//   List_Grow     a List<T> that grows, Add per row.
//   List_ToArray  that list, then ToArray().
//   Builder_      ImmutableArray.CreateBuilder<T>() of unknown capacity, then ToImmutable().
//   Scratch_      a prototype that is NOT in the library: the first 8 rows go into a stack scratch buffer and
//                 only the ninth rents a pooled chunk, as System.Linq's internal builder does for ToArray
//                 (see the note on ScratchChain). Synchronous only: a ref struct cannot live across an await.
//
// Every variant reads through the same selector and returns its collection, which the harness consumes.
// The selector is a delegate field, so the library and the hand-written loops pay for it alike.
// Row kinds (one class each): int, a 16-byte struct, a class with a string.
// Filters: *CopyOutInt*  *CopyOutSmallStruct*  *CopyOutClass*, and within them *Sync_* or *Async_*.
// Rows come from ODX_COPYOUT_ROWS (default 0,1,5,10,100,1000,100000).
// Not run by the change that added it: the timed run needs a quiet machine.
// CopyOutChecks (--verify-copyout) checks, without BenchmarkDotNet, that every variant gives the same rows.
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory, BenchmarkLogicalGroupRule.ByParams)]
public abstract class CopyOutCollectorBenchmarks<T>
{
	[ParamsSource(nameof(RowsValues))]
	public int Rows { get; set; }

	public IEnumerable<int> RowsValues()
	{
		string? value = Environment.GetEnvironmentVariable("ODX_COPYOUT_ROWS");
		return string.IsNullOrWhiteSpace(value)
			? [0, 1, 5, 10, 100, 1000, 100_000]
			: value.Split(',').Select(static s => int.Parse(s.Trim()));
	}

	DataTable _table = null!;
	Func<IDataRecord, T> _read = null!;

	protected abstract Func<IDataRecord, T> Selector { get; }

	[GlobalSetup]
	public void Setup()
	{
		var table = new DataTable();
		table.Columns.Add("Id", typeof(int));
		table.Columns.Add("Score", typeof(long));
		table.Columns.Add("Name", typeof(string));
		for (int i = 0; i < Rows; i++) table.Rows.Add(i, i * 2L, "name");
		_table = table;
		_read = Selector;
	}

	[GlobalCleanup]
	public void Cleanup() => _table.Dispose();

	// ---- synchronous ------------------------------------------------------

	[Benchmark, BenchmarkCategory("Sync")]
	public List<T> Sync_Chain_ToList()
	{
		using DataTableReader reader = _table.CreateDataReader();
		return reader.Map(_read).ToList();
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public T[] Sync_Chain_ToArray()
	{
		using DataTableReader reader = _table.CreateDataReader();
		return reader.Map(_read).ToArray();
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public ImmutableArray<T> Sync_Chain_ToImmutableArray()
	{
		using DataTableReader reader = _table.CreateDataReader();
		return reader.Map(_read).ToImmutableArray();
	}

	[Benchmark(Baseline = true), BenchmarkCategory("Sync")]
	public List<T> Sync_List_Grow()
	{
		using DataTableReader reader = _table.CreateDataReader();
		var list = new List<T>();
		while (reader.Read()) list.Add(_read(reader));
		return list;
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public T[] Sync_List_ToArray()
	{
		using DataTableReader reader = _table.CreateDataReader();
		var list = new List<T>();
		while (reader.Read()) list.Add(_read(reader));
		return list.ToArray();
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public ImmutableArray<T> Sync_Builder_ToImmutable()
	{
		using DataTableReader reader = _table.CreateDataReader();
		ImmutableArray<T>.Builder builder = ImmutableArray.CreateBuilder<T>();
		while (reader.Read()) builder.Add(_read(reader));
		return builder.ToImmutable();
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public List<T> Sync_Scratch_ToList()
	{
		using DataTableReader reader = _table.CreateDataReader();
		Scratch8<T> scratch = default;
		// Not a using variable: that is read-only, and Add would run on a copy.
		var chain = new ScratchChain<T>(scratch);
		try
		{
			while (reader.Read()) chain.Add(_read(reader));
			return chain.ToList();
		}
		finally
		{
			chain.Dispose();
		}
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public T[] Sync_Scratch_ToArray()
	{
		using DataTableReader reader = _table.CreateDataReader();
		Scratch8<T> scratch = default;
		var chain = new ScratchChain<T>(scratch);
		try
		{
			while (reader.Read()) chain.Add(_read(reader));
			return chain.ToArray();
		}
		finally
		{
			chain.Dispose();
		}
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public List<T> Sync_RawChain_ToList()
	{
		using DataTableReader reader = _table.CreateDataReader();
		using ChunkChain<T> chain = ChunkChain<T>.Rent(Views.Defaults<T>.Config);
		while (reader.Read()) chain.Add(_read(reader));
		return chain.ToList();
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public T[] Sync_RawChain_ToArray()
	{
		using DataTableReader reader = _table.CreateDataReader();
		using ChunkChain<T> chain = ChunkChain<T>.Rent(Views.Defaults<T>.Config);
		while (reader.Read()) chain.Add(_read(reader));
		return chain.ToArray();
	}

	[Benchmark, BenchmarkCategory("Sync")]
	public ImmutableArray<T> Sync_RawChain_ToImmutableArray()
	{
		using DataTableReader reader = _table.CreateDataReader();
		using ChunkChain<T> chain = ChunkChain<T>.Rent(Views.Defaults<T>.Config);
		while (reader.Read()) chain.Add(_read(reader));
		return default(ImmutableArrayBuild<T>).Build(chain);
	}

	// ---- asynchronous -----------------------------------------------------

	[Benchmark, BenchmarkCategory("Async")]
	public ValueTask<List<T>> Async_Chain_ToList()
	{
		DataTableReader reader = _table.CreateDataReader();
		return Finish(reader, reader.Map(_read).ToListAsync());
	}

	[Benchmark, BenchmarkCategory("Async")]
	public ValueTask<T[]> Async_Chain_ToArray()
	{
		DataTableReader reader = _table.CreateDataReader();
		return Finish(reader, reader.Map(_read).ToArrayAsync());
	}

	[Benchmark, BenchmarkCategory("Async")]
	public ValueTask<ImmutableArray<T>> Async_Chain_ToImmutableArray()
	{
		DataTableReader reader = _table.CreateDataReader();
		return Finish(reader, reader.Map(_read).ToImmutableArrayAsync());
	}

	[Benchmark(Baseline = true), BenchmarkCategory("Async")]
	[SuppressMessage("Roslynator", "RCS1261:Resource can be disposed asynchronously", Justification = SuppressionReasons.SyncDispose)]
	public async ValueTask<List<T>> Async_List_Grow()
	{
		using DataTableReader reader = _table.CreateDataReader();
		var list = new List<T>();
		while (await reader.ReadAsync().ConfigureAwait(false)) list.Add(_read(reader));
		return list;
	}

	[Benchmark, BenchmarkCategory("Async")]
	[SuppressMessage("Roslynator", "RCS1261:Resource can be disposed asynchronously", Justification = SuppressionReasons.SyncDispose)]
	public async ValueTask<T[]> Async_List_ToArray()
	{
		using DataTableReader reader = _table.CreateDataReader();
		var list = new List<T>();
		while (await reader.ReadAsync().ConfigureAwait(false)) list.Add(_read(reader));
		return list.ToArray();
	}

	[Benchmark, BenchmarkCategory("Async")]
	[SuppressMessage("Roslynator", "RCS1261:Resource can be disposed asynchronously", Justification = SuppressionReasons.SyncDispose)]
	public async ValueTask<ImmutableArray<T>> Async_Builder_ToImmutable()
	{
		using DataTableReader reader = _table.CreateDataReader();
		ImmutableArray<T>.Builder builder = ImmutableArray.CreateBuilder<T>();
		while (await reader.ReadAsync().ConfigureAwait(false)) builder.Add(_read(reader));
		return builder.ToImmutable();
	}

	[Benchmark, BenchmarkCategory("Async")]
	[SuppressMessage("Roslynator", "RCS1261:Resource can be disposed asynchronously", Justification = SuppressionReasons.SyncDispose)]
	public async ValueTask<List<T>> Async_RawChain_ToList()
	{
		using DataTableReader reader = _table.CreateDataReader();
		using ChunkChain<T> chain = ChunkChain<T>.Rent(Views.Defaults<T>.Config);
		while (await reader.ReadAsync().ConfigureAwait(false)) chain.Add(_read(reader));
		return chain.ToList();
	}

	// The reader is the caller's: disposed when the terminal is done.
	static async ValueTask<TResult> Finish<TResult>(DataTableReader reader, ValueTask<TResult> terminal)
	{
		using (reader) return await terminal.ConfigureAwait(false);
	}

	// The same calls, for the checks: every variant by name.
	internal object? Run(string variant) => variant switch
	{
		nameof(Sync_Chain_ToList) => Sync_Chain_ToList(),
		nameof(Sync_Chain_ToArray) => Sync_Chain_ToArray(),
		nameof(Sync_Chain_ToImmutableArray) => Sync_Chain_ToImmutableArray(),
		nameof(Sync_List_Grow) => Sync_List_Grow(),
		nameof(Sync_List_ToArray) => Sync_List_ToArray(),
		nameof(Sync_Builder_ToImmutable) => Sync_Builder_ToImmutable(),
		nameof(Sync_RawChain_ToList) => Sync_RawChain_ToList(),
		nameof(Sync_RawChain_ToArray) => Sync_RawChain_ToArray(),
		nameof(Sync_RawChain_ToImmutableArray) => Sync_RawChain_ToImmutableArray(),
		nameof(Sync_Scratch_ToList) => Sync_Scratch_ToList(),
		nameof(Sync_Scratch_ToArray) => Sync_Scratch_ToArray(),
		nameof(Async_RawChain_ToList) => Async_RawChain_ToList().AsTask().GetAwaiter().GetResult(),
		nameof(Async_Chain_ToList) => Async_Chain_ToList().AsTask().GetAwaiter().GetResult(),
		nameof(Async_Chain_ToArray) => Async_Chain_ToArray().AsTask().GetAwaiter().GetResult(),
		nameof(Async_Chain_ToImmutableArray) => Async_Chain_ToImmutableArray().AsTask().GetAwaiter().GetResult(),
		nameof(Async_List_Grow) => Async_List_Grow().AsTask().GetAwaiter().GetResult(),
		nameof(Async_List_ToArray) => Async_List_ToArray().AsTask().GetAwaiter().GetResult(),
		nameof(Async_Builder_ToImmutable) => Async_Builder_ToImmutable().AsTask().GetAwaiter().GetResult(),
		_ => throw new ArgumentException(variant, nameof(variant)),
	};
}

/// <summary>The names of every variant of the copy-out benchmarks, for the checks.</summary>
static class CopyOutVariants
{
	public static readonly string[] Names =
	[
		nameof(CopyOutCollectorBenchmarks<>.Sync_Chain_ToList),
		nameof(CopyOutCollectorBenchmarks<>.Sync_Chain_ToArray),
		nameof(CopyOutCollectorBenchmarks<>.Sync_Chain_ToImmutableArray),
		nameof(CopyOutCollectorBenchmarks<>.Sync_List_Grow),
		nameof(CopyOutCollectorBenchmarks<>.Sync_List_ToArray),
		nameof(CopyOutCollectorBenchmarks<>.Sync_Builder_ToImmutable),
		nameof(CopyOutCollectorBenchmarks<>.Sync_RawChain_ToList),
		nameof(CopyOutCollectorBenchmarks<>.Sync_RawChain_ToArray),
		nameof(CopyOutCollectorBenchmarks<>.Sync_RawChain_ToImmutableArray),
		nameof(CopyOutCollectorBenchmarks<>.Sync_Scratch_ToList),
		nameof(CopyOutCollectorBenchmarks<>.Sync_Scratch_ToArray),
		nameof(CopyOutCollectorBenchmarks<>.Async_RawChain_ToList),
		nameof(CopyOutCollectorBenchmarks<>.Async_Chain_ToList),
		nameof(CopyOutCollectorBenchmarks<>.Async_Chain_ToArray),
		nameof(CopyOutCollectorBenchmarks<>.Async_Chain_ToImmutableArray),
		nameof(CopyOutCollectorBenchmarks<>.Async_List_Grow),
		nameof(CopyOutCollectorBenchmarks<>.Async_List_ToArray),
		nameof(CopyOutCollectorBenchmarks<>.Async_Builder_ToImmutable),
	];
}

/// <summary>A row with no references: 16 bytes.</summary>
public readonly record struct CopyOutStruct(int Id, long Score);

/// <summary>A row that is a class with a string.</summary>
public sealed class CopyOutClassRow(int id, string name)
{
	public int Id { get; } = id;

	public string Name { get; } = name;
}

[MemoryDiagnoser]
public class CopyOutInt : CopyOutCollectorBenchmarks<int>
{
	protected override Func<IDataRecord, int> Selector { get; } = static r => r.GetInt32(0);
}

[MemoryDiagnoser]
public class CopyOutSmallStruct : CopyOutCollectorBenchmarks<CopyOutStruct>
{
	protected override Func<IDataRecord, CopyOutStruct> Selector { get; } = static r => new(r.GetInt32(0), r.GetInt64(1));
}

[MemoryDiagnoser]
public class CopyOutClass : CopyOutCollectorBenchmarks<CopyOutClassRow>
{
	protected override Func<IDataRecord, CopyOutClassRow> Selector { get; } = static r => new(r.GetInt32(0), r.GetString(2));
}

/// <summary>Eight inline slots, for the caller's stack.</summary>
[InlineArray(8)]
public struct Scratch8<T>
{
#pragma warning disable RCS1213 // An inline array has exactly one field, its element: the compiler indexes it.
	T _element0;
#pragma warning restore RCS1213
}

/// <summary>Up to 27 segments, held inline, so the builder allocates no array of arrays.</summary>
[InlineArray(27)]
public struct Segments<T>
{
#pragma warning disable RCS1169, RCS1213 // An inline array has exactly one field, its element: the compiler indexes and writes it.
	T[] _element0;
#pragma warning restore RCS1169, RCS1213
}

// A prototype for the question "would a small stack scratch in front of the chain win at small counts?".
// Modelled on what System.Linq does for Enumerable.ToArray of a source of unknown length: its internal
// SegmentedArrayBuilder<T> (dotnet/runtime, src/libraries/System.Linq/src/System/Linq/SegmentedArrayBuilder.cs,
// tags v10.0.15 and v11.0.0, identical) keeps the first 8 items in a stack buffer the caller passes in,
// then rents segments of at least 16 from ArrayPool<T>.Shared, each at least twice the last, held in 27 inline slots.
// There the segments of a type with references are cleared before they are returned, and others are not.
// This prototype follows the library's rule for a copy-out instead: the used part of every segment is cleared.
// Its chunk schedule is the library's own default (16, doubling to 8,192). It holds at most 27 segments, about 155,000 rows (more throws), as the benchmark rows stop at 100,000. Not part of the library.
public ref struct ScratchChain<T> : IDisposable
{
	const int FirstRows = 16;
	const int MaxRows = 8192;
	const int MaxSegments = 27;

	readonly Span<T> _scratch;
	Segments<T> _segments;
	int _segmentCount;
	Span<T> _current;
	int _index;
	int _finished;

	public ScratchChain(Span<T> scratch)
	{
		_scratch = scratch;
		_current = scratch;
	}

	public readonly int Count => _finished + _index;

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public void Add(T item)
	{
		int index = _index;
		Span<T> current = _current;
		if ((uint)index < (uint)current.Length)
		{
			current[index] = item;
			_index = index + 1;
			return;
		}

		AddSlow(item);
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	void AddSlow(T item)
	{
		if (_segmentCount == MaxSegments)
			throw new NotSupportedException("The prototype holds at most " + MaxSegments + " segments (about 155,000 rows).");

		int last = _segmentCount == 0 ? _scratch.Length : _segments[_segmentCount - 1].Length;
		int size = _segmentCount == 0 ? FirstRows : Math.Min(last * 2, MaxRows);
		T[] next = ArrayPool<T>.Shared.Rent(size);
		_finished += _current.Length;
		_segments[_segmentCount++] = next;
		_current = next;
		next[0] = item;
		_index = 1;
	}

	readonly void CopyTo(Span<T> destination)
	{
		if (_segmentCount == 0)
		{
			_scratch[.._index].CopyTo(destination);
			return;
		}

		_scratch.CopyTo(destination);
		int offset = _scratch.Length;
		for (int i = 0; i < _segmentCount - 1; i++)
		{
			T[] segment = _segments[i];
			segment.CopyTo(destination[offset..]);
			offset += segment.Length;
		}

		_segments[_segmentCount - 1].AsSpan(0, _index).CopyTo(destination[offset..]);
	}

	public readonly List<T> ToList()
	{
		int count = Count;
		var list = new List<T>(count);
		CollectionsMarshal.SetCount(list, count);
		CopyTo(CollectionsMarshal.AsSpan(list));
		return list;
	}

	public readonly T[] ToArray()
	{
		if (Count == 0) return [];

		var array = new T[Count];
		CopyTo(array);
		return array;
	}

	public void Dispose()
	{
		for (int i = 0; i < _segmentCount; i++)
		{
			T[] segment = _segments[i];
			int used = i == _segmentCount - 1 ? _index : segment.Length;
			segment.AsSpan(0, used).Clear();
			ArrayPool<T>.Shared.Return(segment);
		}

		_segmentCount = 0;
		_current = default;
		_index = 0;
		_finished = 0;
	}
}
