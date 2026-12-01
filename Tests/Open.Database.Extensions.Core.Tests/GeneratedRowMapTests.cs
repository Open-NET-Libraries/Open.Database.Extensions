using Open.Database.Extensions.Generation;
using System.Buffers;
using System.Data.Common;
using System.Data.SqlTypes;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Dataflow;

namespace Open.Database.Extensions.Tests;

#nullable enable

/// <summary>The model the hook tests map: <c>Id</c> and <c>Name</c>; the readers have a third column, <c>Note</c>, which feeds nothing.</summary>
[ExcludeFromCodeCoverage]
internal sealed class HookRow
{
	public int Id { get; set; }

	public string? Name { get; set; }
}

/// <summary>
/// What the source generator emits for <see cref="HookRow"/>, written by hand: a binder Core calls once per result set, and row readers that are the
/// reads and nothing else (no try region, no counter, no layout check), as the generator emits them.
/// </summary>
[ExcludeFromCodeCoverage]
internal sealed class HookBinder
{
	int _calls;

	/// <summary>How many times Core called <see cref="Bind"/>.</summary>
	public int Calls => Volatile.Read(ref _calls);

	/// <summary>Returns <see langword="null"/> for every layout: the runtime serves them all.</summary>
	public bool Decline { get; init; }

	/// <summary>Thrown by the row reader instead of reading, when set.</summary>
	public Func<Exception>? Fault { get; init; }

	/// <summary>The map, one per binder, as the generator keeps one per model.</summary>
	public RowMap<HookRow> Map => field ??= GeneratedRowMap.Create<HookRow>(Bind);

	Func<DbDataReader, HookRow>? Bind(DbDataReader r)
	{
		Interlocked.Increment(ref _calls);
		if (Decline) return null;
		if (Fault is { } fault) return row => Throw(row, fault);

		// The layouts this binder serves: Id, Name[, ...] and Name, Id[, ...]; anything else is the runtime's.
		return r.FieldCount < 2 ? null
			: r.GetName(0) == "Id" && r.GetName(1) == "Name" ? Identity
			: r.GetName(0) == "Name" && r.GetName(1) == "Id" ? Swapped
			: null;
	}

	static HookRow Throw(DbDataReader r, Func<Exception> fault)
	{
		if (r is HookReader hook) hook.Faulted = true;
		throw fault();
	}

	static readonly Func<DbDataReader, HookRow> Identity = static r => new()
	{
		Id = r.GetInt32(0),
		Name = r.IsDBNull(1) ? null : r.GetString(1),
	};

	static readonly Func<DbDataReader, HookRow> Swapped = static r =>
	{
		string? name = r.IsDBNull(0) ? null : r.GetString(0);
		return new() { Id = r.GetInt32(1), Name = name };
	};
}

/// <summary>
/// A typed reader that can fail its own <c>Read</c> at a given row (a failure of the loop, not of the row reader), and counts every reader call made
/// after the row reader failed (the owner's rule: nothing is read from a reader once a row failed).
/// </summary>
[ExcludeFromCodeCoverage]
internal sealed class HookReader(ImmutableArray<ColumnDef> columns, object?[][] rows, int failReadAt = -1) : TypedReader(columns, rows)
{
	int _reads;

	/// <summary>Set by a faulting row reader before it throws.</summary>
	public bool Faulted { get; set; }

	/// <summary>Reader calls made after <see cref="Faulted"/> was set (disposal excluded).</summary>
	public int CallsAfterFault { get; private set; }

	void Touch()
	{
		if (Faulted) CallsAfterFault++;
	}

	public override bool Read()
	{
		Touch();
		if (++_reads == failReadAt) throw new InvalidOperationException("The connection dropped between rows.");
		return base.Read();
	}

	public override string GetName(int ordinal)
	{
		Touch();
		return base.GetName(ordinal);
	}

	public override int GetOrdinal(string name)
	{
		Touch();
		return base.GetOrdinal(name);
	}

	public override Type GetFieldType(int ordinal)
	{
		Touch();
		return base.GetFieldType(ordinal);
	}

	public override bool IsDBNull(int ordinal)
	{
		Touch();
		return base.IsDBNull(ordinal);
	}

	public override object GetValue(int ordinal)
	{
		Touch();
		return base.GetValue(ordinal);
	}

	public override int GetInt32(int ordinal)
	{
		Touch();
		return base.GetInt32(ordinal);
	}

	public override string GetString(int ordinal)
	{
		Touch();
		return base.GetString(ordinal);
	}

	public override bool NextResult()
	{
		Touch();
		return base.NextResult();
	}
}

/// <summary>
/// <see cref="GeneratedRowMap.Create{T}"/>: the hidden entry the source generator calls. The map it returns is bound once per result set, serves a
/// declined layout with the runtime map, and its read loops report a failure of the generated row reader as the runtime reports its own.
/// </summary>
public class GeneratedRowMapTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	static readonly ImmutableArray<ColumnDef> Columns = [("Id", typeof(int)), ("Name", typeof(string)), ("Note", typeof(string))];
	static readonly ImmutableArray<ColumnDef> SwappedColumns = [("Name", typeof(string)), ("Id", typeof(int)), ("Note", typeof(string))];

	static object?[][] Rows(int count) => [.. Enumerable.Range(1, count).Select(i => (object?[])[i, i % 3 == 0 ? null : $"n{i}", "x"])];

	static FakeExecuteReader Query(Func<DbDataReader> reader) => new(reader);

	static FakeExecuteReader Query(int count) => Query(() => new HookReader(Columns, Rows(count)));

	static void SameRows(List<HookRow> expected, IReadOnlyList<HookRow> actual)
	{
		Assert.Equal(expected.Count, actual.Count);
		for (int i = 0; i < expected.Count; i++)
		{
			Assert.Equal(expected[i].Id, actual[i].Id);
			Assert.Equal(expected[i].Name, actual[i].Name);
		}
	}

	static Exception? Catch(Action action)
	{
		try
		{
			action();
			return null;
		}
		catch (Exception ex)
		{
			return ex;
		}
	}

	static async Task<Exception?> CatchAsync(Func<Task> action)
	{
		try
		{
			await action();
			return null;
		}
		catch (Exception ex)
		{
			return ex;
		}
	}

	/// <summary>Both threw the same report: type, message, inner exception type and message, member, column and target type.</summary>
	static void SameError(Exception? runtime, Exception? generated)
	{
		Assert.NotNull(runtime);
		Assert.NotNull(generated);
		Assert.Equal(runtime.GetType(), generated.GetType());
		Assert.Equal(runtime.Message, generated.Message);
		Assert.Equal(runtime.InnerException?.GetType(), generated.InnerException?.GetType());
		Assert.Equal(runtime.InnerException?.Message, generated.InnerException?.Message);
		if (runtime is ValueMappingException r)
		{
			var g = Assert.IsType<ValueMappingException>(generated);
			Assert.Equal(r.PropertyName, g.PropertyName);
			Assert.Equal(r.ColumnName, g.ColumnName);
			Assert.Equal(r.TargetType, g.TargetType);
		}
	}

	[Fact]
	public void Create_rejects_a_null_binder_and_an_unmappable_type()
	{
		Assert.Throws<ArgumentNullException>(() => GeneratedRowMap.Create<HookRow>(null!));
		Assert.Throws<InvalidOperationException>(() => GeneratedRowMap.Create<int>(static _ => null));
	}

	[Fact]
	public void The_binder_is_called_once_per_result_set_and_serves_its_rows()
	{
		var binder = new HookBinder();
		FakeExecuteReader q = Query(5);
		List<HookRow> runtime = q.Map(RowMap<HookRow>.Default).ToList();

		MappedQuery<HookRow> query = q.Map(binder.Map);
		SameRows(runtime, query.ToList());
		Assert.Equal(1, binder.Calls);

		// Every execution is a result set: bound again.
		SameRows(runtime, query.ToArray());
		Assert.Equal(2, binder.Calls);

		// No rows: nothing to bind (the loops call the binder only once a row is read).
		_ = Query(0).Map(binder.Map).ToList();
		Assert.Equal(2, binder.Calls);
	}

	[Fact]
	public void A_null_from_the_binder_leaves_the_result_set_to_the_runtime_map()
	{
		var declining = new HookBinder { Decline = true };
		FakeExecuteReader q = Query(6);
		SameRows(q.Map(RowMap<HookRow>.Default).ToList(), q.Map(declining.Map).ToList());
		Assert.Equal(1, declining.Calls);

		// A layout this binder does not know (a third column first) goes to the runtime too, with the runtime's rows.
		var binder = new HookBinder();
		var other = Query(() => new HookReader([("Note", typeof(string)), ("Id", typeof(int)), ("Name", typeof(string))], [["x", 1, "a"], ["y", 2, null]]));
		SameRows(other.Map(RowMap<HookRow>.Default).ToList(), other.Map(binder.Map).ToList());

		// The runtime's own failure for the declined layout is the runtime's report.
		var nulls = Query(() => new HookReader(Columns, [[1, "a", "x"], [null, "b", "y"]]));
		SameError(Catch(() => nulls.Map(RowMap<HookRow>.Default).ToList()), Catch(() => nulls.Map(declining.Map).ToList()));
	}

	[Fact]
	public void A_next_result_set_with_the_same_column_count_is_bound_again()
	{
		// The stale-binding case: one query value, run again after NextResult, the second set in another column order.
		static DataSet Sets()
		{
			var set = new DataSet();
			DataTable first = set.Tables.Add();
			first.Columns.Add("Id", typeof(int));
			first.Columns.Add("Name", typeof(string));
			first.Rows.Add(1, "one");
			DataTable second = set.Tables.Add();
			second.Columns.Add("Name", typeof(string));
			second.Columns.Add("Id", typeof(int));
			second.Rows.Add("two", 2);
			return set;
		}

		var binder = new HookBinder();
		using DataTableReader reader = Sets().CreateDataReader();
		MappedReader<HookRow> view = reader.Map(binder.Map);
		HookRow first = Assert.Single(view.ToList());
		Assert.True(reader.NextResult());
		HookRow second = Assert.Single(view.ToList());

		Assert.Equal((1, "one"), (first.Id, first.Name));
		Assert.Equal((2, "two"), (second.Id, second.Name));
		Assert.Equal(2, binder.Calls);
	}

	[Fact]
	public void A_failing_generated_read_reports_the_model_and_the_row_as_the_runtime_does()
	{
		// A NULL in Id at the fourth row: the typed getter throws; the loop reports the row, the getter's exception inside, and reads nothing more.
		object?[][] rows = [[1, "a", "x"], [2, "b", "x"], [3, null, "x"], [null, "d", "x"], [5, "e", "x"]];
		HookReader? last = null;
		FakeExecuteReader q = Query(() => last = new HookReader(Columns, rows));
		var binder = new HookBinder();

		Exception? runtime = Catch(() => q.Map(RowMap<HookRow>.Default).ToList());
		Exception? generated = Catch(() => q.Map(binder.Map).ToList());
		SameError(runtime, generated);
		var e = Assert.IsType<ValueMappingException>(generated);
		Assert.IsType<SqlNullValueException>(e.InnerException);
		Assert.Equal(typeof(HookRow), e.TargetType);
		Assert.Contains(" at row 3.", e.Message, StringComparison.Ordinal);

		// After Skip(n) the row is still the reader's row, skipped rows counted, as the runtime numbers it; every terminal shape agrees.
		SameError(Catch(() => q.Map(RowMap<HookRow>.Default).Skip(2).ToList()), Catch(() => q.Map(binder.Map).Skip(2).ToList()));
		Assert.Contains(" at row 3.", Catch(() => q.Map(binder.Map).Skip(2).ToList())!.Message, StringComparison.Ordinal);
		SameError(Catch(() => q.Map(RowMap<HookRow>.Default).ToArray()), Catch(() => q.Map(binder.Map).ToArray()));
		SameError(Catch(() => q.Map(RowMap<HookRow>.Default).Skip(3).First()), Catch(() => q.Map(binder.Map).Skip(3).First()));
		// The sync iterator (it catches around the row reader's call, as a try cannot hold a yield).
		SameError(
			Catch(() => _ = Core.RowReader.Stream<HookRow>(RowMap<HookRow>.Default, new HookReader(Columns, rows), 1, -1, token: Ct).ToList()),
			Catch(() => _ = Core.RowReader.Stream<HookRow>(binder.Map, new HookReader(Columns, rows), 1, -1, token: Ct).ToList()));
	}

	// A reader the JIT may inline: the report does not depend on the reader having a frame of its own.
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	static HookRow ThirdRowFails(DbDataReader r)
	{
		int id = r.GetInt32(0);
		return id == 3 ? throw new FormatException("bad value") : new() { Id = id };
	}

	[Fact]
	public void An_inlinable_reader_is_reported_by_every_synchronous_collecting_loop()
	{
		RowMap<HookRow> map = GeneratedRowMap.Create<HookRow>(static _ => ThirdRowFails);
		FakeExecuteReader q = Query(5);

		// The list, the array, and the shared sink loop (the set), each after a skip.
		foreach (Action read in new Action[]
		{
			() => _ = q.Map(map).Skip(1).ToList(),
			() => _ = q.Map(map).Skip(1).ToArray(),
			() => _ = q.Map(map).Skip(1).ToHashSet(),
		})
		{
			var e = Assert.IsType<ValueMappingException>(Catch(read));
			Assert.StartsWith("Unable to map row 2 to 'HookRow'", e.Message, StringComparison.Ordinal);
			Assert.IsType<FormatException>(e.InnerException);
		}
	}

	[Fact]
	public void Nothing_is_read_from_the_reader_after_the_row_reader_failed()
	{
		foreach (Func<Exception> fault in new Func<Exception>[] { () => new InvalidCastException("bad cell"), () => new FormatException("bad text") })
		{
			HookReader? reader = null;
			FakeExecuteReader q = Query(() => reader = new HookReader(Columns, Rows(4)));
			var binder = new HookBinder { Fault = fault };

			var e = Assert.IsType<ValueMappingException>(Catch(() => q.Map(binder.Map).Skip(1).ToList()));
			Assert.StartsWith("Unable to map row 1 to 'HookRow'", e.Message, StringComparison.Ordinal);
			Assert.True(reader!.Faulted);
			Assert.Equal(0, reader.CallsAfterFault);
		}
	}

	[Fact]
	public async Task A_DbException_and_a_cancellation_pass_through_untouched()
	{
		var db = new HookBinder { Fault = static () => new TestDbFailure("The server refused the read.") };
		var canceled = new HookBinder { Fault = static () => new OperationCanceledException("The read was canceled.") };
		FakeExecuteReader q = Query(3);

		Assert.IsType<TestDbFailure>(Catch(() => q.Map(db.Map).ToList()));
		Assert.IsType<OperationCanceledException>(Catch(() => q.Map(canceled.Map).ToList()));
		Assert.IsType<TestDbFailure>(await CatchAsync(async () => await q.Map(db.Map).ToListAsync(Ct)));
		Assert.IsType<OperationCanceledException>(await CatchAsync(async () => await q.Map(canceled.Map).ToListAsync(Ct)));
	}

	[Fact]
	public async Task A_failure_of_the_loops_own_read_is_not_reported_as_the_row()
	{
		// The loops' try regions hold the row reader's call alone: a Read that fails is not the row reader's, so it passes as it is.
		FakeExecuteReader q = Query(() => new HookReader(Columns, Rows(5), failReadAt: 3));
		var binder = new HookBinder();
		static HookRow Selector(IDataRecord r) => new() { Id = r.GetInt32(0) };

		Exception? runtime = Catch(() => q.Map(RowMap<HookRow>.Default).ToList());
		Assert.IsType<InvalidOperationException>(runtime);
		foreach (Action read in new Action[]
		{
			() => _ = q.Map(binder.Map).ToList(),
			() => _ = q.Map(binder.Map).ToArray(),
			() => _ = q.Map(binder.Map).ToHashSet(),
			() => _ = q.Map(Selector).ToList(),
			() => _ = q.Map(Selector).ToArray(),
		})
		{
			SameError(runtime, Catch(read));
		}

		SameError(runtime, await CatchAsync(async () => await q.Map(binder.Map).ToListAsync(Ct)));
		SameError(runtime, await CatchAsync(async () => await q.Map(binder.Map).ToArrayAsync(Ct)));
		SameError(runtime, await CatchAsync(async () => await q.Map(Selector).ToListAsync(Ct)));
		SameError(runtime, await CatchAsync(async () => { await foreach (HookRow _ in q.Map(binder.Map).Stream(Timeout.InfiniteTimeSpan, Ct)) { } }));
	}

	[Fact]
	public async Task A_selector_that_fails_passes_its_own_exception()
	{
		// A caller's selector is not a row reader of the library: nothing is added to what it throws.
		var fault = new FormatException("bad value");
		FakeExecuteReader q = Query(5);
		HookRow Selector(IDataRecord r) => r.GetInt32(0) == 3 ? throw fault : new() { Id = r.GetInt32(0) };

		Assert.Same(fault, Catch(() => q.Map(Selector).ToList()));
		Assert.Same(fault, Catch(() => q.Map(Selector).ToArray()));
		Assert.Same(fault, Catch(() => q.Map(Selector).ToHashSet()));
		Assert.Same(fault, Catch(() => q.Map(Selector).Skip(2).First()));
		Assert.Same(fault, await CatchAsync(async () => await q.Map(Selector).ToListAsync(Ct)));
		Assert.Same(fault, await CatchAsync(async () => { await foreach (HookRow _ in q.Map(Selector).Stream(Timeout.InfiniteTimeSpan, Ct)) { } }));
	}

	[Fact]
	public async Task A_failing_generated_read_is_reported_by_the_one_row_and_asynchronous_terminals()
	{
		object?[][] rows = [[1, "a", "x"], [null, "b", "x"]];
		FakeExecuteReader q = Query(() => new HookReader(Columns, rows));
		var binder = new HookBinder();

		SameError(Catch(() => q.Map(RowMap<HookRow>.Default).Skip(1).Single()), Catch(() => q.Map(binder.Map).Skip(1).Single()));
		SameError(
			await CatchAsync(async () => await q.Map(RowMap<HookRow>.Default).Skip(1).SingleAsync(Ct)),
			await CatchAsync(async () => await q.Map(binder.Map).Skip(1).SingleAsync(Ct)));
		SameError(
			await CatchAsync(async () => await q.Map(RowMap<HookRow>.Default).Skip(1).FirstAsync(Ct)),
			await CatchAsync(async () => await q.Map(binder.Map).Skip(1).FirstAsync(Ct)));
		SameError(
			await CatchAsync(async () => await q.Map(RowMap<HookRow>.Default).ToArrayAsync(Ct)),
			await CatchAsync(async () => await q.Map(binder.Map).ToArrayAsync(Ct)));
		SameError(
			await CatchAsync(async () => await q.Map(RowMap<HookRow>.Default).AsyncReads().ToListAsync(Ct)),
			await CatchAsync(async () => await q.Map(binder.Map).AsyncReads().ToListAsync(Ct)));

		var channel = Assert.IsType<ValueMappingException>(
			await CatchAsync(async () => { await foreach (HookRow _ in q.Map(binder.Map).ToChannelReader(Ct).ReadAllAsync(Ct)) { } }));
		Assert.Contains(" at row 1.", channel.Message, StringComparison.Ordinal);
	}

	[Fact]
	public async Task A_failure_of_the_read_that_an_early_stop_makes_is_not_reported_as_the_row()
	{
		// CancelOnEarlyStop() reads once more after the last row it takes, to see whether there is anything to cancel. A provider's Cancel that
		// throws is swallowed by design, so that Read is what can fail here.
		FakeExecuteReader q = Query(() => new HookReader(Columns, Rows(5), failReadAt: 3));
		var binder = new HookBinder();
		static HookRow Selector(IDataRecord r) => new() { Id = r.GetInt32(0) };

		Exception? runtime = Catch(() => q.Map(RowMap<HookRow>.Default).CancelOnEarlyStop().Take(2).ToList());
		Assert.IsType<InvalidOperationException>(runtime);
		SameError(runtime, Catch(() => q.Map(binder.Map).CancelOnEarlyStop().Take(2).ToList()));
		SameError(runtime, Catch(() => q.Map(binder.Map).CancelOnEarlyStop().Take(2).ToArray()));
		SameError(runtime, Catch(() => q.Map(binder.Map).CancelOnEarlyStop().Take(2).ToHashSet()));
		SameError(runtime, Catch(() => q.Map(Selector).CancelOnEarlyStop().Take(2).ToList()));
		SameError(runtime, await CatchAsync(async () => await q.Map(binder.Map).CancelOnEarlyStop().Take(2).ToListAsync(Ct)));
		SameError(runtime, await CatchAsync(async () => await q.Map(binder.Map).CancelOnEarlyStop().Take(2).ToArrayAsync(Ct)));
		SameError(runtime, await CatchAsync(async () => await q.Map(Selector).CancelOnEarlyStop().Take(2).ToListAsync(Ct)));
	}

	[Fact]
	public async Task A_failure_of_the_first_read_after_the_skip_is_not_reported_as_the_row()
	{
		FakeExecuteReader q = Query(() => new HookReader(Columns, Rows(5), failReadAt: 2));
		var binder = new HookBinder();

		Exception? runtime = Catch(() => q.Map(RowMap<HookRow>.Default).Skip(1).First());
		Assert.IsType<InvalidOperationException>(runtime);
		SameError(runtime, Catch(() => q.Map(binder.Map).Skip(1).First()));
		SameError(runtime, Catch(() => q.Map(binder.Map).Skip(1).Single()));
		SameError(runtime, await CatchAsync(async () => await q.Map(binder.Map).Skip(1).FirstAsync(Ct)));
		SameError(
			Catch(() => _ = Core.RowReader.Stream<HookRow>(RowMap<HookRow>.Default, new HookReader(Columns, Rows(5), failReadAt: 3), 0, -1, token: Ct).ToList()),
			Catch(() => _ = Core.RowReader.Stream<HookRow>(binder.Map, new HookReader(Columns, Rows(5), failReadAt: 3), 0, -1, token: Ct).ToList()));
	}

	// Rents once, then refuses: the failure of a loop's Add, not of its row reader.
	sealed class OneRentPool : ArrayPool<HookRow>
	{
		int _rents;

		public override HookRow[] Rent(int minimumLength)
			=> ++_rents == 1 ? new HookRow[minimumLength] : throw new InvalidOperationException("The pool refused an array.");

		public override void Return(HookRow[] array, bool clearArray = false) { }
	}

	[Fact]
	public async Task A_failure_to_add_a_row_is_not_reported_as_the_row()
	{
		FakeExecuteReader q = Query(2_000);
		var binder = new HookBinder();

		var sync = Assert.IsType<InvalidOperationException>(Catch(() => q.Map(binder.Map).UsePool(new OneRentPool(), clearOnReturn: false).ToArray()));
		Assert.Equal("The pool refused an array.", sync.Message);
		var set = Assert.IsType<InvalidOperationException>(Catch(() => q.Map(binder.Map).UsePool(new OneRentPool(), clearOnReturn: false).ToHashSet()));
		Assert.Equal("The pool refused an array.", set.Message);
		var awaited = Assert.IsType<InvalidOperationException>(
			await CatchAsync(async () => await q.Map(binder.Map).UsePool(new OneRentPool(), clearOnReturn: false).ToListAsync(Ct)));
		Assert.Equal("The pool refused an array.", awaited.Message);
		var array = Assert.IsType<InvalidOperationException>(
			await CatchAsync(async () => await q.Map(binder.Map).UsePool(new OneRentPool(), clearOnReturn: false).ToArrayAsync(Ct)));
		Assert.Equal("The pool refused an array.", array.Message);
	}

	[Fact]
	public async Task A_declined_layout_passes_a_failure_of_the_loops_own_read_unchanged()
	{
		// The row reader is then the runtime's compiled expression.
		FakeExecuteReader q = Query(() => new HookReader(Columns, Rows(5), failReadAt: 3));
		var declining = new HookBinder { Decline = true };

		Exception? runtime = Catch(() => q.Map(RowMap<HookRow>.Default).ToList());
		Assert.IsType<InvalidOperationException>(runtime);
		SameError(runtime, Catch(() => q.Map(declining.Map).ToList()));
		SameError(runtime, Catch(() => q.Map(declining.Map).ToArray()));
		SameError(runtime, await CatchAsync(async () => await q.Map(declining.Map).ToListAsync(Ct)));

		// CancelOnEarlyStop(): the third Read is the one that asks whether there are more rows than the two taken.
		Exception? more = Catch(() => q.Map(RowMap<HookRow>.Default).CancelOnEarlyStop().Take(2).ToList());
		Assert.IsType<InvalidOperationException>(more);
		SameError(more, Catch(() => q.Map(declining.Map).CancelOnEarlyStop().Take(2).ToList()));
		SameError(more, Catch(() => q.Map(new HookBinder().Map).CancelOnEarlyStop().Take(2).ToList()));
	}

	[Fact]
	public void A_reader_that_is_not_a_DbDataReader_uses_the_runtime_map()
	{
		var binder = new HookBinder();
		IDataReader plain = new PlainRecordReader(new HookReader(Columns, Rows(4)));
		List<HookRow> rows = plain.Map(binder.Map).ToList();

		SameRows(new HookReader(Columns, Rows(4)).Map(RowMap<HookRow>.Default).ToList(), rows);
		Assert.Equal(0, binder.Calls);
	}

	[Fact]
	public async Task Async_terminals_are_served_and_report_the_row()
	{
		var binder = new HookBinder();
		FakeExecuteReader q = Query(7);
		List<HookRow> runtime = q.Map(RowMap<HookRow>.Default).ToList();

		SameRows(runtime, await q.Map(binder.Map).ToListAsync(Ct));
		SameRows(runtime, await q.Map(binder.Map).AsyncReads().ToListAsync(Ct));
		Assert.Equal(runtime[2].Name, (await q.Map(binder.Map).Skip(2).FirstAsync(Ct)).Name);
		Assert.Equal(3, binder.Calls);

		var nulls = Query(() => new HookReader(Columns, [[1, "a", "x"], [null, "b", "y"]]));
		SameError(
			await CatchAsync(async () => await nulls.Map(RowMap<HookRow>.Default).ToListAsync(Ct)),
			await CatchAsync(async () => await nulls.Map(binder.Map).ToListAsync(Ct)));
	}

	[Fact]
	public async Task Streaming_terminals_are_served_and_report_the_row()
	{
		var binder = new HookBinder();
		FakeExecuteReader q = Query(6);
		List<HookRow> runtime = q.Map(RowMap<HookRow>.Default).ToList();

		SameRows(runtime, Core.RowReader.Stream<HookRow>(binder.Map, new HookReader(Columns, Rows(6)), 0, -1, token: Ct).ToList());
		List<HookRow> streamed = [];
		await foreach (HookRow row in q.Map(binder.Map).Stream(Timeout.InfiniteTimeSpan, Ct)) streamed.Add(row);
		SameRows(runtime, streamed);
		Assert.Equal(2, binder.Calls);

		var nulls = Query(() => new HookReader(Columns, [[1, "a", "x"], [2, "b", "y"], [null, "c", "z"]]));
		SameError(
			await CatchAsync(async () => { await foreach (HookRow _ in nulls.Map(RowMap<HookRow>.Default).Skip(1).Stream(Timeout.InfiniteTimeSpan, Ct)) { } }),
			await CatchAsync(async () => { await foreach (HookRow _ in nulls.Map(binder.Map).Skip(1).Stream(Timeout.InfiniteTimeSpan, Ct)) { } }));
	}

	[Fact]
	public async Task A_channel_is_served_by_the_generated_reader()
	{
		var binder = new HookBinder();
		FakeExecuteReader q = Query(9);
		List<HookRow> runtime = q.Map(RowMap<HookRow>.Default).ToList();

		List<HookRow> received = [];
		await foreach (HookRow row in q.Map(binder.Map).ToChannelReader(Ct).ReadAllAsync(Ct)) received.Add(row);

		SameRows(runtime, received);
		Assert.Equal(1, binder.Calls);
	}

	[Fact]
	public async Task A_dataflow_block_is_served_by_the_generated_reader()
	{
		var binder = new HookBinder();
		FakeExecuteReader q = Query(9);
		List<HookRow> runtime = q.Map(RowMap<HookRow>.Default).ToList();

		IReceivableSourceBlock<HookRow> block = q.Map(binder.Map).AsSourceBlock(Ct);
		List<HookRow> received = [];
		while (await block.OutputAvailableAsync(Ct))
		{
			while (block.TryReceive(out HookRow? row)) received.Add(row);
		}

		await block.Completion;
		SameRows(runtime, received);
		Assert.Equal(1, binder.Calls);
	}

	[Fact]
	public async Task One_map_serves_concurrent_queries_over_alternating_layouts()
	{
		// One static map per model, as the generator emits it, shared by every query at once: each result set is bound on its own.
		var binder = new HookBinder();
		const int Queries = 64, Count = 200;
		object?[][] identity = Rows(Count);
		object?[][] swapped = [.. identity.Select(static r => (object?[])[r[1], r[0], r[2]])];
		List<HookRow> expected = new HookReader(Columns, identity).Map(RowMap<HookRow>.Default).ToList();

		Task<List<HookRow>>[] tasks = [.. Enumerable.Range(0, Queries).Select(i => Task.Run(() => i % 2 == 0
			? Query(() => new HookReader(Columns, identity)).Map(binder.Map).ToListAsync(Ct).AsTask()
			: Query(() => new HookReader(SwappedColumns, swapped)).Map(binder.Map).ToListAsync(Ct).AsTask(), Ct))];

		foreach (List<HookRow> rows in await Task.WhenAll(tasks)) SameRows(expected, rows);
		Assert.Equal(Queries, binder.Calls);
	}

	[Fact]
	public void A_map_made_from_a_generated_map_is_the_runtime_s()
	{
		// Convert makes a new map from this one's slots: it has no binder, and its rows are the runtime's with the converter.
		var binder = new HookBinder();
		RowMap<HookRow> converted = binder.Map.Convert<string, string>(nameof(HookRow.Name), static s => s.ToUpperInvariant());
		List<HookRow> rows = Query(4).Map(converted).ToList();

		Assert.Equal("N1", rows[0].Name);
		Assert.Equal(0, binder.Calls);
		Assert.Empty(binder.Map); // A generated map declares no pairs.
	}
}

/// <summary>A provider's own failure.</summary>
[ExcludeFromCodeCoverage]
[SuppressMessage("Roslynator", "RCS1194:Implement exception constructors")]
internal sealed class TestDbFailure(string message) : DbException(message);

/// <summary>An <see cref="IDataReader"/> that is not a <see cref="DbDataReader"/>: the runtime's interface-call route.</summary>
[ExcludeFromCodeCoverage]
internal sealed class PlainRecordReader(DbDataReader inner) : IDataReader
{
	public object this[int i] => inner[i];
	public object this[string name] => inner[name];
	public int Depth => inner.Depth;
	public bool IsClosed => inner.IsClosed;
	public int RecordsAffected => inner.RecordsAffected;
	public int FieldCount => inner.FieldCount;
	public void Close() => inner.Close();
	public void Dispose() => inner.Dispose();
	public bool GetBoolean(int i) => inner.GetBoolean(i);
	public byte GetByte(int i) => inner.GetByte(i);
	public long GetBytes(int i, long fieldOffset, byte[]? buffer, int bufferoffset, int length) => inner.GetBytes(i, fieldOffset, buffer, bufferoffset, length);
	public char GetChar(int i) => inner.GetChar(i);
	public long GetChars(int i, long fieldoffset, char[]? buffer, int bufferoffset, int length) => inner.GetChars(i, fieldoffset, buffer, bufferoffset, length);
	public IDataReader GetData(int i) => inner.GetData(i);
	public string GetDataTypeName(int i) => inner.GetDataTypeName(i);
	public DateTime GetDateTime(int i) => inner.GetDateTime(i);
	public decimal GetDecimal(int i) => inner.GetDecimal(i);
	public double GetDouble(int i) => inner.GetDouble(i);
	public Type GetFieldType(int i) => inner.GetFieldType(i);
	public float GetFloat(int i) => inner.GetFloat(i);
	public Guid GetGuid(int i) => inner.GetGuid(i);
	public short GetInt16(int i) => inner.GetInt16(i);
	public int GetInt32(int i) => inner.GetInt32(i);
	public long GetInt64(int i) => inner.GetInt64(i);
	public string GetName(int i) => inner.GetName(i);
	public int GetOrdinal(string name) => inner.GetOrdinal(name);
	public DataTable? GetSchemaTable() => inner.GetSchemaTable();
	public string GetString(int i) => inner.GetString(i);
	public object GetValue(int i) => inner.GetValue(i);
	public int GetValues(object[] values) => inner.GetValues(values);
	public bool IsDBNull(int i) => inner.IsDBNull(i);
	public bool NextResult() => inner.NextResult();
	public bool Read() => inner.Read();
}
