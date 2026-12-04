using System.Data.Common;
using System.Reflection;

using static Open.Database.Extensions.Tests.CancelRig;

namespace Open.Database.Extensions.Tests;

#nullable enable

// Every public way to a lazy read on the types that take CancelOnEarlyStop(), stopped early.
// None takes a handler for the rows: the only row loops are the library's own, behind these five members,
// and they leave an early stop by an exception, which is what cancels.
[ExcludeFromCodeCoverage]
public static class CancelOnEarlyStopStreamTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	record struct PostKey(int Id);

	sealed record Surface(
		Func<TimeSpan, CancellationToken, IAsyncEnumerable<CancelRow>> Stream,
		Func<TimeSpan, CancellationToken, IAsyncEnumerable<CancelRow>> StreamBuffered,
		Func<TimeSpan, int, CancellationToken, IAsyncEnumerable<CancelRow>> StreamBufferedSized,
		Func<CancellationToken, IAsyncEnumerable<CancelRow>> ToPooledStream,
		Func<CancellationToken, IAsyncEnumerable<ReadOnlyMemory<CancelRow>>> ToPooledBufferStream,
		Func<CancellationToken, PooledBuffer<CancelRow>> ToPooledBuffer);

	static Surface Of(MappedQuery<CancelRow> q)
		=> new(q.Stream, q.StreamBuffered, q.StreamBuffered, q.ToPooledStream, q.ToPooledBufferStream, q.ToPooledBuffer);

	static Surface Of(MappedQueryWithSkip<CancelRow> q)
		=> new(q.Stream, q.StreamBuffered, q.StreamBuffered, q.ToPooledStream, q.ToPooledBufferStream, q.ToPooledBuffer);

	static Surface Of(MappedQueryWithTake<CancelRow> q)
		=> new(q.Stream, q.StreamBuffered, q.StreamBuffered, q.ToPooledStream, q.ToPooledBufferStream, q.ToPooledBuffer);

	static Surface Of(MappedCommand<CancelRow> q)
		=> new(q.Stream, q.StreamBuffered, q.StreamBuffered, q.ToPooledStream, q.ToPooledBufferStream, q.ToPooledBuffer);

	static readonly string[] Shapes =
		["Query", "Selector", "Skip", "Take", "Skip.Take", "Command", "Definition", "Definition.Params"];

	// AsyncReads: the held rig stops a ReadAsync, so no producer reaches the end before its consumer stops.
	static Surface Build(string shape, bool optIn, DbTally tally, TrackedConnection connection)
	{
		MappedQuery<CancelRow> query = Query(tally).AsyncReads();
		MappedDbQuery<CancelRow> definition = DbQuery.Text("select").Map<CancelRow>().AsyncReads();
		if (optIn) definition = definition.CancelOnEarlyStop();

		switch (shape)
		{
			case "Query":
				return Of(optIn ? query.CancelOnEarlyStop() : query);
			case "Selector":
				MappedQuery<CancelRow> selected = tally.Factory.Command("select")
					.Map(r => new CancelRow(r.GetInt32(0), r.GetString(1)))
					.AsyncReads();
				return Of(optIn ? selected.CancelOnEarlyStop() : selected);
			case "Skip":
				return Of(optIn ? query.Skip(1).CancelOnEarlyStop() : query.Skip(1));
			case "Take":
				return Of(optIn ? query.Take(2000).CancelOnEarlyStop() : query.Take(2000));
			case "Skip.Take":
				return Of(optIn ? query.Skip(1).Take(2000).CancelOnEarlyStop() : query.Skip(1).Take(2000));
			case "Command":
				DbCommand command = connection.CreateCommand();
				command.CommandText = "select";
				MappedCommand<CancelRow> raw = command.Map<CancelRow>().AsyncReads();
				return Of(optIn ? raw.CancelOnEarlyStop() : raw);
			case "Definition":
				return Of(definition.Using(connection));
			case "Definition.Params":
				MappedDbQuery<PostKey, CancelRow> typed = DbQuery.Text("select").Map<CancelRow>().Params<PostKey>().AsyncReads();
				if (optIn) typed = typed.CancelOnEarlyStop();
				return Of(typed.Using(connection).AddParams(new PostKey(1)));
			default:
				throw new ArgumentOutOfRangeException(nameof(shape), shape, "Unknown shape.");
		}
	}

	static readonly string[] Lazy =
		["Stream", "StreamBuffered", "StreamBuffered(0)", "StreamBuffered(8)", "ToPooledStream", "ToPooledBufferStream", "ToPooledBuffer"];

	public static TheoryData<string, string, string, bool> EarlyStops
	{
		get
		{
			TheoryData<string, string, string, bool> data = [];
			foreach (string shape in Shapes)
			{
				foreach (string terminal in Lazy)
				{
					foreach (string stop in new[] { "dispose", "token" })
					{
						data.Add(shape, terminal, stop, true);
						data.Add(shape, terminal, stop, false);
					}
				}
			}

			return data;
		}
	}

	// "dispose" is what a break out of await foreach does. Without the opt-in the same stop sends no Cancel.
	[Theory]
	[MemberData(nameof(EarlyStops))]
	public static async Task EveryLazyMember_CancelsAtAnEarlyStop(string shape, string terminal, string stop, bool optIn)
	{
		// As CancelRig.Held, with a signal for the last read before the one that only a cancel ends.
		TaskCompletionSource reading = new(TaskCreationOptions.RunContinuationsAsynchronously);
		DbTally tally = new(new DbScript
		{
			Rows = Rows(3000),
			AsyncReadDelayMs = int.MaxValue,
			AsyncReadFrom = 100,
			OnRead = n =>
			{
				if (n == 99) reading.TrySetResult();
			},
		});
		TrackedConnection connection = tally.NewOpenConnection();
		Surface surface = Build(shape, optIn, tally, connection);
		using CancellationTokenSource cts = new();

		if (terminal == "ToPooledBuffer")
		{
			await using (PooledBuffer<CancelRow> buffer = surface.ToPooledBuffer(cts.Token))
			{
				// The command is running, and its read cannot reach the end.
				await reading.Task.WaitAsync(Long, Ct);

				if (stop == "token")
				{
					await cts.CancelAsync();
					await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await buffer.Items);
				}
			}

			await tally.ReaderDisposed.WaitAsync(Long, Ct);
		}
		else if (terminal == "ToPooledBufferStream")
		{
			await Stop(surface.ToPooledBufferStream(cts.Token), stop, cts);
		}
		else
		{
			await Stop(
				terminal switch
				{
					"Stream" => surface.Stream(Long, cts.Token),
					"StreamBuffered" => surface.StreamBuffered(Long, cts.Token),
					"StreamBuffered(0)" => surface.StreamBufferedSized(Long, 0, cts.Token),
					"StreamBuffered(8)" => surface.StreamBufferedSized(Long, 8, cts.Token),
					_ => surface.ToPooledStream(cts.Token),
				},
				stop,
				cts);
		}

		TrackedCommand executed = Assert.Single(tally.Commands, c => c.CommandText == "select");
		Assert.Equal(optIn ? 1 : 0, executed.Cancels);
		Assert.Equal(optIn, executed.CanceledWithReaderOpen);
		Assert.Equal(1, Assert.Single(tally.Readers).Disposes);
	}

	static async Task Stop<T>(IAsyncEnumerable<T> rows, string stop, CancellationTokenSource cts)
	{
		if (stop == "dispose")
		{
			await foreach (T _ in rows)
				break;

			return;
		}

		await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
		{
			await foreach (T _ in rows)
				await cts.CancelAsync();
		});
	}

	// A member added to one of these types that hands the rows to a caller's code, or lazily to the caller, needs its own early-stop test.
	[Theory]
	[InlineData(typeof(MappedDbQuery<>))]
	[InlineData(typeof(MappedDbQuery<,>))]
	[InlineData(typeof(MappedQuery<>))]
	[InlineData(typeof(MappedQueryWithSkip<>))]
	[InlineData(typeof(MappedQueryWithTake<>))]
	[InlineData(typeof(MappedCommand<>))]
	[InlineData(typeof(IMappedQuery<>))]
	public static void TheLazyMembersOfTheseTypes_AreTheOnesTested(Type type)
	{
		MethodInfo[] members =
		[
			.. type.GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly),

			// Extension methods of the library that take the type.
			.. typeof(MappedQuery<>).Assembly.GetExportedTypes()
				.Where(t => t.IsAbstract && t.IsSealed)
				.SelectMany(t => t.GetMethods(BindingFlags.Public | BindingFlags.Static))
				.Where(m => m.GetParameters() is [{ ParameterType.IsGenericType: true } first, ..]
					&& first.ParameterType.GetGenericTypeDefinition() == type),
		];

		string[] known = ["Stream", "StreamBuffered", "ToPooledStream", "ToPooledBufferStream", "ToPooledBuffer"];
		Assert.DoesNotContain(members, m => !known.Contains(m.Name) && IsLazy(m.ReturnType));
		Assert.DoesNotContain(members, m => m.Name is "Read" or "ReadAsync" or "op_Implicit" or "op_Explicit");
		Assert.DoesNotContain(members, m => m.GetParameters().Any(p => TakesRows(p.ParameterType)));

		static bool IsLazy(Type t)
			=> t.IsGenericType
			&& (t.GetGenericTypeDefinition() == typeof(IEnumerable<>)
				|| t.GetGenericTypeDefinition() == typeof(IAsyncEnumerable<>)
				|| t.GetGenericTypeDefinition() == typeof(PooledBuffer<>));

		// A delegate that is given a sequence of rows.
		static bool TakesRows(Type t)
			=> typeof(Delegate).IsAssignableFrom(t)
			&& t.GetMethod("Invoke")!.GetParameters().Any(p => IsLazy(p.ParameterType));
	}

	// A stream nobody enumerates runs nothing, so a Take(0) has nothing to cancel.
	[Theory]
	[InlineData("Stream")]
	[InlineData("StreamBuffered(0)")]
	[InlineData("StreamBuffered(8)")]
	[InlineData("ToPooledStream")]
	[InlineData("ToPooledBufferStream")]
	public static async Task ATakeOfZero_ThatIsNeverEnumerated_RunsNothing(string terminal)
	{
		DbTally tally = Tally(10);
		MappedQueryWithTake<CancelRow> query = Query(tally).Take(0).CancelOnEarlyStop();

		if (terminal == "ToPooledBufferStream")
		{
			await using IAsyncEnumerator<ReadOnlyMemory<CancelRow>> chunks = query.ToPooledBufferStream(Ct).GetAsyncEnumerator(Ct);
		}
		else
		{
			await using IAsyncEnumerator<CancelRow> rows = Open(query, terminal).GetAsyncEnumerator(Ct);
		}

		Assert.Empty(tally.Connections);
		Assert.Empty(tally.Commands);
	}

	[Theory]
	[InlineData("Stream")]
	[InlineData("StreamBuffered(0)")]
	[InlineData("StreamBuffered(8)")]
	[InlineData("ToPooledStream")]
	[InlineData("ToPooledBufferStream")]
	[InlineData("ToPooledBuffer")]
	public static async Task ATakeOfZero_ThatIsRead_CancelsWithoutReading(string terminal)
	{
		DbTally tally = Tally(10);
		MappedQueryWithTake<CancelRow> query = Query(tally).Take(0).CancelOnEarlyStop();

		if (terminal == "ToPooledBuffer")
		{
			await using var buffer = query.ToPooledBuffer(Ct);
			Assert.Empty(await buffer.Items);
		}
		else if (terminal == "ToPooledBufferStream")
		{
			await foreach (ReadOnlyMemory<CancelRow> _ in query.ToPooledBufferStream(Ct))
				Assert.Fail("No chunk was expected.");
		}
		else
		{
			await foreach (CancelRow _ in Open(query, terminal))
				Assert.Fail("No row was expected.");
		}

		await tally.ReaderDisposed.WaitAsync(Long, Ct);
		Assert.Equal(1, Assert.Single(tally.Commands).Cancels);
		Assert.Equal(0, Assert.Single(tally.Readers).Reads);
	}

	static IAsyncEnumerable<CancelRow> Open(MappedQueryWithTake<CancelRow> query, string terminal)
		=> terminal switch
		{
			"Stream" => query.Stream(Long, Ct),
			"StreamBuffered(0)" => query.StreamBuffered(Long, 0, Ct),
			"StreamBuffered(8)" => query.StreamBuffered(Long, 8, Ct),
			_ => query.ToPooledStream(Ct),
		};

	// A view over a reader or a table has the call only after Skip or Take, and refuses it when it runs.
	[Theory]
	[InlineData("reader")]
	[InlineData("table")]
	public static async Task AReaderOrTableView_RefusesWhenItRuns(string view)
	{
		using DataTable table = new();
		table.Columns.Add("id", typeof(int));
		table.Columns.Add("name", typeof(string));
		table.Rows.Add(1, "a");
		await using DataTableReader reader = table.CreateDataReader();

		MappedQueryWithSkip<CancelRow> query = view == "reader"
			? reader.Map<CancelRow>().Skip(0).CancelOnEarlyStop()
			: table.Map<CancelRow>().Skip(0).CancelOnEarlyStop();

		InvalidOperationException thrown = await Assert.ThrowsAsync<InvalidOperationException>(async () => await query.FirstOrDefaultAsync(Ct));
		Assert.StartsWith(global::Open.Database.Extensions.Core.ReaderAbandon.Option, thrown.Message, StringComparison.Ordinal);
		Assert.Contains(
			view == "reader"
				? global::Open.Database.Extensions.Core.ReaderAbandon.DataReaderSource
				: global::Open.Database.Extensions.Core.ReaderAbandon.DataTableSource,
			thrown.Message,
			StringComparison.Ordinal);
		thrown = Assert.Throws<InvalidOperationException>(() => query.FirstOrDefault());
		Assert.StartsWith(global::Open.Database.Extensions.Core.ReaderAbandon.Option, thrown.Message, StringComparison.Ordinal);

		// The caller's reader was not touched.
		Assert.True(reader.Read());
	}
}
