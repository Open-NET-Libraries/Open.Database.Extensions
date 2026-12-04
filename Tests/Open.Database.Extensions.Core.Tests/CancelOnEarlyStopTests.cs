using System.Buffers;
using System.Data.Common;
using System.Transactions;

using static Open.Database.Extensions.Tests.CancelRig;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The CancelOnEarlyStop() call itself: what it refuses before the command runs, and that every step of building a query keeps it.
[ExcludeFromCodeCoverage]
public static class CancelOnEarlyStopTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	#region Guards

	static void AssertRefused(Exception thrown, DbTally tally, string names)
	{
		Assert.StartsWith(global::Open.Database.Extensions.Core.ReaderAbandon.Option, thrown.Message, StringComparison.Ordinal);
		Assert.Contains(names, thrown.Message, StringComparison.Ordinal);

		// The fix is named too.
		Assert.Contains("Remove CancelOnEarlyStop()", thrown.Message, StringComparison.Ordinal);

		// Nothing was executed, and every reader count says so.
		Assert.Empty(tally.Readers);
		Assert.All(tally.Commands, c => Assert.Equal(0, c.Cancels));
	}

	public static TheoryData<string> EveryTerminal => [.. Terminals];

	// Every terminal refuses, the ones that read every row included.
	[Theory]
	[MemberData(nameof(EveryTerminal))]
	public static async Task EveryTerminal_RefusesACommandInATransaction(string terminal)
	{
		DbTally tally = Tally(3000);
		await using var transaction = (TrackedTransaction)tally.NewOpenConnection().BeginTransaction();
		MappedQuery<CancelRow> query = DbQuery.Text("select").Using(transaction).Map<CancelRow>().CancelOnEarlyStop();

		await AssertTerminalRefusedAsync(query, terminal, tally, "Transaction");
	}

	[Theory]
	[MemberData(nameof(EveryTerminal))]
	public static async Task EveryTerminal_RefusesASourceWithNoCommand(string terminal)
	{
		FakeExecuteReader source = new(["id", "name"], [1, "a"], [2, "b"], [3, "c"]);
		MappedQuery<CancelRow> query = source.Map<CancelRow>().CancelOnEarlyStop();

		await AssertTerminalRefusedAsync(query, terminal, new DbTally(), "your own IExecuteReader");
		Assert.Equal(0, source.ExecuteCount);
	}

	[Theory]
	[MemberData(nameof(EveryTerminal))]
	public static async Task EveryTerminal_RefusesAnAmbientTransaction(string terminal)
	{
		DbTally tally = Tally(3000);
		using TransactionScope scope = new(TransactionScopeAsyncFlowOption.Enabled);

		await AssertTerminalRefusedAsync(Query(tally).CancelOnEarlyStop(), terminal, tally, "TransactionScope");
	}

	// Runs the reader itself, so the command is never handed to the flag: a setting that cannot be done is refused, not ignored.
	// Only the asynchronous calls are open to a subclass outside this library; IExecuteReaderSync is internal.
	[Theory]
	[MemberData(nameof(EveryTerminal))]
	public static async Task EveryTerminal_RefusesASubclassThatKeepsTheReaderFunction(string terminal)
	{
		UnforwardingCommand source = new();
		MappedQuery<CancelRow> query = source.Map<CancelRow>().CancelOnEarlyStop();

		await AssertTerminalRefusedAsync(query, terminal, new DbTally(), "re-implements IExecuteReader");

		// Refused at the reader, after the subclass ran it.
		Assert.Equal(1, source.Executions);
	}

	[Fact]
	public static async Task ASubclassThatKeepsTheReaderFunction_RunsWithoutTheFlag()
	{
		UnforwardingCommand source = new();
		MappedQuery<CancelRow> query = source.Map<CancelRow>();

		Assert.Equal(3, query.ToList().Count);
		Assert.Equal(3, (await query.ToListAsync(Ct)).Count);
		Assert.Equal(2, source.Executions);
	}

	sealed class UnforwardingCommand()
		: ExpressiveCommand(static () => throw new NotSupportedException(), CommandType.Text, "select"), IExecuteReaderSync
	{
		public int Executions { get; private set; }

		TResult IExecuteReaderSync.ExecuteReader<TState, TResult>(TState state, Func<IDataReader, TState, TResult> transform, CommandBehavior behavior)
		{
			using DataTableReader reader = Execute();
			return transform(reader, state);
		}

		async ValueTask<TResult> IExecuteReader.ExecuteReaderAsync<TState, TResult>(TState state, Func<IDataReader, TState, ValueTask<TResult>> transform, CommandBehavior behavior, CancellationToken cancellationToken)
		{
			await using DataTableReader reader = Execute();
			return await transform(reader, state);
		}

		DataTableReader Execute()
		{
			Executions++;
			using DataTable table = new();
			table.Columns.Add("id", typeof(int));
			table.Columns.Add("name", typeof(string));
			for (int i = 1; i <= 3; i++)
				table.Rows.Add(i, "n" + i);

			return table.CreateDataReader();
		}
	}

	// Some terminals of the rig expect an InvalidOperationException of their own (Single): the refusal is told apart by its message.
	static async Task AssertTerminalRefusedAsync(MappedQuery<CancelRow> query, string terminal, DbTally tally, string names)
	{
		InvalidOperationException? thrown = null;
		if (terminal is "Single" or "SingleOrDefault" or "SingleAsync" or "SingleOrDefaultAsync")
		{
			thrown = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
			{
				switch (terminal)
				{
					case "Single": query.Single(); break;
					case "SingleOrDefault": query.SingleOrDefault(); break;
					case "SingleAsync": await query.SingleAsync(Ct); break;
					default: await query.SingleOrDefaultAsync(Ct); break;
				}
			});
		}
		else if (terminal == "Stream.Throws")
		{
			// The rig expects the loop's own exception here; a refused stream never gets into the loop.
			thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => BreakAsync(query.Stream(Long, Ct)));
		}
		else
		{
			thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => RunAsync(query, terminal));
		}

		AssertRefused(thrown, tally, names);
	}

	public static TheoryData<string, string> Blocked
	{
		get
		{
			TheoryData<string, string> data = [];
			foreach (string path in new[] { "Expressive", "DbQuery", "Command" })
				data.Add(path, "Transaction");

			// Only a raw command can declare a parameter that is not an input.
			data.Add("Command", nameof(ParameterDirection.Output));
			data.Add("Command", nameof(ParameterDirection.InputOutput));
			data.Add("Command", nameof(ParameterDirection.ReturnValue));

			foreach (string path in new[] { "Expressive", "DbQuery", "Command" })
				data.Add(path, "Ambient");

			return data;
		}
	}

	[Theory]
	[MemberData(nameof(Blocked))]
	public static async Task EachGuard_ThrowsBeforeTheCommandRuns_AndLeavesTheConnection(string path, string why)
	{
		DbTally tally = Tally(3000);
		TrackedConnection connection = tally.NewConnection();
		bool transacted = why == "Transaction";
		if (transacted) connection.Open();
		await using DbTransaction? transaction = transacted ? connection.BeginTransaction() : null;
		ParameterDirection? direction = Enum.TryParse(why, out ParameterDirection d) ? d : null;
		using TransactionScope? scope = why == "Ambient" ? new(TransactionScopeAsyncFlowOption.Enabled) : null;

		Func<Task>[] runs;
		if (path == "Command")
		{
			DbCommand command = connection.CreateCommand();
			command.CommandText = "select";
			command.Transaction = transaction;
			if (direction is { } dir)
			{
				DbParameter parameter = command.CreateParameter();
				parameter.ParameterName = "o";
				parameter.Direction = dir;
				command.Parameters.Add(parameter);
			}

			MappedCommand<CancelRow> query = command.Map<CancelRow>().CancelOnEarlyStop();
			runs =
			[
				() => Task.FromResult(query.ToList()),
				async () => await query.FirstAsync(Ct),
				async () => await BreakAsync(query.Stream(Long, Ct)),
			];
		}
		else
		{
			MappedQuery<CancelRow> query;
			if (path == "DbQuery")
			{
				var definition = DbQuery.Text("select");
				query = (transaction is null ? definition.Using(connection) : definition.Using(transaction))
					.Map<CancelRow>();
			}
			else
			{
				var command = transaction is null ? connection.Command("select") : ((TrackedTransaction)transaction).Command("select");
				query = command.Map<CancelRow>();
			}

			query = query.CancelOnEarlyStop();
			runs =
			[
				() => Task.FromResult(query.ToList()),
				async () => await query.FirstAsync(Ct),
				async () => await BreakAsync(query.Stream(Long, Ct)),
			];
		}

		string names = why switch
		{
			"Transaction" => "with a Transaction",
			"Ambient" => "TransactionScope",
			_ => "('o')",
		};

		foreach (Func<Task> run in runs)
			AssertRefused(await Assert.ThrowsAsync<InvalidOperationException>(run), tally, names);

		// What the call opened it closed; what the caller opened it left.
		Assert.Equal(transacted ? ConnectionState.Open : ConnectionState.Closed, connection.State);
		Assert.Equal(transacted ? 0 : connection.Opens, connection.Closes);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ACommandAfterItsTransactionCompleted_IsAccepted(bool async)
	{
		DbTally tally = Tally(3000);
		TrackedConnection connection = tally.NewOpenConnection();
		await using DbCommand command = connection.CreateCommand();
		command.CommandText = "select";
		command.Transaction = null;

		MappedCommand<CancelRow> query = command.Map<CancelRow>().CancelOnEarlyStop();
		CancelRow row = async ? await query.FirstAsync(Ct) : query.First();

		Assert.Equal(1, row.Id);
		Assert.Equal(1, Assert.Single(tally.Commands).Cancels);
	}

	// A scope that does not flow with async code is only visible on the thread that made it, so it is looked for on the thread that starts the read.
	[Theory]
	[InlineData("ToListAsync")]
	[InlineData("FirstAsync")]
	[InlineData("AnyAsync")]
	[InlineData("Stream")]
	[InlineData("StreamBuffered(0)")]
	[InlineData("StreamBuffered(8)")]
	[InlineData("ToPooledBuffer")]
	[InlineData("ToPooledBufferStream")]
	[InlineData("ToPooledStream")]
	public static async Task AScopeWithoutAsyncFlow_IsRefused(string terminal)
	{
		DbTally tally = Tally(3);
		MappedQuery<CancelRow> query = Query(tally).CancelOnEarlyStop();
		PooledBuffer<CancelRow>? buffer = null;
		IAsyncDisposable? rows = null;
		Task pending;

		// Nothing is awaited inside the scope: it must be disposed on this thread.
		using (new TransactionScope())
		{
			switch (terminal)
			{
				case "ToListAsync": pending = query.ToListAsync(Ct).AsTask(); break;
				case "FirstAsync": pending = query.FirstAsync(Ct).AsTask(); break;
				case "AnyAsync": pending = query.AnyAsync(Ct).AsTask(); break;
				case "ToPooledBuffer":
					buffer = query.ToPooledBuffer(Ct);
					pending = buffer.Items;
					break;
				case "ToPooledBufferStream":
					IAsyncEnumerator<ReadOnlyMemory<CancelRow>> chunks = query.ToPooledBufferStream(Ct).GetAsyncEnumerator(Ct);
					rows = chunks;
					pending = chunks.MoveNextAsync().AsTask();
					break;
				default:
					IAsyncEnumerable<CancelRow> source = terminal switch
					{
						"Stream" => query.Stream(Long, Ct),
						"StreamBuffered(0)" => query.StreamBuffered(Long, 0, Ct),
						"StreamBuffered(8)" => query.StreamBuffered(Long, 8, Ct),
						_ => query.ToPooledStream(Ct),
					};
					IAsyncEnumerator<CancelRow> enumerator = source.GetAsyncEnumerator(Ct);
					rows = enumerator;
					pending = enumerator.MoveNextAsync().AsTask();
					break;
			}
		}

		InvalidOperationException thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => pending);
		if (rows is not null) await rows.DisposeAsync();
		if (buffer is not null) await buffer.DisposeAsync();

		AssertRefused(thrown, tally, "TransactionScope");

		// A stream or buffer reports it when it reads: nothing is left open behind it.
		LeakAssert.CommandsAndReadersDisposed(tally);
		Assert.All(tally.Connections, c => Assert.Equal(ConnectionState.Closed, c.State));
	}

	// Without the opt-in nothing is refused.
	[Fact]
	public static async Task WithoutTheOptIn_NothingIsRefused()
	{
		DbTally tally = Tally(3);
		using TransactionScope scope = new(TransactionScopeAsyncFlowOption.Enabled);
		await using var transaction = (TrackedTransaction)tally.NewOpenConnection().BeginTransaction();

		Assert.Equal(1, (await transaction.Command("select")
			.Map<CancelRow>()
			.FirstAsync(Ct)).Id);

		await using DbCommand raw = transaction.Connection!.CreateCommand();
		raw.CommandText = "select";
		raw.Transaction = transaction;
		DbParameter output = raw.CreateParameter();
		output.ParameterName = "o";
		output.Direction = ParameterDirection.Output;
		raw.Parameters.Add(output);
		Assert.Equal(1, (await raw.Map<CancelRow>().FirstAsync(Ct)).Id);

		FakeExecuteReader source = new(["id", "name"], [1, "a"]);
		Assert.Equal(1, (await source.Map<CancelRow>().FirstAsync(Ct)).Id);
	}

	#endregion

	#region The flag is kept

	record struct PostKey(int Id);

	static MappedDbQuery<CancelRow> Definition
		=> DbQuery.Text("select").Map<CancelRow>();

	static ArrayPool<CancelRow> Pool => ArrayPool<CancelRow>.Shared;

	// Each builds a query over ten rows with the opt-in somewhere in the chain.
	static ValueTask<CancelRow> First(string shape, DbTally tally, TrackedConnection connection)
	{
		MappedQuery<CancelRow> query = Query(tally);
		return shape switch
		{
			"Flag" => query.CancelOnEarlyStop().FirstAsync(Ct),
			"Flag.SingleResult" => query.CancelOnEarlyStop().SingleResult().FirstAsync(Ct),
			"SingleResult.Flag" => query.SingleResult().CancelOnEarlyStop().FirstAsync(Ct),
			"Flag.AsyncReads" => query.CancelOnEarlyStop().AsyncReads().FirstAsync(Ct),
			"AsyncReads.Flag" => query.AsyncReads().CancelOnEarlyStop().FirstAsync(Ct),
			"Flag.UsePool" => query.CancelOnEarlyStop().UsePool(Pool, clearOnReturn: true).FirstAsync(Ct),
			"UsePool.Flag" => query.UsePool(Pool, clearOnReturn: true).CancelOnEarlyStop().FirstAsync(Ct),
			"Flag.Skip" => query.CancelOnEarlyStop().Skip(1).FirstAsync(Ct),
			"Skip.Flag" => query.Skip(1).CancelOnEarlyStop().FirstAsync(Ct),
			"Flag.Take" => query.CancelOnEarlyStop().Take(5).FirstAsync(Ct),
			"Take.Flag" => query.Take(5).CancelOnEarlyStop().FirstAsync(Ct),
			"Flag.Skip.Take" => query.CancelOnEarlyStop().Skip(1).Take(5).FirstAsync(Ct),
			"Skip.Flag.Take" => query.Skip(1).CancelOnEarlyStop().Take(5).FirstAsync(Ct),
			"Skip.Take.Flag" => query.Skip(1).Take(5).CancelOnEarlyStop().FirstAsync(Ct),
			"Skip.Flag.SingleResult.AsyncReads.UsePool" => query.Skip(1).CancelOnEarlyStop().SingleResult().AsyncReads().UsePool(Pool, clearOnReturn: true).FirstAsync(Ct),
			"Take.Flag.SingleResult.AsyncReads.UsePool" => query.Take(5).CancelOnEarlyStop().SingleResult().AsyncReads().UsePool(Pool, clearOnReturn: true).FirstAsync(Ct),
			"SingleResultBeforeMap.Flag" => tally.Factory.Command("select").SingleResult().Map<CancelRow>().CancelOnEarlyStop().FirstAsync(Ct),
			"AsyncReadsBeforeMap.Flag" => tally.Factory.Command("select").AsyncReads().Map<CancelRow>().CancelOnEarlyStop().FirstAsync(Ct),
			"Selector.Flag" => tally.Factory.Command("select").Map(r => new CancelRow(r.GetInt32(0), r.GetString(1))).CancelOnEarlyStop().FirstAsync(Ct),

			"Using.Map.Flag" => DbQuery.Text("select").Using(connection).Map<CancelRow>().CancelOnEarlyStop().FirstAsync(Ct),
			"Using.SingleResult.Map.Flag" => DbQuery.Text("select").Using(connection).SingleResult().Map<CancelRow>().CancelOnEarlyStop().FirstAsync(Ct),
			"Def.Flag.Using" => Definition.CancelOnEarlyStop().Using(connection).FirstAsync(Ct),
			"Def.Flag.SingleResult.Using" => Definition.CancelOnEarlyStop().SingleResult().Using(connection).FirstAsync(Ct),
			"Def.SingleResult.Flag.Using" => Definition.SingleResult().CancelOnEarlyStop().Using(connection).FirstAsync(Ct),
			"Def.Flag.AsyncReads.Using" => Definition.CancelOnEarlyStop().AsyncReads().Using(connection).FirstAsync(Ct),
			"Def.AsyncReads.Flag.Using" => Definition.AsyncReads().CancelOnEarlyStop().Using(connection).FirstAsync(Ct),
			"Def.Flag.UsePool.Using" => Definition.CancelOnEarlyStop().UsePool(Pool, clearOnReturn: true).Using(connection).FirstAsync(Ct),
			"Def.UsePool.Flag.Using" => Definition.UsePool(Pool, clearOnReturn: true).CancelOnEarlyStop().Using(connection).FirstAsync(Ct),
			"Def.Using.Flag" => Definition.Using(connection).CancelOnEarlyStop().FirstAsync(Ct),
			"Def.Flag.AddParam.Using" => Definition.CancelOnEarlyStop().AddParam("id", 1).Using(connection).FirstAsync(Ct),
			"Def.Flag.AddParams.Using" => Definition.CancelOnEarlyStop().AddParams(new { id = 1 }).Using(connection).FirstAsync(Ct),
			"Def.Flag.Using.AddParam" => Definition.CancelOnEarlyStop().Using(connection).AddParam("id", 1).FirstAsync(Ct),
			"Params.Flag.AddParams.Using" => Definition.Params<PostKey>().CancelOnEarlyStop().AddParams(new PostKey(1)).Using(connection).FirstAsync(Ct),
			"Params.Flag.Using.AddParams" => Definition.Params<PostKey>().CancelOnEarlyStop().Using(connection).AddParams(new PostKey(1)).FirstAsync(Ct),
			"Flag.Params.Using.AddParams" => Definition.CancelOnEarlyStop().Params<PostKey>().Using(connection).AddParams(new PostKey(1)).FirstAsync(Ct),
			"Params.Flag.SingleResult.AsyncReads.UsePool" => Definition.Params<PostKey>().CancelOnEarlyStop().SingleResult().AsyncReads().UsePool(Pool, clearOnReturn: true)
					.Using(connection).AddParams(new PostKey(1)).FirstAsync(Ct),
			"Params.SingleResult.AsyncReads.UsePool.Flag" => Definition.Params<PostKey>().SingleResult().AsyncReads().UsePool(Pool, clearOnReturn: true).CancelOnEarlyStop()
					.Using(connection).AddParams(new PostKey(1)).FirstAsync(Ct),

			"Command.Flag" => Command(connection).CancelOnEarlyStop().FirstAsync(Ct),
			"Command.Flag.SingleResult" => Command(connection).CancelOnEarlyStop().SingleResult().FirstAsync(Ct),
			"Command.SingleResult.Flag" => Command(connection).SingleResult().CancelOnEarlyStop().FirstAsync(Ct),
			"Command.Flag.AsyncReads" => Command(connection).CancelOnEarlyStop().AsyncReads().FirstAsync(Ct),
			"Command.Flag.UsePool" => Command(connection).CancelOnEarlyStop().UsePool(Pool, clearOnReturn: true).FirstAsync(Ct),
			"Command.Flag.Skip.Take" => Command(connection).CancelOnEarlyStop().Skip(1).Take(5).FirstAsync(Ct),
			"Command.SingleResultBeforeMap.Flag" => SingleResultCommand(connection).CancelOnEarlyStop().FirstAsync(Ct),
			_ => throw new ArgumentOutOfRangeException(nameof(shape), shape, "Unknown shape."),
		};

		static MappedCommand<CancelRow> Command(TrackedConnection connection)
		{
			DbCommand command = connection.CreateCommand();
			command.CommandText = "select";
			return command.Map<CancelRow>();
		}

		static MappedCommand<CancelRow> SingleResultCommand(TrackedConnection connection)
		{
			DbCommand command = connection.CreateCommand();
			command.CommandText = "select";
			return command.SingleResult().Map<CancelRow>();
		}
	}

	[Theory]
	[InlineData("Flag")]
	[InlineData("Flag.SingleResult")]
	[InlineData("SingleResult.Flag")]
	[InlineData("Flag.AsyncReads")]
	[InlineData("AsyncReads.Flag")]
	[InlineData("Flag.UsePool")]
	[InlineData("UsePool.Flag")]
	[InlineData("Flag.Skip")]
	[InlineData("Skip.Flag")]
	[InlineData("Flag.Take")]
	[InlineData("Take.Flag")]
	[InlineData("Flag.Skip.Take")]
	[InlineData("Skip.Flag.Take")]
	[InlineData("Skip.Take.Flag")]
	[InlineData("Skip.Flag.SingleResult.AsyncReads.UsePool")]
	[InlineData("Take.Flag.SingleResult.AsyncReads.UsePool")]
	[InlineData("SingleResultBeforeMap.Flag")]
	[InlineData("AsyncReadsBeforeMap.Flag")]
	[InlineData("Selector.Flag")]
	[InlineData("Using.Map.Flag")]
	[InlineData("Using.SingleResult.Map.Flag")]
	[InlineData("Def.Flag.Using")]
	[InlineData("Def.Flag.SingleResult.Using")]
	[InlineData("Def.SingleResult.Flag.Using")]
	[InlineData("Def.Flag.AsyncReads.Using")]
	[InlineData("Def.AsyncReads.Flag.Using")]
	[InlineData("Def.Flag.UsePool.Using")]
	[InlineData("Def.UsePool.Flag.Using")]
	[InlineData("Def.Using.Flag")]
	[InlineData("Def.Flag.AddParam.Using")]
	[InlineData("Def.Flag.AddParams.Using")]
	[InlineData("Def.Flag.Using.AddParam")]
	[InlineData("Params.Flag.AddParams.Using")]
	[InlineData("Params.Flag.Using.AddParams")]
	[InlineData("Flag.Params.Using.AddParams")]
	[InlineData("Params.Flag.SingleResult.AsyncReads.UsePool")]
	[InlineData("Params.SingleResult.AsyncReads.UsePool.Flag")]
	[InlineData("Command.Flag")]
	[InlineData("Command.Flag.SingleResult")]
	[InlineData("Command.SingleResult.Flag")]
	[InlineData("Command.Flag.AsyncReads")]
	[InlineData("Command.Flag.UsePool")]
	[InlineData("Command.Flag.Skip.Take")]
	[InlineData("Command.SingleResultBeforeMap.Flag")]
	public static async Task TheOptIn_IsKept_AndSoAreTheOtherChoices(string shape)
	{
		DbTally tally = Tally(10);
		TrackedConnection connection = tally.NewOpenConnection();

		await First(shape, tally, connection);

		TrackedReader reader = Assert.Single(tally.Readers);
		Assert.Equal(1, Assert.Single(tally.Commands, c => c.Cancels != 0).Cancels);
		Assert.Equal(0, reader.NextResults);

		// The other choices of the chain are still there.
		Assert.Equal(shape.Contains("SingleResult", StringComparison.Ordinal), reader.Behavior.HasFlag(CommandBehavior.SingleResult));
		Assert.Equal(shape.Contains("AsyncReads", StringComparison.Ordinal), reader.AsyncReadCalls > 0);
		Assert.False(reader.Behavior.HasFlag(CommandBehavior.SingleRow));
	}

	[Fact]
	public static void QueriesThatDifferOnlyByTheOptIn_AreNotEqual()
	{
		DbTally tally = new();
		using DbCommand command = tally.NewConnection().CreateCommand();
		IExecuteReader source = tally.Factory.Command("select");
		MappedQuery<CancelRow> query = source.Map<CancelRow>();
		MappedCommand<CancelRow> raw = command.Map<CancelRow>();
		MappedQuery<CancelRow> call = DbQuery.Text("select").Using(tally.NewConnection()).Map<CancelRow>();

		AssertOnlyTheOptInDiffers(query, query.CancelOnEarlyStop(), query.CancelOnEarlyStop());
		AssertOnlyTheOptInDiffers(query.Skip(1), query.Skip(1).CancelOnEarlyStop(), query.CancelOnEarlyStop().Skip(1));
		AssertOnlyTheOptInDiffers(query.Take(1), query.Take(1).CancelOnEarlyStop(), query.CancelOnEarlyStop().Take(1));
		AssertOnlyTheOptInDiffers(call, call.CancelOnEarlyStop(), call.CancelOnEarlyStop());
		AssertOnlyTheOptInDiffers(
			raw.SingleResult(),
			raw.SingleResult().CancelOnEarlyStop(),
			raw.CancelOnEarlyStop().SingleResult());

		// Neither order of the two flags is another query, and neither flag stands for the other.
		Assert.Equal(query.SingleResult().CancelOnEarlyStop(), query.CancelOnEarlyStop().SingleResult());
		Assert.NotEqual(query.SingleResult(), query.CancelOnEarlyStop());
		Assert.NotEqual(query.AsyncReads(), query.CancelOnEarlyStop());
	}

	static void AssertOnlyTheOptInDiffers<TQuery>(TQuery off, TQuery on, TQuery sameAsOn)
		where TQuery : struct
	{
		Assert.NotEqual(off, on);
		Assert.Equal(on, sameAsOn);
		Assert.Equal(on.GetHashCode(), sameAsOn.GetHashCode());
	}

	[Fact]
	public static void ADefaultValue_RefusesTheCallAsEveryOtherDoes()
	{
		Assert.Throws<InvalidOperationException>(() => default(MappedQuery<CancelRow>).CancelOnEarlyStop());
		Assert.Throws<InvalidOperationException>(() => default(MappedQueryWithSkip<CancelRow>).CancelOnEarlyStop());
		Assert.Throws<InvalidOperationException>(() => default(MappedQueryWithTake<CancelRow>).CancelOnEarlyStop());
		Assert.Throws<InvalidOperationException>(() => default(MappedCommand<CancelRow>).CancelOnEarlyStop());
	}

	// The call changes the query it returns, not the one it was called on.
	[Fact]
	public static async Task TheCall_DoesNotChangeWhatItWasCalledOn()
	{
		DbTally tally = Tally(10);
		TrackedConnection connection = tally.NewOpenConnection();
		MappedDbQuery<CancelRow> definition = Definition;
		_ = definition.CancelOnEarlyStop();
		MappedQuery<CancelRow> query = Query(tally);
		_ = query.CancelOnEarlyStop();

		await definition.Using(connection).FirstAsync(Ct);
		await query.FirstAsync(Ct);

		Assert.Equal(2, tally.Commands.Count);
		Assert.All(tally.Commands, c => Assert.Equal(0, c.Cancels));
	}

	#endregion
}
