using Open.Database.Extensions.Synchronous;

using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// A command the library made (an expressive command, a DbQuery) is cancelled at once by an early stop, before its reader is closed, so the provider discards the rows nobody asked for.
// First (and FirstOrDefault) cancels once it has its row, and a take cancels at its limit; a result seen to end is not canceled and goes on as before.
// A command of the caller's is never cancelled. A command in a transaction, or with an output or return parameter, is left to drain.
// Reading through the later results is skipped only where the command was cancelled: everywhere else a later statement's failure still surfaces.
[ExcludeFromCodeCoverage]
public static class EarlyExitCancelTests
{
	sealed record Row(int Id, string Name);

	static readonly TimeSpan Long = TimeSpan.FromSeconds(30);

	static CancellationToken Ct => TestContext.Current.CancellationToken;

	static DbTally Tally(int rows, Exception? cancelFailure = null)
		=> new(new DbScript
		{
			Rows = [.. Enumerable.Range(1, rows).Select(i => new object?[] { i, "n" + i })],
			CancelFailure = cancelFailure,
		});

	static MappedQuery<Row> Query(DbTally tally)
		=> tally.Factory.Command("select").Map<Row>();

	// The terminals about one row, with the number of times each reads on 3,000 rows: no row more than it needs.
	public static TheoryData<string, int> OneRow => new()
	{
		{ "FirstOrDefault", 1 },
		{ "First", 1 },
		{ "Skip(2).First", 3 },
		{ "Take(1).Single", 1 },
		{ "Take(1).SingleOrDefault", 1 },
		{ "SingleResult.FirstOrDefault", 1 },
	};

	// The terminals with a take limit: they read no row past it.
	public static TheoryData<string, int> Takes => new()
	{
		{ "Take(2).ToList", 2 },
		{ "Take(2).ToArray", 2 },
		{ "Take(2).ToImmutableArray", 2 },
		{ "Take(2).ToHashSet", 2 },
		{ "Take(2).ToDictionary", 2 },
		{ "Skip(1).Take(2).ToList", 3 },
		{ "Take(0).ToList", 0 },
		{ "SingleResult.Take(2).ToList", 2 },
	};

	static void Run(MappedQuery<Row> query, string terminal)
	{
		switch (terminal)
		{
			case "FirstOrDefault": Assert.Equal(1, query.FirstOrDefault()!.Id); break;
			case "First": Assert.Equal(1, query.First().Id); break;
			case "Skip(2).First": Assert.Equal(3, query.Skip(2).First().Id); break;
			case "Take(1).Single": Assert.Equal(1, query.Take(1).Single().Id); break;
			case "Take(1).SingleOrDefault": Assert.Equal(1, query.Take(1).SingleOrDefault()!.Id); break;
			case "SingleResult.FirstOrDefault": Assert.Equal(1, query.SingleResult().FirstOrDefault()!.Id); break;
			case "Take(2).ToList": Assert.Equal(2, query.Take(2).ToList().Count); break;
			case "Take(2).ToArray": Assert.Equal(2, query.Take(2).ToArray().Length); break;
			case "Take(2).ToImmutableArray": Assert.Equal(2, query.Take(2).ToImmutableArray().Length); break;
			case "Take(2).ToHashSet": Assert.Equal(2, query.Take(2).ToHashSet().Count); break;
			case "Take(2).ToDictionary": Assert.Equal(2, query.Take(2).ToDictionary(r => r.Id).Count); break;
			case "Skip(1).Take(2).ToList": Assert.Equal(2, query.Skip(1).Take(2).ToList()[0].Id); break;
			case "Take(0).ToList": Assert.Empty(query.Take(0).ToList()); break;
			case "SingleResult.Take(2).ToList": Assert.Equal(2, query.SingleResult().Take(2).ToList().Count); break;
			default: throw new ArgumentOutOfRangeException(nameof(terminal));
		}
	}

	static async Task RunAsync(MappedQuery<Row> query, string terminal)
	{
		switch (terminal)
		{
			case "FirstOrDefault": Assert.Equal(1, (await query.FirstOrDefaultAsync(Ct))!.Id); break;
			case "First": Assert.Equal(1, (await query.FirstAsync(Ct)).Id); break;
			case "Skip(2).First": Assert.Equal(3, (await query.Skip(2).FirstAsync(Ct)).Id); break;
			case "Take(1).Single": Assert.Equal(1, (await query.Take(1).SingleAsync(Ct)).Id); break;
			case "Take(1).SingleOrDefault": Assert.Equal(1, (await query.Take(1).SingleOrDefaultAsync(Ct))!.Id); break;
			case "SingleResult.FirstOrDefault": Assert.Equal(1, (await query.SingleResult().FirstOrDefaultAsync(Ct))!.Id); break;
			case "Take(2).ToList": Assert.Equal(2, (await query.Take(2).ToListAsync(Ct)).Count); break;
			case "Take(2).ToArray": Assert.Equal(2, (await query.Take(2).ToArrayAsync(Ct)).Length); break;
			case "Take(2).ToImmutableArray": Assert.Equal(2, (await query.Take(2).ToImmutableArrayAsync(Ct)).Length); break;
			case "Take(2).ToHashSet": Assert.Equal(2, (await query.Take(2).ToHashSetAsync(null, Ct)).Count); break;
			case "Take(2).ToDictionary": Assert.Equal(2, (await query.Take(2).ToDictionaryAsync(r => r.Id, null, Ct)).Count); break;
			case "Skip(1).Take(2).ToList": Assert.Equal(2, (await query.Skip(1).Take(2).ToListAsync(Ct))[0].Id); break;
			case "Take(0).ToList": Assert.Empty(await query.Take(0).ToListAsync(Ct)); break;
			case "SingleResult.Take(2).ToList": Assert.Equal(2, (await query.SingleResult().Take(2).ToListAsync(Ct)).Count); break;
			default: throw new ArgumentOutOfRangeException(nameof(terminal));
		}
	}

	static void AssertCancelled(DbTally tally, int reads)
	{
		TrackedCommand command = Assert.Single(tally.Commands);
		Assert.Equal(1, command.Cancels);
		Assert.True(command.CancelledWithReaderOpen);
		TrackedReader reader = Assert.Single(tally.Readers);
		Assert.Equal(reads, reader.Reads);
		Assert.Equal(0, reader.NextResults);
		Assert.Equal(1, reader.Disposes);
	}

	[Theory]
	[MemberData(nameof(OneRow))]
	[MemberData(nameof(Takes))]
	public static void AnEarlyExit_CancelsBeforeTheReaderIsClosed(string terminal, int reads)
	{
		DbTally tally = Tally(3000);

		Run(Query(tally), terminal);

		AssertCancelled(tally, reads);
	}

	[Theory]
	[MemberData(nameof(OneRow))]
	[MemberData(nameof(Takes))]
	public static async Task AnEarlyExit_CancelsBeforeTheReaderIsClosed_Async(string terminal, int reads)
	{
		DbTally tally = Tally(3000);

		await RunAsync(Query(tally), terminal);

		AssertCancelled(tally, reads);
	}

	[Theory]
	[InlineData("Stream")]
	[InlineData("StreamBuffered")]
	[InlineData("ToPooledStream")]
	[InlineData("ToPooledBufferStream")]
	[InlineData("ToPooledBuffer")]
	public static async Task AStreamedTake_CancelsAtItsLimit(string kind)
	{
		DbTally tally = Tally(3000);
		MappedQueryWithTake<Row> query = Query(tally).Take(2);
		int rows = 0;

		switch (kind)
		{
			case "Stream": await foreach (Row _ in query.Stream(Long, Ct)) rows++; break;
			case "StreamBuffered": await foreach (Row _ in query.StreamBuffered(Long, 8, Ct)) rows++; break;
			case "ToPooledStream": await foreach (Row _ in query.ToPooledStream(Ct)) rows++; break;
			case "ToPooledBufferStream": await foreach (ReadOnlyMemory<Row> chunk in query.ToPooledBufferStream(Ct)) rows += chunk.Length; break;
			default:
				await using (PooledBuffer<Row> buffer = query.ToPooledBuffer(Ct))
					rows = (await buffer.Items).Count;
				break;
		}
		Assert.Equal(2, rows);
		AssertCancelled(tally, 2);
	}

	[Fact]
	public static async Task ADbQuery_CancelsOnAnEarlyExitToo()
	{
		DbTally tally = Tally(3000);
		TrackedConnection connection = tally.NewOpenConnection();
		MappedQuery<Row> query = DbQuery.Text("select").Using(connection).Map<Row>();

		Assert.Equal(1, query.First().Id);
		Assert.Equal(2, (await query.Take(2).ToListAsync(Ct)).Count);
		await foreach (Row _ in query.Stream(Long, Ct)) break;

		await WaitUntil(() => tally.Readers.Count == 3 && tally.Readers[2].Disposes > 0);
		Assert.All(tally.Commands, c => Assert.Equal(1, c.Cancels));
		Assert.All(tally.Readers, r => Assert.Equal(0, r.NextResults));
	}

	// The command is the caller's: whatever stops the read, it is never cancelled.
	[Fact]
	public static async Task ACommandOfTheCallers_IsNeverCancelled()
	{
		DbTally tally = Tally(3000);
		using DbCommand command = tally.NewOpenConnection().CreateCommand();
		command.CommandText = "select";
		MappedCommand<Row> query = command.Map<Row>();

		query.First();
		await query.FirstOrDefaultAsync(Ct);
		Assert.Throws<InvalidOperationException>(() => query.Single());
		Assert.Equal(2, query.Take(2).ToList().Count);
		Assert.Equal(2, (await query.Take(2).ToListAsync(Ct)).Count);
		await foreach (Row _ in query.Stream(Long, Ct)) break;
		await foreach (Row _ in query.StreamBuffered(Long, 8, Ct)) break;
		await foreach (Row _ in query.ToPooledStream(Ct)) break;
		await foreach (Row _ in query.Take(2).Stream(Long, Ct)) { }
		await Assert.ThrowsAsync<ArgumentException>(async () =>
		{
			await foreach (Row _ in query.Stream(Long, Ct))
				throw new ArgumentException("consumer");
		});

		await WaitUntil(() => tally.Readers.Count == 10 && tally.Readers.All(r => r.Disposes > 0));
		Assert.Equal(0, Assert.Single(tally.Commands).Cancels);
	}

	// A reader of the caller's has no command the library knows of, and is left open.
	[Fact]
	public static void AReaderOfTheCallers_IsLeftAsItIs()
	{
		DbTally tally = Tally(3000);
		using DbCommand command = tally.NewOpenConnection().CreateCommand();
		command.CommandText = "select";
		using DbDataReader reader = command.ExecuteReader();

		Assert.Equal(1, reader.Map<Row>().First().Id);
		Assert.Equal(2, reader.Map<Row>().Take(2).ToList().Count);

		Assert.False(reader.IsClosed);
		Assert.Equal(0, Assert.Single(tally.Commands).Cancels);
	}

	static async Task WaitUntil(Func<bool> condition)
	{
		for (int i = 0; i < 500 && !condition(); i++)
			await Task.Delay(10, Ct);

		Assert.True(condition(), "The condition did not become true in time.");
	}

	[Theory]
	[InlineData(2, true)]
	[InlineData(1, false)]
	public static async Task ATake_CancelsAtItsLimit_AndReadsThroughOnlyWhenTheRowsRanOut(int rows, bool reachesLimit)
	{
		DbTally tally = Tally(rows);

		Assert.Equal(rows, Query(tally).Take(2).ToList().Count);
		Assert.Equal(rows, (await Query(tally).Take(2).ToListAsync(Ct)).Count);

		Assert.All(tally.Commands, c => Assert.Equal(reachesLimit ? 1 : 0, c.Cancels));
		Assert.All(tally.Readers, r => Assert.Equal(reachesLimit ? 0 : 1, r.NextResults));
		// Two reads either way: two rows and nothing more, or one row and the end.
		Assert.All(tally.Readers, r => Assert.Equal(2, r.Reads));
	}

	// The terminals about one row that see their result end: no row for any of them, and exactly one for Single.
	public static TheoryData<string, string, int> SeenToTheEnd
	{
		get
		{
			TheoryData<string, string, int> data = [];
			foreach (string path in new[] { "Factory", "DbQuery" })
			{
				foreach (string terminal in new[] { "First", "FirstOrDefault", "Single", "SingleOrDefault" })
					data.Add(path, terminal, 0);

				data.Add(path, "Single", 1);
				data.Add(path, "SingleOrDefault", 1);
			}

			return data;
		}
	}

	static Func<MappedQuery<Row>> LibraryQuery(DbTally tally, string path)
	{
		if (path == "Factory") return () => Query(tally);

		TrackedConnection connection = tally.NewOpenConnection();
		return () => DbQuery.Text("select").Using(connection).Map<Row>();
	}

	// Nothing was left unread, so nothing is canceled and the later sets are read through.
	[Theory]
	[MemberData(nameof(SeenToTheEnd))]
	public static async Task AResultSeenToItsEnd_IsNotCanceled_AndIsReadThrough(string path, string terminal, int rows)
	{
		DbTally tally = Tally(rows);
		Func<MappedQuery<Row>> query = LibraryQuery(tally, path);

		// First and Single throw for no row; the OrDefault forms do not.
		if (rows == 0 && terminal is "First" or "Single")
		{
			Assert.Throws<InvalidOperationException>(() => ReadOne(query(), terminal));
			await Assert.ThrowsAsync<InvalidOperationException>(() => ReadOneAsync(query(), terminal));
		}
		else
		{
			ReadOne(query(), terminal);
			await ReadOneAsync(query(), terminal);
		}

		Assert.Equal(2, tally.Readers.Count);
		Assert.All(tally.Commands, c => Assert.Equal(0, c.Cancels));
		Assert.All(tally.Readers, r => Assert.Equal(1, r.NextResults));
	}

	// An empty (or, for Single, one-row) first result followed by a failing one still throws that failure.
	[Theory]
	[MemberData(nameof(SeenToTheEnd))]
	public static async Task AResultSeenToItsEnd_ThrowsALaterStatementsFailure(string path, string terminal, int rows)
	{
		var failure = new LaterSetFailure("later");
		DbTally tally = new(new DbScript
		{
			Rows = [.. Enumerable.Range(1, rows).Select(i => new object?[] { i, "n" + i })],
			LaterResultFailure = failure,
		});
		Func<MappedQuery<Row>> query = LibraryQuery(tally, path);

		Assert.Same(failure, Assert.Throws<LaterSetFailure>(() => ReadOne(query(), terminal)));
		Assert.Same(failure, await Assert.ThrowsAsync<LaterSetFailure>(() => ReadOneAsync(query(), terminal)));

		Assert.All(tally.Readers, r => Assert.Equal(1, r.NextResults));
	}

	[Fact]
	public static async Task SingleReadsASecondRow_AndCancelsOnlyWhenItFindsOne()
	{
		DbTally one = Tally(1);
		Query(one).Single();
		Assert.Equal(2, Assert.Single(one.Readers).Reads);
		Assert.Equal(0, Assert.Single(one.Commands).Cancels);

		DbTally two = Tally(3000);
		await Assert.ThrowsAsync<InvalidOperationException>(async () => await Query(two).SingleAsync(Ct));
		AssertCancelled(two, 2);
	}

	// Asking the provider for one result or row would hide a later statement's failure where nothing is cancelled.
	[Fact]
	public static void FirstAndSingle_AskForOneResultOnlyAfterSingleResult()
	{
		DbTally tally = Tally(1);

		Query(tally).First();
		Query(tally).Skip(1).FirstOrDefault();
		Query(tally).Single();
		Query(tally).SingleResult().First();

		const CommandBehavior Result = CommandBehavior.SingleResult;
		Assert.Equal(
			[default, default, default, Result | CommandBehavior.SingleRow],
			tally.Readers.Select(r => r.Behavior & (Result | CommandBehavior.SingleRow)));
	}

	[Theory]
	[InlineData("Transaction")]
	[InlineData("OutputParameter")]
	public static async Task ACommandThatMustNotBeCancelled_IsDrained(string why)
	{
		DbTally tally = Tally(3000);
		using DbTransaction transaction = tally.NewOpenConnection().BeginTransaction();
		MappedQuery<Row> Map() => why == "Transaction"
			? ((TrackedTransaction)transaction).Command("select").Map<Row>()
			: tally.Factory.Command("select").AddParam("o", (object?)null, ParameterDirection.Output).Map<Row>();

		Map().First();
		await Map().FirstOrDefaultAsync(Ct);
		Assert.Equal(2, Map().Take(2).ToList().Count);
		await foreach (Row _ in Map().Take(2).Stream(Long, Ct)) { }

		Assert.All(tally.Commands, c => Assert.Equal(0, c.Cancels));
		// No row more than the terminal needs. What did not cancel reads through, as before.
		Assert.Equal([1, 1, 2, 2], tally.Readers.Select(r => r.Reads));
		Assert.Equal([1, 1, 1, 1], tally.Readers.Select(r => r.NextResults));
	}

	public static TheoryData<string, string> EarlyStops
	{
		get
		{
			TheoryData<string, string> data = [];
			foreach (string path in new[] { "Transaction", "DbQueryTransaction", "OutputParameter", "CallersCommand", "Factory", "DbQuery" })
			{
				foreach (string terminal in new[] { "First", "FirstOrDefault", "Single", "SingleOrDefault", "Take" })
					data.Add(path, terminal);
			}

			return data;
		}
	}

	// A later statement that failed is thrown wherever the command is not cancelled early (so it surfaces before the caller commits),
	// and is not looked for where it is. Single over one row sees the end, so it is not canceled early.
	[Theory]
	[MemberData(nameof(EarlyStops))]
	public static async Task ALaterStatementsFailure_IsThrownUnlessTheCommandWasCancelled(string path, string terminal)
	{
		var failure = new LaterSetFailure("later");
		DbTally tally = new(new DbScript
		{
			// Single reads a second row to find more than one, so it gets a result of one.
			Rows = terminal.StartsWith("Single", StringComparison.Ordinal) ? [[1, "a"]] : [[1, "a"], [2, "b"], [3, "c"]],
			LaterResultFailure = failure,
		});
		TrackedConnection connection = tally.NewOpenConnection();
		using DbTransaction? transaction = path.EndsWith("Transaction", StringComparison.Ordinal) ? connection.BeginTransaction() : null;
		using DbCommand raw = connection.CreateCommand();
		raw.CommandText = "select";
		bool library = path is "Factory" or "DbQuery";
		bool cancelled = library && !terminal.StartsWith("Single", StringComparison.Ordinal);

		Func<MappedQuery<Row>> query = path switch
		{
			"Transaction" => () => ((TrackedTransaction)transaction!).Command("select").Map<Row>(),
			"DbQueryTransaction" => () => DbQuery.Text("select").Using(transaction!).Map<Row>(),
			"OutputParameter" => () => tally.Factory.Command("select").AddParam("o", (object?)null, ParameterDirection.Output).Map<Row>(),
			"DbQuery" => () => DbQuery.Text("select").Using(connection).Map<Row>(),
			_ => () => Query(tally),
		};

		Action sync = path == "CallersCommand"
			? () => ReadOne(raw.Map<Row>(), terminal)
			: () => ReadOne(query(), terminal);
		Func<Task> viaAsync = path == "CallersCommand"
			? () => ReadOneAsync(raw.Map<Row>(), terminal)
			: () => ReadOneAsync(query(), terminal);

		if (cancelled)
		{
			sync();
			await viaAsync();
		}
		else
		{
			Assert.Same(failure, Assert.Throws<LaterSetFailure>(sync));
			Assert.Same(failure, await Assert.ThrowsAsync<LaterSetFailure>(viaAsync));
		}

		Assert.All(tally.Readers, r => Assert.Equal(cancelled ? 0 : 1, r.NextResults));
		// A library command is canceled either way, once per call: early, or for the failure the read-through threw.
		Assert.Equal(library ? 2 : 0, tally.Commands.Sum(c => c.Cancels));
	}

	static void ReadOne(MappedQuery<Row> query, string terminal)
	{
		switch (terminal)
		{
			case "First": query.First(); break;
			case "FirstOrDefault": query.FirstOrDefault(); break;
			case "Single": query.Single(); break;
			case "SingleOrDefault": query.SingleOrDefault(); break;
			default: query.Take(1).ToList(); break;
		}
	}

	static void ReadOne(MappedCommand<Row> query, string terminal)
	{
		switch (terminal)
		{
			case "First": query.First(); break;
			case "FirstOrDefault": query.FirstOrDefault(); break;
			case "Single": query.Single(); break;
			case "SingleOrDefault": query.SingleOrDefault(); break;
			default: query.Take(1).ToList(); break;
		}
	}

	static async Task ReadOneAsync(MappedQuery<Row> query, string terminal)
	{
		switch (terminal)
		{
			case "First": await query.FirstAsync(Ct); break;
			case "FirstOrDefault": await query.FirstOrDefaultAsync(Ct); break;
			case "Single": await query.SingleAsync(Ct); break;
			case "SingleOrDefault": await query.SingleOrDefaultAsync(Ct); break;
			default: await query.Take(1).ToListAsync(Ct); break;
		}
	}

	static async Task ReadOneAsync(MappedCommand<Row> query, string terminal)
	{
		switch (terminal)
		{
			case "First": await query.FirstAsync(Ct); break;
			case "FirstOrDefault": await query.FirstOrDefaultAsync(Ct); break;
			case "Single": await query.SingleAsync(Ct); break;
			case "SingleOrDefault": await query.SingleOrDefaultAsync(Ct); break;
			default: await query.Take(1).ToListAsync(Ct); break;
		}
	}

	// A provider that cannot cancel leaves the take as it was: the reader stays open and the later sets are read through.
	[Fact]
	public static async Task AProviderThatCannotCancel_ReadsThroughAsBefore()
	{
		DbTally tally = Tally(3000, cancelFailure: new NotSupportedException("no cancel"));

		Assert.Equal(2, Query(tally).Take(2).ToList().Count);
		Assert.Equal(2, (await Query(tally).Take(2).ToListAsync(Ct)).Count);
		Assert.Equal(1, Query(tally).First().Id);

		Assert.Equal([1, 1, 1], tally.Readers.Select(r => r.NextResults));
		Assert.All(tally.Readers, r => Assert.Equal(1, r.Disposes));
	}
}
