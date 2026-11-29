using System.Data.Common;

using static Open.Database.Extensions.Tests.CancelRig;

namespace Open.Database.Extensions.Tests;

#nullable enable

// With CancelOnEarlyStop(), First (and Any) with a row, Single on a second row and a take at its limit cancel the command before its reader is closed.
// First, Any and a take read one more row to decide: a result that ends there is not canceled and is read through as without the flag.
// Reading through the later results is skipped only where Cancel returned normally.
[ExcludeFromCodeCoverage]
public static class EarlyExitCancelTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	static MappedQuery<CancelRow> OptedIn(DbTally tally)
		=> Query(tally).CancelOnEarlyStop();

	// The terminals about one row, with the number of times each reads on 3,000 rows: its row, and the one more that decides.
	static readonly (string Terminal, int Reads)[] OneRowExits =
	[
		("FirstOrDefault", 2),
		("First", 2),
		("Any", 2),
		("Skip(2).First", 4),
		("Skip(2).Any", 4),
		("Take(1).Single", 2),
		("Take(1).SingleOrDefault", 2),
		("SingleResult.FirstOrDefault", 2),
	];

	// The terminals with a take limit: they read one row past it. A take of 0 reads nothing.
	static readonly (string Terminal, int Reads)[] TakeExits =
	[
		("Take(2).ToList", 3),
		("Take(2).ToArray", 3),
		("Take(2).ToImmutableArray", 3),
		("Take(2).ToHashSet", 3),
		("Take(2).ToDictionary", 3),
		("Skip(1).Take(2).ToList", 4),
		("Take(0).ToList", 0),
		("SingleResult.Take(2).ToList", 3),
		("Take(2).Count", 3),
		("Take(0).First", 0),
		("Take(0).Single", 0),
		("Take(0).Any", 0),
		("Take(0).Count", 0),
	];

	// AnyAsync and CountAsync have no synchronous form.
	public static TheoryData<string, int> SyncExits
	{
		get
		{
			TheoryData<string, int> data = [];
			foreach ((string terminal, int reads) in OneRowExits.Concat(TakeExits))
			{
				if (terminal.EndsWith("Any", StringComparison.Ordinal) || terminal.EndsWith("Count", StringComparison.Ordinal))
					continue;

				data.Add(terminal, reads);
			}

			return data;
		}
	}

	static void Run(MappedQuery<CancelRow> query, string terminal)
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
			case "Take(0).First": Assert.Null(query.Take(0).FirstOrDefault()); break;
			case "Take(0).Single": Assert.Null(query.Take(0).SingleOrDefault()); break;
			default: throw new ArgumentOutOfRangeException(nameof(terminal));
		}
	}

	static async Task RunOneAsync(MappedQuery<CancelRow> query, string terminal)
	{
		switch (terminal)
		{
			case "FirstOrDefault": Assert.Equal(1, (await query.FirstOrDefaultAsync(Ct))!.Id); break;
			case "First": Assert.Equal(1, (await query.FirstAsync(Ct)).Id); break;
			case "Any": Assert.True(await query.AnyAsync(Ct)); break;
			case "Skip(2).First": Assert.Equal(3, (await query.Skip(2).FirstAsync(Ct)).Id); break;
			case "Skip(2).Any": Assert.True(await query.Skip(2).AnyAsync(Ct)); break;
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
			case "Take(2).Count": Assert.Equal(2, await query.Take(2).CountAsync(Ct)); break;
			case "Take(0).First": Assert.Null(await query.Take(0).FirstOrDefaultAsync(Ct)); break;
			case "Take(0).Single": Assert.Null(await query.Take(0).SingleOrDefaultAsync(Ct)); break;
			case "Take(0).Any": Assert.False(await query.Take(0).AnyAsync(Ct)); break;
			case "Take(0).Count": Assert.Equal(0, await query.Take(0).CountAsync(Ct)); break;
			default: throw new ArgumentOutOfRangeException(nameof(terminal));
		}
	}

	[Theory]
	[MemberData(nameof(SyncExits))]
	public static void AnEarlyExit_CancelsBeforeTheReaderIsClosed(string terminal, int reads)
	{
		DbTally tally = Tally(3000);

		Run(OptedIn(tally), terminal);

		AssertCanceled(tally);
		Assert.Equal(reads, tally.Readers[0].Reads);
	}

	public static TheoryData<string, int, bool> AsyncExits
	{
		get
		{
			TheoryData<string, int, bool> data = [];
			foreach (bool asyncReads in new[] { false, true })
			{
				foreach ((string terminal, int reads) in OneRowExits.Concat(TakeExits))
					data.Add(terminal, reads, asyncReads);
			}

			return data;
		}
	}

	[Theory]
	[MemberData(nameof(AsyncExits))]
	public static async Task AnEarlyExit_CancelsBeforeTheReaderIsClosed_Async(string terminal, int reads, bool asyncReads)
	{
		DbTally tally = Tally(3000);
		MappedQuery<CancelRow> query = OptedIn(tally);
		if (asyncReads) query = query.AsyncReads();

		await RunOneAsync(query, terminal);

		AssertCanceled(tally);
		Assert.Equal(reads, tally.Readers[0].Reads);

		// The one more read is made as the others are.
		Assert.Equal(asyncReads ? reads : 0, tally.Readers[0].AsyncReadCalls);
	}

	// The whole table of what a flagged query does on 3,000 rows: how many cancels each terminal sends.
	public static TheoryData<string, int> PerTerminal
	{
		get
		{
			TheoryData<string, int> data = [];
			foreach (string terminal in Terminals)
			{
				bool cancels = terminal is not "CountAsync"
					&& (!terminal.StartsWith("To", StringComparison.Ordinal) || terminal.EndsWith(".Take", StringComparison.Ordinal));
				data.Add(terminal, cancels ? 1 : 0);
			}

			return data;
		}
	}

	[Theory]
	[MemberData(nameof(PerTerminal))]
	public static async Task EachTerminal_CancelsOnlyWhereItStopsEarly(string terminal, int cancels)
	{
		DbTally tally = Tally(3000);

		await RunAsync(OptedIn(tally), terminal);

		Assert.Equal(cancels, Assert.Single(tally.Commands).Cancels);
		Assert.Equal(1, Assert.Single(tally.Readers).Disposes);
	}

	public static TheoryData<string> EveryTerminal => [.. Terminals];

	// Without the opt-in, Cancel is never called, whatever stops the read.
	[Theory]
	[MemberData(nameof(EveryTerminal))]
	public static async Task WithoutTheOptIn_CancelIsNeverCalled(string terminal)
	{
		DbTally tally = Tally(3000);

		await RunAsync(Query(tally), terminal);

		Assert.Equal(0, Assert.Single(tally.Commands).Cancels);
		Assert.Equal(1, Assert.Single(tally.Readers).Disposes);
	}

	[Theory]
	[InlineData("break")]
	[InlineData("stall")]
	[InlineData("cancel")]
	[InlineData("dispose")]
	[InlineData("mapping")]
	[InlineData("provider")]
	public static async Task WithoutTheOptIn_AnAbandonedRead_IsNotCanceled(string stop)
	{
		DbTally tally = new(new DbScript
		{
			Rows = [.. Enumerable.Range(1, 3000).Select(i => new object?[] { i, stop == "mapping" && i == 2 ? null : "n" + i })],
			FailOnRead = stop == "provider" ? 2 : 0,
		});
		using CancellationTokenSource cts = new();
		TimeSpan stall = stop == "stall" ? TimeSpan.FromMilliseconds(250) : Long;
		IAsyncEnumerator<CancelRow> rows = Query(tally).Stream(stall, cts.Token).GetAsyncEnumerator(Ct);

		Assert.True(await rows.MoveNextAsync());
		switch (stop)
		{
			case "stall":
				await tally.ReaderDisposed.WaitAsync(Long, Ct);
				await Assert.ThrowsAsync<TimeoutException>(async () => await rows.MoveNextAsync());
				break;
			case "cancel":
				await cts.CancelAsync();
				await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await rows.MoveNextAsync());
				break;
			case "mapping":
				await Assert.ThrowsAsync<ValueMappingException>(async () => await rows.MoveNextAsync());
				break;
			case "provider":
				await Assert.ThrowsAsync<InvalidOperationException>(async () => await rows.MoveNextAsync());
				break;
		}

		await rows.DisposeAsync();

		Assert.Equal(0, Assert.Single(tally.Commands).Cancels);
		Assert.Equal(1, Assert.Single(tally.Readers).Disposes);
	}

	[Theory]
	[InlineData("Stream")]
	[InlineData("StreamBuffered(0)")]
	[InlineData("StreamBuffered(8)")]
	[InlineData("ToPooledStream")]
	[InlineData("ToPooledBufferStream")]
	[InlineData("ToPooledBuffer")]
	public static async Task AStreamedTake_CancelsAtItsLimit(string kind)
	{
		DbTally tally = Tally(3000);

		Assert.Equal(2, await CountStreamedAsync(OptedIn(tally).Take(2), kind));

		AssertCanceled(tally);
		Assert.Equal(3, tally.Readers[0].Reads);
	}

	// A result that ends at the limit was seen to its end: no cancel, and the later sets are read through.
	[Theory]
	[InlineData("Stream")]
	[InlineData("StreamBuffered(0)")]
	[InlineData("StreamBuffered(8)")]
	[InlineData("ToPooledStream")]
	[InlineData("ToPooledBufferStream")]
	[InlineData("ToPooledBuffer")]
	public static async Task AStreamedTake_ThatEndsAtItsLimit_IsNotCanceled_AndIsReadThrough(string kind)
	{
		DbTally tally = Tally(2);

		Assert.Equal(2, await CountStreamedAsync(OptedIn(tally).Take(2), kind));

		Assert.Equal(0, Assert.Single(tally.Commands).Cancels);
		Assert.Equal(1, Assert.Single(tally.Readers).NextResults);
	}

	static async Task<int> CountStreamedAsync(MappedQueryWithTake<CancelRow> query, string kind)
	{
		int rows = 0;
		switch (kind)
		{
			case "Stream": await foreach (CancelRow _ in query.Stream(Long, Ct)) rows++; break;
			case "StreamBuffered(0)": await foreach (CancelRow _ in query.StreamBuffered(Long, 0, Ct)) rows++; break;
			case "StreamBuffered(8)": await foreach (CancelRow _ in query.StreamBuffered(Long, 8, Ct)) rows++; break;
			case "ToPooledStream": await foreach (CancelRow _ in query.ToPooledStream(Ct)) rows++; break;
			case "ToPooledBufferStream": await foreach (ReadOnlyMemory<CancelRow> chunk in query.ToPooledBufferStream(Ct)) rows += chunk.Length; break;
			default:
				await using (PooledBuffer<CancelRow> buffer = query.ToPooledBuffer(Ct))
					rows = (await buffer.Items).Count;
				break;
		}

		return rows;
	}

	// Every row was handed over, but the end was not read: a stop there may leave rows unread.
	[Theory]
	[InlineData("Stream")]
	[InlineData("StreamBuffered(0)")]
	[InlineData("Take")]
	public static async Task AStreamBrokenOnItsLastRow_WithTheEndUnseen_IsCanceled(string kind)
	{
		DbTally tally = Tally(kind == "Take" ? 10 : 2);
		MappedQuery<CancelRow> query = OptedIn(tally);
		IAsyncEnumerable<CancelRow> rows = kind switch
		{
			"Stream" => query.Stream(Long, Ct),
			"StreamBuffered(0)" => query.StreamBuffered(Long, 0, Ct),
			_ => query.Take(2).Stream(Long, Ct),
		};

		await foreach (CancelRow row in rows)
		{
			if (row.Id == 2) break;
		}

		AssertCanceled(tally);
		Assert.Equal(2, tally.Readers[0].Reads);
	}

	// The rows are all read before the result is built: a build that throws is not a read that failed.
	[Theory]
	[InlineData("ToDictionary", false)]
	[InlineData("ToDictionary", true)]
	[InlineData("ToDictionary.Selector", false)]
	[InlineData("ToDictionary.Selector", true)]
	[InlineData("ToHashSet", false)]
	[InlineData("ToHashSet", true)]
	public static async Task ABuildThatThrowsAfterTheLastRow_DoesNotCancel(string terminal, bool async)
	{
		DbTally tally = Tally(3);
		MappedQuery<CancelRow> query = OptedIn(tally);
		Func<CancelRow, int> key = terminal == "ToDictionary" ? Duplicate : Failing;

		Func<Task> run = (terminal, async) switch
		{
			("ToHashSet", false) => () => Task.FromResult(query.ToHashSet(new ThrowingComparer())),
			("ToHashSet", true) => async () => await query.ToHashSetAsync(new ThrowingComparer(), Ct),
			(_, false) => () => Task.FromResult(query.ToDictionary(key)),
			_ => async () => await query.ToDictionaryAsync(key, null, Ct),
		};

		await Assert.ThrowsAsync<ArgumentException>(run);

		Assert.Equal(0, Assert.Single(tally.Commands).Cancels);
		Assert.Equal(1, Assert.Single(tally.Readers).Disposes);

		// Every row gets the same key.
		static int Duplicate(CancelRow row) => 1;

		static int Failing(CancelRow row) => throw new ArgumentException("selector");
	}

	sealed class ThrowingComparer : IEqualityComparer<CancelRow>
	{
		public bool Equals(CancelRow? x, CancelRow? y) => throw new ArgumentException("comparer");

		public int GetHashCode(CancelRow obj) => throw new ArgumentException("comparer");
	}

	[Fact]
	public static async Task ADbQuery_CancelsOnAnEarlyExitToo()
	{
		DbTally tally = Tally(3000);
		TrackedConnection connection = tally.NewOpenConnection();
		MappedQuery<CancelRow> query = DbQuery.Text("select").Using(connection).Map<CancelRow>().CancelOnEarlyStop();

		Assert.Equal(1, query.First().Id);
		Assert.Equal(2, (await query.Take(2).ToListAsync(Ct)).Count);
		await foreach (CancelRow _ in query.Stream(Long, Ct)) break;

		Assert.Equal(3, tally.Readers.Count);
		Assert.All(tally.Commands, c => Assert.Equal(1, c.Cancels));
		Assert.All(tally.Readers, r => Assert.Equal(0, r.NextResults));
	}

	// The command is the caller's: opting in is the consent, and the command is theirs to run again.
	[Fact]
	public static async Task ACommandOfTheCallers_IsCanceled_AndIsNotDisposed()
	{
		DbTally tally = Tally(3000);
		using DbCommand command = tally.NewOpenConnection().CreateCommand();
		command.CommandText = "select";
		MappedCommand<CancelRow> query = command.Map<CancelRow>().CancelOnEarlyStop();

		query.First();
		await query.FirstOrDefaultAsync(Ct);
		Assert.Throws<InvalidOperationException>(() => query.Single());
		Assert.Equal(2, query.Take(2).ToList().Count);
		Assert.Equal(2, (await query.Take(2).ToListAsync(Ct)).Count);
		await foreach (CancelRow _ in query.Stream(Long, Ct)) break;
		await foreach (CancelRow _ in query.StreamBuffered(Long, 8, Ct)) break;

		TrackedCommand tracked = Assert.Single(tally.Commands);
		Assert.Equal(7, tracked.Cancels);
		Assert.Equal(0, tracked.Disposes);
		Assert.Equal(7, tally.Readers.Count);
		Assert.All(tally.Readers, r => Assert.Equal(1, r.Disposes));
		Assert.All(tally.Readers, r => Assert.Equal(0, r.NextResults));
		Assert.Equal(0, tally.Connections[0].Closes);
	}

	[Fact]
	public static async Task ACommandOfTheCallers_OnAClosedConnection_IsCanceled_AndTheConnectionIsClosedAgain()
	{
		DbTally tally = Tally(3000);
		TrackedConnection connection = tally.NewConnection();
		using DbCommand command = connection.CreateCommand();
		command.CommandText = "select";
		MappedCommand<CancelRow> query = command.Map<CancelRow>().CancelOnEarlyStop();

		query.First();
		Assert.Equal(ConnectionState.Closed, connection.State);
		await query.FirstAsync(Ct);

		Assert.Equal(ConnectionState.Closed, connection.State);
		Assert.Equal(2, connection.Opens);
		Assert.Equal(2, connection.Closes);
		Assert.Equal(2, Assert.Single(tally.Commands).Cancels);
	}

	[Theory]
	[InlineData(2, true)]
	[InlineData(1, false)]
	public static async Task ATake_CancelsOnlyWhenRowsAreLeft(int takeFrom, bool rowsLeft)
	{
		// Three rows when there are rows left over, two when the result ends at the limit or before it.
		DbTally tally = Tally(rowsLeft ? 3 : takeFrom);

		Assert.Equal(rowsLeft ? 2 : 1, OptedIn(tally).Take(2).ToList().Count);
		Assert.Equal(rowsLeft ? 2 : 1, (await OptedIn(tally).Take(2).ToListAsync(Ct)).Count);

		Assert.All(tally.Commands, c => Assert.Equal(rowsLeft ? 1 : 0, c.Cancels));
		Assert.All(tally.Readers, r => Assert.Equal(rowsLeft ? 0 : 1, r.NextResults));
	}

	// A result that ends where the terminal stops: no row for any of them, exactly one, or as many as the take.
	public static TheoryData<string, string, int> SeenToTheEnd
	{
		get
		{
			TheoryData<string, string, int> data = [];
			foreach (string path in new[] { "Factory", "DbQuery", "Command" })
			{
				foreach (string terminal in new[] { "First", "FirstOrDefault", "Single", "SingleOrDefault", "Any" })
				{
					data.Add(path, terminal, 0);
					data.Add(path, terminal, 1);
				}

				data.Add(path, "Skip(1).First", 2);
				data.Add(path, "Take(2).ToList", 2);
				data.Add(path, "Take(1).Single", 1);
				data.Add(path, "Take(2).Count", 2);
			}

			return data;
		}
	}

	// The one way to run a terminal over each of the three sources.
	static Func<Task> Reading(DbTally tally, string path, string terminal)
	{
		if (path == "Command")
		{
			DbCommand command = tally.NewOpenConnection().CreateCommand();
			command.CommandText = "select";
			return () => ReadAsync(command.Map<CancelRow>().CancelOnEarlyStop(), terminal);
		}

		if (path == "Factory") return () => ReadAsync(OptedIn(tally), terminal);

		TrackedConnection connection = tally.NewOpenConnection();
		return () => ReadAsync(DbQuery.Text("select").Using(connection).Map<CancelRow>().CancelOnEarlyStop(), terminal);
	}

	static async Task ReadAsync(MappedQuery<CancelRow> query, string terminal)
	{
		switch (terminal)
		{
			case "First": await query.FirstAsync(Ct); break;
			case "FirstOrDefault": await query.FirstOrDefaultAsync(Ct); break;
			case "Single": await query.SingleAsync(Ct); break;
			case "SingleOrDefault": await query.SingleOrDefaultAsync(Ct); break;
			case "Any": await query.AnyAsync(Ct); break;
			case "Skip(1).First": await query.Skip(1).FirstAsync(Ct); break;
			case "Take(1).Single": await query.Take(1).SingleAsync(Ct); break;
			case "Take(2).Count": await query.Take(2).CountAsync(Ct); break;
			default: await query.Take(2).ToListAsync(Ct); break;
		}
	}

	static async Task ReadAsync(MappedCommand<CancelRow> query, string terminal)
	{
		switch (terminal)
		{
			case "First": await query.FirstAsync(Ct); break;
			case "FirstOrDefault": await query.FirstOrDefaultAsync(Ct); break;
			case "Single": await query.SingleAsync(Ct); break;
			case "SingleOrDefault": await query.SingleOrDefaultAsync(Ct); break;
			case "Any": await query.AnyAsync(Ct); break;
			case "Skip(1).First": await query.Skip(1).FirstAsync(Ct); break;
			case "Take(1).Single": await query.Take(1).SingleAsync(Ct); break;
			case "Take(2).Count": await query.Take(2).CountAsync(Ct); break;
			default: await query.Take(2).ToListAsync(Ct); break;
		}
	}

	// Nothing was left unread, so nothing is canceled and the later sets are read through.
	[Theory]
	[MemberData(nameof(SeenToTheEnd))]
	public static async Task AResultSeenToItsEnd_IsNotCanceled_AndIsReadThrough(string path, string terminal, int rows)
	{
		DbTally tally = Tally(rows);
		Func<Task> read = Reading(tally, path, terminal);

		// First and Single throw for no row.
		if (rows == 0 && terminal is "First" or "Single")
			await Assert.ThrowsAsync<InvalidOperationException>(read);
		else
			await read();

		Assert.Equal(0, Assert.Single(tally.Commands).Cancels);
		Assert.Equal(1, Assert.Single(tally.Readers).NextResults);
	}

	// A later statement's failure still surfaces wherever the result was seen to its end.
	[Theory]
	[MemberData(nameof(SeenToTheEnd))]
	public static async Task AResultSeenToItsEnd_ThrowsALaterStatementsFailure(string path, string terminal, int rows)
	{
		var failure = new LaterSetFailure("later");
		DbTally tally = new(new DbScript { Rows = Rows(rows), LaterResultFailure = failure });
		Func<Task> read = Reading(tally, path, terminal);

		Assert.Same(failure, await Assert.ThrowsAsync<LaterSetFailure>(read));

		// The result was over, so the failure is no reason to cancel.
		Assert.Equal(0, Assert.Single(tally.Commands).Cancels);
	}

	// With rows left over, the command is canceled and the later failure is not looked for.
	[Theory]
	[InlineData("Factory")]
	[InlineData("DbQuery")]
	[InlineData("Command")]
	public static async Task AnEarlyStop_DoesNotLookForALaterStatementsFailure(string path)
	{
		foreach (string terminal in new[] { "First", "FirstOrDefault", "Any", "Take(2).ToList", "Take(2).Count", "Take(1).Single" })
		{
			DbTally tally = new(new DbScript { Rows = Rows(3), LaterResultFailure = new LaterSetFailure("later") });

			await Reading(tally, path, terminal)();

			Assert.Equal(1, Assert.Single(tally.Commands).Cancels);
			Assert.Equal(0, Assert.Single(tally.Readers).NextResults);
		}
	}

	[Fact]
	public static async Task SingleReadsASecondRow_AndCancelsOnlyWhenItFindsOne()
	{
		DbTally one = Tally(1);
		OptedIn(one).Single();
		Assert.Equal(2, Assert.Single(one.Readers).Reads);
		Assert.Equal(0, Assert.Single(one.Commands).Cancels);

		DbTally two = Tally(3000);
		await Assert.ThrowsAsync<InvalidOperationException>(async () => await OptedIn(two).SingleAsync(Ct));
		AssertCanceled(two);
		Assert.Equal(2, two.Readers[0].Reads);
	}

	// SingleRow would make SqlClient drain the rows inside the read that decides whether to cancel.
	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task SingleRow_IsAskedForOnlyWithoutTheOptIn(bool optedIn)
	{
		DbTally tally = Tally(1);
		MappedQuery<CancelRow> query = optedIn ? OptedIn(tally) : Query(tally);

		query.SingleResult().First();
		await query.SingleResult().FirstOrDefaultAsync(Ct);
		await query.SingleResult().AnyAsync(Ct);

		const CommandBehavior Asked = CommandBehavior.SingleResult | CommandBehavior.SingleRow;
		Assert.Equal(
			optedIn ? CommandBehavior.SingleResult : Asked,
			Assert.Single(tally.Readers.Select(r => r.Behavior & Asked).Distinct()));
	}

	// A provider that cannot cancel leaves the read as it was: the reader stays open and the later sets are read through.
	[Theory]
	[InlineData("First")]
	[InlineData("FirstAsync")]
	[InlineData("AnyAsync")]
	[InlineData("Take.ToList")]
	[InlineData("Take.ToListAsync")]
	[InlineData("Take.CountAsync")]
	[InlineData("Take0.ToList")]
	[InlineData("Take0.ToListAsync")]
	[InlineData("ToPooledBuffer.Take")]
	[InlineData("ToPooledBufferStream.Take")]
	public static async Task AProviderThatCannotCancel_ReadsThroughAsWithoutTheOptIn(string terminal)
	{
		DbTally tally = Tally(3000, cancelFailure: new NotSupportedException("no cancel"));

		await RunAsync(OptedIn(tally), terminal);

		Assert.Equal(1, Assert.Single(tally.Commands).Cancels);
		TrackedReader reader = Assert.Single(tally.Readers);
		Assert.Equal(1, reader.NextResults);
		Assert.Equal(1, reader.Disposes);
	}

	[Fact]
	public static async Task AProviderThatCannotCancel_StillThrowsALaterStatementsFailure()
	{
		var failure = new LaterSetFailure("later");
		DbTally tally = new(new DbScript
		{
			Rows = Rows(3),
			CancelFailure = new NotSupportedException("no cancel"),
			LaterResultFailure = failure,
		});

		Assert.Same(failure, await Assert.ThrowsAsync<LaterSetFailure>(async () => await OptedIn(tally).FirstAsync(Ct)));
	}

	// Single's own exception is the caller's, whatever the cancel does.
	[Fact]
	public static async Task AProviderThatCannotCancel_DoesNotReplaceSinglesException()
	{
		DbTally tally = Tally(3, cancelFailure: new NotSupportedException("no cancel"));

		InvalidOperationException thrown = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await OptedIn(tally).SingleAsync(Ct));

		Assert.Contains("more than one", thrown.Message, StringComparison.OrdinalIgnoreCase);
		Assert.Equal(1, Assert.Single(tally.Commands).Cancels);
		Assert.Equal(1, Assert.Single(tally.Readers).Disposes);
	}
}
