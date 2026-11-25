using Open.Database.Extensions.Synchronous;

using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// A reader that is closed with rows still unread makes some providers read the rest off the wire and throw it away (SQL Server's does).
// Only a command the library made is cancelled; a command of the caller's never is.
// When a read is abandoned (a stream is stopped by a break, a dispose, a stall or a cancel; the code reading the rows throws), the library cancels the
// command before it closes the reader, so the provider discards the rest. A read that goes to its end cancels nothing; a command with an output parameter
// is left to drain, because its output arrives when the result is read to the end.
[ExcludeFromCodeCoverage]
public static class CancelAbandonedReaderTests
{
	sealed record Row(int Id, string Name);

	static readonly TimeSpan Long = TimeSpan.FromSeconds(30);
	static readonly TimeSpan Short = TimeSpan.FromMilliseconds(100);

	static CancellationToken Ct => TestContext.Current.CancellationToken;

	// The read pauses at the 100th row: a producer that runs ahead of its consumer (ToPooledStream) is still in the middle of the result when the consumer stops.
	static DbTally Tally(int rows, Exception? cancelFailure = null)
		=> new(new DbScript
		{
			Rows = [.. Enumerable.Range(1, rows).Select(i => new object?[] { i, "n" + i })],
			CancelFailure = cancelFailure,
			OnRead = n =>
			{
				if (n == 100) Thread.Sleep(150);
			},
		});

	static MappedQuery<Row> Query(DbTally tally)
		=> tally.Factory.Command("select").Map<Row>();

	static async Task WaitUntil(Func<bool> condition)
	{
		for (int i = 0; i < 500 && !condition(); i++)
			await Task.Delay(10, Ct);

		Assert.True(condition(), "The condition did not become true in time.");
	}

	// The producer of a stream that reads ahead cleans up on its own thread: wait for the reader to be closed, then check.
	static async Task AssertCancelledOnceAsync(DbTally tally)
	{
		await WaitUntil(() => tally.Readers.Count > 0 && tally.Readers[0].Disposes > 0);
		AssertCancelledOnce(tally);
	}

	static void AssertCancelledOnce(DbTally tally)
	{
		TrackedCommand command = Assert.Single(tally.Commands);
		Assert.Equal(1, command.Cancels);

		// Before the reader was closed: that is what lets the provider discard the rest.
		Assert.True(command.CancelledWithReaderOpen);
		Assert.Equal(1, tally.Readers[0].Disposes);
	}

	public static TheoryData<string> Streams => ["Stream", "StreamBuffered(0)", "StreamBuffered(1)", "StreamBuffered(1024)", "ToPooledStream"];

	static IAsyncEnumerable<Row> Open(MappedQuery<Row> query, string stream, TimeSpan stall, CancellationToken ct = default)
		=> stream switch
		{
			"Stream" => query.Stream(stall, ct),
			"StreamBuffered(0)" => query.StreamBuffered(stall, 0, ct),
			"StreamBuffered(1)" => query.StreamBuffered(stall, 1, ct),
			"StreamBuffered(1024)" => query.StreamBuffered(stall, 1024, ct),
			_ => query.ToPooledStream(ct),
		};

	[Theory]
	[MemberData(nameof(Streams))]
	public static async Task BreakingOutOfTheLoop_CancelsTheCommand_BeforeTheReaderIsClosed(string stream)
	{
		DbTally tally = Tally(3000);

		await foreach (Row row in Open(Query(tally), stream, Long, Ct))
		{
			if (row.Id == 2) break;
		}

		await AssertCancelledOnceAsync(tally);
	}

	[Theory]
	[MemberData(nameof(Streams))]
	public static async Task DisposingTheEnumerator_CancelsTheCommand(string stream)
	{
		DbTally tally = Tally(3000);
		IAsyncEnumerator<Row> rows = Open(Query(tally), stream, Long, Ct).GetAsyncEnumerator(Ct);

		Assert.True(await rows.MoveNextAsync());
		await rows.DisposeAsync();

		await AssertCancelledOnceAsync(tally);
	}

	[Theory]
	[InlineData("Stream")]
	[InlineData("StreamBuffered(1)")]
	[InlineData("StreamBuffered(1024)")]
	public static async Task AStall_CancelsTheCommand(string stream)
	{
		DbTally tally = Tally(3000);
		await using IAsyncEnumerator<Row> rows = Open(Query(tally), stream, Short, Ct).GetAsyncEnumerator(Ct);

		Assert.True(await rows.MoveNextAsync());
		await WaitUntil(() => tally.Connections[0].ClosedAfterOpen);

		await Assert.ThrowsAsync<TimeoutException>(async () => await rows.MoveNextAsync());
		await AssertCancelledOnceAsync(tally);
	}

	[Theory]
	[MemberData(nameof(Streams))]
	public static async Task ACallerCancel_CancelsTheCommand(string stream)
	{
		DbTally tally = Tally(3000);
		using CancellationTokenSource cts = new();
		IAsyncEnumerator<Row> rows = Open(Query(tally), stream, Long, cts.Token).GetAsyncEnumerator(Ct);

		Assert.True(await rows.MoveNextAsync());
		await cts.CancelAsync();

		await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
		{
			while (await rows.MoveNextAsync()) { }
		});
		await rows.DisposeAsync();

		await AssertCancelledOnceAsync(tally);
	}

	[Fact]
	public static async Task AnExceptionInTheLoop_CancelsTheCommand()
	{
		DbTally tally = Tally(3000);

		await Assert.ThrowsAsync<ArgumentException>(async () =>
		{
			await foreach (Row _ in Query(tally).Stream(Long, Ct))
				throw new ArgumentException("consumer");
		});

		await AssertCancelledOnceAsync(tally);
	}

	[Fact]
	public static void ARowThatCannotBeMapped_StopsTheRead_AndCancelsTheCommand()
	{
		// The second row has a NULL where the model has a name it must have: the read stops there instead of draining the rest.
		DbTally tally = new(new DbScript
		{
			Rows = [.. Enumerable.Range(1, 3000).Select(i => new object?[] { i, i == 2 ? null : "n" + i })],
		});

		Assert.Throws<ValueMappingException>(() => Query(tally).ToList());

		AssertCancelledOnce(tally);
	}

	[Fact]
	public static void ACommandViewOverARawCommand_NeverCancelsTheCallersCommand_OnARowThatCannotBeMapped()
	{
		DbTally tally = new(new DbScript
		{
			Rows = [.. Enumerable.Range(1, 3000).Select(i => new object?[] { i, i == 2 ? null : "n" + i })],
		});
		using DbCommand command = tally.NewOpenConnection().CreateCommand();
		command.CommandText = "select";

		Assert.Throws<ValueMappingException>(() => command.Map<Row>().ToList());

		Assert.Equal(0, Assert.Single(tally.Commands).Cancels);
		Assert.Equal(1, tally.Readers[0].Disposes);
	}

	[Fact]
	public static async Task ACommandViewOverARawCommand_NeverCancelsTheCallersCommand_WhenAStreamIsBroken()
	{
		DbTally tally = Tally(3000);
		using DbCommand command = tally.NewOpenConnection().CreateCommand();
		command.CommandText = "select";

		await foreach (Row row in command.Map<Row>().Stream(Long, Ct))
		{
			if (row.Id == 2) break;
		}

		await WaitUntil(() => tally.Readers.Count > 0 && tally.Readers[0].Disposes > 0);
		Assert.Equal(0, Assert.Single(tally.Commands).Cancels);
	}
	[Fact]
	public static async Task AHandlerThatThrows_CancelsTheCommand_OnTheDbQueryPath()
	{
		DbTally tally = Tally(3000);
		TrackedConnection connection = tally.NewOpenConnection();

		await Assert.ThrowsAsync<ArgumentException>(async () =>
		{
			await foreach (Row _ in DbQuery.Text("select 1").Using(connection).Map<Row>().Stream(Long, Ct))
				throw new ArgumentException("consumer");
		});

		await AssertCancelledOnceAsync(tally);
	}

	[Fact]
	public static void ASyncHandlerThatThrows_CancelsTheCommand()
	{
		DbTally tally = Tally(3000);
		IExecuteReaderSync command = tally.Factory.Command("select");

		Assert.Throws<ArgumentException>(() => command.ExecuteReader(reader =>
		{
			reader.Read();
			throw new ArgumentException("consumer");
		}, CommandBehavior.Default));

		AssertCancelledOnce(tally);
	}

	[Fact]
	public static async Task AReadToItsEnd_CancelsNothing()
	{
		DbTally tally = Tally(50);

		Assert.Equal(50, (await Query(tally).ToListAsync(Ct)).Count);
		await foreach (Row _ in tally.Factory.Command("select").Map<Row>().Stream(Long, Ct)) { }
		await foreach (Row _ in tally.Factory.Command("select").Map<Row>().StreamBuffered(Long, 8, Ct)) { }
		await foreach (Row _ in tally.Factory.Command("select").Map<Row>().ToPooledStream(Ct)) { }
		Query(tally).ToList();

		Assert.All(tally.Commands, command => Assert.Equal(0, command.Cancels));
	}

	[Theory]
	[InlineData(ParameterDirection.Output)]
	[InlineData(ParameterDirection.InputOutput)]
	[InlineData(ParameterDirection.ReturnValue)]
	public static async Task ACommandWithAnOutputOrReturnParameter_IsNotCancelled(ParameterDirection direction)
	{
		DbTally tally = Tally(3000);
		MappedQuery<Row> query = tally.Factory.Command("select")
			.AddParam("o", (object?)null, direction)
			.Map<Row>();

		await foreach (Row row in query.Stream(Long, Ct))
		{
			if (row.Id == 2) break;
		}

		TrackedCommand command = Assert.Single(tally.Commands);
		Assert.Equal(0, command.Cancels);
		Assert.Equal(1, tally.Readers[0].Disposes);
	}

	[Fact]
	public static async Task AProviderThatCannotCancel_DoesNotChangeWhatTheCallerSees()
	{
		DbTally tally = Tally(3000, cancelFailure: new NotSupportedException("no cancel"));

		// The break ends the loop normally; the failing Cancel is not thrown.
		await foreach (Row row in Query(tally).Stream(Long, Ct))
		{
			if (row.Id == 2) break;
		}

		// A real exception from the loop is still that exception.
		DbTally second = Tally(3000, cancelFailure: new NotSupportedException("no cancel"));
		await Assert.ThrowsAsync<ArgumentException>(async () =>
		{
			await foreach (Row _ in Query(second).Stream(Long, Ct))
				throw new ArgumentException("consumer");
		});

		Assert.Equal(1, tally.Readers[0].Disposes);
		Assert.Equal(1, second.Readers[0].Disposes);

		// Cancel was attempted, and its failure went nowhere.
		Assert.Equal(1, Assert.Single(tally.Commands).Cancels);
		Assert.Equal(1, Assert.Single(second.Commands).Cancels);
		Assert.Equal(ConnectionState.Closed, second.Connections[0].State);
	}

	public static TheoryData<string> TransactionPaths => ["Expressive", "DbQuery", "RawCommand"];

	// A command inside a transaction is left alone: the caller goes on to use the transaction, and a cancelled statement can end it.
	[Theory]
	[MemberData(nameof(TransactionPaths))]
	public static async Task ACommandInATransaction_IsNotCancelled_WhenAStreamIsBroken(string path)
	{
		DbTally tally = Tally(3000);
		using DbTransaction transaction = tally.NewOpenConnection().BeginTransaction();
		using DbCommand raw = transaction.Connection!.CreateCommand();
		raw.Transaction = transaction;
		raw.CommandText = "select";
		IAsyncEnumerable<Row> rows = path switch
		{
			"Expressive" => ((TrackedTransaction)transaction).Command("select").Map<Row>().Stream(Long, Ct),
			"DbQuery" => DbQuery.Text("select").Using(transaction).Map<Row>().Stream(Long, Ct),
			_ => raw.Map<Row>().Stream(Long, Ct),
		};

		await foreach (Row row in rows)
		{
			if (row.Id == 2) break;
		}

		await WaitUntil(() => tally.Readers.Count > 0 && tally.Readers[0].Disposes > 0);
		Assert.All(tally.Commands, command => Assert.Equal(0, command.Cancels));
	}

	[Theory]
	[MemberData(nameof(TransactionPaths))]
	public static void ACommandInATransaction_IsNotCancelled_OnARowThatCannotBeMapped(string path)
	{
		DbTally tally = new(new DbScript
		{
			Rows = [.. Enumerable.Range(1, 3000).Select(i => new object?[] { i, i == 2 ? null : "n" + i })],
		});
		using DbTransaction transaction = tally.NewOpenConnection().BeginTransaction();
		using DbCommand raw = transaction.Connection!.CreateCommand();
		raw.Transaction = transaction;
		raw.CommandText = "select";

		Assert.Throws<ValueMappingException>(() => path switch
		{
			"Expressive" => ((TrackedTransaction)transaction).Command("select").Map<Row>().ToList(),
			"DbQuery" => DbQuery.Text("select").Using(transaction).Map<Row>().ToList(),
			_ => raw.Map<Row>().ToList(),
		});

		Assert.All(tally.Commands, command => Assert.Equal(0, command.Cancels));
		Assert.Equal(1, Assert.Single(tally.Readers).Disposes);
	}

	// The direct stream (Stream, and StreamBuffered with a size of 0) reads on the consumer's thread: every way of stopping it
	// unwinds the read, which cancels a command the library made and never one of the caller's.
	public static TheoryData<string, string, bool> DirectStops
	{
		get
		{
			TheoryData<string, string, bool> data = [];
			foreach (string stream in new[] { "Stream", "StreamBuffered(0)" })
			{
				foreach (string stop in new[] { "break", "dispose", "stall", "cancel" })
				{
					data.Add(stream, stop, true);
					data.Add(stream, stop, false);
				}
			}

			return data;
		}
	}

	[Theory]
	[MemberData(nameof(DirectStops))]
	public static async Task AStoppedDirectStream_CancelsOnlyACommandTheLibraryMade(string stream, string stop, bool libraryCommand)
	{
		DbTally tally = Tally(3000);
		using DbCommand raw = tally.NewOpenConnection().CreateCommand();
		raw.CommandText = "select";
		IMappedQuery<Row> query = libraryCommand ? Query(tally) : raw.Map<Row>();
		using CancellationTokenSource cts = new();
		TimeSpan stall = stop == "stall" ? Short : Long;
		IAsyncEnumerable<Row> source = stream == "Stream" ? query.Stream(stall, cts.Token) : query.StreamBuffered(stall, 0, cts.Token);
		IAsyncEnumerator<Row> rows = source.GetAsyncEnumerator(Ct);

		Assert.True(await rows.MoveNextAsync());
		switch (stop)
		{
			case "break":
				Assert.True(await rows.MoveNextAsync());
				break;
			case "stall":
				await WaitUntil(() => tally.Readers[0].Disposes > 0);
				await Assert.ThrowsAsync<TimeoutException>(async () => await rows.MoveNextAsync());
				break;
			case "cancel":
				await cts.CancelAsync();
				await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await rows.MoveNextAsync());
				break;
		}

		await rows.DisposeAsync();

		await WaitUntil(() => tally.Readers[0].Disposes > 0);
		TrackedCommand command = tally.Commands[^1]; // the one that ran: the unused raw command comes first
		Assert.Equal(libraryCommand ? 1 : 0, command.Cancels);
		Assert.Equal(libraryCommand, command.CancelledWithReaderOpen);
	}
}
