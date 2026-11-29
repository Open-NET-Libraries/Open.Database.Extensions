using Microsoft.Data.Sqlite;

using System.Data.Common;

using static Open.Database.Extensions.Tests.CancelRig;

namespace Open.Database.Extensions.Tests;

#nullable enable

// With CancelOnEarlyStop(), a read that is abandoned (a stream stopped by a break, a dispose, a stall or a cancel; the code reading the rows throws)
// cancels the command before the reader is closed, so the provider discards the rest. A read that goes to its end cancels nothing.
[ExcludeFromCodeCoverage]
public static class CancelAbandonedReaderTests
{
	// Long enough for the first pull of a stream, short enough to wait for.
	static readonly TimeSpan Short = TimeSpan.FromMilliseconds(250);

	static CancellationToken Ct => TestContext.Current.CancellationToken;

	static MappedQuery<CancelRow> OptedIn(DbTally tally)
		=> Query(tally).CancelOnEarlyStop();

	public static TheoryData<string> Streams
		=> ["Stream", "StreamBuffered(0)", "StreamBuffered(1)", "StreamBuffered(1024)", "ToPooledStream"];

	static IAsyncEnumerable<CancelRow> Open(MappedQuery<CancelRow> query, string stream, TimeSpan stall, CancellationToken ct = default)
		=> stream switch
		{
			"Stream" => query.Stream(stall, ct),
			"StreamBuffered(0)" => query.StreamBuffered(stall, 0, ct),
			"StreamBuffered(1)" => query.StreamBuffered(stall, 1, ct),
			"StreamBuffered(1024)" => query.StreamBuffered(stall, 1024, ct),
			_ => query.AsyncReads().ToPooledStream(ct),
		};

	// Disposing a stream waits for its read, so after it there is nothing left to wait for.
	static void AssertCanceledWithRowsUnread(DbTally tally)
	{
		AssertCanceled(tally);
		Assert.InRange(tally.Readers[0].Reads, 1, tally.Script.Rows.Length - 1);
	}

	[Theory]
	[MemberData(nameof(Streams))]
	public static async Task BreakingOutOfTheLoop_CancelsTheCommand_BeforeTheReaderIsClosed(string stream)
	{
		DbTally tally = Held();

		await foreach (CancelRow row in Open(OptedIn(tally), stream, Long, Ct))
		{
			if (row.Id == 2) break;
		}

		AssertCanceledWithRowsUnread(tally);
	}

	[Theory]
	[MemberData(nameof(Streams))]
	public static async Task DisposingTheEnumerator_CancelsTheCommand(string stream)
	{
		DbTally tally = Held();
		IAsyncEnumerator<CancelRow> rows = Open(OptedIn(tally), stream, Long, Ct).GetAsyncEnumerator(Ct);

		Assert.True(await rows.MoveNextAsync());
		await rows.DisposeAsync();

		AssertCanceledWithRowsUnread(tally);
	}

	// The default row reads (Read, which takes no token): the producer is held inside a read until the dispose has asked it to stop.
	[Fact]
	public static async Task DisposingAPooledStream_StopsASynchronousRead_AndCancelsTheCommand()
	{
		TaskCompletionSource entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
		using ManualResetEventSlim gate = new();
		DbTally tally = new(new DbScript
		{
			Rows = Rows(3000),
			OnRead = n =>
			{
				if (n != 100) return;
				entered.SetResult();
				gate.Wait(Ct);
			},
		});
		IAsyncEnumerator<CancelRow> rows = OptedIn(tally).ToPooledStream(Ct).GetAsyncEnumerator(Ct);

		Assert.True(await rows.MoveNextAsync());
		await entered.Task;

		// The dispose cancels the producer before it first waits for it, so the read is released only after the cancel.
		Task disposing = rows.DisposeAsync().AsTask();
		gate.Set();
		await disposing;

		Assert.Equal(100, tally.Readers[0].Reads);
		AssertCanceledWithRowsUnread(tally);
	}

	// The other outcome of that dispose: a producer that already read to the end left nothing to cancel.
	[Fact]
	public static async Task DisposingAPooledStream_AfterItsProducerReachedTheEnd_CancelsNothing()
	{
		DbTally tally = Tally(3000);
		IAsyncEnumerator<CancelRow> rows = OptedIn(tally).ToPooledStream(Ct).GetAsyncEnumerator(Ct);

		Assert.True(await rows.MoveNextAsync());
		await tally.ReaderDisposed.WaitAsync(Long, Ct);
		await rows.DisposeAsync();

		Assert.Equal(3001, tally.Readers[0].Reads);
		Assert.Equal(0, Assert.Single(tally.Commands).Cancels);
	}

	[Fact]
	public static async Task DisposingAPooledBuffer_WhileItReads_CancelsTheCommand()
	{
		TaskCompletionSource reading = new(TaskCreationOptions.RunContinuationsAsynchronously);
		DbTally tally = new(new DbScript
		{
			Rows = Rows(3000),
			AsyncReadDelayMs = int.MaxValue,
			AsyncReadFrom = 100,
			OnRead = n =>
			{
				if (n == 99) reading.SetResult();
			},
		});

		await using (PooledBuffer<CancelRow> buffer = OptedIn(tally).AsyncReads().ToPooledBuffer(Ct))
		{
			// Disposed with the command running and its read short of the 100th row, which only the dispose can end.
			await reading.Task.WaitAsync(Long, Ct);
		}

		await tally.ReaderDisposed.WaitAsync(Long, Ct);
		AssertCanceled(tally);
	}

	[Theory]
	[InlineData("Stream")]
	[InlineData("StreamBuffered(0)")]
	[InlineData("StreamBuffered(1)")]
	[InlineData("StreamBuffered(1024)")]
	public static async Task AStall_CancelsTheCommand(string stream)
	{
		DbTally tally = Tally(3000);
		await using IAsyncEnumerator<CancelRow> rows = Open(OptedIn(tally), stream, Short, Ct).GetAsyncEnumerator(Ct);

		Assert.True(await rows.MoveNextAsync());

		// The expiry ends the read, which disposes the reader.
		await tally.ReaderDisposed.WaitAsync(Long, Ct);
		await Assert.ThrowsAsync<TimeoutException>(async () => await rows.MoveNextAsync());

		AssertCanceledWithRowsUnread(tally);
	}

	[Theory]
	[MemberData(nameof(Streams))]
	public static async Task ACallerCancel_CancelsTheCommand(string stream)
	{
		DbTally tally = Held();
		using CancellationTokenSource cts = new();
		IAsyncEnumerator<CancelRow> rows = Open(OptedIn(tally), stream, Long, cts.Token).GetAsyncEnumerator(Ct);

		Assert.True(await rows.MoveNextAsync());
		await cts.CancelAsync();

		await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
		{
			while (await rows.MoveNextAsync()) { }
		});
		await rows.DisposeAsync();

		AssertCanceledWithRowsUnread(tally);
	}

	[Theory]
	[MemberData(nameof(Streams))]
	public static async Task AnExceptionInTheLoop_CancelsTheCommand(string stream)
	{
		DbTally tally = Held();

		await Assert.ThrowsAsync<ArgumentException>(async () =>
		{
			await foreach (CancelRow _ in Open(OptedIn(tally), stream, Long, Ct))
				throw new ArgumentException("consumer");
		});

		AssertCanceledWithRowsUnread(tally);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ARowThatCannotBeMapped_StopsTheRead_AndCancelsTheCommand(bool async)
	{
		// The second row has a NULL where the model has a name it must have: the read stops there instead of draining the rest.
		DbTally tally = new(new DbScript
		{
			Rows = [.. Enumerable.Range(1, 3000).Select(i => new object?[] { i, i == 2 ? null : "n" + i })],
		});

		if (async) await Assert.ThrowsAsync<ValueMappingException>(async () => await OptedIn(tally).ToListAsync(Ct));
		else Assert.Throws<ValueMappingException>(() => OptedIn(tally).ToList());

		AssertCanceled(tally);
		Assert.Equal(2, tally.Readers[0].Reads);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task AProviderReadThatFails_CancelsTheCommand_AndItsErrorIsThrown(bool async)
	{
		DbTally tally = new(new DbScript { Rows = Rows(10), FailOnRead = 3 });

		Exception thrown = async
			? await Assert.ThrowsAsync<InvalidOperationException>(async () => await OptedIn(tally).ToListAsync(Ct))
			: Assert.Throws<InvalidOperationException>(() => OptedIn(tally).ToList());

		Assert.Equal("The provider failed while reading.", thrown.Message);
		AssertCanceled(tally);
	}

	// The one more read that decides whether to cancel is a read like any other: its error is thrown.
	[Theory]
	[InlineData("First")]
	[InlineData("FirstAsync")]
	[InlineData("AnyAsync")]
	[InlineData("Take.ToList")]
	[InlineData("Take.ToListAsync")]
	[InlineData("Take.CountAsync")]
	public static async Task AnExtraReadThatFails_ThrowsItsError(string terminal)
	{
		// The take is of two rows, so its extra read is the third; the others' is the second.
		int failing = terminal.StartsWith("Take", StringComparison.Ordinal) ? 3 : 2;
		DbTally tally = new(new DbScript { Rows = Rows(10), FailOnRead = failing });

		InvalidOperationException thrown = await Assert.ThrowsAsync<InvalidOperationException>(
			() => RunAsync(OptedIn(tally), terminal));

		Assert.Equal("The provider failed while reading.", thrown.Message);
		AssertCanceled(tally);
	}

	[Fact]
	public static async Task AHandlerThatThrows_CancelsTheCommand_OnTheDbQueryPath()
	{
		DbTally tally = Tally(3000);
		TrackedConnection connection = tally.NewOpenConnection();

		await Assert.ThrowsAsync<ArgumentException>(async () =>
		{
			await foreach (CancelRow _ in DbQuery.Text("select 1").Using(connection).Map<CancelRow>().CancelOnEarlyStop().Stream(Long, Ct))
				throw new ArgumentException("consumer");
		});

		AssertCanceled(tally);
	}

	[Fact]
	public static async Task AReadToItsEnd_CancelsNothing()
	{
		DbTally tally = Tally(50);

		Assert.Equal(50, (await OptedIn(tally).ToListAsync(Ct)).Count);
		await foreach (CancelRow _ in OptedIn(tally).Stream(Long, Ct)) { }
		await foreach (CancelRow _ in OptedIn(tally).StreamBuffered(Long, 8, Ct)) { }
		await foreach (CancelRow _ in OptedIn(tally).ToPooledStream(Ct)) { }
		await foreach (ReadOnlyMemory<CancelRow> _ in OptedIn(tally).ToPooledBufferStream(Ct)) { }
		await using (PooledBuffer<CancelRow> buffer = OptedIn(tally).ToPooledBuffer(Ct))
			Assert.Equal(50, (await buffer.Items).Count);

		OptedIn(tally).ToList();

		Assert.Equal(7, tally.Commands.Count);
		Assert.All(tally.Commands, command => Assert.Equal(0, command.Cancels));
		Assert.All(tally.Readers, reader => Assert.Equal(1, reader.NextResults));
	}

	[Fact]
	public static async Task AProviderThatCannotCancel_DoesNotChangeWhatTheCallerSees()
	{
		DbTally tally = Tally(3000, cancelFailure: new NotSupportedException("no cancel"));

		// The break ends the loop normally; the failing Cancel is not thrown.
		await foreach (CancelRow row in OptedIn(tally).Stream(Long, Ct))
		{
			if (row.Id == 2) break;
		}

		// A real exception from the loop is still that exception.
		DbTally second = Tally(3000, cancelFailure: new NotSupportedException("no cancel"));
		await Assert.ThrowsAsync<ArgumentException>(async () =>
		{
			await foreach (CancelRow _ in OptedIn(second).Stream(Long, Ct))
				throw new ArgumentException("consumer");
		});

		Assert.Equal(1, tally.Readers[0].Disposes);
		Assert.Equal(1, second.Readers[0].Disposes);

		// Cancel was attempted, and its failure went nowhere.
		Assert.Equal(1, Assert.Single(tally.Commands).Cancels);
		Assert.Equal(1, Assert.Single(second.Commands).Cancels);
		Assert.Equal(ConnectionState.Closed, second.Connections[0].State);
	}

	// A second real provider: stopping early throws nothing and leaves the connection usable.
	[Fact]
	public static async Task Sqlite_AnEarlyStop_LeavesTheConnectionUsable()
	{
		await using SqliteConnection connection = new("Data Source=:memory:");
		await connection.OpenAsync(Ct);
		MappedQuery<long> query = DbQuery
			.Text("with recursive n(v) as (select 1 union all select v + 1 from n where v < 1000) select v from n")
			.Using(connection)
			.Map<long>()
			.CancelOnEarlyStop();

		Assert.Equal(1L, await query.FirstOrDefaultAsync(Ct));
		Assert.True(await query.AnyAsync(Ct));
		Assert.Equal(2, (await query.Take(2).ToListAsync(Ct)).Count);
		Assert.Empty(await query.Take(0).ToListAsync(Ct));

		await foreach (long _ in query.Stream(Long, Ct))
			break;

		await foreach (long _ in query.StreamBuffered(Long, 8, Ct))
			break;

		Assert.Equal(1000, (await query.ToListAsync(Ct)).Count);
		Assert.Equal(ConnectionState.Open, connection.State);
	}

	// What a provider whose Cancel does nothing makes of the batch: SQLite runs the later statements as its reader closes, and reports no error of theirs.
	[Theory]
	[InlineData("insert into t values (1)", 1)]
	[InlineData("insert into t values (null)", 0)]
	[InlineData("insert into missing values (1)", 0)]
	public static async Task Sqlite_RunsTheLaterStatements_AndReportsNoErrorOfTheirs(string later, long inserted)
	{
		await using SqliteConnection connection = new("Data Source=:memory:");
		await connection.OpenAsync(Ct);
		await using SqliteCommand command = connection.CreateCommand();
		command.CommandText = "create table t(v int not null)";
		await command.ExecuteNonQueryAsync(Ct);
		MappedQuery<long> query = DbQuery
			.Text("select 1 union all select 2 union all select 3; " + later)
			.Using(connection)
			.Map<long>()
			.CancelOnEarlyStop();

		Assert.Equal(1L, await query.FirstAsync(Ct));

		command.CommandText = "select count(*) from t";
		Assert.Equal(inserted, await command.ExecuteScalarAsync(Ct));
	}

	// The command is the caller's: the opt-in is the consent, so it is canceled too, and it stays the caller's to run again.
	public static TheoryData<string, string> DirectStops
	{
		get
		{
			TheoryData<string, string> data = [];
			foreach (string stream in new[] { "Stream", "StreamBuffered(0)" })
			{
				foreach (string stop in new[] { "break", "dispose", "stall", "cancel" })
					data.Add(stream, stop);
			}

			return data;
		}
	}

	[Theory]
	[MemberData(nameof(DirectStops))]
	public static async Task AStoppedStreamOnTheCallersCommand_CancelsIt(string stream, string stop)
	{
		DbTally tally = Tally(3000);
		using DbCommand raw = tally.NewOpenConnection().CreateCommand();
		raw.CommandText = "select";
		MappedCommand<CancelRow> query = raw.Map<CancelRow>().CancelOnEarlyStop();
		using CancellationTokenSource cts = new();
		TimeSpan stall = stop == "stall" ? Short : Long;
		IAsyncEnumerable<CancelRow> source = stream == "Stream" ? query.Stream(stall, cts.Token) : query.StreamBuffered(stall, 0, cts.Token);
		IAsyncEnumerator<CancelRow> rows = source.GetAsyncEnumerator(Ct);

		Assert.True(await rows.MoveNextAsync());
		switch (stop)
		{
			case "break":
				Assert.True(await rows.MoveNextAsync());
				break;
			case "stall":
				await tally.ReaderDisposed.WaitAsync(Long, Ct);
				await Assert.ThrowsAsync<TimeoutException>(async () => await rows.MoveNextAsync());
				break;
			case "cancel":
				await cts.CancelAsync();
				await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await rows.MoveNextAsync());
				break;
		}

		await rows.DisposeAsync();

		AssertCanceled(tally);
		TrackedCommand command = Assert.Single(tally.Commands);
		Assert.Equal(0, command.Disposes);

		// Run again.
		Assert.Equal(1, (await query.FirstAsync(Ct)).Id);
		Assert.Equal(2, command.Cancels);
		Assert.Equal(0, command.Disposes);
		Assert.Equal(ConnectionState.Open, tally.Connections[0].State);
	}
}
