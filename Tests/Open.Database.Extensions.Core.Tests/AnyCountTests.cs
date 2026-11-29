using Microsoft.Data.Sqlite;

using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// AnyAsync and CountAsync map nothing and touch no column.
// AnyAsync stops as First does: it cancels a command the library made once it has a row, and reads through otherwise.
// CountAsync reads the result set to its end (or its take limit, where it cancels like any take).
[ExcludeFromCodeCoverage]
public static class AnyCountTests
{
	sealed record Row(int Id, string Name);

	static CancellationToken Ct => TestContext.Current.CancellationToken;

	// The rows have no cells: any read of a column throws.
	static DbScript Script(int rows, Exception? later = null, Action<int>? onRead = null, int asyncReadDelayMs = 0)
		=> new()
		{
			Rows = [.. Enumerable.Range(0, rows).Select(static _ => Array.Empty<object?>())],
			LaterResultFailure = later,
			OnRead = onRead,
			AsyncReadDelayMs = asyncReadDelayMs,
		};

	static DbTally Tally(int rows, Exception? later = null)
		=> new(Script(rows, later));

	static Row NeverMapped(IDataRecord record)
		=> throw new InvalidOperationException("A row was mapped.");

	public static TheoryData<string> Paths => ["Expressive", "DbQueryUsing", "DbQueryCall", "Mapped"];

	static ValueTask<bool> Any(DbTally tally, string path) => path switch
	{
		"Expressive" => tally.Factory.Command("select").AnyAsync(Ct),
		"DbQueryUsing" => DbQuery.Text("select").Using(tally.Factory).AnyAsync(Ct),
		"DbQueryCall" => DbQuery.Text("select @authorId").Using(tally.Factory).AddParam("authorId", 7).AnyAsync(Ct),
		_ => tally.Factory.Command("select").Map<Row>(NeverMapped).AnyAsync(Ct),
	};

	static ValueTask<int> Count(DbTally tally, string path) => path switch
	{
		"Expressive" => tally.Factory.Command("select").CountAsync(Ct),
		"DbQueryUsing" => DbQuery.Text("select").Using(tally.Factory).CountAsync(Ct),
		"DbQueryCall" => DbQuery.Text("select @authorId").Using(tally.Factory).AddParam("authorId", 7).CountAsync(Ct),
		_ => tally.Factory.Command("select").Map<Row>(NeverMapped).CountAsync(Ct),
	};

	[Theory]
	[MemberData(nameof(Paths))]
	public static async Task Any_ReadsOneRow_ThenCancels(string path)
	{
		DbTally tally = Tally(3000);

		Assert.True(await Any(tally, path));

		TrackedCommand command = Assert.Single(tally.Commands);
		Assert.Equal(1, command.Cancels);
		Assert.True(command.CancelledWithReaderOpen);
		TrackedReader reader = Assert.Single(tally.Readers);
		Assert.Equal(1, reader.Reads);
		Assert.Equal(0, reader.NextResults);
		LeakAssert.CommandsAndReadersDisposed(tally);
	}

	[Theory]
	[MemberData(nameof(Paths))]
	public static async Task Any_OverNoRows_IsFalse_AndReadsThrough(string path)
	{
		DbTally tally = Tally(0);

		Assert.False(await Any(tally, path));

		Assert.Equal(0, Assert.Single(tally.Commands).Cancels);
		Assert.Equal(1, Assert.Single(tally.Readers).NextResults);
	}

	[Theory]
	[MemberData(nameof(Paths))]
	public static async Task Count_ReadsToTheEnd_AndReadsThrough(string path)
	{
		DbTally tally = Tally(5);

		Assert.Equal(5, await Count(tally, path));

		Assert.Equal(0, Assert.Single(tally.Commands).Cancels);
		TrackedReader reader = Assert.Single(tally.Readers);
		Assert.Equal(6, reader.Reads);
		Assert.Equal(1, reader.NextResults);
		LeakAssert.CommandsAndReadersDisposed(tally);
	}

	// Skip (-1 for none given), take (-1 for none), the count of 5 rows, the reads made, and whether the command is canceled.
	[Theory]
	[InlineData(2, -1, 3, 6, false)]
	[InlineData(7, -1, 0, 6, false)]
	[InlineData(-1, 2, 2, 2, true)]
	[InlineData(1, 2, 2, 3, true)]
	[InlineData(-1, 10, 5, 6, false)]
	[InlineData(-1, 0, 0, 0, true)]
	public static async Task Count_HonorsSkipAndTake(int skip, int take, int expected, int reads, bool canceled)
	{
		DbTally tally = Tally(5);
		MappedQuery<Row> query = tally.Factory.Command("select").Map<Row>(NeverMapped);

		int count = skip < 0
			? await query.Take(take).CountAsync(Ct)
			: take < 0
				? await query.Skip(skip).CountAsync(Ct)
				: await query.Skip(skip).Take(take).CountAsync(Ct);

		Assert.Equal(expected, count);
		Assert.Equal(canceled ? 1 : 0, Assert.Single(tally.Commands).Cancels);
		TrackedReader reader = Assert.Single(tally.Readers);
		Assert.Equal(reads, reader.Reads);
		Assert.Equal(canceled ? 0 : 1, reader.NextResults);
	}

	[Theory]
	[InlineData(2, -1, true, 3, true)]
	[InlineData(5, -1, false, 6, false)]
	[InlineData(-1, 2, true, 1, true)]
	[InlineData(-1, 0, false, 0, true)]
	public static async Task Any_HonorsSkipAndTake(int skip, int take, bool expected, int reads, bool canceled)
	{
		DbTally tally = Tally(5);
		MappedQuery<Row> query = tally.Factory.Command("select").Map<Row>(NeverMapped);

		bool any = skip < 0
			? await query.Take(take).AnyAsync(Ct)
			: await query.Skip(skip).AnyAsync(Ct);

		Assert.Equal(expected, any);
		Assert.Equal(canceled ? 1 : 0, Assert.Single(tally.Commands).Cancels);
		TrackedReader reader = Assert.Single(tally.Readers);
		Assert.Equal(reads, reader.Reads);
		Assert.Equal(canceled ? 0 : 1, reader.NextResults);
	}

	[Theory]
	[InlineData("Transaction")]
	[InlineData("DbQueryTransaction")]
	[InlineData("OutputParameter")]
	[InlineData("CallersCommand")]
	public static async Task Any_WhereNothingIsCanceled_ReadsThrough_AndThrowsALaterFailure(string path)
	{
		var failure = new LaterSetFailure("later");
		DbTally tally = Tally(3, failure);
		TrackedConnection connection = tally.NewOpenConnection();
		using DbTransaction? transaction = path.EndsWith("Transaction", StringComparison.Ordinal) ? connection.BeginTransaction() : null;
		using DbCommand raw = connection.CreateCommand();
		raw.CommandText = "select";

		Func<ValueTask<bool>> any = path switch
		{
			"Transaction" => () => ((TrackedTransaction)transaction!).Command("select").AnyAsync(Ct),
			"DbQueryTransaction" => () => DbQuery.Text("select").Using(transaction!).AnyAsync(Ct),
			"OutputParameter" => () => tally.Factory.Command("select").AddParam("o", (object?)null, ParameterDirection.Output).AnyAsync(Ct),
			_ => () => raw.Map<Row>().AnyAsync(Ct),
		};

		Assert.Same(failure, await Assert.ThrowsAsync<LaterSetFailure>(async () => await any()));

		TrackedReader reader = Assert.Single(tally.Readers);
		Assert.Equal(1, reader.Reads);
		Assert.Equal(1, reader.NextResults);
	}

	[Fact]
	public static async Task ALaterFailure_IsThrown_UnlessAnyStoppedAtARow_OrSingleResultAskedForOne()
	{
		var failure = new LaterSetFailure("later");

		// Canceled at the row: not looked for.
		Assert.True(await Tally(3, failure).Factory.Command("select").AnyAsync(Ct));

		// No rows, and a count: thrown.
		await Assert.ThrowsAsync<LaterSetFailure>(async () => await Tally(0, failure).Factory.Command("select").AnyAsync(Ct));
		await Assert.ThrowsAsync<LaterSetFailure>(async () => await Tally(3, failure).Factory.Command("select").CountAsync(Ct));

		// Opted out.
		Assert.False(await Tally(0, failure).Factory.Command("select").SingleResult().AnyAsync(Ct));
		Assert.Equal(3, await Tally(3, failure).Factory.Command("select").SingleResult().CountAsync(Ct));
	}

	[Fact]
	public static async Task AReaderOfTheCallers_IsReadFromWhereItStands_AndNoFurtherThanAsked()
	{
		using var reader = new TypedReader(ReaderFixtures.Columns, Script(3).Rows);

		Assert.True(await reader.Map<Row>(NeverMapped).AnyAsync(Ct));
		Assert.Equal(1, reader.RowsRead);
		Assert.Equal(2, await reader.Map<Row>(NeverMapped).CountAsync(Ct));
	}

	[Fact]
	public static async Task ABareDataReader_IsCounted_WithNoColumnRead()
	{
		IDataReader reader = Substitute.For<IDataReader>();
		reader.Read().Returns(true, true, true, false);

		Assert.True(await reader.Map<Row>(NeverMapped).AnyAsync(Ct));
		Assert.Equal(2, await reader.Map<Row>(NeverMapped).CountAsync(Ct));

		reader.DidNotReceive().GetValue(Arg.Any<int>());
		reader.Received(2).NextResult(); // One read-through for each call.
	}

	[Fact]
	public static async Task ATable_AnswersBoth()
	{
		using var table = new DataTable();
		table.Columns.Add("Id", typeof(int));
		table.Rows.Add(1);
		table.Rows.Add(2);

		Assert.True(await table.Map<int>().AnyAsync(Ct));
		Assert.Equal(2, await table.Map<int>().CountAsync(Ct));
	}

	[Fact]
	public static async Task AsyncReads_CountTheSame()
	{
		var tally = new DbTally(Script(3, asyncReadDelayMs: -1));

		Assert.Equal(3, await tally.Factory.Command("select").Map<Row>(NeverMapped).AsyncReads().CountAsync(Ct));
		Assert.True(await tally.Factory.Command("select").Map<Row>(NeverMapped).AsyncReads().AnyAsync(Ct));
	}

	[Theory]
	[MemberData(nameof(Paths))]
	public static async Task ACanceledToken_IsHonored(string path)
	{
		using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
		await cts.CancelAsync();
		DbTally tally = Tally(3);

		Func<Task> count = path switch
		{
			"Expressive" => async () => await tally.Factory.Command("select").CountAsync(cts.Token),
			"DbQueryUsing" => async () => await DbQuery.Text("select").Using(tally.Factory).CountAsync(cts.Token),
			"DbQueryCall" => async () => await DbQuery.Text("select @authorId").Using(tally.Factory).AddParam("authorId", 7).CountAsync(cts.Token),
			_ => async () => await tally.Factory.Command("select").Map<Row>(NeverMapped).CountAsync(cts.Token),
		};

		await Assert.ThrowsAnyAsync<OperationCanceledException>(count);
		Assert.Empty(tally.Readers);
	}

	[Fact]
	public static async Task ATokenCanceledBetweenRows_StopsTheCount()
	{
		using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
		var tally = new DbTally(Script(10, onRead: n =>
		{
			if (n == 2) cts.Cancel();
		}));

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await tally.Factory.Command("select").CountAsync(cts.Token));

		Assert.Equal(2, Assert.Single(tally.Readers).Reads);
		Assert.True(Assert.Single(tally.Commands).Cancels > 0);
	}

	[Fact]
	public static async Task AValueBoundToNothing_AndANullCommand_Throw()
	{
		await Assert.ThrowsAsync<InvalidOperationException>(async () => await default(DbQueryUsing).AnyAsync(Ct));
		await Assert.ThrowsAsync<InvalidOperationException>(async () => await default(DbQueryCall).CountAsync(Ct));
		await Assert.ThrowsAsync<InvalidOperationException>(async () => await default(MappedQuery<Row>).AnyAsync(Ct));
		await Assert.ThrowsAsync<ArgumentNullException>(async () => await ((IExecuteReader)null!).CountAsync(Ct));
	}

	// The same bytes for 10 rows and for 10,000: nothing is allocated per row.
	[Fact]
	public static async Task CountingAllocatesNothingPerRow()
	{
		long few = await AllocatedByCount(10);
		long many = await AllocatedByCount(10_000);

		Assert.True(Math.Abs(many - few) < 1_000, $"10 rows: {few} B; 10,000 rows: {many} B.");
	}

	// The least of several runs. A caller's reader completes synchronously, so the call stays on this thread.
	static async Task<long> AllocatedByCount(int rows)
	{
		object?[][] data = Script(rows).Rows;
		long least = long.MaxValue;
		for (int i = 0; i < 20; i++)
		{
			using var reader = new TypedReader(ReaderFixtures.Columns, data);
			MappedReader<int> view = reader.Map<int>();

			long before = GC.GetAllocatedBytesForCurrentThread();
			ValueTask<int> count = view.CountAsync(Ct);
			long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

			Assert.True(count.IsCompletedSuccessfully);
			Assert.Equal(rows, await count);
			least = Math.Min(least, allocated);
		}

		return least;
	}

	[Fact]
	public static async Task Sqlite_RoundTrip()
	{
		using var connection = new SqliteConnection("Data Source=:memory:");
		await connection.OpenAsync(Ct);
		using (SqliteCommand setup = connection.CreateCommand())
		{
			setup.CommandText = """
				create table Posts (Id integer, AuthorId integer);
				insert into Posts values (1, 7), (2, 7), (3, 8), (4, 7);
				""";
			await setup.ExecuteNonQueryAsync(Ct);
		}

		DbQuery byAuthor = DbQuery.Text("select Id from Posts where AuthorId = @authorId");

		Assert.True(await byAuthor.Using(connection).AddParam("authorId", 7).AnyAsync(Ct));
		Assert.False(await byAuthor.Using(connection).AddParam("authorId", 9).AnyAsync(Ct));
		Assert.Equal(3, await byAuthor.Using(connection).AddParam("authorId", 7).CountAsync(Ct));
		Assert.Equal(2, await byAuthor.Using(connection).AddParam("authorId", 7).Map<int>().Skip(1).CountAsync(Ct));
		Assert.Equal(4, await DbQuery.Text("select Id from Posts").Using(connection).CountAsync(Ct));
		Assert.True(await connection.Command("select Id from Posts").AnyAsync(Ct));
		Assert.Equal(ConnectionState.Open, connection.State);
	}
}
