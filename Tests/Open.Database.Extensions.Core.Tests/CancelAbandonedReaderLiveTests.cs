using Microsoft.Data.SqlClient;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The real provider: what a read that stops early leaves of the caller's transaction.
// Needs SQL Server LocalDB; the table is created in tempdb under a unique name and dropped.
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class CancelAbandonedReaderLiveTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	const string ManyRows = "select top (100000) a.column_id from sys.all_columns a cross join sys.all_columns b";

	// A plain break, with no read in flight, cancels a command the library made: the statement after the large result never runs.
	// Were the rows drained instead, the batch would run to its end and its row would be in the table.
	[Theory]
	[InlineData("Stream")]
	[InlineData("StreamBuffered")]
	public static async Task AStreamBrokenOnALibraryCommand_IsCanceled_AndTheConnectionStaysUsable(string stream)
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch table = LocalDbFixture.CreateTable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Ct);

		// Far more than the network buffers hold, so the server is still sending it when the loop breaks.
		MappedQuery<string> query = DbQuery
			.Text("select top (20000) replicate('x', 1000) from sys.all_columns a cross join sys.all_columns b;"
				+ $" insert into dbo.[{table.Name}] values (1);")
			.Using(connection)
			.Map<string>();
		TimeSpan stall = TimeSpan.FromSeconds(30);
		IAsyncEnumerable<string> rows = stream == "Stream"
			? query.Stream(stall, Ct)
			: query.StreamBuffered(stall, 1024, Ct);

		await foreach (string _ in rows)
			break;

		Assert.Equal(0, LocalDbFixture.Count(table.Name));
		await Execute(connection, null, $"insert into dbo.[{table.Name}] values (2)");
		Assert.Equal(1, LocalDbFixture.Count(table.Name));
	}

	// With xact_abort on, a cancel that reaches SQL Server rolls the whole transaction back.
	[Theory]
	[InlineData("off")]
	[InlineData("on")]
	public static async Task AStreamBrokenInATransaction_LeavesTheTransactionUsable(string xactAbort)
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch table = LocalDbFixture.CreateTable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Ct);
		await Execute(connection, null, $"set xact_abort {xactAbort}");
		await using SqlTransaction transaction = connection.BeginTransaction();
		await Execute(connection, transaction, $"insert into dbo.[{table.Name}] values (1)");

		await foreach (int _ in DbQuery.Text(ManyRows).Using(transaction).Map<int>().Stream(TimeSpan.FromSeconds(30), Ct))
			break;

		await Execute(connection, transaction, $"insert into dbo.[{table.Name}] values (2)");
		await transaction.CommitAsync(Ct);

		Assert.Equal(2, LocalDbFixture.Count(table.Name));
	}

	// A result seen to its end throws a later failure; a take that reaches its limit and a First that has its row do not look for one.
	[Fact]
	public static async Task ALaterFailure_IsThrownByWhatReadsToTheEnd_NotByAnEarlyStop()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = LocalDbFixture.Create();
		MappedQuery<int> query = DbQuery.Text("select 1; raiserror('late', 16, 1);").Using(connection).Map<int>();

		await Assert.ThrowsAsync<SqlException>(async () => await query.ToListAsync(Ct));
		await Assert.ThrowsAsync<SqlException>(async () => await query.Take(5).ToListAsync(Ct));

		Assert.Equal([1], await query.Take(1).ToListAsync(Ct));
		Assert.Equal(1, await query.FirstOrDefaultAsync(Ct));
		Assert.Equal(1, await query.FirstAsync(Ct));

		// Single reads on to the end of its one row, so it is not canceled.
		await Assert.ThrowsAsync<SqlException>(async () => await query.SingleAsync(Ct));
		await Assert.ThrowsAsync<SqlException>(async () => await query.SingleOrDefaultAsync(Ct));
	}

	// Where nothing is canceled (the caller's transaction, the caller's command), a later failure surfaces before the caller commits.
	[Fact]
	public static async Task ALaterFailureWhereNothingIsCanceled_IsThrownByAnEarlyStop()
	{
		const string Batch = "select 1; raiserror('late', 16, 1);";
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Ct);
		await using (SqlCommand own = new(Batch, connection))
		{
			await Throws(() => own.Map<int>().FirstOrDefaultAsync(Ct));
			await Throws(() => own.Map<int>().SingleAsync(Ct));
			await Throws(() => own.Map<int>().Take(1).ToListAsync(Ct));
		}

		await using SqlTransaction transaction = connection.BeginTransaction();
		MappedQuery<int> query = DbQuery.Text(Batch).Using(transaction).Map<int>();

		await Throws(() => query.FirstAsync(Ct));
		await Throws(() => query.FirstOrDefaultAsync(Ct));
		await Throws(() => query.SingleAsync(Ct));
		await Throws(() => query.SingleOrDefaultAsync(Ct));
		await Throws(() => query.Take(1).ToListAsync(Ct));

		static async Task Throws<T>(Func<ValueTask<T>> read)
			=> await Assert.ThrowsAsync<SqlException>(async () => await read());
	}

	[Fact]
	public static async Task ATakeThatLeavesRows_DoesNotSeeALaterFailure()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = LocalDbFixture.Create();
		MappedQuery<int> query = DbQuery
			.Text("select 1 union all select 2 union all select 3; raiserror('late', 16, 1);")
			.Using(connection)
			.Map<int>();

		Assert.Equal([1, 2], await query.Take(2).ToListAsync(Ct));
		await Assert.ThrowsAsync<SqlException>(async () => await query.ToListAsync(Ct));
	}

	[Fact]
	public static async Task AnEarlyExit_LeavesTheConnectionUsable()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Ct);
		MappedQuery<int> query = DbQuery.Text(ManyRows).Using(connection).Map<int>();

		for (int i = 0; i < 20; i++)
		{
			await query.FirstAsync(Ct);
			Assert.Equal(10, (await query.Take(10).ToListAsync(Ct)).Count);
			Assert.Equal(10, (await query.AsyncReads().Take(10).ToArrayAsync(Ct)).Length);
			await Assert.ThrowsAsync<InvalidOperationException>(async () => await query.SingleAsync(Ct));
			await Execute(connection, null, "declare @one int = 1");
		}
	}

	[Theory]
	[InlineData("off")]
	[InlineData("on")]
	public static async Task AnEarlyExitInATransaction_LeavesTheTransactionUsable(string xactAbort)
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch table = LocalDbFixture.CreateTable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Ct);
		await Execute(connection, null, $"set xact_abort {xactAbort}");
		await using SqlTransaction transaction = connection.BeginTransaction();
		await Execute(connection, transaction, $"insert into dbo.[{table.Name}] values (1)");
		MappedQuery<int> query = DbQuery.Text(ManyRows).Using(transaction).Map<int>();

		await query.FirstAsync(Ct);
		await query.Take(10).ToListAsync(Ct);

		await Execute(connection, transaction, $"insert into dbo.[{table.Name}] values (2)");
		await transaction.CommitAsync(Ct);

		Assert.Equal(2, LocalDbFixture.Count(table.Name));
	}

	// The command is the caller's: it is not cancelled, so a take still reads through, and the value the batch sets arrives.
	[Fact]
	public static async Task ACommandOfTheCallers_IsDrained_SoItsOutputArrives()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Ct);
		await using SqlCommand command = new("set @total = 7; select 1 union all select 2 union all select 3;", connection);
		SqlParameter total = command.Parameters.Add("@total", System.Data.SqlDbType.Int);
		total.Direction = System.Data.ParameterDirection.Output;

		Assert.Equal(1, await command.Map<int>().FirstAsync(Ct));
		Assert.Equal(7, total.Value);

		total.Value = null;
		Assert.Single(await command.Map<int>().Take(1).ToListAsync(Ct));
		Assert.Equal(7, total.Value);
	}

	static async Task Execute(SqlConnection connection, SqlTransaction? transaction, string sql)
	{
		await using SqlCommand command = new(sql, connection, transaction);
		await command.ExecuteNonQueryAsync(Ct);
	}
}
