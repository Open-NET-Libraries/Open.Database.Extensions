using Microsoft.Data.SqlClient;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The real provider: what CancelOnEarlyStop() leaves of the batch, the connection and the command.
// Needs SQL Server LocalDB; the table is created in tempdb under a unique name and dropped.
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class CancelAbandonedReaderLiveTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	static readonly TimeSpan Long = TimeSpan.FromSeconds(30);

	// Far more than the network buffers hold, so the server is still sending it when the read stops:
	// the statement after it has not started.
	const string Large = "select top (20000) replicate('x', 1000) from sys.all_columns a cross join sys.all_columns b;";

	const string ManyRows = "select top (100000) a.column_id from sys.all_columns a cross join sys.all_columns b";

	public static TheoryData<string> Stops
	=> [
		"First", "FirstAsync", "FirstOrDefault", "SingleResult.FirstAsync", "AsyncReads.FirstAsync", "AnyAsync", "SingleResult.AnyAsync",
		"SingleAsync", "Take.ToListAsync", "Take.CountAsync", "Take0.ToListAsync",
		"Stream", "StreamBuffered", "ToPooledStream", "Stream.Throws",
	];

	static async Task StopAsync(MappedQuery<string> query, string stop)
	{
		switch (stop)
		{
			case "First": Assert.NotNull(query.First()); break;
			case "FirstOrDefault": Assert.NotNull(query.FirstOrDefault()); break;
			case "FirstAsync": Assert.NotNull(await query.FirstAsync(Ct)); break;
			case "SingleResult.FirstAsync": Assert.NotNull(await query.SingleResult().FirstAsync(Ct)); break;
			case "AsyncReads.FirstAsync": Assert.NotNull(await query.AsyncReads().FirstAsync(Ct)); break;
			case "AnyAsync": Assert.True(await query.AnyAsync(Ct)); break;
			case "SingleResult.AnyAsync": Assert.True(await query.SingleResult().AnyAsync(Ct)); break;
			case "SingleAsync": await Assert.ThrowsAsync<InvalidOperationException>(async () => await query.SingleAsync(Ct)); break;
			case "Take.ToListAsync": Assert.Equal(2, (await query.Take(2).ToListAsync(Ct)).Count); break;
			case "Take.CountAsync": Assert.Equal(2, await query.Take(2).CountAsync(Ct)); break;
			case "Take0.ToListAsync": Assert.Empty(await query.Take(0).ToListAsync(Ct)); break;
			case "Stream":
				await foreach (string _ in query.Stream(Long, Ct)) break;
				break;
			case "StreamBuffered":
				await foreach (string _ in query.StreamBuffered(Long, 8, Ct)) break;
				break;
			case "ToPooledStream":
				// The producer reads ahead of this consumer: only a result far over what it reads in that time has rows left.
				await foreach (string _ in query.Take(5).ToPooledStream(Ct)) { }

				break;
			default:
				await Assert.ThrowsAsync<ArgumentException>(async () =>
				{
					await foreach (string _ in query.Stream(Long, Ct))
						throw new ArgumentException("consumer");
				});
				break;
		}
	}

	// The statement after the large result never runs: were the rows drained instead, its row would be in the table.
	[Theory]
	[MemberData(nameof(Stops))]
	public static async Task AnEarlyStop_DoesNotRunTheLaterStatement_AndTheConnectionStaysUsable(string stop)
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch table = LocalDbFixture.CreateTable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Ct);
		MappedQuery<string> query = DbQuery
			.Text(Large + $" insert into dbo.[{table.Name}] values (1);")
			.Using(connection)
			.Map<string>()
			.CancelOnEarlyStop();

		await StopAsync(query, stop);

		Assert.Equal(0, LocalDbFixture.Count(table.Name));
		await Execute(connection, null, $"insert into dbo.[{table.Name}] values (2)");
		Assert.Equal(1, LocalDbFixture.Count(table.Name));
	}

	// The other side of the same stops: without the opt-in the batch runs to its end.
	[Theory]
	[InlineData("FirstAsync")]
	[InlineData("Take.ToListAsync")]
	[InlineData("AnyAsync")]
	public static async Task WithoutTheOptIn_TheLaterStatementRuns(string stop)
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch table = LocalDbFixture.CreateTable();
		await using SqlConnection connection = LocalDbFixture.Create();
		MappedQuery<string> query = DbQuery
			.Text(Large + $" insert into dbo.[{table.Name}] values (1);")
			.Using(connection)
			.Map<string>();

		await StopAsync(query, stop);

		Assert.Equal(1, LocalDbFixture.Count(table.Name));
	}

	// A result seen to its end throws a later failure; a stop with rows left does not look for one.
	[Fact]
	public static async Task ALaterFailure_IsThrownByWhatReadsToTheEnd_NotByAnEarlyStop()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = LocalDbFixture.Create();
		MappedQuery<int> one = DbQuery.Text("select 1; raiserror('late', 16, 1);").Using(connection).Map<int>().CancelOnEarlyStop();
		MappedQuery<int> three = DbQuery
			.Text("select 1 union all select 2 union all select 3; raiserror('late', 16, 1);")
			.Using(connection)
			.Map<int>()
			.CancelOnEarlyStop();

		// One row: the one more read finds the end, so each of these sees the whole result.
		await Throws(() => one.FirstAsync(Ct));
		await Throws(() => one.FirstOrDefaultAsync(Ct));
		await Throws(() => one.AnyAsync(Ct));
		await Throws(() => one.SingleAsync(Ct));
		await Throws(() => one.Take(1).ToListAsync(Ct));
		await Throws(() => one.Take(5).ToListAsync(Ct));
		await Throws(() => one.ToListAsync(Ct));
		await Throws(() => three.Take(3).ToListAsync(Ct));
		await Throws(() => three.ToListAsync(Ct));

		Assert.Equal(1, await three.FirstAsync(Ct));
		Assert.True(await three.AnyAsync(Ct));
		Assert.Equal([1, 2], await three.Take(2).ToListAsync(Ct));

		static async Task Throws<T>(Func<ValueTask<T>> read)
			=> await Assert.ThrowsAsync<SqlException>(async () => await read());
	}

	[Fact]
	public static async Task ManyEarlyExits_LeaveTheConnectionUsable()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Ct);
		MappedQuery<int> query = DbQuery.Text(ManyRows).Using(connection).Map<int>().CancelOnEarlyStop();

		for (int i = 0; i < 20; i++)
		{
			await query.FirstAsync(Ct);
			query.First();
			Assert.Equal(10, (await query.Take(10).ToListAsync(Ct)).Count);
			Assert.Equal(10, (await query.AsyncReads().Take(10).ToArrayAsync(Ct)).Length);
			await Assert.ThrowsAsync<InvalidOperationException>(async () => await query.SingleAsync(Ct));
			await foreach (int _ in query.Stream(Long, Ct)) break;
			await Execute(connection, null, "declare @one int = 1");
		}
	}

	// A command of the caller's is canceled too, and runs again as before, however it is run next.
	[Fact]
	public static async Task TheCallersCommand_StaysUsableAfterACanceledStop()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Ct);
		await using SqlCommand command = new(ManyRows, connection);
		MappedCommand<int> query = command.Map<int>().CancelOnEarlyStop();

		for (int i = 0; i < 5; i++)
		{
			Assert.NotEqual(0, query.First());
			Assert.NotEqual(0, await query.FirstAsync(Ct));
			Assert.Equal(10, (await query.Take(10).ToListAsync(Ct)).Count);
			await foreach (int _ in query.Stream(Long, Ct)) break;
		}

		Assert.NotNull(command.ExecuteScalar());
		Assert.Equal(100_000, (await query.ToListAsync(Ct)).Count);
		await using SqlDataReader reader = await command.ExecuteReaderAsync(Ct);
		Assert.True(await reader.ReadAsync(Ct));
	}

	// With xact_abort on, a cancel that reached SQL Server would roll the whole transaction back: the guard refuses before anything is sent.
	[Theory]
	[InlineData("off")]
	[InlineData("on")]
	public static async Task ATransaction_IsRefused_AndStaysUsable(string xactAbort)
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch table = LocalDbFixture.CreateTable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Ct);
		await Execute(connection, null, $"set xact_abort {xactAbort}");
		await using SqlTransaction transaction = connection.BeginTransaction();
		await Execute(connection, transaction, $"insert into dbo.[{table.Name}] values (1)");
		string sql = $"insert into dbo.[{table.Name}] values (3); " + ManyRows;
		MappedQuery<int> query = DbQuery.Text(sql).Using(transaction).Map<int>().CancelOnEarlyStop();
		await using SqlCommand own = new(sql, connection, transaction);

		await Assert.ThrowsAsync<InvalidOperationException>(async () => await query.FirstAsync(Ct));
		await Assert.ThrowsAsync<InvalidOperationException>(async () => await own.Map<int>().CancelOnEarlyStop().FirstAsync(Ct));

		await Execute(connection, transaction, $"insert into dbo.[{table.Name}] values (2)");
		await transaction.CommitAsync(Ct);

		// Neither refused batch ran: only the two rows of this test.
		Assert.Equal(2, LocalDbFixture.Count(table.Name));
	}

	[Fact]
	public static async Task AnOutputParameter_IsRefused_BeforeTheCommandRuns()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch table = LocalDbFixture.CreateTable();
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Ct);
		await using SqlCommand command = new($"insert into dbo.[{table.Name}] values (1); set @total = 7; select 1;", connection);
		SqlParameter total = command.Parameters.Add("@total", System.Data.SqlDbType.Int);
		total.Direction = System.Data.ParameterDirection.Output;

		await Assert.ThrowsAsync<InvalidOperationException>(async () => await command.Map<int>().CancelOnEarlyStop().FirstAsync(Ct));

		Assert.Equal(0, LocalDbFixture.Count(table.Name));

		// Without the opt-in the same command runs, and its output arrives.
		Assert.Equal(1, await command.Map<int>().FirstAsync(Ct));
		Assert.Equal(7, total.Value);
	}

	static async Task Execute(SqlConnection connection, SqlTransaction? transaction, string sql)
	{
		await using SqlCommand command = new(sql, connection, transaction);
		await command.ExecuteNonQueryAsync(Ct);
	}
}
