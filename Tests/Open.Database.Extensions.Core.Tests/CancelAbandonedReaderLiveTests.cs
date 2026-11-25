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

	static async Task Execute(SqlConnection connection, SqlTransaction? transaction, string sql)
	{
		await using SqlCommand command = new(sql, connection, transaction);
		await command.ExecuteNonQueryAsync(Ct);
	}
}
