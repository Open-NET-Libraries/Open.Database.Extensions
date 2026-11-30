using Microsoft.Data.SqlClient;

namespace Open.Database.Extensions.Tests;

#nullable enable

// Against SQL Server: a missing or an extra parameter is rejected by the execute call itself, as a SqlException, and a call that is rejected forgets
// the kept parameter names, so the next one uses the procedure as it is now. Skipped without LocalDB (see LocalDbFixture).
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class ParameterNameSqlServerTests
{
	static CancellationToken Token => TestContext.Current.CancellationToken;

	[Theory]
	[InlineData(false)] // @a is not supplied
	[InlineData(true)]  // @b is not declared
	public static async Task AMissingOrAnExtraParameter_FailsAtTheExecuteCall(bool extra)
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = LocalDbFixture.CreateProcedure("@a int", "ode_names");
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);
		await using SqlCommand command = connection.CreateCommand();
		command.CommandType = CommandType.StoredProcedure;
		command.CommandText = "dbo." + procedure.Name;
		if (extra)
		{
			command.Parameters.AddWithValue("@a", 1);
			command.Parameters.AddWithValue("@b", 2);
		}

		Assert.Throws<SqlException>(() => command.ExecuteReader().Dispose());
		await Assert.ThrowsAsync<SqlException>(async () => await (await command.ExecuteReaderAsync(Token)).DisposeAsync());
		Assert.Throws<SqlException>(() => command.ExecuteNonQuery());
		Assert.Throws<SqlException>(() => command.ExecuteScalar());
	}

	[Fact]
	public static async Task ARenamedParameter_FailsOneCall_AndTheNextUsesTheNewName()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = LocalDbFixture.CreateProcedure("@author_id int", "ode_names");
		LocalDbFixture.Execute($"alter procedure dbo.[{procedure.Name}] @author_id int as select @author_id");
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);
		var query = DbQuery.Procedure("dbo." + procedure.Name);
		const int authorId = 7;
		Task<int> Run() => query.Map<int>().Using(connection).AddParam(authorId).FirstAsync(Token).AsTask();

		Assert.Equal(7, await Run());

		LocalDbFixture.Execute($"alter procedure dbo.[{procedure.Name}] @p_author_id int as select @p_author_id");

		await Assert.ThrowsAsync<SqlException>(Run); // the kept name is sent, and rejected
		Assert.Equal(7, await Run());                // the names were forgotten and read again
	}
}
