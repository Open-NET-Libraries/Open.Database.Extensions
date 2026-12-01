using Microsoft.Data.SqlClient;
using System.Data;

namespace Open.Database.Extensions.Generator.Tests;

// What the provider does with a column of another kind is the provider's. The one example the documentation gives, on SQL Server.

public sealed class SqlServerCounted
{
	public int Total { get; set; }
}

public class SqlServerReadTests
{
	[Fact]
	public void SqlServer_an_int_member_over_a_bigint_column_fails()
	{
		LocalDb.SkipUnlessAvailable();
		using var connection = new SqlConnection(LocalDb.ConnectionString);
		connection.Open();
		using SqlCommand sql = connection.CreateCommand();
		IDbCommand command = sql;
		command.CommandText = "SELECT CAST(1 AS bigint) AS Total";

		var start = Counts.Now();
		var error = Assert.Throws<ValueMappingException>(() => command.Map<SqlServerCounted>().ToList());
		Assert.Equal(1, Counts.Now().Since(start).Served);

		Assert.IsType<InvalidCastException>(error.InnerException);
		Assert.Equal(typeof(SqlServerCounted), error.TargetType);
	}
}
