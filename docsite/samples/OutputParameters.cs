using System.ComponentModel.DataAnnotations.Schema;
using System.Data;
using Open.Database.Extensions;

namespace Samples;

// Compile-only: this needs a SQL Server, so Program.cs never calls it.
public static class OutputParameters
{
	#region sql_server_output_model
	// The procedure declares @id and @created_utc as OUTPUT and ends with a RETURN code.
	// ReturnValue reads the return code; every other member is an output parameter.
	public record AddPostResult(int Id, DateTime CreatedUtc, int ReturnValue);

	public static async Task<AddPostResult> Model(
		string title,
		CancellationToken cancellationToken)
	{
		var connectionFactory = new SqlConnectionFactory(@"Server=(localdb)\MSSQLLocalDB;Database=Blog;Integrated Security=true");

		AddPostResult created = await connectionFactory
			.StoredProcedure("[dbo].[AddPost]")
			.AddParam(title)
			.ExecuteOutputAsync<AddPostResult>(cancellationToken);

		return created;
	}
	#endregion

	public static async Task<int> Named(
		string title,
		CancellationToken cancellationToken)
	{
		var connectionFactory = new SqlConnectionFactory(@"Server=(localdb)\MSSQLLocalDB;Database=Blog;Integrated Security=true");

		#region sql_server_output_named
		// One output parameter, read by its name.
		int id = await connectionFactory
			.StoredProcedure("[dbo].[AddPost]")
			.AddParam(title)
			.ExecuteOutputAsync<int>("id", cancellationToken);
		#endregion

		return id;
	}

	#region sql_server_output_decimal
	// A decimal output needs its precision and scale: decimal(19,4).
	public record Totals(
		int Count,
		[property: Column(TypeName = "decimal(19,4)")] decimal Total);

	public static async Task<decimal> Decimals(
		CancellationToken cancellationToken)
	{
		var connectionFactory = new SqlConnectionFactory(@"Server=(localdb)\MSSQLLocalDB;Database=Blog;Integrated Security=true");

		Totals totals = await connectionFactory
			.StoredProcedure("[dbo].[CountPosts]")
			.ExecuteOutputAsync<Totals>(cancellationToken);

		decimal total = await connectionFactory
			.StoredProcedure("[dbo].[CountPosts]")
			.ExecuteOutputAsync<decimal>("total", 19, 4, cancellationToken);

		// The same, returning null when the procedure sets the output to NULL.
		decimal? maybe = await connectionFactory
			.StoredProcedure("[dbo].[CountPosts]")
			.ExecuteOutputDecimalAsync("total", 19, 4, cancellationToken);

		_ = maybe;
		_ = totals;
		return total;
	}
	#endregion

	public static async Task<int> Raw(
		string title,
		CancellationToken cancellationToken)
	{
		var connectionFactory = new SqlConnectionFactory(@"Server=(localdb)\MSSQLLocalDB;Database=Blog;Integrated Security=true");

		#region sql_server_output_raw
		// To set a direction yourself, work on the raw command.
		int id = 0;
		int returned = 0;
		await connectionFactory
			.StoredProcedure("[dbo].[AddPost]")
			.ExecuteAsync(async command =>
			{
				command.AddParameter("title", title);
				IDbDataParameter output = command.AddParameter(
					"id", null, DbType.Int32, ParameterDirection.Output);
				IDbDataParameter returnCode = command.AddReturnParameter();

				await command.ExecuteNonQueryAsync(cancellationToken);

				// Read the values after the command has run.
				id = (int)output.Value!;
				returned = (int)returnCode.Value!;
			});
		#endregion

		_ = returned;
		return id;
	}
}
