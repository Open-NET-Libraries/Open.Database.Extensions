using System.Data;
using Microsoft.Data.SqlClient;
using Open.Database.Extensions;

namespace Samples;

// Compile-only: this needs a SQL Server, so Program.cs never calls it.
public static class TypedParameters
{
	#region param_type_definition
	// The types are declared once; the calls stay AddParam(value).
	static readonly DbNonQuery SavePost = DbNonQuery
		.Procedure("dbo.SavePost")
		.ParamType("title", DbType.AnsiString, 100)
		.ParamType("published", DbType.DateTimeOffset, scale: 3);

	public static async Task Save(
		SqlConnectionFactory connectionFactory,
		string title,
		DateTimeOffset published,
		CancellationToken cancellationToken)
		=> await SavePost.Using(connectionFactory)
			.AddParam(title)
			.AddParam(published)
			.ExecuteNonQueryAsync(cancellationToken);
	#endregion

	#region param_type_size
	// The procedure declares @title as varchar(200).

	// A type without a size: sent as varchar(200), the procedure's size.
	static readonly DbNonQuery ProcedureSize = DbNonQuery
		.Procedure("dbo.SavePost")
		.ParamType("title", DbType.AnsiString);

	// A type with a size: sent as stated, varchar(100).
	static readonly DbNonQuery StatedSize = DbNonQuery
		.Procedure("dbo.SavePost")
		.ParamType("title", DbType.AnsiString, 100);
	#endregion

	public static async Task Sizes(
		SqlConnectionFactory connectionFactory,
		string title,
		CancellationToken cancellationToken)
	{
		await ProcedureSize.Using(connectionFactory)
			.AddParam(title)
			.ExecuteNonQueryAsync(cancellationToken);

		await StatedSize.Using(connectionFactory)
			.AddParam(title)
			.ExecuteNonQueryAsync(cancellationToken);
	}

	#region param_type_on_call
	public static ValueTask<int> OnTheCall(
		SqlConnectionFactory connectionFactory,
		string title,
		decimal rating,
		CancellationToken cancellationToken)
		=> SavePost.Using(connectionFactory)
			// SavePost declares ParamType("title", DbType.AnsiString, 100): the size, 100, still applies.
			.AddParam("title", title, DbType.AnsiString)
			.AddParam("rating", rating, DbType.Decimal, precision: 4, scale: 2)
			// A null literal needs its type written.
			.AddParam("subtitle", (string?)null, DbType.String, 100)
			.ExecuteNonQueryAsync(cancellationToken);
	#endregion

	#region sql_server_param_types
	static readonly DbNonQuery SaveSummary = DbNonQuery
		.Procedure("dbo.SaveSummary")
		.ParamType("summary", SqlDbType.VarChar, 500);

	// A table-valued parameter in a command text also needs its type name,
	// which the delegate sets.
	static readonly DbNonQuery AddTags = DbNonQuery
		.Text("insert into tags (name) select name from @tags")
		.ParamType("tags", SqlDbType.Structured)
		.ParamType("tags", static parameter
			=> ((SqlParameter)parameter).TypeName = "dbo.TagList");
	#endregion

	public static async Task SqlServerTypes(
		SqlConnectionFactory connectionFactory,
		string summary,
		DataTable tags,
		CancellationToken cancellationToken)
	{
		await SaveSummary.Using(connectionFactory)
			.AddParam(summary)
			.ExecuteNonQueryAsync(cancellationToken);

		await AddTags.Using(connectionFactory)
			.AddParam(tags)
			.ExecuteNonQueryAsync(cancellationToken);
	}
}
