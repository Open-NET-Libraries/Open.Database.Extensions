using System.Data.Common;
using Microsoft.Data.Sqlite;
using Open.Database.Extensions;
using static Samples.Sql;

namespace Samples;

// "Who owns the connection": telling an open failure from a failure of the query.

public static class OpenFailures
{
	#region open_failure
	static readonly MappedDbQuery<Post> PostsByAuthor
		= DbQuery.Text(ListSql)
			.Map<Post>();

	// null: the provider could not open the connection.
	// Anything else still throws: a bad connection string, or a failure of the query.
	public static async Task<List<Post>?> ByAuthorAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		int author,
		CancellationToken cancellationToken)
	{
		await using SqliteConnection connection = connectionFactory.Create();
		try
		{
			await connection.OpenAsync(cancellationToken);
		}
		catch (DbException)
		{
			return null;
		}

		return await PostsByAuthor.Using(connection)
			.AddParam(author)
			.ToListAsync(cancellationToken);
	}
	#endregion

	public static ValueTask<List<Post>> LeftToTheCallAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		CancellationToken cancellationToken)
		=> PostsByAuthor.Using(connectionFactory)
			.AddParam("author", 42)
			.ToListAsync(cancellationToken);
}
