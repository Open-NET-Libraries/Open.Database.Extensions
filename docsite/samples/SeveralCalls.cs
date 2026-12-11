using Microsoft.Data.Sqlite;
using Open.Database.Extensions;
using static Samples.Sql;

namespace Samples;

// "Who owns the connection": several calls on one connection.
public static class SeveralCalls
{
	#region several_calls
	static readonly MappedDbQuery<Post> PostsByAuthor
		= DbQuery.Text(ListSql)
			.Map<Post>();

	static readonly ScalarDbQuery<int> PostCount
		= DbQuery.Text("select count(*) from posts")
			.Scalar<int>();

	public static async Task<(List<Post> Posts, int Total)> ByAuthorAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		int author,
		CancellationToken cancellationToken)
	{
		// One connection for both calls: created and opened here,
		// disposed when the method is done.
		await using ConnectionScope<SqliteConnection> scope
			= await connectionFactory.EnsureOpenScopeAsync(cancellationToken);

		List<Post> posts = await PostsByAuthor.Using(scope.Connection)
			.AddParam(author)
			.ToListAsync(cancellationToken);

		int total = await PostCount.Using(scope.Connection)
			.ExecuteScalarAsync(cancellationToken);

		return (posts, total);
	}
	#endregion
}
