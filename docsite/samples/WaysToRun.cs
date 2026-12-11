using System.Data;
using System.Data.Common;
using Microsoft.Data.Sqlite;
using Open.Database.Extensions;
using static Samples.Sql;

namespace Samples;

// The "Ways to run a query" article: the same query, one region per step.

public static class WaysHelpers
{
	#region ways_helpers
	public static async Task<List<Post>> ByAuthorAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		int author,
		CancellationToken cancellationToken)
	{
		await using SqliteConnection connection = connectionFactory.Create();
		await using DbCommand command
			= connection.CreateCommand(CommandType.Text, ListSql);
		command.AddParameter("@author", author);

		return await command.Map<Post>()
			.ToListAsync(cancellationToken);
	}
	#endregion
}

public static class WaysCommand
{
	#region ways_command
	public static ValueTask<List<Post>> ByAuthorAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		int author,
		CancellationToken cancellationToken)
		=> connectionFactory.Command(ListSql)
			.AddParam(author)
			.Map<Post>()
			.ToListAsync(cancellationToken);
	#endregion
}

public static class WaysRuntime
{
	#region ways_runtime
	public static ValueTask<List<Post>> ByIdsAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		int[] ids,
		CancellationToken cancellationToken)
	{
		if (ids.Length == 0) return new([]);

		// One marker for each id, so the text changes with the count.
		// Only the names go into the text; the values are parameters.
		string[] names = [.. ids.Select(static (_, i) => "id" + i)];
		var command = connectionFactory.Command(
			"select * from posts where id in (@" +
			string.Join(", @", names) +
			") order by id");

		for (int i = 0; i < ids.Length; i++)
			command.AddParam(names[i], ids[i]);

		return command.Map<Post>()
			.ToListAsync(cancellationToken);
	}
	#endregion
}

public static class WaysDefinition
{
	#region ways_definition
	static readonly DbQuery PostsByAuthor
		= DbQuery.Text(ListSql);

	public static ValueTask<List<Post>> ByAuthorAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		int author,
		CancellationToken cancellationToken)
		=> PostsByAuthor.Using(connectionFactory)
			.AddParam(author)
			.Map<Post>()
			.ToListAsync(cancellationToken);
	#endregion
}

public static class WaysMapped
{
	#region ways_mapped
	static readonly MappedDbQuery<Post> PostsByAuthor
		= DbQuery.Text(ListSql)
			.Map<Post>();

	public static ValueTask<List<Post>> ByAuthorAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		int author,
		CancellationToken cancellationToken)
		=> PostsByAuthor.Using(connectionFactory)
			.AddParam(author)
			.ToListAsync(cancellationToken);
	#endregion
}

public static class WaysTyped
{
	#region ways_typed
	public readonly record struct AuthorParams(int Author);

	static readonly MappedDbQuery<AuthorParams, Post> PostsByAuthor
		= DbQuery.Text(ListSql)
			.Params<AuthorParams>()
			.Map<Post>();

	public static ValueTask<List<Post>> ByAuthorAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		int author,
		CancellationToken cancellationToken)
		=> PostsByAuthor.Using(connectionFactory)
			.AddParams(new(Author: author))
			.ToListAsync(cancellationToken);
	#endregion
}
