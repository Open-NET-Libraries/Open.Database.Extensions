using Microsoft.Data.Sqlite;
using Open.Database.Extensions;
using static Samples.Sql;

namespace Samples;

// "Memory and pooling": the row reading that allocates the least.

public static class AllocationSelector
{
	#region allocation_selector
	static readonly MappedDbQuery<Post> PostsByAuthor
		= DbQuery.Text(ListSql)
			.Map(static record => new Post
			{
				Id = record.GetInt32(0),
				Author = record.GetInt32(1),
				Title = record.GetString(2),
				Body = record.IsDBNull(3) ? null : record.GetString(3),
			});

	public static ValueTask<List<Post>> ByAuthorAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		int author,
		CancellationToken cancellationToken)
		=> PostsByAuthor.Using(connectionFactory)
			.AddParam(author)
			.ToListAsync(cancellationToken);
	#endregion
}
