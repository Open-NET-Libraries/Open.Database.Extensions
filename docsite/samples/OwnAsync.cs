using Microsoft.Data.Sqlite;
using Open.Database.Extensions;
using System.Runtime.CompilerServices;
using static Samples.Sql;

namespace Samples;

// Methods of an application's own around a terminal: one that only hands the call on, and one that does work after it.
public class WrappedPostQueries(
	IDbConnectionFactory<SqliteConnection> connectionFactory)
{
	static readonly MappedDbQuery<Post> ByAuthor
		= DbQuery.Text(ListSql).Map<Post>();

	#region own_async_pass_through
	// Nothing happens after the call, so no async and no await.
	public ValueTask<Post[]> ByAuthorAsync(
		int author,
		CancellationToken cancellationToken)
		=> ByAuthor.Using(connectionFactory)
			.AddParam(author)
			.ToArrayAsync(cancellationToken);
	#endregion

	#region own_async_pooled
	// Works on the result, so it is async. The attribute pools its state.
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	public async ValueTask<string> TitlesAsync(
		int author,
		CancellationToken cancellationToken)
	{
		Post[] posts = await ByAuthorAsync(author, cancellationToken);
		return string.Join(", ", posts.Select(static p => p.Title));
	}
	#endregion
}
