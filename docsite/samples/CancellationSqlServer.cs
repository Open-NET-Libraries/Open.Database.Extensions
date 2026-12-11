using Microsoft.Data.SqlClient;
using Open.Database.Extensions;

namespace Samples;

// "Expressive commands": catching a cancel.
// Program.cs runs it when SQL Server LocalDB can be reached.
public static class CancellationSqlServer
{
	// A query that is still running when the token is canceled.
	public static readonly MappedDbQuery<Post> SlowPosts
		= DbQuery.Text(
			"waitfor delay '00:00:30'; " +
			"select 1 as Id, 42 as Author, N'Post 1' as Title")
			.Map<Post>();

	#region cancel_catch
	public static async Task<List<Post>?> ListOrNullIfCanceledAsync(
		MappedQuery<Post> query,
		CancellationToken cancellationToken)
	{
		try
		{
			return await query.ToListAsync(cancellationToken);
		}
		catch (OperationCanceledException)
			when (cancellationToken.IsCancellationRequested)
		{
			return null;
		}
		catch (SqlException)
			when (cancellationToken.IsCancellationRequested)
		{
			// SqlClient's own report of a cancel.
			return null;
		}
	}
	#endregion
}
