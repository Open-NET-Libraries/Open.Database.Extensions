using System.Data.Common;
using System.Globalization;
using Microsoft.Data.Sqlite;
using Open.Database.Extensions;

namespace Samples;

// "Reader and command helpers" and "Who owns the connection": a command
// of your own, and a connection from a pool.
public static class AdoHelpers
{
	#region own_command
	public static async ValueTask<long> CountAsync(
		DbConnection connection,
		int authorId,
		CancellationToken cancellationToken)
	{
		// Opens the connection if it is closed, and then closes it again.
		await using var _ = await connection
			.EnsureOpenScopeAsync(cancellationToken);

		await using DbCommand command = connection.CreateTextCommand(
			"select count(*) from posts where author = @author");
		command.AddParameter("@author", authorId);

		object? count = await command.ExecuteScalarAsync(cancellationToken);
		return Convert.ToInt64(count, CultureInfo.InvariantCulture);
	}
	#endregion

	#region pool_open
	// Takes a connection, opens it if needed, and gives it back.
	public static ValueTask<long> CountWithOpenAsync(
		IDbConnectionPool<SqliteConnection> pool,
		int authorId,
		CancellationToken cancellationToken)
		=> pool.OpenAsync(
			(connection, _) // the state it was in
				=> CountAsync(connection, authorId, cancellationToken),
			cancellationToken);

	// Takes a connection and gives it back. It does not open it:
	// here CountAsync does.
	public static ValueTask<long> CountWithUsingAsync(
		IDbConnectionPool<SqliteConnection> pool,
		int authorId,
		CancellationToken cancellationToken)
		=> pool.UsingAsync(connection
			=> CountAsync(connection, authorId, cancellationToken));
	#endregion
}
