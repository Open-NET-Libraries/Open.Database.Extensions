using System.Data;
using System.Data.Common;
using Microsoft.Data.Sqlite;
using Open.Database.Extensions;

namespace Samples;

// "Reader and command helpers": one command for many rows.
public static class ManyRows
{
	public record NewPost(int Id, string Title, string? Body);

	#region many_rows
	public static async ValueTask InsertAsync(
		DbTransaction transaction,
		IEnumerable<NewPost> rows,
		CancellationToken cancellationToken)
	{
		// One command and its parameters, made once for all the rows.
		await using DbCommand command = transaction.CreateTextCommand(
			"insert into posts (id, author, title, body, views) " +
			"values (@id, 1, @title, @body, 0)");
		IDbDataParameter id = command.AddParameter("@id", 0);
		IDbDataParameter title = command.AddParameter("@title", "");
		IDbDataParameter body = command.AddParameter("@body", "");

		foreach (NewPost row in rows)
		{
			id.Value = row.Id;
			title.Value = row.Title;
			body.Value = (object?)row.Body ?? DBNull.Value;
			await command.ExecuteNonQueryAsync(cancellationToken);
		}
	}
	#endregion

	#region many_rows_use
	// The caller of InsertAsync commits: here ExecuteTransactionAsync
	// does it when InsertAsync returns without throwing.
	public static ValueTask InsertAllAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		IReadOnlyList<NewPost> rows,
		CancellationToken cancellationToken)
		=> connectionFactory.UsingAsync(connection
			=> connection.ExecuteTransactionAsync(
				transaction => InsertAsync(transaction, rows, cancellationToken),
				cancellationToken));
	#endregion
}
