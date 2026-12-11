using Microsoft.Data.SqlClient;

namespace Samples;

// The SQL Server side of the large JSON column sample: a function in tempdb,
// dropped when the scope is disposed.
public sealed class LargeJsonSqlServer : IAsyncDisposable
{
	const string Drop = "drop function if exists dbo.PostJson;";

	// 5,000 times five UTF-16 characters: far past the first buffer.
	public const int BodyRepeats = 5000;

	public const string BodyPart = "é漢😀 ";

	LargeJsonSqlServer() { }

	// An id that is not positive gives NULL.
	public static async Task<LargeJsonSqlServer> StartAsync(
		CancellationToken cancellationToken)
	{
		await ExecuteAsync(Drop, cancellationToken);
		await ExecuteAsync(
			$"""
			create function dbo.PostJson(@id int)
			returns nvarchar(max)
			as
			begin
				return (
					select @id as Id, 42 as Author, N'Post 1' as Title,
						replicate(cast(N'{BodyPart}' as nvarchar(max)), {BodyRepeats}) as Body
					where @id > 0
					for json path, without_array_wrapper);
			end
			""",
			cancellationToken);

		return new LargeJsonSqlServer();
	}

	public ValueTask DisposeAsync()
		=> new(ExecuteAsync(Drop, CancellationToken.None));

	static async Task ExecuteAsync(
		string sql,
		CancellationToken cancellationToken)
	{
		await using var connection = new SqlConnection(LittleCodeSqlServer.ConnectionString);
		await connection.OpenAsync(cancellationToken);
		await using var command = connection.CreateCommand();
		command.CommandText = sql;
		await command.ExecuteNonQueryAsync(cancellationToken);
	}
}
