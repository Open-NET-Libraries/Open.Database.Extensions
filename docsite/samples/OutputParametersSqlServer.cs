using Microsoft.Data.SqlClient;

namespace Samples;

// The SQL Server side of OutputParameters: the procedures its samples call,
// created in tempdb and dropped when the scope is disposed. Program.cs calls
// TryStartAsync after LittleCodeSqlServer has shown that LocalDB can be reached.
public sealed class OutputParametersSqlServer : IAsyncDisposable
{
	static readonly string[] Names =
	[
		"AddPost", "CountPosts", "PagePosts",
		"ArchivePosts", "ExportPosts", "DeletePost",
	];

	OutputParametersSqlServer() { }

	public static async Task<OutputParametersSqlServer> StartAsync(
		CancellationToken cancellationToken)
	{
		await ExecuteAsync(DropAll, cancellationToken);

		await ExecuteAsync(
			"""
			create procedure dbo.AddPost
				@title nvarchar(100),
				@id int = null output,
				@created_utc datetime2 = null output
			as
			set @id = 7;
			set @created_utc = '2026-01-02T03:04:05';
			return 3;
			""",
			cancellationToken);

		await ExecuteAsync(
			"""
			create procedure dbo.CountPosts
				@count int = null output,
				@total decimal(19,4) = null output
			as
			set @count = 3;
			set @total = 12.5;
			select 3;
			""",
			cancellationToken);

		await ExecuteAsync(
			"""
			create procedure dbo.PagePosts
				@page int,
				@total int = null output,
				@pages int = null output
			as
			set @total = 42;
			set @pages = 5;
			select 1 as Id, N'One' as Title
			union all
			select 2, N'Two';
			""",
			cancellationToken);

		await ExecuteAsync(
			"""
			create procedure dbo.ArchivePosts
				@before datetime2
			as
			select 1 as Id, N'One' as Title;
			return 0;
			""",
			cancellationToken);

		await ExecuteAsync(
			"""
			create procedure dbo.ExportPosts
				@exported int output
			as
			set @exported = 2;
			select 1 as Id, N'One' as Title
			union all
			select 2, N'Two';
			""",
			cancellationToken);

		await ExecuteAsync(
			"""
			create procedure dbo.DeletePost
				@id int
			as
			return 1;
			""",
			cancellationToken);

		return new OutputParametersSqlServer();
	}

	public ValueTask DisposeAsync()
		=> new(ExecuteAsync(DropAll, CancellationToken.None));

	static string DropAll
		=> string.Concat(
			Names.Select(static name => $"drop procedure if exists dbo.{name}; "));

	static async Task ExecuteAsync(
		string sql,
		CancellationToken cancellationToken)
	{
		await using var connection = new SqlConnection(
			LittleCodeSqlServer.ConnectionString);
		await connection.OpenAsync(cancellationToken);
		await using var command = connection.CreateCommand();
		command.CommandText = sql;
		await command.ExecuteNonQueryAsync(cancellationToken);
	}
}
