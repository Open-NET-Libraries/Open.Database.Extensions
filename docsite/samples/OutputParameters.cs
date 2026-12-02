using System.ComponentModel.DataAnnotations.Schema;
using System.Data;
using Open.Database.Extensions;

namespace Samples;

// Compile-only: this needs a SQL Server, so Program.cs never calls it.
public static class OutputParameters
{
	static readonly SqlConnectionFactory Blog = new(@"Server=(localdb)\MSSQLLocalDB;Database=Blog;Integrated Security=true");

	#region sql_server_output_model
	// The procedure declares @id and @created_utc as OUTPUT and ends with a RETURN code.
	// ReturnValue reads the return code; every other member is an output parameter.
	public record AddPostResult(int Id, DateTime CreatedUtc, int ReturnValue);

	public static async Task<AddPostResult> Model(
		string title,
		CancellationToken cancellationToken)
	{
		AddPostResult created = await Blog
			.StoredProcedure("[dbo].[AddPost]")
			.AddParam(title)
			.ExecuteOutputAsync<AddPostResult>(cancellationToken);

		return created;
	}
	#endregion

	public static async Task<int> Named(
		string title,
		CancellationToken cancellationToken)
	{
		#region sql_server_output_named
		// One output parameter, read by its name.
		int id = await Blog
			.StoredProcedure("[dbo].[AddPost]")
			.AddParam(title)
			.ExecuteOutputAsync<int>("id", cancellationToken);

		// One decimal output needs its precision and scale.
		decimal total = await Blog
			.StoredProcedure("[dbo].[CountPosts]")
			.ExecuteOutputAsync<decimal>("total", 19, 4, cancellationToken);

		// The same, returning null when the procedure sets the output to NULL.
		decimal? maybe = await Blog
			.StoredProcedure("[dbo].[CountPosts]")
			.ExecuteOutputDecimalAsync("total", 19, 4, cancellationToken);
		#endregion

		_ = total;
		_ = maybe;

		return id;
	}

	#region sql_server_output_decimal
	// A decimal output needs its precision and scale: decimal(19,4).
	public record Totals(
		int Count,
		[property: Column(TypeName = "decimal(19,4)")] decimal Total);

	public static async Task<Totals> Decimals(
		CancellationToken cancellationToken)
	{
		Totals totals = await Blog
			.StoredProcedure("[dbo].[CountPosts]")
			.ExecuteOutputAsync<Totals>(cancellationToken);

		return totals;
	}
	#endregion

	#region sql_server_output_capture_list
	public record PostRow(int Id, string Title);

	public record PostPage(List<PostRow> Rows, int Total);

	// A page of posts, and the total the procedure sets as an OUTPUT.
	public static async Task<PostPage> Page(
		int page,
		CancellationToken cancellationToken)
	{
		List<PostRow> rows = await Blog
			.StoredProcedure("[dbo].[PagePosts]")
			.AddParam(page)
			.Map<PostRow>()
			.CaptureOutput<int>("total", out DbCapture<int> total)
			.ToListAsync(cancellationToken);

		// Filled by the time the terminal's task completes: await it after.
		return new PostPage(rows, await total);
	}
	#endregion

	#region sql_server_output_capture_return
	public static async Task<List<PostRow>> Archive(
		DateTime before,
		CancellationToken cancellationToken)
	{
		// On the command: the query Map makes runs it, and fills it.
		List<PostRow> archived = await Blog
			.StoredProcedure("[dbo].[ArchivePosts]")
			.AddParam(before)
			.CaptureReturn(out DbCapture<int> status)
			.Map<PostRow>()
			.ToListAsync(cancellationToken);

		int code = await status;
		if (code != 0)
		{
			throw new InvalidOperationException(
				$"ArchivePosts returned {code}.");
		}

		return archived;
	}
	#endregion

	#region sql_server_output_capture_stream
	public static async Task<int> Export(
		TextWriter writer,
		CancellationToken cancellationToken)
	{
		IAsyncEnumerable<PostRow> rows = Blog
			.StoredProcedure("[dbo].[ExportPosts]")
			.Map<PostRow>()
			.CaptureOutput<int>("exported", out DbCapture<int> exported)
			.ToPooledStream(cancellationToken);

		await foreach (PostRow row in rows)
		{
			await writer.WriteLineAsync(
				row.Title.AsMemory(),
				cancellationToken);
		}

		// Complete once the loop has ended, a break included: await it
		// after the loop, never inside it.
		return await exported;
	}
	#endregion

	public static async Task<int> Raw(
		string title,
		CancellationToken cancellationToken)
	{
		#region sql_server_output_raw
		// To set a direction yourself, work on the raw command.
		int id = 0;
		int returned = 0;
		await Blog
			.StoredProcedure("[dbo].[AddPost]")
			.ExecuteAsync(async command =>
			{
				command.AddParameter("title", title);
				IDbDataParameter output = command.AddParameter(
					"id", null, DbType.Int32, ParameterDirection.Output);
				IDbDataParameter returnCode = command.AddReturnParameter();

				await command.ExecuteNonQueryAsync(cancellationToken);

				// Read the values after the command has run. A NULL output is DBNull,
				// which the cast throws on: cast only what the procedure always sets.
				id = (int)output.Value!;
				returned = (int)returnCode.Value!;
			});
		#endregion

		_ = returned;
		return id;
	}
}
