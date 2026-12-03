using System.ComponentModel.DataAnnotations.Schema;
using System.Data;
using Open.Database.Extensions;

namespace Samples;

// The SQL Server procedures these samples call are created in tempdb by
// OutputParametersSqlServer, and Program.cs runs the samples against them
// when LocalDB is available, pointing Blog at them through ConnectionVariable.
public static class OutputParameters
{
	public const string ConnectionVariable = "SAMPLES_BLOG_CONNECTION";

	// An empty variable counts as none.
	static readonly SqlConnectionFactory Blog = new(
		Environment.GetEnvironmentVariable(ConnectionVariable) is { } connection
			&& !string.IsNullOrWhiteSpace(connection)
			? connection
			: @"Server=(localdb)\MSSQLLocalDB;Database=Blog;Integrated Security=true");

	#region sql_server_output_def_model
	// The procedure declares @id and @created_utc as OUTPUT and ends with a RETURN code.
	// ReturnValue reads the return code; every other member is an output parameter.
	public record AddPostResult(int Id, DateTime CreatedUtc, int ReturnValue);

	// Declared once. The model is checked here, not on the first call.
	static readonly OutputDbNonQuery<AddPostResult> AddPost
		= DbNonQuery.Procedure("[dbo].[AddPost]")
			.Output<AddPostResult>();

	public static async Task<AddPostResult> Model(
		string title,
		CancellationToken cancellationToken)
	{
		AddPostResult created = await AddPost.Using(Blog)
			.AddParam(title)
			.ExecuteOutputAsync(cancellationToken);

		return created;
	}
	#endregion

	// The same call ad hoc: nothing declared, the command built where it runs.
	#region sql_server_output_model
	public static async Task<AddPostResult> ModelAdHoc(
		string title,
		CancellationToken cancellationToken)
	{
		AddPostResult created = await Blog.StoredProcedure("[dbo].[AddPost]")
			.AddParam(title)
			.ExecuteOutputAsync<AddPostResult>(cancellationToken);

		return created;
	}
	#endregion

	#region sql_server_output_def_named
	// One output parameter, read by its name. A name finds its parameter as
	// AddParam's does, so "total" finds @total and "postId" finds @post_id.
	static readonly OutputDbNonQuery<int> AddPostId
		= DbNonQuery.Procedure("[dbo].[AddPost]")
			.Output<int>("id");

	// One decimal output needs its precision and scale; OutputDecimal gives
	// a decimal? for a procedure that can set the output to NULL.
	static readonly OutputDbNonQuery<decimal> PostsTotal
		= DbNonQuery.Procedure("[dbo].[CountPosts]")
			.Output<decimal>("total", 19, 4);

	static readonly OutputDbNonQuery<decimal?> MaybePostsTotal
		= DbNonQuery.Procedure("[dbo].[CountPosts]")
			.OutputDecimal("total", 19, 4);

	public static async Task<(int Id, decimal Total, decimal? Maybe)> Named(
		string title,
		CancellationToken cancellationToken)
	{
		int id = await AddPostId.Using(Blog)
			.AddParam(title)
			.ExecuteOutputAsync(cancellationToken);

		decimal total = await PostsTotal.Using(Blog)
			.ExecuteOutputAsync(cancellationToken);

		decimal? maybe = await MaybePostsTotal.Using(Blog)
			.ExecuteOutputAsync(cancellationToken);

		return (id, total, maybe);
	}
	#endregion

	public static async Task<(int Id, decimal Total, decimal? Maybe)> NamedAdHoc(
		string title,
		CancellationToken cancellationToken)
	{
		#region sql_server_output_named
		// One output parameter, read by its name.
		int id = await Blog.StoredProcedure("[dbo].[AddPost]")
			.AddParam(title)
			.ExecuteOutputAsync<int>("id", cancellationToken);

		// One decimal output needs its precision and scale.
		decimal total = await Blog.StoredProcedure("[dbo].[CountPosts]")
			.ExecuteOutputAsync<decimal>("total", 19, 4, cancellationToken);

		// The same, returning null when the procedure sets the output to NULL.
		decimal? maybe = await Blog.StoredProcedure("[dbo].[CountPosts]")
			.ExecuteOutputDecimalAsync("total", 19, 4, cancellationToken);
		#endregion

		return (id, total, maybe);
	}

	#region sql_server_output_decimal
	// A decimal output needs its precision and scale: decimal(19,4).
	public record Totals(
		int Count,
		[property: Column(TypeName = "decimal(19,4)")] decimal Total);

	static readonly OutputDbNonQuery<Totals> CountPosts
		= DbNonQuery.Procedure("[dbo].[CountPosts]")
			.Output<Totals>();

	public static async Task<Totals> Decimals(
		CancellationToken cancellationToken)
	{
		Totals totals = await CountPosts.Using(Blog)
			.ExecuteOutputAsync(cancellationToken);

		return totals;
	}
	#endregion

	#region sql_server_output_def_typed
	public readonly record struct NewPost(string Title);

	// Typed values and outputs, in either order: Output<AddPostResult>()
	// then Params<NewPost>() declares the same definition.
	static readonly OutputDbNonQuery<NewPost, AddPostResult> AddTypedPost
		= DbNonQuery.Procedure("[dbo].[AddPost]")
			.Params<NewPost>()
			.Output<AddPostResult>();

	public static async Task<AddPostResult> Typed(
		string title,
		CancellationToken cancellationToken)
	{
		AddPostResult created = await AddTypedPost.Using(Blog)
			.AddParams(new NewPost(title))
			.ExecuteOutputAsync(cancellationToken);

		return created;
	}
	#endregion

	#region sql_server_output_def_return
	// A stored procedure's RETURN code, read as the call's result.
	static readonly DbNonQuery DeletePost
		= DbNonQuery.Procedure("[dbo].[DeletePost]");

	public static async Task<int> Delete(
		int id,
		CancellationToken cancellationToken)
	{
		int code = await DeletePost.Using(Blog)
			.AddParam(id)
			.ExecuteReturnAsync<int>(cancellationToken);

		return code;
	}
	#endregion

	#region sql_server_output_def_capture_list
	public record PostRow(int Id, string Title);

	public record PostPage(List<PostRow> Rows, int Total);

	// A page of posts, and the total the procedure sets as an OUTPUT.
	static readonly MappedDbQuery<PostRow> PagePosts
		= DbQuery.Procedure("[dbo].[PagePosts]")
			.Map<PostRow>();

	public static async Task<PostPage> Page(
		int page,
		CancellationToken cancellationToken)
	{
		// The capture is per call: after Using and the parameters, never on
		// the stored definition.
		List<PostRow> rows = await PagePosts.Using(Blog)
			.AddParam(page)
			.CaptureOutput(out DbCapture<int> total)
			.ToListAsync(cancellationToken);

		// Filled by the time the terminal's task completes: await it after.
		return new PostPage(rows, await total);
	}
	#endregion

	#region sql_server_output_capture_list
	public static async Task<PostPage> PageAdHoc(
		int page,
		CancellationToken cancellationToken)
	{
		List<PostRow> rows = await Blog.StoredProcedure("[dbo].[PagePosts]")
			.AddParam(page)
			.Map<PostRow>()
			.CaptureOutput(out DbCapture<int> total)
			.ToListAsync(cancellationToken);

		return new PostPage(rows, await total);
	}
	#endregion

	#region sql_server_output_def_capture_model
	// Several outputs in one capture: a model, read as ExecuteOutputAsync reads
	// it. Its members name the parameters, so the variable's name is not used.
	public record PageInfo(int Total, int Pages);

	public static async Task<(List<PostRow> Rows, PageInfo Info)> PageWithInfo(
		int page,
		CancellationToken cancellationToken)
	{
		List<PostRow> rows = await PagePosts.Using(Blog)
			.AddParam(page)
			.CaptureOutput(out DbCapture<PageInfo> info)
			.ToListAsync(cancellationToken);

		return (rows, await info);
	}
	#endregion

	#region sql_server_output_def_capture_return
	static readonly MappedDbQuery<PostRow> ArchivePosts
		= DbQuery.Procedure("[dbo].[ArchivePosts]")
			.Map<PostRow>();

	public static async Task<List<PostRow>> Archive(
		DateTime before,
		CancellationToken cancellationToken)
	{
		// The return code is read beside the rows.
		List<PostRow> archived = await ArchivePosts.Using(Blog)
			.AddParam(before)
			.CaptureReturn(out DbCapture<int> status)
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

	#region sql_server_output_capture_return
	public static async Task<List<PostRow>> ArchiveAdHoc(
		DateTime before,
		CancellationToken cancellationToken)
	{
		// On the command: the capture is filled when the Map query finishes.
		List<PostRow> archived = await Blog.StoredProcedure("[dbo].[ArchivePosts]")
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

	#region sql_server_output_def_capture_write
	// A write returns its rows affected, and the outputs beside them.
	static readonly DbNonQuery InsertPost
		= DbNonQuery.Procedure("[dbo].[AddPost]");

	// A scalar returns its value, and the outputs beside it.
	static readonly ScalarDbQuery<int> PostCount
		= DbQuery.Procedure("[dbo].[CountPosts]")
			.Scalar<int>();

	public static async Task<(int Rows, int Id)> Insert(
		string title,
		CancellationToken cancellationToken)
	{
		int rows = await InsertPost.Using(Blog)
			.AddParam(title)
			.CaptureOutput(out DbCapture<int> id)
			.ExecuteNonQueryAsync(cancellationToken);

		return (rows, await id);
	}

	public static async Task<(int Count, decimal Total)> Count(
		CancellationToken cancellationToken)
	{
		int count = await PostCount.Using(Blog)
			.CaptureOutput(out DbCapture<decimal> total, 19, 4)
			.ExecuteScalarAsync(cancellationToken);

		return (count, await total);
	}
	#endregion

	#region sql_server_output_def_capture_stream
	static readonly MappedDbQuery<PostRow> ExportPosts
		= DbQuery.Procedure("[dbo].[ExportPosts]")
			.Map<PostRow>();

	public static async Task<int> Export(
		TextWriter writer,
		CancellationToken cancellationToken)
	{
		IAsyncEnumerable<PostRow> rows = ExportPosts.Using(Blog)
			.CaptureOutput(out DbCapture<int> exported)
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

	#region sql_server_output_capture_stream
	public static async Task<int> ExportAdHoc(
		TextWriter writer,
		CancellationToken cancellationToken)
	{
		IAsyncEnumerable<PostRow> rows = Blog.StoredProcedure("[dbo].[ExportPosts]")
			.Map<PostRow>()
			.CaptureOutput(out DbCapture<int> exported)
			.ToPooledStream(cancellationToken);

		await foreach (PostRow row in rows)
		{
			await writer.WriteLineAsync(
				row.Title.AsMemory(),
				cancellationToken);
		}

		return await exported;
	}
	#endregion

	#region sql_server_output_def_names
	// A capture is named after its variable: out DbCapture<int> total finds
	// @total, by the same four tiers as AddParam, so totalCount finds
	// @total_count too.
	public sealed class PagePager
	{
		// A field: the last identifier, _total, finds @total (underscores are ignored).
		// It holds one call's capture, so use the pager for one call at a time.
		DbCapture<int> _total;

		public async Task<int> PageAsync(
			int page,
			CancellationToken cancellationToken)
		{
			await PagePosts.Using(Blog)
				.AddParam(page)
				.CaptureOutput(out this._total)
				.ToListAsync(cancellationToken);

			return await this._total;
		}
	}

	public static async Task<int> Names(
		int page,
		CancellationToken cancellationToken)
	{
		// A local declared in the call: the usual form.
		await PagePosts.Using(Blog)
			.AddParam(page)
			.CaptureOutput(out DbCapture<int> total)
			.ToListAsync(cancellationToken);
		int first = await total;

		// A local that exists already.
		await PagePosts.Using(Blog)
			.AddParam(page)
			.CaptureOutput(out total)
			.ToListAsync(cancellationToken);
		int second = await total;

		// A name passed last, when the variable's name differs.
		await PagePosts.Using(Blog)
			.AddParam(page)
			.CaptureOutput(out DbCapture<int> count, "total")
			.ToListAsync(cancellationToken);

		// Refused, naming the fix: a discard (out _), an element access
		// (out totals[0]) or a null name derives no name; pass it last,
		// CaptureOutput(out DbCapture<int> x, "total"). A model (above) never
		// needs one: its members name the parameters.
		return first + second + await count;
	}
	#endregion

	public static async Task<(int Id, int ReturnCode)> Raw(
		string title,
		CancellationToken cancellationToken)
	{
		#region sql_server_output_raw
		// To set a direction yourself, work on the raw command.
		int id = 0;
		int returned = 0;
		await Blog.StoredProcedure("[dbo].[AddPost]")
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

		return (id, returned);
		#endregion
	}
}
