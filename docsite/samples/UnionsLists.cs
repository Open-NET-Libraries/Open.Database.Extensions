using System.Data.Common;
using Microsoft.Extensions.Logging;
using Open.Database.Extensions;

namespace Samples.Unions;

// List processing, and a scalar that can be NULL or have no row.
public static class Lists
{
	public static async Task<string[]> TitlesTodayAsync(PostCommands posts, ILogger<PostCommands> log, int authorId, CancellationToken ct)
	{
		#region unions_titles_today
		string[] titles;
		try
		{
			List<Post> list = await posts.ByAuthor(authorId).ToListAsync(ct);
			titles = list.Where(static post => post.IsPublished).Select(static post => post.Title).ToArray();
		}
		catch (DbException ex)
		{
			log.LogError(ex, "The titles could not be read.");
			titles = [];
		}
		#endregion

		return titles;
	}

	public static async Task<List<string>> TitlesTryAsync(PostCommands posts, ILogger<PostCommands> log, int authorId, CancellationToken ct)
	{
		#region unions_titles_try
		// No row and any failure become an empty list; cancellation still throws.
		List<string> titles = await posts.ByAuthor(authorId)
			.Try().ToListAsync(ct)
			.Where(static post => post.IsPublished)
			.Select(static post => post.Title)
			.OnFailure(log, static (log, ex) => log.LogError(ex, "The titles could not be read.")) switch
		{
			List<string> list => list,
			None or Exception => [],
		};
		#endregion

		return titles;
	}
}

public static class Scalars
{
	public static async Task<string> CommentsTodayAsync(PostCommands posts, int id, CancellationToken ct)
	{
		#region unions_comments_today
		// NULL and no row are both null.
		int? count = await posts.CommentCount(id).ExecuteScalarAsync(ct);
		string text = count is int n ? $"{n} comments" : "No statistics yet.";
		#endregion

		return text;
	}

	public static async Task<string> CommentsTryAsync(PostCommands posts, int id, CancellationToken ct)
	{
		#region unions_comments_try
		// Three different answers: a count, a found NULL, and no row.
		string text = await posts.CommentCount(id)
			.Try().ExecuteScalarAsync(ct)
			.Match(
				static n => n is int count ? $"{count} comments" : "Statistics without a count.", // found NULL
				static () => "No statistics yet."); // two handlers: a failure is thrown
		#endregion

		return text;
	}

	public static async Task<string> SlugTryAsync(PostCommands posts, int id, CancellationToken ct)
	{
		#region unions_slug_try
		// A text column that can be NULL: declare it nullable and give the found NULL its own arm.
		string text = await posts.SlugOf(id)
			.Try().ExecuteScalarAsync(ct) switch
		{
			string slug => slug,
			null => "No slug yet.", // found NULL
			None => "No such post.",
			Exception => "The slug could not be read.",
		};
		#endregion

		return text;
	}
}
