using System.Data.Common;
using Microsoft.Extensions.Logging;
using Open.Database.Extensions;

namespace Samples.Unions;

// A pipeline across queries, and a second query when the first finds nothing.
public static class Pipelines
{
	public static async Task<string?> BylineTodayAsync(PostCommands posts, AuthorCommands authors, int id, CancellationToken ct)
	{
		#region unions_byline_today
		string? byline = null;
		Post? post = await posts.ById(id).SingleOrDefaultAsync(ct);
		if (post is not null)
		{
			Author? author = await authors.ById(post.AuthorId).SingleOrDefaultAsync(ct);
			if (author is not null)
			{
				byline = $"{post.Title}, by {author.Name}";
			}
		}
		#endregion

		return byline;
	}

	public static async Task<string?> BylineTryAsync(PostCommands posts, AuthorCommands authors, int id, CancellationToken ct)
	{
		#region unions_byline_try
		string? byline = await posts.ById(id)
			.Try().SingleAsync(ct)
			.Then(post => authors.ById(post.AuthorId)
				.Try().SingleAsync(ct)
				.Then(author => $"{post.Title}, by {author.Name}"))
			.OrDefault(); // not found: null; failed: the exception is thrown here
		#endregion

		return byline;
	}

	public static async Task<Post?> BySlugTodayAsync(PostCommands posts, string slug, CancellationToken ct)
	{
		#region unions_slug_today
		Post? post = await posts.BySlug(slug).SingleOrDefaultAsync(ct);
		post ??= await posts.ByFormerSlug(slug).SingleOrDefaultAsync(ct);
		#endregion

		return post;
	}

	public static async Task<DbResult<Post>> BySlugTryAsync(PostCommands posts, string slug, CancellationToken ct)
	{
		#region unions_slug_try
		DbResult<Post> post = await posts.BySlug(slug)
			.Try().SingleAsync(ct)
			.OrElse(() => posts.ByFormerSlug(slug)
				.Try().SingleAsync(ct));
		#endregion

		return post;
	}

	public static async Task<DbResult<Post>> FailureOrElseAsync(PostCommands posts, int id, CancellationToken ct)
	{
		#region unions_failure_orelse
		// A database error is replaced by one that names the post; any other failure stays the failure it was.
		DbResult<Post> post = await posts.ById(id)
			.Try().SingleAsync(ct)
			.OrElse(ex => ex is DbException ? new InvalidOperationException($"Post {id} could not be read.", ex) : ex);
		#endregion

		return post;
	}

	public static async Task<Post> OrThrowNoRowAsync(PostCommands posts, int id, CancellationToken ct)
	{
		#region unions_orthrow_norow
		Post post = await posts.ById(id)
			.Try().SingleAsync(ct)
			.OrThrow(id, static id => new KeyNotFoundException($"No post {id}."));
		#endregion

		return post;
	}

	public static async Task<DbResult<Post>> SideEffectsAsync(PostCommands posts, ILogger<PostCommands> log, int id, CancellationToken ct)
	{
		#region unions_side_effects
		DbResult<Post> post = await posts.ById(id)
			.Try().SingleAsync(ct)
			.ThenDo(log, static (log, _) => log.LogInformation("The post was read."))
			.OnNone(log, static log => log.LogInformation("There is no such post."))
			.OnFailure(log, static (log, ex) => log.LogError(ex, "The post could not be read."));
		#endregion

		return post;
	}
}
