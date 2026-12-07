using System.Data.Common;
using System.Diagnostics;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Routing;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using Open.Database.Extensions;

namespace Samples.Unions;

// The minimal API endpoints of the Unions article: the same endpoints written
// today and with .Try(). UnionsChecks runs them on a test server.
public static class PostEndpoints
{
	/// <summary>The endpoints as they are written without the Unions package.</summary>
	public static void MapToday(this IEndpointRouteBuilder app)
	{
		#region unions_post_today
		app.MapGet("/posts/{id:int}",
			async Task<Results<Ok<Post>, NotFound, ProblemHttpResult>> (int id, PostCommands posts, ILogger<PostCommands> log, CancellationToken ct) =>
			{
				try
				{
					Post? post = await posts.ById(id).SingleOrDefaultAsync(ct);
					return post is null ? TypedResults.NotFound() : TypedResults.Ok(post);
				}
				catch (DbException ex)
				{
					log.LogError(ex, "The post could not be read.");
					return TypedResults.Problem("The post could not be read. Try again.", statusCode: 500);
				}
			});
		#endregion

		#region unions_delete_today
		app.MapDelete("/posts/{id:int}",
			async Task<Results<NoContent, NotFound, ProblemHttpResult>> (int id, PostCommands posts, ILogger<PostCommands> log, CancellationToken ct) =>
			{
				try
				{
					int rows = await posts.Delete(id).ExecuteNonQueryAsync(ct);
					return rows > 0 ? TypedResults.NoContent() : TypedResults.NotFound();
				}
				catch (DbException ex)
				{
					log.LogError(ex, "The post could not be deleted.");
					return TypedResults.Problem("The post could not be deleted. Try again.", statusCode: 500);
				}
			});
		#endregion
	}

	/// <summary>The endpoints written with .Try(): a plain <c>switch</c>, one arm for each case.</summary>
	public static void MapTry(this IEndpointRouteBuilder app)
	{
		#region unions_post_switch
		app.MapGet("/switch/posts/{id:int}",
			async Task<IResult> (int id, PostCommands posts, CancellationToken ct)
				=> await posts.ById(id)
					.Try().SingleAsync(ct) switch
					{
						Post post => Results.Ok(post),
						None => Results.NotFound(),
						Exception => Results.Problem(),
					});
		#endregion

		#region unions_post_try
		app.MapGet("/posts/{id:int}",
			async Task<Results<Ok<Post>, NotFound, ProblemHttpResult>> (int id, PostCommands posts, ILogger<PostCommands> log, CancellationToken ct)
				=> await posts.ById(id)
					.Try().SingleAsync(ct)
					.OnFailure(log, static (log, ex) => log.LogError(ex, "The post could not be read.")) switch
					{
						Post post => TypedResults.Ok(post),
						None => TypedResults.NotFound(),
						Exception => TypedResults.Problem("The post could not be read. Try again.", statusCode: 500),
					});
		#endregion

		#region unions_post_match
		app.MapGet("/match/posts/{id:int}",
			async Task<Results<Ok<Post>, NotFound>> (int id, PostCommands posts, CancellationToken ct)
				=> await posts.ById(id)
					.Try().SingleAsync(ct)
					.Match<Post, Results<Ok<Post>, NotFound>>(
						static post => TypedResults.Ok(post),
						static () => TypedResults.NotFound()));
		#endregion

		#region unions_delete_try
		app.MapDelete("/posts/{id:int}",
			async Task<Results<NoContent, NotFound, ProblemHttpResult>> (int id, PostCommands posts, ILogger<PostCommands> log, CancellationToken ct)
				=> await posts.Delete(id)
					.Try().ExecuteNonQueryAsync(ct)
					.OnlyIf(static rows => rows > 0)
					.OnFailure(log, static (log, ex) => log.LogError(ex, "The post could not be deleted.")) switch
					{
						int => TypedResults.NoContent(),
						None => TypedResults.NotFound(),
						Exception => TypedResults.Problem("The post could not be deleted. Try again.", statusCode: 500),
					});
		#endregion

		#region unions_add_try
		app.MapPost("/posts",
			async Task<Results<Created, Conflict, ProblemHttpResult>> (Post post, PostCommands posts, ILogger<PostCommands> log, CancellationToken ct) =>
			{
				return await posts.Add(post)
					.Try().ExecuteNonQueryAsync(ct) switch
					{
						int => TypedResults.Created($"/posts/{post.Id}"),
						None => throw new UnreachableException("A non-query has no no-row case."),
						SqliteException { SqliteErrorCode: 19 } => TypedResults.Conflict(),
						Exception ex => Unexpected(log, ex),
					};

				// Local to the endpoint: only the unexpected failure is logged.
				static ProblemHttpResult Unexpected(ILogger log, Exception ex)
				{
					log.LogError(ex, "The post could not be saved.");
					return TypedResults.Problem("The post could not be saved. Try again.", statusCode: 500);
				}
			});
		#endregion

		// A result that is returned and not switched on is a mistake: the JSON guard makes it a 500.
		app.MapGet("/direct/posts/{id:int}",
			async (int id, PostCommands posts, CancellationToken ct)
				=> await posts.ById(id)
					.Try().SingleAsync(ct));
	}
}
