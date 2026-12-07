using System.Data.Common;
using System.Diagnostics;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.Extensions.Logging;
using Open.Database.Extensions;

namespace Samples.Unions;

// An output parameter needs SQL Server, so these two methods are compiled and not run: the samples
// run on SQLite, which has no output parameters. They are what a call to a stored procedure looks like.
public sealed class PublishCommands(SqlConnectionFactory connectionFactory)
{
	// publish_post sets its @revision output.
	static readonly OutputDbNonQuery<int> PublishQuery
		= DbNonQuery.Procedure("publish_post")
			.Output<int>("revision");

	public BoundCall<OutputKind<int>> Publish(int id)
		=> PublishQuery
			.Using(connectionFactory)
			.AddParam(id);
}

public static class PublishEndpoints
{
	public static async Task<Results<Ok<int>, ProblemHttpResult>> TodayAsync(int id, PublishCommands posts, ILogger<PublishCommands> log, CancellationToken ct)
	{
		#region unions_publish_today
		int revision;
		try
		{
			revision = await posts.Publish(id).ExecuteOutputAsync(ct);
		}
		catch (DbException ex)
		{
			log.LogError(ex, "The post could not be published.");
			return TypedResults.Problem(statusCode: 500);
		}

		return TypedResults.Ok(revision);
		#endregion
	}

	public static async Task<Results<Ok<int>, ProblemHttpResult>> TryAsync(int id, PublishCommands posts, ILogger<PublishCommands> log, CancellationToken ct)
		#region unions_publish_try
		=> await posts.Publish(id)
			.Try().ExecuteOutputAsync(ct)
			.OnFailure(log, static (log, ex) => log.LogError(ex, "The post could not be published."))
			.Match<int, Results<Ok<int>, ProblemHttpResult>>(
				static revision => TypedResults.Ok(revision),
				static () => throw new UnreachableException("An output call has no no-row case."),
				static _ => TypedResults.Problem(statusCode: 500));
		#endregion
}
