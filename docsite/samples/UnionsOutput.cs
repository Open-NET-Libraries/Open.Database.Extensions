using System.Data.Common;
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

// The return code of a stored procedure, read as the call's result.
public sealed class DeleteCommands(SqlConnectionFactory connectionFactory)
{
	static readonly DbNonQuery DeleteQuery
		= DbNonQuery.Procedure("delete_post");

	public BoundCall<NonQueryKind> Delete(int id)
		=> DeleteQuery
			.Using(connectionFactory)
			.AddParam(id);
}

public static class DeleteEndpoints
{
	public static async Task<Results<NoContent, NotFound, ProblemHttpResult>> TryAsync(int id, DeleteCommands posts, ILogger<DeleteCommands> log, CancellationToken ct)
		#region unions_delete_return
		=> await posts.Delete(id)
			.Try().ExecuteReturnAsync<int>(ct)
			.OnFailure(log, Log.PostNotDeleted) switch
			{
				0 => TypedResults.NoContent(),
				1 => TypedResults.NotFound(),
				int or Exception => TypedResults.Problem(statusCode: 500),
			};
		#endregion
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
			.OnFailure(log, Log.PostNotPublished) switch
			{
				int revision => TypedResults.Ok(revision),
				Exception => TypedResults.Problem(statusCode: 500),
			};
		#endregion
}
