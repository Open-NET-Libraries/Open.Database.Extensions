using System.Data.Common;
using Microsoft.Extensions.Logging;
using Open.Database.Extensions;

namespace Samples.Unions;

// A background job or worker: the drafts to process. Each method adds the drafts it read to processed.
public static class DraftJobs
{
	public static async Task TodayAsync(PostCommands posts, ILogger<PostCommands> log, List<Post> processed, CancellationToken ct)
	{
		#region unions_job_today
		List<Post> drafts;
		try
		{
			drafts = await posts.Drafts().ToListAsync(ct);
		}
		catch (DbException ex)
		{
			log.LogError(ex, "The drafts could not be read. This run is skipped.");
			return;
		}
		#endregion

		processed.AddRange(drafts);
	}

	public static async Task TryAsync(PostCommands posts, ILogger<PostCommands> log, List<Post> processed, CancellationToken ct)
	{
		#region unions_job_try
		List<Post> drafts = await posts.Drafts()
			.Try().ToListAsync(ct)
			.OnFailure(log, Log.DraftsNotRead) switch
			{
				List<Post> list => list,
				None or Exception => [],
			};
		#endregion

		processed.AddRange(drafts);
	}

	public static async Task<DbResult<List<Post>>> TryCatchTypedAsync(PostCommands posts, CancellationToken ct)
	{
		#region unions_catch_typed
		// A DbException becomes an empty list. A failure of another type stays a failure, and so does no row.
		DbResult<List<Post>> result = await posts.Drafts()
			.Try().ToListAsync(ct)
			.Catch((DbException ex) => []);
		#endregion

		return result;
	}

	public static async Task TryEarlyReturnAsync(PostCommands posts, ILogger<PostCommands> log, List<Post> processed, CancellationToken ct)
	{
		#region unions_job_try_early_return
		DbResult<List<Post>> result = await posts.Drafts()
			.Try().ToListAsync(ct)
			.OnSuccess(log, Log.DraftsRead)
			.OnFailure(log, Log.DraftsNotRead);
		if (result is not List<Post> drafts)
		{
			return;
		}
		#endregion

		processed.AddRange(drafts);
	}
}
