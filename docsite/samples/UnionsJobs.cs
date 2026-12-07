using System.Data.Common;
using Microsoft.Extensions.Logging;
using Open.Database.Extensions;

namespace Samples.Unions;

// A background job or worker: the drafts to process. Each method adds the drafts it read to processed.
public static class DraftJobs
{
	// A message with an argument is defined once, so the call allocates nothing while the level is off.
	static readonly Action<ILogger, int, Exception?> DraftsFound
		= LoggerMessage.Define<int>(LogLevel.Information, default, "{Count} drafts to process.");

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
			.OnFailure(log, static (log, ex) => log.LogError(ex, "The drafts could not be read. This run is skipped.")) switch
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
		DbResult<List<Post>> drafts = await posts.Drafts()
			.Try().ToListAsync(ct)
			.Catch((DbException ex) => []);
		#endregion

		return drafts;
	}

	public static async Task TryEarlyReturnAsync(PostCommands posts, ILogger<PostCommands> log, List<Post> processed, CancellationToken ct)
	{
		#region unions_job_try_early_return
		DbResult<List<Post>> read = await posts.Drafts()
			.Try().ToListAsync(ct)
			.ThenDo(log, static (log, drafts) => DraftsFound(log, drafts.Count, null))
			.OnFailure(log, static (log, ex) => log.LogError(ex, "The drafts could not be read. This run is skipped."));
		if (!read.TryGetValue(out List<Post>? drafts))
		{
			return;
		}
		#endregion

		processed.AddRange(drafts);
	}
}
