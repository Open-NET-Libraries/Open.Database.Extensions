using Microsoft.Extensions.Logging;

namespace Samples.Unions;

#region unions_log
// Each log call is written once. OnFailure(log, Log.PostNotRead) hands over the logger and the method, so nothing is captured.
public static partial class Log
{
	[LoggerMessage(Level = LogLevel.Error, Message = "The post could not be read.")]
	public static partial void PostNotRead(ILogger log, Exception ex);

	[LoggerMessage(Level = LogLevel.Error, Message = "The post could not be published.")]
	public static partial void PostNotPublished(ILogger log, Exception ex);

	[LoggerMessage(Level = LogLevel.Error, Message = "The titles could not be read.")]
	public static partial void TitlesNotRead(ILogger log, Exception ex);

	[LoggerMessage(Level = LogLevel.Error, Message = "The drafts could not be read. This run is skipped.")]
	public static partial void DraftsNotRead(ILogger log, Exception ex);

	[LoggerMessage(Level = LogLevel.Information, Message = "There is no such post.")]
	public static partial void NoSuchPost(ILogger log);

	[LoggerMessage(Level = LogLevel.Information, Message = "{Count} drafts to process.")]
	public static partial void DraftsToProcess(ILogger log, int count);

	// A plain static method works the same way.
	public static void PostNotDeleted(ILogger log, Exception ex)
		=> log.LogError(ex, "The post could not be deleted.");

	public static void PostRead(ILogger log, Post _)
		=> log.LogInformation("The post was read.");

	public static void DraftsRead(ILogger log, List<Post> drafts)
		=> DraftsToProcess(log, drafts.Count);
}
#endregion
