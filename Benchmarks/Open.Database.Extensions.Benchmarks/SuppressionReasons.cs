namespace Open.Database.Extensions.Benchmarks;

/// <summary>
/// The reasons a benchmark suppresses an analyzer finding in source, each
/// written once.
/// </summary>
static class SuppressionReasons
{

	/// <summary>
	/// A benchmark that disposes its reader with a plain using, because the
	/// published numbers measure that call.
	/// </summary>
	public const string SyncDispose
		= "The synchronous dispose of the reader is part of what this benchmark "
		+ "measures; await using would change the published numbers.";
}
