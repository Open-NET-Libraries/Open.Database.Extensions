namespace Open.Database.Extensions.Tests;

/// <summary>
/// The reasons a test suppresses an analyzer finding in source, each written
/// once.
/// </summary>
[ExcludeFromCodeCoverage]
internal static class SuppressionReasons
{

	/// <summary>
	/// A lambda that discards the result of a call that throws, passed to
	/// Assert.Throws.
	/// </summary>
	public const string DiscardLambda
		= "A block body keeps the lambda an Action: an expression body is a "
		+ "Func<Task>, and xUnit rejects Assert.Throws with async code.";
}
