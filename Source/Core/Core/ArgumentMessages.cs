namespace Open.Database.Extensions;

/// <summary>
/// The messages of the checks on an argument's range: one text for each fact,
/// used by every place that makes the check.
/// </summary>
internal static class ArgumentMessages
{

	/// <summary>A count or an index is below zero.</summary>
	public const string NotNegative
		= "Cannot be negative. Pass zero or more.";
}
