namespace Open.Database.Extensions;

/// <summary>
/// The reasons the code gives for a suppression that more than one place
/// makes: one text for each reason.
/// </summary>
internal static class SuppressionJustifications
{

	/// <summary>An overload that takes the token before the other arguments.</summary>
	public const string OverloadForEasierConsumption
		= "Overload for easier consumption.";

	/// <summary>An exception type that only the row readers create.</summary>
	public const string InternalRowWrapper
		= "Internal wrapper: only the row readers create it.";
}
