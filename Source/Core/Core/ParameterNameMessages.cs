namespace Open.Database.Extensions;

/// <summary>
/// The messages of the checks on a parameter's name: one text for each fact,
/// used by every place that makes the check.
/// </summary>
internal static class ParameterNameMessages
{
	/// <summary>A parameter's name is empty or white space.</summary>
	public const string Blank
		= "Parameter names cannot be empty or white space. "
		+ "Pass the name of a parameter of the command.";

	/// <summary>A parameter other than a return parameter has no name.</summary>
	public const string NullOnlyForReturn
		= "Parameter names can only be null for a return parameter.";
}
