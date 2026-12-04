namespace Open.Database.Extensions;

/// <summary>
/// The messages of the checks on a command's text: one text for each fact,
/// used by every place that makes the check.
/// </summary>
internal static class CommandTextMessages
{
	/// <summary>A command's text is empty or white space.</summary>
	public const string Blank
		= "The command cannot be empty or white space. "
		+ "Pass the SQL text or the name of the stored procedure.";

	/// <summary>A command's text is empty or white space, in the check that names the argument.</summary>
	public const string EmptyOrWhiteSpace
		= "Command is empty or whitespace.";
}
