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

	/// <summary>
	/// The names of a procedure's parameters are not known, so a collision is
	/// explained without them.
	/// </summary>
	public const string NotKnown
		= "The parameter names are not known, "
		+ "so each argument is used under its last member as written.";

	/// <summary>The fix of a collision between two parameters.</summary>
	public const string NameOneExplicitly
		= "Name one of them explicitly: AddParam(\"name\", value).";

	/// <summary>The compiler did not supply the text of an argument.</summary>
	public const string NotSupplied
		= "The compiler did not supply the argument's text "
		+ "(deriving a name needs C# 10 or newer). "
		+ "Pass the name explicitly: AddParam(\"name\", value).";

	/// <summary>A tier of the name match: the names are the same.</summary>
	public const string TierExactly
		= "exactly";

	/// <summary>
	/// A tier of the name match: the names are the same ignoring case.
	/// </summary>
	public const string TierIgnoringCase
		= "ignoring case";

	/// <summary>
	/// A tier of the name match: the names are the same ignoring case and
	/// underscores.
	/// </summary>
	public const string TierIgnoringCaseAndUnderscores
		= "ignoring case and underscores";

	/// <summary>
	/// A tier of the name match: the names are the same ignoring case and
	/// underscores, once a common prefix is removed.
	/// </summary>
	public const string TierWithoutPrefix
		= "ignoring case and underscores once one parameter prefix "
		+ "(p_, in_, i_, prm_, par_, v_ or a lone p) "
		+ "is removed from the real name";

	/// <summary>
	/// A parameter name cannot be derived from an expression.
	/// </summary>
	/// <param name="expression">The text of the expression.</param>
	/// <returns>The message.</returns>
	public static string CannotDerive(string expression)
		=> $"Cannot derive a parameter name from the expression "
		+ $"'{expression}'.";
}
