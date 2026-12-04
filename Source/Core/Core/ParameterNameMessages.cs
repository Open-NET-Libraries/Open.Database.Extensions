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
	/// The words before the names a procedure declares, in the message of an
	/// argument that matches none of them.
	/// </summary>
	public const string ProcedureDeclares
		= "The procedure declares";

	/// <summary>
	/// The words before the names that a command or a query declares, when
	/// it is not said to be a procedure.
	/// </summary>
	public const string ItDeclares
		= "It declares";

	/// <summary>
	/// The words before the names that a command declares, by its type: a
	/// text command is not a procedure.
	/// </summary>
	/// <param name="type">The command's type.</param>
	/// <returns>The words.</returns>
	public static string DeclaresWords(CommandType type)
		=> type == CommandType.Text ? ItDeclares : ProcedureDeclares;

	/// <summary>
	/// The call that names a parameter, as the fix of a message writes it.
	/// </summary>
	public const string AddParamWithName
		= "AddParam(\"name\", value)";

	/// <summary>
	/// The names of a procedure's parameters are not known, so a collision is
	/// explained without them.
	/// </summary>
	public const string NotKnown
		= "The parameter names are not known, "
		+ "so each argument is used under its last member as written.";

	/// <summary>The fix of a collision between two parameters.</summary>
	public const string NameOneExplicitly
		= "Name one of them explicitly: " + AddParamWithName + ".";

	/// <summary>
	/// The fix of an argument that matches none of the parameters
	/// or more than one.
	/// </summary>
	public const string NameParameterExplicitly
		= "Name the parameter explicitly: " + AddParamWithName + ".";

	/// <summary>The compiler did not supply the text of an argument.</summary>
	public const string NotSupplied
		= "The compiler did not supply the argument's text "
		+ "(deriving a name needs C# 10 or newer). "
		+ "Pass the name explicitly: " + AddParamWithName + ".";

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
	/// The start of the message of two parameters that resolve to one name.
	/// </summary>
	public const string TwoParametersResolveTo
		= "Two parameters resolve to";

	/// <summary>
	/// A parameter name cannot be derived from an argument.
	/// </summary>
	/// <param name="expression">The text of the argument.</param>
	/// <returns>The message.</returns>
	public static string CannotDerive(string expression)
		=> $"Cannot derive a parameter name from {WrittenAsArgument(expression)}. "
		+ "Pass a variable or a chain of members such as filter.AuthorId, "
		+ $"or name the parameter: {AddParamWithName}.";

	/// <summary>
	/// Two parameters resolve to one name, in a message that does not say
	/// what the caller wrote for each.
	/// </summary>
	/// <param name="name">The name.</param>
	/// <returns>The first sentence of the message.</returns>
	public static string Collision(string name)
		=> $"{TwoParametersResolveTo} '{name}'.";

	/// <summary>
	/// Two parameters resolve to one name, saying what the caller wrote for each.
	/// </summary>
	/// <param name="name">The name.</param>
	/// <param name="first">What was written for the first parameter.</param>
	/// <param name="second">What was written for the second parameter.</param>
	/// <returns>The first sentence of the message.</returns>
	public static string Collision(string name, string first, string second)
		=> $"{TwoParametersResolveTo} '{name}': {first} and {second}.";

	/// <summary>
	/// Two parameters resolve to one name: the whole message, with what the
	/// owner declares or that the names are not known, and the fix.
	/// </summary>
	/// <param name="name">The name.</param>
	/// <param name="first">
	/// What was written for the first parameter, or <see langword="null"/>
	/// when the message does not say.
	/// </param>
	/// <param name="second">
	/// What was written for the second parameter, or <see langword="null"/>
	/// when the message does not say.
	/// </param>
	/// <param name="owner">What declares the names, as the message starts.</param>
	/// <param name="declared">
	/// The names the owner declares; empty when they are not known.
	/// </param>
	/// <returns>The message.</returns>
	public static string Collision(
		string name,
		string? first,
		string? second,
		string owner,
		ImmutableArray<string> declared)
		=> (first is not null && second is not null
			? Collision(name, first, second)
			: Collision(name))
		+ " "
		+ (declared.IsDefaultOrEmpty
			? NotKnown
			: $"{owner} declares: {string.Join(", ", declared)}.")
		+ " " + NameOneExplicitly;

	/// <summary>What was written for a parameter: an argument.</summary>
	/// <param name="expression">The text of the argument.</param>
	/// <returns>The description.</returns>
	public static string WrittenAsArgument(string expression)
		=> $"the argument '{expression}'";

	/// <summary>
	/// What was written for a parameter: a member of an object passed to
	/// AddParams.
	/// </summary>
	/// <param name="member">The member.</param>
	/// <returns>The description.</returns>
	public static string WrittenAsMember(string member)
		=> $"the member '{member}' of the AddParams object";

	/// <summary>What was written for a parameter: a name.</summary>
	/// <param name="name">The name.</param>
	/// <returns>The description.</returns>
	public static string WrittenAsName(string name)
		=> $"the name '{name}' you passed";

	/// <summary>The subject of a message about an argument.</summary>
	/// <param name="expression">The text of the argument.</param>
	/// <returns>The subject.</returns>
	public static string TheArgument(string expression)
		=> $"The argument '{expression}'";

	/// <summary>
	/// The fix of a member that fits more than one parameter,
	/// when it can carry its own name.
	/// </summary>
	/// <param name="subject">The member.</param>
	/// <returns>The fix.</returns>
	public static string NameWithColumn(string subject)
		=> "Name its parameter exactly with [Column(\"name\")] on "
		+ $"{subject}.";

	/// <summary>An argument fits more than one parameter.</summary>
	/// <param name="subject">What was written, as the message starts.</param>
	/// <param name="first">The first parameter it fits.</param>
	/// <param name="second">The second parameter it fits.</param>
	/// <param name="procedure">The procedure or the command text.</param>
	/// <param name="candidate">The candidate name that fits both.</param>
	/// <param name="tier">How the candidate fits them.</param>
	/// <param name="declares">The words before the declared names.</param>
	/// <param name="declared">The parameters the owner declares.</param>
	/// <param name="fix">What to do.</param>
	/// <returns>The message.</returns>
	public static string Ambiguous(
		string subject,
		string first,
		string second,
		string procedure,
		string candidate,
		string tier,
		string declares,
		string declared,
		string fix)
		=> $"{subject} matches both '{first}' and '{second}' of '{procedure}'. "
		+ $"Its candidate name '{candidate}' fits each of them {tier}. "
		+ $"{declares}: {declared}. {fix}";

	/// <summary>An argument fits none of the parameters.</summary>
	/// <param name="expression">The text of the argument.</param>
	/// <param name="owner">The command text or the procedure.</param>
	/// <param name="tried">The candidate names that were tried.</param>
	/// <param name="declares">The words before the declared names.</param>
	/// <param name="declared">The parameters the owner declares.</param>
	/// <returns>The message.</returns>
	public static string NoMatch(
		string expression,
		string owner,
		string tried,
		string declares,
		string declared)
		=> $"{TheArgument(expression)} matches none of the parameters "
		+ $"of '{owner}' (tried {tried}). "
		+ $"{declares}: {declared}. {NameParameterExplicitly}";
}
