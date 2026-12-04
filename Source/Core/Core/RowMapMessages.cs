namespace Open.Database.Extensions;

/// <summary>
/// The messages of the checks on a row map and on the type it builds:
/// one text for each fact, used by every place that makes the check.
/// </summary>
internal static class RowMapMessages
{

	/// <summary>
	/// What a type is when it is an interface,
	/// in the message of a type that cannot be created.
	/// </summary>
	public const string Interface
		= "an interface";

	/// <summary>
	/// What a type is when it is an abstract class,
	/// in the message of a type that cannot be created.
	/// </summary>
	public const string AbstractClass
		= "an abstract class";

	/// <summary>A mapping pair has no property name.</summary>
	public const string NoPropertyName
		= "A mapping has no property name. "
		+ "Give each pair the name of a property, or remove the pair.";

	/// <summary>
	/// A property is mapped to an empty column name.
	/// </summary>
	/// <param name="property">The property's name.</param>
	/// <returns>The message.</returns>
	public static string EmptyColumn(string property)
		=> $"The property '{property}' is mapped to an empty column name. "
		+ "Use null to ignore it.";

	/// <summary>
	/// The type is a single value, so it is a column, not a row model.
	/// </summary>
	/// <param name="name">The type's name.</param>
	/// <returns>The message.</returns>
	public static string Single(string name)
		=> $"'{name}' is a single value, not a row model. "
		+ "On a command use Map<T>(), which reads the first column; "
		+ "else ExecuteScalar<T>().";

	/// <summary>The type cannot be created at all.</summary>
	/// <param name="name">The type's name.</param>
	/// <param name="kind">What the type is.</param>
	/// <returns>The message.</returns>
	public static string NotConcrete(string name, string kind)
		=> $"'{name}' cannot be mapped: it is {kind}. "
		+ "Map to a class or struct, or use Map(selector).";

	/// <summary>
	/// The type is a dictionary or a dynamic object,
	/// which has no properties to set.
	/// </summary>
	/// <param name="name">The type's name.</param>
	/// <returns>The message.</returns>
	public static string DictionaryOrDynamic(string name)
		=> $"'{name}' cannot be mapped: "
		+ "it is a dictionary or a dynamic object, "
		+ "which has no properties to set from the columns. "
		+ "Map to a class or record, "
		+ "use AsDictionaryRows() for the values with their column names, "
		+ "or use Map(selector).";

	/// <summary>The type has no public constructor.</summary>
	/// <param name="name">The type's name.</param>
	/// <returns>The message.</returns>
	public static string NoConstructor(string name)
		=> $"'{name}' cannot be mapped: it has no public constructor. "
		+ "Give it a public constructor, or use Map(selector).";

	/// <summary>
	/// The type has more than one public constructor
	/// and none without parameters.
	/// </summary>
	/// <param name="name">The type's name.</param>
	/// <param name="count">The number of public constructors.</param>
	/// <param name="signatures">
	/// The signatures, joined as the message lists them.
	/// </param>
	/// <returns>The message.</returns>
	public static string Ambiguous(string name, int count, string signatures)
		=> $"'{name}' cannot be mapped: "
		+ $"it has {count} public constructors, {signatures}, "
		+ "and none without parameters. "
		+ "Make one of them non-public, or use Map(selector).";

	/// <summary>
	/// A parameter of the type's constructor is passed by reference
	/// or is a pointer.
	/// </summary>
	/// <param name="name">The type's name.</param>
	/// <param name="parameter">The parameter's name.</param>
	/// <returns>The message.</returns>
	public static string ByReference(string name, string? parameter)
		=> $"'{name}' cannot be mapped: "
		+ $"its constructor parameter '{parameter}' "
		+ "is passed by reference or is a pointer. "
		+ "Use Map(selector).";

	/// <summary>
	/// A required public field cannot be set, because fields are not mapped.
	/// </summary>
	/// <param name="name">The type's name.</param>
	/// <param name="field">The field's name.</param>
	/// <returns>The message.</returns>
	public static string RequiredField(string name, string field)
		=> $"'{name}' cannot be mapped: "
		+ $"its required field '{field}' cannot be set. "
		+ "Make it a property.";
}
