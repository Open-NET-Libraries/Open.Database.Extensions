namespace Open.Database.Extensions;

/// <summary>
/// The messages of the checks on a typed parameter. None holds a value the caller passed: only names, lengths and declared sizes.
/// </summary>
internal static class ParamTypeMessages
{

	/// <summary>A size below -1 was given.</summary>
	public const string SizeBelowMax
		= "A size below -1 is not a size. Give a positive size, -1 for max, or leave it out.";

	const string Characters = "characters";

	const string Bytes = "bytes";

	/// <summary>The call states a size and the value is longer.</summary>
	public static string LongerThanCallSize(string name, int length, int size, bool binary)
		=> $"The value for parameter '{name}' has {length} {Unit(binary)}, but this AddParam gives it the size {size}. "
		+ $"Send at most {size} {Unit(binary)}, or give the size the column or procedure parameter really has.";

	/// <summary>The definition states a size and the value is longer.</summary>
	public static string LongerThanDeclaredSize(string name, string owner, int length, int size, bool binary)
		=> $"The value for parameter '{name}' of '{owner}' has {length} {Unit(binary)}, but ParamType(\"{Unmarked(name)}\", ...) declares the size {size}. "
		+ $"Send at most {size} {Unit(binary)}, or change the size in ParamType to the one the column or procedure parameter really has.";

	/// <summary>The procedure declares a size, read just now, and the value is longer.</summary>
	public static string LongerThanProcedureSize(
		string name,
		string procedure,
		int length,
		int size,
		bool binary,
		string declaredAs,
		DbType type)
		=> $"The value for parameter '{name}' of '{procedure}' has {length} {Unit(binary)}, but the procedure declares it as {declaredAs} "
		+ $"(read from the database just now). Send at most {size} {Unit(binary)}, or widen the parameter in the procedure. "
		+ $"To send a different size, state it yourself: ParamType(\"{Unmarked(name)}\", DbType.{type}, size).";

	/// <summary>A <c>ParamType</c> name is not a marker of the command text.</summary>
	public static string NotInText(string name, ImmutableArray<string> declared)
		=> $"ParamType(\"{name}\", ...) names a parameter the command text does not declare. "
		+ $"It declares: {string.Join(", ", declared)}. Use one of those names.";

	/// <summary>A second type was declared for one name.</summary>
	public static string DeclaredTwice(string name)
		=> $"ParamType was already given a type for '{name}' on this definition. Declare each parameter's type once.";

	/// <summary>A <c>ParamType</c> name is not a parameter of the procedure.</summary>
	public static string NotInProcedure(string name, string procedure, ImmutableArray<string> declared)
		=> $"ParamType(\"{name}\", ...) on '{procedure}' names a parameter the procedure does not declare. "
		+ $"It declares: {string.Join(", ", declared)}. Use one of those names (a constant shared with AddParam avoids this).";

	/// <summary>A provider's type has no <see cref="DbType"/> and the command's parameter is not the provider's.</summary>
	public static string NoDbType(
		string name,
		string owner,
		string type,
		string provider,
		Type parameterType,
		Type connectionType)
		=> $"Parameter '{name}' of '{owner}' was given {type}, a {provider} type with no System.Data.DbType equivalent, "
		+ $"but the command creates {parameterType}. Run this query on a {connectionType.Name} that is not wrapped, "
		+ $"or set the type with ParamType(\"{Unmarked(name)}\", parameter => ...) on the definition in place of {type}.";

	// The name as ParamType takes it in code, without the marker.
	static string Unmarked(string name)
		=> DbQueryBinding.Bare(name).ToString();

	static string Unit(bool binary)
		=> binary ? Bytes : Characters;
}
