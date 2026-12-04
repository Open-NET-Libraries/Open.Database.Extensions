namespace Open.Database.Extensions;

/// <summary>
/// The analyzer rules that the code suppresses: one text for each rule,
/// used by every place that suppresses it.
/// </summary>
internal static class AnalyzerIds
{

	/// <summary>
	/// Roslynator: an exception type does not implement the standard constructors.
	/// </summary>
	public const string RCS1194
		= "RCS1194:Implement exception constructors";

	/// <summary>
	/// Roslynator: a method with a name that ends in Async is not asynchronous.
	/// </summary>
	public const string RCS1047
		= "RCS1047:Non-asynchronous method name should not end with 'Async'";

	/// <summary>
	/// Roslynator: a method returns a task without async and await.
	/// </summary>
	public const string RCS1229
		= "RCS1229:Use async/await when necessary";

	/// <summary>
	/// Roslynator: a static member of a generic type does not use the type
	/// parameter.
	/// </summary>
	public const string RCS1158
		= "RCS1158:Static member in generic type should use a type parameter";

	/// <summary>
	/// Design: a parameter of the type CancellationToken is not the last.
	/// </summary>
	public const string CA1068
		= "CA1068:CancellationToken parameters must come last";

	/// <summary>Design: an exception type is not public.</summary>
	public const string CA1064
		= "CA1064:Exceptions should be public";

	/// <summary>
	/// Design: an exception type does not implement the standard constructors.
	/// </summary>
	public const string CA1032
		= "CA1032:Implement standard exception constructors";

	/// <summary>
	/// Usage: an argument exception names a parameter that is not one of the
	/// method.
	/// </summary>
	public const string CA2208
		= "CA2208:Instantiate argument exceptions correctly";
}
