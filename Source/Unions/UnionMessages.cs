namespace Open.Database.Extensions;

/// <summary>
/// The texts of the exceptions of this package, one constant for each, with what to do in every one.
/// </summary>
static class UnionMessages
{
	public const string NeverAssigned
		= "This DbResult was never assigned. Return a value, new None(), or an exception.";

	public const string FailureNeedsException
		= "A failed result needs its exception. Pass the exception, or new None() for no row.";

	public const string NoRow
		= "The query returned no row. Use OrDefault or Or to accept that, or Match to handle it.";

	public const string Json
		= "A DbResult cannot be written as JSON. Switch on it, or collapse it (OrDefault, Or, OrThrow, Match), before returning it.";

	public const string Canceled
		= "The call was canceled by its cancellation token.";

	public const string DefaultCommand
		= "This TryCommand was not made by .Try(); a default value cannot be used. Call .Try() on the command.";

	public const string DefaultQuery
		= "This query is a default value; it was not created by Map<T>(). Create the query with Map<T>(), then call .Try() on it.";

	public const string DelegateHint
		= "Pass the delegate the operator runs.";

	public const string ScalarWithCapture
		= "A scalar call with a capture cannot run after .Try(): the capture would not be filled. Remove .Try(), or remove the capture and declare the output with Output<TOut>().";

	public const string TryFix
		= "Use the value's own type (for example Scalar<int?>() where it was Scalar<object>()), or run the call without .Try().";

	public const string ReturnFix
		= "Ask for the return code's own type (for example int).";

	public const string ThenFix
		= "Return the value's own type from the delegate.";

	public static ArgumentNullException Missing(string name)
		=> new(name, $"The {name} is missing. {DelegateHint}");

	public static ArgumentNullException MissingValue(string name, string what)
		=> new(name, $"The {name} is missing. Pass {what}.");
}
