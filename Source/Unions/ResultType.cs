namespace Open.Database.Extensions;

/// <summary>
/// Refuses a value type that a <see cref="DbResult{T}"/> could not tell from its other cases: <see cref="object"/>, <see cref="None"/> and an exception type.
/// </summary>
/// <typeparam name="T">The type of the value the result would hold.</typeparam>
// A static read-only field of a generic class is a constant to the optimizing JIT, so the check costs nothing once it is compiled.
static class ResultType<T>
{
	static readonly string? Problem
		= typeof(T) == typeof(object)
		|| typeof(T) == typeof(None)
		|| typeof(Exception).IsAssignableFrom(typeof(T))
			? $"A DbResult<{typeof(T).Name}> cannot tell a value from no row or a failure."
			: null;

	/// <summary>
	/// Throws when <typeparamref name="T"/> cannot be the value of a result.
	/// </summary>
	/// <param name="fix">What to do instead, which follows the first sentence of the message.</param>
	/// <exception cref="NotSupportedException"><typeparamref name="T"/> is <see cref="object"/>, <see cref="None"/> or an exception type.</exception>
	public static void Check(string fix)
	{
		if (Problem is not null)
		{
			throw new NotSupportedException($"{Problem} {fix}");
		}
	}
}
