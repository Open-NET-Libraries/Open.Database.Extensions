namespace Open.Database.Extensions;

public static partial class DbResultExtensions
{
	// ---- Side effects and the test of a DbOption ----

	/// <summary>
	/// Runs a side effect on the value, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbOption<T> OnSuccess<T>(
		this DbOption<T> result,
		Action<T> action)
	{
		Need(action, nameof(action));
		return new DbOption<T>(DbResultOps.OnSuccessLeaving(result.Core, action));
	}

	/// <summary>
	/// Runs a side effect on the value, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbOption<T> OnSuccess<T, TState>(
		this DbOption<T> result,
		TState state,
		Action<TState, T> action)
	{
		Need(action, nameof(action));
		return new DbOption<T>(DbResultOps.OnSuccessLeaving(result.Core, state, action));
	}

	/// <summary>
	/// Runs an async side effect on the value, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OnSuccess<T>(
		this DbOption<T> result,
		Func<T, ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnSuccessLeavingAsync<DbOption<T>, T>(result.Core, action);
	}

	/// <summary>
	/// Runs an async side effect on the value, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OnSuccess<T, TState>(
		this DbOption<T> result,
		TState state,
		Func<TState, T, ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnSuccessLeavingAsync<DbOption<T>, T, TState>(result.Core, state, action);
	}

	/// <summary>
	/// Runs a side effect when there is no row, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbOption<T> OnNone<T>(
		this DbOption<T> result,
		Action action)
	{
		Need(action, nameof(action));
		return new DbOption<T>(DbResultOps.OnNoneLeaving(result.Core, action));
	}

	/// <summary>
	/// Runs a side effect when there is no row, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbOption<T> OnNone<T, TState>(
		this DbOption<T> result,
		TState state,
		Action<TState> action)
	{
		Need(action, nameof(action));
		return new DbOption<T>(DbResultOps.OnNoneLeaving(result.Core, state, action));
	}

	/// <summary>
	/// Runs an async side effect when there is no row, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OnNone<T>(
		this DbOption<T> result,
		Func<ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnNoneLeavingAsync<DbOption<T>, T>(result.Core, action);
	}

	/// <summary>
	/// Runs an async side effect when there is no row, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OnNone<T, TState>(
		this DbOption<T> result,
		TState state,
		Func<TState, ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnNoneLeavingAsync<DbOption<T>, T, TState>(result.Core, state, action);
	}

	/// <summary>
	/// Keeps the value only when it passes the test: otherwise the result is <see cref="None"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="test">Tests the value.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbOption<T> OnlyIf<T>(
		this DbOption<T> result,
		Func<T, bool> test)
	{
		Need(test, nameof(test));
		return new DbOption<T>(DbResultOps.OnlyIfLeaving(result.Core, test));
	}
}
