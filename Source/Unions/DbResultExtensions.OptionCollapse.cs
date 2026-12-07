namespace Open.Database.Extensions;

public static partial class DbResultExtensions
{
	// ---- A DbOption to its value ----

	/// <summary>
	/// Collapses the result to its value, or <see langword="default"/> for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <returns>The value.</returns>
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static T? OrDefault<T>(
		this DbOption<T> result)
		=> DbResultOps.OrDefault(DbResultOps.Assigned<DbOption<T>, T>(result.Core));

	/// <summary>
	/// Collapses a result of a value type to a nullable one: <see langword="null"/> for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <returns>The value.</returns>
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static T? OrNull<T>(
		this DbOption<T> result)
		where T : struct
		=> DbResultOps.OrNull(DbResultOps.Assigned<DbOption<T>, T>(result.Core));

	/// <summary>
	/// Collapses the result to its value, or the fallback for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="fallback">The value for no row.</param>
	/// <returns>The value.</returns>
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static T Or<T>(
		this DbOption<T> result,
		T fallback)
		=> DbResultOps.Or(DbResultOps.Assigned<DbOption<T>, T>(result.Core), fallback);

	/// <summary>
	/// Collapses the result to its value, or what the function returns for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="fallback">Makes the value for no row.</param>
	/// <returns>The value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static T Or<T>(
		this DbOption<T> result,
		Func<T> fallback)
	{
		Need(fallback, nameof(fallback));
		return DbResultOps.Or(DbResultOps.Assigned<DbOption<T>, T>(result.Core), fallback);
	}

	/// <summary>
	/// Collapses the result to its value. No row is thrown as an <see cref="InvalidOperationException"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <returns>The value.</returns>
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static T OrThrow<T>(
		this DbOption<T> result)
		=> DbResultOps.OrThrow(DbResultOps.Assigned<DbOption<T>, T>(result.Core));

	/// <summary>
	/// Collapses the result to its value, and throws your own exception for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="none">Makes the exception to throw for no row.</param>
	/// <returns>The value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static T OrThrow<T>(
		this DbOption<T> result,
		Func<Exception> none)
	{
		Need(none, nameof(none));
		return DbResultOps.OrThrow(DbResultOps.Assigned<DbOption<T>, T>(result.Core), none);
	}

	/// <summary>
	/// Collapses the result to its value, and throws your own exception, made from a state, for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="none">Makes the exception to throw for no row.</param>
	/// <returns>The value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static T OrThrow<T, TState>(
		this DbOption<T> result,
		TState state,
		Func<TState, Exception> none)
	{
		Need(none, nameof(none));
		return DbResultOps.OrThrow(DbResultOps.Assigned<DbOption<T>, T>(result.Core), state, none);
	}

	/// <summary>
	/// Collapses the result to one value, with a handler for each of the two cases.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TResult">The type the handlers return.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="value">Handles the value.</param>
	/// <param name="none">Handles no row.</param>
	/// <returns>The value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static TResult Match<T, TResult>(
		this DbOption<T> result,
		Func<T, TResult> value,
		Func<TResult> none)
	{
		Need(value, nameof(value));
		Need(none, nameof(none));
		HandlerResult<TResult>.Check();
		return DbResultOps.Match(DbResultOps.Assigned<DbOption<T>, T>(result.Core), value, none);
	}
}
