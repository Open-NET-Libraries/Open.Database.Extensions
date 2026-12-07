namespace Open.Database.Extensions;

public static partial class DbResultExtensions
{
	// ---- On a DbResult: the steps that give another result type, and the OrElse that leaves no "no row" ----

	/// <summary>
	/// Continues from the value with a step that gives a <see cref="DbTry{T}"/>. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Gets the next result from the value.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbResult<U> Then<T, U>(
		this DbResult<T> result,
		Func<T, DbTry<U>> next)
	{
		Need(next, nameof(next));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenNext<T, DbTry<U>, U>(result, next);
	}

	/// <summary>
	/// Continues from the value with a step that gives a <see cref="DbOption{T}"/>. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Gets the next result from the value.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbResult<U> Then<T, U>(
		this DbResult<T> result,
		Func<T, DbOption<U>> next)
	{
		Need(next, nameof(next));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenNext<T, DbOption<U>, U>(result, next);
	}

	/// <summary>
	/// Continues from the value with an async step that gives a <see cref="DbTry{T}"/>. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Starts the next step from the value; it is awaited.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbResult<U>> Then<T, U>(
		this DbResult<T> result,
		Func<T, ValueTask<DbTry<U>>> next)
	{
		Need(next, nameof(next));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenNextAsync<DbResult<U>, T, DbTry<U>, U>(result, next);
	}

	/// <summary>
	/// Continues from the value with an async step that gives a <see cref="DbOption{T}"/>. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Starts the next step from the value; it is awaited.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbResult<U>> Then<T, U>(
		this DbResult<T> result,
		Func<T, ValueTask<DbOption<U>>> next)
	{
		Need(next, nameof(next));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenNextAsync<DbResult<U>, T, DbOption<U>, U>(result, next);
	}

	/// <summary>
	/// Continues from <see cref="None"/> with a value, which leaves a <see cref="DbTry{T}"/>: there is no "no row" any more.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Makes the value for no row.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbTry<T> OrElse<T>(
		this DbResult<T> result,
		Func<T> next)
	{
		Need(next, nameof(next));
		return new DbTry<T>(DbResultOps.OrElseValue(result, next));
	}

	/// <summary>
	/// Continues from <see cref="None"/> with a step that gives a <see cref="DbTry{T}"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Gets the other result.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbTry<T> OrElse<T>(
		this DbResult<T> result,
		Func<DbTry<T>> next)
	{
		Need(next, nameof(next));
		return new DbTry<T>(DbResultOps.OrElseNone<T, DbTry<T>>(result, next));
	}
}
