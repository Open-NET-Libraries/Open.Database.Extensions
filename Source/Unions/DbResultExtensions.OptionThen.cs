namespace Open.Database.Extensions;

public static partial class DbResultExtensions
{
	// ---- Then on a DbOption ----

	/// <summary>
	/// Maps the value to another value.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="map">Maps the value.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbOption<U> Then<T, U>(
		this DbOption<T> result,
		Func<T, U> map)
	{
		Need(map, nameof(map));
		ResultType<U>.CheckThen();
		return new DbOption<U>(DbResultOps.ThenMapLeaving(result.Core, map));
	}

	/// <summary>
	/// Continues from the value with an async step that gives another value.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="map">Starts the step from the value; it is awaited.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<U>> Then<T, U>(
		this DbOption<T> result,
		Func<T, ValueTask<U>> map)
	{
		Need(map, nameof(map));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenMapLeavingAsync<DbOption<U>, T, U>(result.Core, map);
	}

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
		this DbOption<T> result,
		Func<T, DbTry<U>> next)
	{
		Need(next, nameof(next));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenNext<T, DbTry<U>, U>(result.Core, next);
	}

	/// <summary>
	/// Continues from the value with a step that gives a <see cref="DbResult{T}"/>. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Gets the next result from the value.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbResult<U> Then<T, U>(
		this DbOption<T> result,
		Func<T, DbResult<U>> next)
	{
		Need(next, nameof(next));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenNext<T, DbResult<U>, U>(result.Core, next);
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
	public static DbOption<U> Then<T, U>(
		this DbOption<T> result,
		Func<T, DbOption<U>> next)
	{
		Need(next, nameof(next));
		ResultType<U>.CheckThen();
		return new DbOption<U>(DbResultOps.ThenNextLeaving<T, DbOption<U>, U>(result.Core, next));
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
		this DbOption<T> result,
		Func<T, ValueTask<DbTry<U>>> next)
	{
		Need(next, nameof(next));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenNextAsync<DbResult<U>, T, DbTry<U>, U>(result.Core, next);
	}

	/// <summary>
	/// Continues from the value with an async step that gives a <see cref="DbResult{T}"/>. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Starts the next step from the value; it is awaited.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbResult<U>> Then<T, U>(
		this DbOption<T> result,
		Func<T, ValueTask<DbResult<U>>> next)
	{
		Need(next, nameof(next));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenNextAsync<DbResult<U>, T, DbResult<U>, U>(result.Core, next);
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
	public static ValueTask<DbOption<U>> Then<T, U>(
		this DbOption<T> result,
		Func<T, ValueTask<DbOption<U>>> next)
	{
		Need(next, nameof(next));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenNextLeavingAsync<DbOption<U>, T, U>(result.Core, next);
	}
}
