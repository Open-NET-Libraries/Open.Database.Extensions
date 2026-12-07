namespace Open.Database.Extensions;

public static partial class DbResultExtensions
{
	// ---- Per item, on a DbTry of a list or an array ----

	/// <summary>
	/// Maps each item of a list result.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="map">Maps an item.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbTry<List<U>> Select<T, U>(
		this DbTry<List<T>> result,
		Func<T, U> map)
	{
		Need(map, nameof(map));
		return new DbTry<List<U>>(DbResultOps.Select(result.Core, map));
	}

	/// <summary>
	/// Keeps the items that pass the test of a list result.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="test">Tests an item.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbTry<List<T>> Where<T>(
		this DbTry<List<T>> result,
		Func<T, bool> test)
	{
		Need(test, nameof(test));
		return new DbTry<List<T>>(DbResultOps.Where(result.Core, test));
	}

	/// <summary>
	/// Maps each item of an array result.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="map">Maps an item.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbTry<U[]> Select<T, U>(
		this DbTry<T[]> result,
		Func<T, U> map)
	{
		Need(map, nameof(map));
		return new DbTry<U[]>(DbResultOps.Select(result.Core, map));
	}

	/// <summary>
	/// Keeps the items that pass the test of an array result.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="test">Tests an item.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbTry<T[]> Where<T>(
		this DbTry<T[]> result,
		Func<T, bool> test)
	{
		Need(test, nameof(test));
		return new DbTry<T[]>(DbResultOps.Where(result.Core, test));
	}

	/// <summary>
	/// Maps each item of a list result, one at a time, in order.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="map">Maps an item.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<List<U>>> SelectAsync<T, U>(
		this DbTry<List<T>> result,
		Func<T, ValueTask<U>> map)
	{
		Need(map, nameof(map));
		return DbResultOps.SelectAsync<DbTry<List<U>>, T, U>(result.Core, map);
	}

	/// <summary>
	/// Keeps the items that pass the test of a list result, one at a time, in order.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="test">Tests an item.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<List<T>>> WhereAsync<T>(
		this DbTry<List<T>> result,
		Func<T, ValueTask<bool>> test)
	{
		Need(test, nameof(test));
		return DbResultOps.WhereAsync<DbTry<List<T>>, T>(result.Core, test);
	}

	/// <summary>
	/// Maps each item of an array result, one at a time, in order.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="map">Maps an item.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<U[]>> SelectAsync<T, U>(
		this DbTry<T[]> result,
		Func<T, ValueTask<U>> map)
	{
		Need(map, nameof(map));
		return DbResultOps.SelectAsync<DbTry<U[]>, T, U>(result.Core, map);
	}

	/// <summary>
	/// Keeps the items that pass the test of an array result, one at a time, in order.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="test">Tests an item.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T[]>> WhereAsync<T>(
		this DbTry<T[]> result,
		Func<T, ValueTask<bool>> test)
	{
		Need(test, nameof(test));
		return DbResultOps.WhereAsync<DbTry<T[]>, T>(result.Core, test);
	}
}
