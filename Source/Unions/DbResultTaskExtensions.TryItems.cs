using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

public static partial class DbResultTaskExtensions
{
	// ---- Per item, on the task of a DbTry of a list or an array ----

	/// <summary>
	/// Maps each item of a list result.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="map">Maps an item.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<List<U>>> Select<T, U>(
		this ValueTask<DbTry<List<T>>> task,
		Func<T, U> map)
	{
		DbResultExtensions.Need(map, nameof(map));

		return task.IsCompletedSuccessfully
			? new(new DbTry<List<U>>(DbResultOps.Select(task.Result.Core, map)))
			: SelectAwaited(task, map);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<List<U>>> SelectAwaited<T, U>(
		ValueTask<DbTry<List<T>>> task,
		Func<T, U> map)
		=> new(DbResultOps.Select(await DbResultOps.Settled(task).ConfigureAwait(false), map));

	/// <summary>
	/// Keeps the items that pass the test of a list result.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="test">Tests an item.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<List<T>>> Where<T>(
		this ValueTask<DbTry<List<T>>> task,
		Func<T, bool> test)
	{
		DbResultExtensions.Need(test, nameof(test));

		return task.IsCompletedSuccessfully
			? new(new DbTry<List<T>>(DbResultOps.Where(task.Result.Core, test)))
			: WhereAwaited(task, test);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<List<T>>> WhereAwaited<T>(
		ValueTask<DbTry<List<T>>> task,
		Func<T, bool> test)
		=> new(DbResultOps.Where(await DbResultOps.Settled(task).ConfigureAwait(false), test));

	/// <summary>
	/// Maps each item of an array result.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="map">Maps an item.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<U[]>> Select<T, U>(
		this ValueTask<DbTry<T[]>> task,
		Func<T, U> map)
	{
		DbResultExtensions.Need(map, nameof(map));

		return task.IsCompletedSuccessfully
			? new(new DbTry<U[]>(DbResultOps.Select(task.Result.Core, map)))
			: SelectAwaited(task, map);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<U[]>> SelectAwaited<T, U>(
		ValueTask<DbTry<T[]>> task,
		Func<T, U> map)
		=> new(DbResultOps.Select(await DbResultOps.Settled(task).ConfigureAwait(false), map));

	/// <summary>
	/// Keeps the items that pass the test of an array result.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="test">Tests an item.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T[]>> Where<T>(
		this ValueTask<DbTry<T[]>> task,
		Func<T, bool> test)
	{
		DbResultExtensions.Need(test, nameof(test));

		return task.IsCompletedSuccessfully
			? new(new DbTry<T[]>(DbResultOps.Where(task.Result.Core, test)))
			: WhereAwaited(task, test);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T[]>> WhereAwaited<T>(
		ValueTask<DbTry<T[]>> task,
		Func<T, bool> test)
		=> new(DbResultOps.Where(await DbResultOps.Settled(task).ConfigureAwait(false), test));

	/// <summary>
	/// Maps each item of a list result, one at a time, in order.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="map">Maps an item.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<List<U>>> SelectAsync<T, U>(
		this ValueTask<DbTry<List<T>>> task,
		Func<T, ValueTask<U>> map)
	{
		DbResultExtensions.Need(map, nameof(map));

		return task.IsCompletedSuccessfully
			? DbResultOps.SelectAsync<DbTry<List<U>>, T, U>(task.Result.Core, map)
			: SelectAwaited(task, map);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<List<U>>> SelectAwaited<T, U>(
		ValueTask<DbTry<List<T>>> task,
		Func<T, ValueTask<U>> map)
		=> await DbResultOps.SelectAsync<DbTry<List<U>>, T, U>(await DbResultOps.Settled(task).ConfigureAwait(false), map)
			.ConfigureAwait(false);

	/// <summary>
	/// Keeps the items that pass the test of a list result, one at a time, in order.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="test">Tests an item.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<List<T>>> WhereAsync<T>(
		this ValueTask<DbTry<List<T>>> task,
		Func<T, ValueTask<bool>> test)
	{
		DbResultExtensions.Need(test, nameof(test));

		return task.IsCompletedSuccessfully
			? DbResultOps.WhereAsync<DbTry<List<T>>, T>(task.Result.Core, test)
			: WhereAwaited(task, test);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<List<T>>> WhereAwaited<T>(
		ValueTask<DbTry<List<T>>> task,
		Func<T, ValueTask<bool>> test)
		=> await DbResultOps.WhereAsync<DbTry<List<T>>, T>(await DbResultOps.Settled(task).ConfigureAwait(false), test)
			.ConfigureAwait(false);

	/// <summary>
	/// Maps each item of an array result, one at a time, in order.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="map">Maps an item.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<U[]>> SelectAsync<T, U>(
		this ValueTask<DbTry<T[]>> task,
		Func<T, ValueTask<U>> map)
	{
		DbResultExtensions.Need(map, nameof(map));

		return task.IsCompletedSuccessfully
			? DbResultOps.SelectAsync<DbTry<U[]>, T, U>(task.Result.Core, map)
			: SelectAwaited(task, map);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<U[]>> SelectAwaited<T, U>(
		ValueTask<DbTry<T[]>> task,
		Func<T, ValueTask<U>> map)
		=> await DbResultOps.SelectAsync<DbTry<U[]>, T, U>(await DbResultOps.Settled(task).ConfigureAwait(false), map)
			.ConfigureAwait(false);

	/// <summary>
	/// Keeps the items that pass the test of an array result, one at a time, in order.
	/// </summary>
	/// <typeparam name="T">The type of the items.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="test">Tests an item.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T[]>> WhereAsync<T>(
		this ValueTask<DbTry<T[]>> task,
		Func<T, ValueTask<bool>> test)
	{
		DbResultExtensions.Need(test, nameof(test));

		return task.IsCompletedSuccessfully
			? DbResultOps.WhereAsync<DbTry<T[]>, T>(task.Result.Core, test)
			: WhereAwaited(task, test);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T[]>> WhereAwaited<T>(
		ValueTask<DbTry<T[]>> task,
		Func<T, ValueTask<bool>> test)
		=> await DbResultOps.WhereAsync<DbTry<T[]>, T>(await DbResultOps.Settled(task).ConfigureAwait(false), test)
			.ConfigureAwait(false);
}
