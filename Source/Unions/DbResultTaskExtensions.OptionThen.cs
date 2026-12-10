using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

public static partial class DbResultTaskExtensions
{
	// ---- Then on the task of a DbOption ----

	/// <summary>
	/// Maps the value to another value.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="map">Maps the value.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<U>> Then<T, U>(
		this ValueTask<DbOption<T>> task,
		Func<T, U> map)
	{
		DbResultExtensions.Need(map, nameof(map));
		ResultType<U>.CheckThen();

		if (!task.IsCompletedSuccessfully)
		{
			return ThenAwaited(task, map);
		}

		try
		{
			return new(new DbOption<U>(DbResultOps.ThenMapLeaving(task.Result.Core, map)));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<U>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<U>> ThenAwaited<T, U>(
		ValueTask<DbOption<T>> task,
		Func<T, U> map)
		=> new(DbResultOps.ThenMapLeaving((await task.ConfigureAwait(false)).Core, map));

	/// <summary>
	/// Continues from the value with an async step that gives another value.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="map">Starts the step from the value; it is awaited.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<U>> Then<T, U>(
		this ValueTask<DbOption<T>> task,
		Func<T, ValueTask<U>> map)
	{
		DbResultExtensions.Need(map, nameof(map));
		ResultType<U>.CheckThen();

		if (!task.IsCompletedSuccessfully)
		{
			return ThenAwaited(task, map);
		}

		try
		{
			return DbResultOps.ThenMapLeavingAsync<DbOption<U>, T, U>(task.Result.Core, map);
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<U>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<U>> ThenAwaited<T, U>(
		ValueTask<DbOption<T>> task,
		Func<T, ValueTask<U>> map)
		=> await DbResultOps.ThenMapLeavingAsync<DbOption<U>, T, U>((await task.ConfigureAwait(false)).Core, map)
			.ConfigureAwait(false);

	/// <summary>
	/// Continues from the value with a step that gives a <see cref="DbTry{T}"/>. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Gets the next result from the value.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbResult<U>> Then<T, U>(
		this ValueTask<DbOption<T>> task,
		Func<T, DbTry<U>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? new(DbResultOps.ThenNext<T, DbTry<U>, U>(task.Result.Core, next))
			: ThenAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAwaited<T, U>(
		ValueTask<DbOption<T>> task,
		Func<T, DbTry<U>> next)
		=> DbResultOps.ThenNext<T, DbTry<U>, U>((await task.ConfigureAwait(false)).Core, next);

	/// <summary>
	/// Continues from the value with a step that gives a <see cref="DbResult{T}"/>. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Gets the next result from the value.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbResult<U>> Then<T, U>(
		this ValueTask<DbOption<T>> task,
		Func<T, DbResult<U>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? new(DbResultOps.ThenNext<T, DbResult<U>, U>(task.Result.Core, next))
			: ThenAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAwaited<T, U>(
		ValueTask<DbOption<T>> task,
		Func<T, DbResult<U>> next)
		=> DbResultOps.ThenNext<T, DbResult<U>, U>((await task.ConfigureAwait(false)).Core, next);

	/// <summary>
	/// Continues from the value with a step that gives a <see cref="DbOption{T}"/>. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Gets the next result from the value.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<U>> Then<T, U>(
		this ValueTask<DbOption<T>> task,
		Func<T, DbOption<U>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		if (!task.IsCompletedSuccessfully)
		{
			return ThenAwaited(task, next);
		}

		try
		{
			return new(new DbOption<U>(DbResultOps.ThenNextLeaving<T, DbOption<U>, U>(task.Result.Core, next)));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<U>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<U>> ThenAwaited<T, U>(
		ValueTask<DbOption<T>> task,
		Func<T, DbOption<U>> next)
		=> new(DbResultOps.ThenNextLeaving<T, DbOption<U>, U>((await task.ConfigureAwait(false)).Core, next));

	/// <summary>
	/// Continues from the value with an async step that gives a <see cref="DbTry{T}"/>. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Starts the next step from the value; it is awaited.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbResult<U>> Then<T, U>(
		this ValueTask<DbOption<T>> task,
		Func<T, ValueTask<DbTry<U>>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? DbResultOps.ThenNextAsync<DbResult<U>, T, DbTry<U>, U>(task.Result.Core, next)
			: ThenAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAwaited<T, U>(
		ValueTask<DbOption<T>> task,
		Func<T, ValueTask<DbTry<U>>> next)
		=> await DbResultOps.ThenNextAsync<DbResult<U>, T, DbTry<U>, U>((await task.ConfigureAwait(false)).Core, next)
			.ConfigureAwait(false);

	/// <summary>
	/// Continues from the value with an async step that gives a <see cref="DbResult{T}"/>. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Starts the next step from the value; it is awaited.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbResult<U>> Then<T, U>(
		this ValueTask<DbOption<T>> task,
		Func<T, ValueTask<DbResult<U>>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? DbResultOps.ThenNextAsync<DbResult<U>, T, DbResult<U>, U>(task.Result.Core, next)
			: ThenAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAwaited<T, U>(
		ValueTask<DbOption<T>> task,
		Func<T, ValueTask<DbResult<U>>> next)
		=> await DbResultOps.ThenNextAsync<DbResult<U>, T, DbResult<U>, U>((await task.ConfigureAwait(false)).Core, next)
			.ConfigureAwait(false);

	/// <summary>
	/// Continues from the value with an async step that gives a <see cref="DbOption{T}"/>. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Starts the next step from the value; it is awaited.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<U>> Then<T, U>(
		this ValueTask<DbOption<T>> task,
		Func<T, ValueTask<DbOption<U>>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		if (!task.IsCompletedSuccessfully)
		{
			return ThenAwaited(task, next);
		}

		try
		{
			return DbResultOps.ThenNextLeavingAsync<DbOption<U>, T, U>(task.Result.Core, next);
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<U>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<U>> ThenAwaited<T, U>(
		ValueTask<DbOption<T>> task,
		Func<T, ValueTask<DbOption<U>>> next)
		=> await DbResultOps.ThenNextLeavingAsync<DbOption<U>, T, U>((await task.ConfigureAwait(false)).Core, next)
			.ConfigureAwait(false);
}
