using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

public static partial class DbResultTaskExtensions
{
	// ---- Then on the task of a DbTry ----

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
	public static ValueTask<DbTry<U>> Then<T, U>(
		this ValueTask<DbTry<T>> task,
		Func<T, U> map)
	{
		DbResultExtensions.Need(map, nameof(map));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? new(new DbTry<U>(DbResultOps.ThenMap(task.Result.Core, map)))
			: ThenAwaited(task, map);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<U>> ThenAwaited<T, U>(
		ValueTask<DbTry<T>> task,
		Func<T, U> map)
		=> new(DbResultOps.ThenMap(await DbResultOps.Settled(task).ConfigureAwait(false), map));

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
	public static ValueTask<DbTry<U>> Then<T, U>(
		this ValueTask<DbTry<T>> task,
		Func<T, ValueTask<U>> map)
	{
		DbResultExtensions.Need(map, nameof(map));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? DbResultOps.ThenMapAsync<DbTry<U>, T, U>(task.Result.Core, map)
			: ThenAwaited(task, map);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<U>> ThenAwaited<T, U>(
		ValueTask<DbTry<T>> task,
		Func<T, ValueTask<U>> map)
		=> await DbResultOps.ThenMapAsync<DbTry<U>, T, U>(await DbResultOps.Settled(task).ConfigureAwait(false), map)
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
	public static ValueTask<DbTry<U>> Then<T, U>(
		this ValueTask<DbTry<T>> task,
		Func<T, DbTry<U>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? new(new DbTry<U>(DbResultOps.ThenNext<T, DbTry<U>, U>(task.Result.Core, next)))
			: ThenAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<U>> ThenAwaited<T, U>(
		ValueTask<DbTry<T>> task,
		Func<T, DbTry<U>> next)
		=> new(DbResultOps.ThenNext<T, DbTry<U>, U>(await DbResultOps.Settled(task).ConfigureAwait(false), next));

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
		this ValueTask<DbTry<T>> task,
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
		ValueTask<DbTry<T>> task,
		Func<T, DbResult<U>> next)
		=> DbResultOps.ThenNext<T, DbResult<U>, U>(await DbResultOps.Settled(task).ConfigureAwait(false), next);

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
	public static ValueTask<DbResult<U>> Then<T, U>(
		this ValueTask<DbTry<T>> task,
		Func<T, DbOption<U>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? new(DbResultOps.ThenNext<T, DbOption<U>, U>(task.Result.Core, next))
			: ThenAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAwaited<T, U>(
		ValueTask<DbTry<T>> task,
		Func<T, DbOption<U>> next)
		=> DbResultOps.ThenNext<T, DbOption<U>, U>(await DbResultOps.Settled(task).ConfigureAwait(false), next);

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
	public static ValueTask<DbTry<U>> Then<T, U>(
		this ValueTask<DbTry<T>> task,
		Func<T, ValueTask<DbTry<U>>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? DbResultOps.ThenNextAsync<DbTry<U>, T, DbTry<U>, U>(task.Result.Core, next)
			: ThenAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<U>> ThenAwaited<T, U>(
		ValueTask<DbTry<T>> task,
		Func<T, ValueTask<DbTry<U>>> next)
		=> await DbResultOps.ThenNextAsync<DbTry<U>, T, DbTry<U>, U>(await DbResultOps.Settled(task).ConfigureAwait(false), next)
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
		this ValueTask<DbTry<T>> task,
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
		ValueTask<DbTry<T>> task,
		Func<T, ValueTask<DbResult<U>>> next)
		=> await DbResultOps.ThenNextAsync<DbResult<U>, T, DbResult<U>, U>(await DbResultOps.Settled(task).ConfigureAwait(false), next)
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
	public static ValueTask<DbResult<U>> Then<T, U>(
		this ValueTask<DbTry<T>> task,
		Func<T, ValueTask<DbOption<U>>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? DbResultOps.ThenNextAsync<DbResult<U>, T, DbOption<U>, U>(task.Result.Core, next)
			: ThenAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAwaited<T, U>(
		ValueTask<DbTry<T>> task,
		Func<T, ValueTask<DbOption<U>>> next)
		=> await DbResultOps.ThenNextAsync<DbResult<U>, T, DbOption<U>, U>(await DbResultOps.Settled(task).ConfigureAwait(false), next)
			.ConfigureAwait(false);
}
