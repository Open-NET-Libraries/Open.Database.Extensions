using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

public static partial class DbResultTaskExtensions
{
	// ---- On the task of a DbResult: the steps that give another result type, and the OrElse that leaves no "no row" ----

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
		this ValueTask<DbResult<T>> task,
		Func<T, DbTry<U>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? new(DbResultOps.ThenNext<T, DbTry<U>, U>(task.Result, next))
			: ThenAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAwaited<T, U>(
		ValueTask<DbResult<T>> task,
		Func<T, DbTry<U>> next)
		=> DbResultOps.ThenNext<T, DbTry<U>, U>(await DbResultOps.Settled(task).ConfigureAwait(false), next);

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
		this ValueTask<DbResult<T>> task,
		Func<T, DbOption<U>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? new(DbResultOps.ThenNext<T, DbOption<U>, U>(task.Result, next))
			: ThenAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAwaited<T, U>(
		ValueTask<DbResult<T>> task,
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
	public static ValueTask<DbResult<U>> Then<T, U>(
		this ValueTask<DbResult<T>> task,
		Func<T, ValueTask<DbTry<U>>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? DbResultOps.ThenNextAsync<DbResult<U>, T, DbTry<U>, U>(task.Result, next)
			: ThenAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAwaited<T, U>(
		ValueTask<DbResult<T>> task,
		Func<T, ValueTask<DbTry<U>>> next)
		=> await DbResultOps.ThenNextAsync<DbResult<U>, T, DbTry<U>, U>(await DbResultOps.Settled(task).ConfigureAwait(false), next)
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
		this ValueTask<DbResult<T>> task,
		Func<T, ValueTask<DbOption<U>>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? DbResultOps.ThenNextAsync<DbResult<U>, T, DbOption<U>, U>(task.Result, next)
			: ThenAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAwaited<T, U>(
		ValueTask<DbResult<T>> task,
		Func<T, ValueTask<DbOption<U>>> next)
		=> await DbResultOps.ThenNextAsync<DbResult<U>, T, DbOption<U>, U>(await DbResultOps.Settled(task).ConfigureAwait(false), next)
			.ConfigureAwait(false);

	/// <summary>
	/// Continues from <see cref="None"/> with a value, which leaves a <see cref="DbTry{T}"/>: there is no "no row" any more.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Makes the value for no row.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OrElse<T>(
		this ValueTask<DbResult<T>> task,
		Func<T> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		return task.IsCompletedSuccessfully
			? new(new DbTry<T>(DbResultOps.OrElseValue(task.Result, next)))
			: OrElseAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OrElseAwaited<T>(
		ValueTask<DbResult<T>> task,
		Func<T> next)
		=> new(DbResultOps.OrElseValue(await DbResultOps.Settled(task).ConfigureAwait(false), next));

	/// <summary>
	/// Continues from <see cref="None"/> with a step that gives a <see cref="DbTry{T}"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Gets the other result.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OrElse<T>(
		this ValueTask<DbResult<T>> task,
		Func<DbTry<T>> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		return task.IsCompletedSuccessfully
			? new(new DbTry<T>(DbResultOps.OrElseNone<T, DbTry<T>>(task.Result, next)))
			: OrElseAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OrElseAwaited<T>(
		ValueTask<DbResult<T>> task,
		Func<DbTry<T>> next)
		=> new(DbResultOps.OrElseNone<T, DbTry<T>>(await DbResultOps.Settled(task).ConfigureAwait(false), next));

	/// <summary>
	/// Continues from <see cref="None"/> with an async step that gives a <see cref="DbTry{T}"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Starts the other step; it is awaited.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OrElse<T>(
		this ValueTask<DbResult<T>> task,
		Func<ValueTask<DbTry<T>>> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		return task.IsCompletedSuccessfully
			? DbResultOps.OrElseNoneAsync<DbTry<T>, T>(task.Result, next)
			: OrElseAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OrElseAwaited<T>(
		ValueTask<DbResult<T>> task,
		Func<ValueTask<DbTry<T>>> next)
		=> await DbResultOps.OrElseNoneAsync<DbTry<T>, T>(await DbResultOps.Settled(task).ConfigureAwait(false), next)
			.ConfigureAwait(false);
}
