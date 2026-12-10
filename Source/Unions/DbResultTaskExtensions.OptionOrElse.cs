using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

public static partial class DbResultTaskExtensions
{
	// ---- OrElse on the task of a DbOption ----

	/// <summary>
	/// Continues from <see cref="None"/> with a value. No case but the value is left, so this gives the value itself.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Makes the value for no row.</param>
	/// <returns>A task of the value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<T> OrElse<T>(
		this ValueTask<DbOption<T>> task,
		Func<T> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		if (!task.IsCompletedSuccessfully)
		{
			return OrElseAwaited(task, next);
		}

		try
		{
			return new(DbResultOps.Or(DbResultOps.Assigned<DbOption<T>, T>(task.Result.Core), next));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T> OrElseAwaited<T>(
		ValueTask<DbOption<T>> task,
		Func<T> next)
		=> DbResultOps.Or(DbResultOps.Assigned<DbOption<T>, T>((await task.ConfigureAwait(false)).Core), next);

	/// <summary>
	/// Continues from <see cref="None"/> with another step; what it throws leaves the chain.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Gets the other result.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OrElse<T>(
		this ValueTask<DbOption<T>> task,
		Func<DbOption<T>> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		if (!task.IsCompletedSuccessfully)
		{
			return OrElseAwaited(task, next);
		}

		try
		{
			return new(new DbOption<T>(DbResultOps.OrElseNoneLeaving<T, DbOption<T>>(task.Result.Core, next)));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<T>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<T>> OrElseAwaited<T>(
		ValueTask<DbOption<T>> task,
		Func<DbOption<T>> next)
		=> new(DbResultOps.OrElseNoneLeaving<T, DbOption<T>>((await task.ConfigureAwait(false)).Core, next));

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
		this ValueTask<DbOption<T>> task,
		Func<DbTry<T>> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		return task.IsCompletedSuccessfully
			? new(new DbTry<T>(DbResultOps.OrElseNone<T, DbTry<T>>(task.Result.Core, next)))
			: OrElseAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OrElseAwaited<T>(
		ValueTask<DbOption<T>> task,
		Func<DbTry<T>> next)
		=> new(DbResultOps.OrElseNone<T, DbTry<T>>((await task.ConfigureAwait(false)).Core, next));

	/// <summary>
	/// Continues from <see cref="None"/> with a step that gives a <see cref="DbResult{T}"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Gets the other result.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbResult<T>> OrElse<T>(
		this ValueTask<DbOption<T>> task,
		Func<DbResult<T>> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.OrElseNone<T, DbResult<T>>(task.Result.Core, next))
			: OrElseAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OrElseAwaited<T>(
		ValueTask<DbOption<T>> task,
		Func<DbResult<T>> next)
		=> DbResultOps.OrElseNone<T, DbResult<T>>((await task.ConfigureAwait(false)).Core, next);

	/// <summary>
	/// Continues from <see cref="None"/> with an async step that gives a <see cref="DbOption{T}"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Starts the other step; it is awaited.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbOption<T>> OrElse<T>(
		this ValueTask<DbOption<T>> task,
		Func<ValueTask<DbOption<T>>> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		if (!task.IsCompletedSuccessfully)
		{
			return OrElseAwaited(task, next);
		}

		try
		{
			return DbResultOps.OrElseNoneLeavingAsync<DbOption<T>, T>(task.Result.Core, next);
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<T>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<T>> OrElseAwaited<T>(
		ValueTask<DbOption<T>> task,
		Func<ValueTask<DbOption<T>>> next)
		=> await DbResultOps.OrElseNoneLeavingAsync<DbOption<T>, T>((await task.ConfigureAwait(false)).Core, next)
			.ConfigureAwait(false);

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
		this ValueTask<DbOption<T>> task,
		Func<ValueTask<DbTry<T>>> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		return task.IsCompletedSuccessfully
			? DbResultOps.OrElseNoneAsync<DbTry<T>, T>(task.Result.Core, next)
			: OrElseAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OrElseAwaited<T>(
		ValueTask<DbOption<T>> task,
		Func<ValueTask<DbTry<T>>> next)
		=> await DbResultOps.OrElseNoneAsync<DbTry<T>, T>((await task.ConfigureAwait(false)).Core, next)
			.ConfigureAwait(false);

	/// <summary>
	/// Continues from <see cref="None"/> with an async step that gives a <see cref="DbResult{T}"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Starts the other step; it is awaited.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbResult<T>> OrElse<T>(
		this ValueTask<DbOption<T>> task,
		Func<ValueTask<DbResult<T>>> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		return task.IsCompletedSuccessfully
			? DbResultOps.OrElseNoneAsync<DbResult<T>, T>(task.Result.Core, next)
			: OrElseAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OrElseAwaited<T>(
		ValueTask<DbOption<T>> task,
		Func<ValueTask<DbResult<T>>> next)
		=> await DbResultOps.OrElseNoneAsync<DbResult<T>, T>((await task.ConfigureAwait(false)).Core, next)
			.ConfigureAwait(false);
}
