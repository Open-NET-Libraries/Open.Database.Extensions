using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

public static partial class DbResultTaskExtensions
{
	// ---- The other operators on the task of a DbTry ----

	/// <summary>
	/// Runs a side effect on the value, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OnSuccess<T>(
		this ValueTask<DbTry<T>> task,
		Action<T> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? new(new DbTry<T>(DbResultOps.OnSuccess(task.Result.Core, action)))
			: OnSuccessAwaited(task, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OnSuccessAwaited<T>(
		ValueTask<DbTry<T>> task,
		Action<T> action)
		=> new(DbResultOps.OnSuccess(await DbResultOps.Settled(task).ConfigureAwait(false), action));

	/// <summary>
	/// Runs a side effect on the value, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OnSuccess<T, TState>(
		this ValueTask<DbTry<T>> task,
		TState state,
		Action<TState, T> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? new(new DbTry<T>(DbResultOps.OnSuccess(task.Result.Core, state, action)))
			: OnSuccessAwaited(task, state, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OnSuccessAwaited<T, TState>(
		ValueTask<DbTry<T>> task,
		TState state,
		Action<TState, T> action)
		=> new(DbResultOps.OnSuccess(await DbResultOps.Settled(task).ConfigureAwait(false), state, action));

	/// <summary>
	/// Runs an async side effect on the value, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OnSuccess<T>(
		this ValueTask<DbTry<T>> task,
		Func<T, ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? DbResultOps.OnSuccessAsync<DbTry<T>, T>(task.Result.Core, action)
			: OnSuccessAwaited(task, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OnSuccessAwaited<T>(
		ValueTask<DbTry<T>> task,
		Func<T, ValueTask> action)
		=> await DbResultOps.OnSuccessAsync<DbTry<T>, T>(await DbResultOps.Settled(task).ConfigureAwait(false), action)
			.ConfigureAwait(false);

	/// <summary>
	/// Runs an async side effect on the value, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OnSuccess<T, TState>(
		this ValueTask<DbTry<T>> task,
		TState state,
		Func<TState, T, ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? DbResultOps.OnSuccessAsync<DbTry<T>, T, TState>(task.Result.Core, state, action)
			: OnSuccessAwaited(task, state, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OnSuccessAwaited<T, TState>(
		ValueTask<DbTry<T>> task,
		TState state,
		Func<TState, T, ValueTask> action)
		=> await DbResultOps.OnSuccessAsync<DbTry<T>, T, TState>(await DbResultOps.Settled(task).ConfigureAwait(false), state, action)
			.ConfigureAwait(false);

	/// <summary>
	/// Runs a side effect on the exception of a failure, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OnFailure<T>(
		this ValueTask<DbTry<T>> task,
		Action<Exception> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? new(new DbTry<T>(DbResultOps.OnFailure<DbTry<T>, T>(task.Result.Core, action)))
			: OnFailureAwaited(task, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OnFailureAwaited<T>(
		ValueTask<DbTry<T>> task,
		Action<Exception> action)
		=> new(DbResultOps.OnFailure<DbTry<T>, T>(await DbResultOps.Settled(task).ConfigureAwait(false), action));

	/// <summary>
	/// Runs a side effect on the exception of a failure, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OnFailure<T, TState>(
		this ValueTask<DbTry<T>> task,
		TState state,
		Action<TState, Exception> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? new(new DbTry<T>(DbResultOps.OnFailure<DbTry<T>, T, TState>(task.Result.Core, state, action)))
			: OnFailureAwaited(task, state, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OnFailureAwaited<T, TState>(
		ValueTask<DbTry<T>> task,
		TState state,
		Action<TState, Exception> action)
		=> new(DbResultOps.OnFailure<DbTry<T>, T, TState>(await DbResultOps.Settled(task).ConfigureAwait(false), state, action));

	/// <summary>
	/// Runs an async side effect on the exception of a failure, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OnFailure<T>(
		this ValueTask<DbTry<T>> task,
		Func<Exception, ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? DbResultOps.OnFailureAsync<DbTry<T>, T>(task.Result.Core, action)
			: OnFailureAwaited(task, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OnFailureAwaited<T>(
		ValueTask<DbTry<T>> task,
		Func<Exception, ValueTask> action)
		=> await DbResultOps.OnFailureAsync<DbTry<T>, T>(await DbResultOps.Settled(task).ConfigureAwait(false), action)
			.ConfigureAwait(false);

	/// <summary>
	/// Runs an async side effect on the exception of a failure, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OnFailure<T, TState>(
		this ValueTask<DbTry<T>> task,
		TState state,
		Func<TState, Exception, ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? DbResultOps.OnFailureAsync<DbTry<T>, T, TState>(task.Result.Core, state, action)
			: OnFailureAwaited(task, state, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OnFailureAwaited<T, TState>(
		ValueTask<DbTry<T>> task,
		TState state,
		Func<TState, Exception, ValueTask> action)
		=> await DbResultOps.OnFailureAsync<DbTry<T>, T, TState>(await DbResultOps.Settled(task).ConfigureAwait(false), state, action)
			.ConfigureAwait(false);

	/// <summary>
	/// Keeps the value only when it passes the test: otherwise the result is <see cref="None"/>, so the type widens to <see cref="DbResult{T}"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="test">Tests the value.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbResult<T>> OnlyIf<T>(
		this ValueTask<DbTry<T>> task,
		Func<T, bool> test)
	{
		DbResultExtensions.Need(test, nameof(test));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.OnlyIf(task.Result.Core, test))
			: OnlyIfAwaited(task, test);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnlyIfAwaited<T>(
		ValueTask<DbTry<T>> task,
		Func<T, bool> test)
		=> DbResultOps.OnlyIf(await DbResultOps.Settled(task).ConfigureAwait(false), test);

	/// <summary>
	/// Turns every failure into a value. One case is left, so this gives the value itself; what <c>recover</c> throws leaves the chain.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="recover">Gets the value to use from the exception.</param>
	/// <returns>A task of the value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<T> Catch<T>(
		this ValueTask<DbTry<T>> task,
		Func<Exception, T> recover)
	{
		DbResultExtensions.Need(recover, nameof(recover));

		if (!task.IsCompletedSuccessfully)
		{
			return CatchAwaited(task, recover);
		}

		try
		{
			return new(DbResultOps.CatchToValue<DbTry<T>, T>(task.Result.Core, recover));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T> CatchAwaited<T>(
		ValueTask<DbTry<T>> task,
		Func<Exception, T> recover)
		=> DbResultOps.CatchToValue<DbTry<T>, T>(await DbResultOps.Settled(task).ConfigureAwait(false), recover);

	/// <summary>
	/// Turns a failure of one exception type into a value.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TException">The type of exception to catch.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="recover">Gets the value to use from the exception.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> Catch<T, TException>(
		this ValueTask<DbTry<T>> task,
		Func<TException, T> recover)
		where TException : Exception
	{
		DbResultExtensions.Need(recover, nameof(recover));

		return task.IsCompletedSuccessfully
			? new(new DbTry<T>(DbResultOps.Catch(task.Result.Core, recover)))
			: CatchAwaited(task, recover);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> CatchAwaited<T, TException>(
		ValueTask<DbTry<T>> task,
		Func<TException, T> recover)
		where TException : Exception
		=> new(DbResultOps.Catch(await DbResultOps.Settled(task).ConfigureAwait(false), recover));

	/// <summary>
	/// Continues from a failure: takes a <see cref="DbTry{T}"/> from another step in its place.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Gets the other result from the exception.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OrElse<T>(
		this ValueTask<DbTry<T>> task,
		Func<Exception, DbTry<T>> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		return task.IsCompletedSuccessfully
			? new(new DbTry<T>(DbResultOps.OrElseError<T, DbTry<T>>(task.Result.Core, next)))
			: OrElseAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> OrElseAwaited<T>(
		ValueTask<DbTry<T>> task,
		Func<Exception, DbTry<T>> next)
		=> new(DbResultOps.OrElseError<T, DbTry<T>>(await DbResultOps.Settled(task).ConfigureAwait(false), next));

	/// <summary>
	/// Continues from a failure: takes a <see cref="DbResult{T}"/> from another step in its place.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Gets the other result from the exception.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbResult<T>> OrElse<T>(
		this ValueTask<DbTry<T>> task,
		Func<Exception, DbResult<T>> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.OrElseError<T, DbResult<T>>(task.Result.Core, next))
			: OrElseAwaited(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OrElseAwaited<T>(
		ValueTask<DbTry<T>> task,
		Func<Exception, DbResult<T>> next)
		=> DbResultOps.OrElseError<T, DbResult<T>>(await DbResultOps.Settled(task).ConfigureAwait(false), next);

	/// <summary>
	/// Collapses the result to its value. A failure is thrown with its original stack.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <returns>A task of the value.</returns>
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<T> OrThrow<T>(
		this ValueTask<DbTry<T>> task)
	{
		if (!task.IsCompletedSuccessfully)
		{
			return OrThrowAwaited(task);
		}

		try
		{
			return new(DbResultOps.OrThrow(DbResultOps.Assigned<DbTry<T>, T>(task.Result.Core)));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T> OrThrowAwaited<T>(
		ValueTask<DbTry<T>> task)
		=> DbResultOps.OrThrow(DbResultOps.Assigned<DbTry<T>, T>((await task.ConfigureAwait(false)).Core));

	/// <summary>
	/// Collapses the result to one value, with a handler for each of the two cases.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TResult">The type the handlers return.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="value">Handles the value.</param>
	/// <param name="failure">Handles the failure.</param>
	/// <returns>A task of the value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<TResult> Match<T, TResult>(
		this ValueTask<DbTry<T>> task,
		Func<T, TResult> value,
		Func<Exception, TResult> failure)
	{
		DbResultExtensions.Need(value, nameof(value));
		DbResultExtensions.Need(failure, nameof(failure));
		HandlerResult<TResult>.Check();

		if (!task.IsCompletedSuccessfully)
		{
			return MatchAwaited(task, value, failure);
		}

		try
		{
			return new(DbResultOps.MatchTry<DbTry<T>, T, TResult>(task.Result.Core, value, failure));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<TResult>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<TResult> MatchAwaited<T, TResult>(
		ValueTask<DbTry<T>> task,
		Func<T, TResult> value,
		Func<Exception, TResult> failure)
		=> DbResultOps.MatchTry<DbTry<T>, T, TResult>((await task.ConfigureAwait(false)).Core, value, failure);
}
