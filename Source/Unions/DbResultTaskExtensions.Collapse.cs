using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

[System.Diagnostics.CodeAnalysis.SuppressMessage("Roslynator", "RCS1229:Use async/await when necessary")]
public static partial class DbResultTaskExtensions
{
	// ---- Collapse: the returned task carries a failure, so the await throws it ----
	// A collapse that throws on a task that has completed returns a faulted task, as the awaiting path would.

	/// <summary>
	/// <see cref="DbResultExtensions.OrDefault{T}(DbResult{T})"/> on the task of a result: collapses it to its value, or <see langword="default"/> for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <returns>A task of the value; of <c>default(T)</c> for <see cref="None"/>, which is 0 for an <see cref="int"/>. A failure is carried by the task, with its original stack, so the <see langword="await"/> throws it.</returns>
	/// <seealso cref="DbResultExtensions.OrDefault{T}(DbResult{T})"/>
	/// <seealso cref="Or{T}(ValueTask{DbResult{T}}, T)"/>
	/// <seealso cref="OrThrow{T}(ValueTask{DbResult{T}})"/>
	public static ValueTask<T?> OrDefault<T>(this ValueTask<DbResult<T>> task)
	{
		if (!task.IsCompletedSuccessfully)
		{
			return OrDefaultAsync(task);
		}

		try
		{
			return new(DbResultOps.OrDefault(task.Result));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T?>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T?> OrDefaultAsync<T>(ValueTask<DbResult<T>> task)
		=> DbResultOps.OrDefault(await task.ConfigureAwait(false));

	/// <summary>
	/// <see cref="DbResultExtensions.OrNull{T}(DbResult{T})"/> on the task of a result: the value, or <see langword="null"/> for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <returns>A task of the value, or of <see langword="null"/> for <see cref="None"/>. A failure is carried with its original stack, and the <see langword="await"/> throws it.</returns>
	/// <seealso cref="DbResultExtensions.OrNull{T}(DbResult{T})"/>
	public static ValueTask<T?> OrNull<T>(this ValueTask<DbResult<T>> task)
		where T : struct
	{
		if (!task.IsCompletedSuccessfully)
		{
			return OrNullAsync(task);
		}

		try
		{
			return new(DbResultOps.OrNull(task.Result));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T?>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T?> OrNullAsync<T>(ValueTask<DbResult<T>> task)
		where T : struct
		=> DbResultOps.OrNull(await task.ConfigureAwait(false));

	/// <summary>
	/// <see cref="DbResultExtensions.Or{T}(DbResult{T}, T)"/> on the task of a result: collapses it to its value, or <paramref name="fallback"/> for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="fallback">The value for <see cref="None"/>.</param>
	/// <returns>A task of the value, or of <paramref name="fallback"/> for <see cref="None"/>. A failure is carried by the task, with its original stack, so the <see langword="await"/> throws it.</returns>
	/// <seealso cref="DbResultExtensions.Or{T}(DbResult{T}, T)"/>
	/// <seealso cref="Or{T}(ValueTask{DbResult{T}}, Func{T})"/>
	/// <seealso cref="OrDefault{T}(ValueTask{DbResult{T}})"/>
	public static ValueTask<T> Or<T>(this ValueTask<DbResult<T>> task, T fallback)
	{
		if (!task.IsCompletedSuccessfully)
		{
			return OrAsync(task, fallback);
		}

		try
		{
			return new(DbResultOps.Or(task.Result, fallback));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T> OrAsync<T>(
		ValueTask<DbResult<T>> task,
		T fallback)
		=> DbResultOps.Or(await task.ConfigureAwait(false), fallback);

	/// <summary>
	/// <see cref="DbResultExtensions.Or{T}(DbResult{T}, Func{T})"/> on the task of a result: collapses it to its value, or what <paramref name="fallback"/> returns for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="fallback">Makes the value for <see cref="None"/>; it runs only then.</param>
	/// <returns>A task of the value, or of what <paramref name="fallback"/> returns for <see cref="None"/>. A failure is carried by the task, with its original stack, so the <see langword="await"/> throws it; so is what <paramref name="fallback"/> throws.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="DbResultExtensions.Or{T}(DbResult{T}, Func{T})"/>
	/// <seealso cref="Or{T}(ValueTask{DbResult{T}}, T)"/>
	/// <seealso cref="OrDefault{T}(ValueTask{DbResult{T}})"/>
	public static ValueTask<T> Or<T>(
		this ValueTask<DbResult<T>> task,
		Func<T> fallback)
	{
		DbResultExtensions.Need(fallback, nameof(fallback));

		if (!task.IsCompletedSuccessfully)
		{
			return OrAsync(task, fallback);
		}

		try
		{
			return new(DbResultOps.Or(task.Result, fallback));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T> OrAsync<T>(
		ValueTask<DbResult<T>> task,
		Func<T> fallback)
		=> DbResultOps.Or(await task.ConfigureAwait(false), fallback);

	/// <summary>
	/// <see cref="DbResultExtensions.OrThrow{T}(DbResult{T})"/> on the task of a result: collapses it to its value. No row and a failure are thrown.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <returns>A task of the value. For <see cref="None"/> it carries an <see cref="InvalidOperationException"/> that says to use <c>OrDefault</c>, <c>Or</c> or <c>Match</c>; a failure is carried with its original stack. The <see langword="await"/> throws either.</returns>
	/// <seealso cref="DbResultExtensions.OrThrow{T}(DbResult{T})"/>
	/// <seealso cref="OrDefault{T}(ValueTask{DbResult{T}})"/>
	/// <seealso cref="Match{T, TResult}(ValueTask{DbResult{T}}, Func{T, TResult}, Func{TResult}, Func{Exception, TResult})"/>
	public static ValueTask<T> OrThrow<T>(this ValueTask<DbResult<T>> task)
	{
		if (!task.IsCompletedSuccessfully)
		{
			return OrThrowAsync(task);
		}

		try
		{
			return new(DbResultOps.OrThrow(task.Result));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T> OrThrowAsync<T>(ValueTask<DbResult<T>> task)
		=> DbResultOps.OrThrow(await task.ConfigureAwait(false));

	/// <summary>
	/// <see cref="DbResultExtensions.OrThrow{T}(DbResult{T}, Func{Exception})"/> on the task of a result: collapses it to its value, and carries your own exception for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="none">Makes the exception for <see cref="None"/>. It runs only for no row.</param>
	/// <returns>A task of the value. For no row it carries what <paramref name="none"/> returns; a failure is carried with its original stack. The <see langword="await"/> throws either.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="none"/> is <see langword="null"/>.</exception>
	/// <seealso cref="DbResultExtensions.OrThrow{T}(DbResult{T}, Func{Exception})"/>
	public static ValueTask<T> OrThrow<T>(
		this ValueTask<DbResult<T>> task,
		Func<Exception> none)
	{
		DbResultExtensions.Need(none, nameof(none));

		if (!task.IsCompletedSuccessfully)
		{
			return OrThrowAsync(task, none);
		}

		try
		{
			return new(DbResultOps.OrThrow(task.Result, none));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T> OrThrowAsync<T>(
		ValueTask<DbResult<T>> task,
		Func<Exception> none)
		=> DbResultOps.OrThrow(
			await task.ConfigureAwait(false), none);

	/// <summary>
	/// <see cref="DbResultExtensions.OrThrow{T, TState}(DbResult{T}, TState, Func{TState, Exception})"/> on the task of a result.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What <paramref name="none"/> gets, such as the key that was looked for.</param>
	/// <param name="none">Makes the exception for <see cref="None"/>. It runs only for no row.</param>
	/// <returns>A task of the value. For no row it carries what <paramref name="none"/> returns; a failure is carried with its original stack. The <see langword="await"/> throws either.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="none"/> is <see langword="null"/>.</exception>
	/// <seealso cref="DbResultExtensions.OrThrow{T, TState}(DbResult{T}, TState, Func{TState, Exception})"/>
	public static ValueTask<T> OrThrow<T, TState>(
		this ValueTask<DbResult<T>> task,
		TState state,
		Func<TState, Exception> none)
	{
		DbResultExtensions.Need(none, nameof(none));

		if (!task.IsCompletedSuccessfully)
		{
			return OrThrowAsync(task, state, none);
		}

		try
		{
			return new(DbResultOps.OrThrow(task.Result, state, none));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<T>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<T> OrThrowAsync<T, TState>(
		ValueTask<DbResult<T>> task,
		TState state,
		Func<TState, Exception> none)
		=> DbResultOps.OrThrow(
			await task.ConfigureAwait(false), state, none);

	/// <summary>
	/// <see cref="DbResultExtensions.Match{T, TResult}(DbResult{T}, Func{T, TResult}, Func{TResult})"/> on the task of a result: one handler for a value and one for no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TResult">The type the handlers return.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="value">Handles the value; a found NULL is passed to it as <see langword="null"/>.</param>
	/// <param name="none">Handles no row.</param>
	/// <returns>A task of what the handler of the case returns. A failure is carried by the task, with its original stack, so the <see langword="await"/> throws it.</returns>
	/// <exception cref="ArgumentNullException">A handler is <see langword="null"/>. This is thrown at the call, before anything runs.</exception>
	/// <exception cref="NotSupportedException"><typeparamref name="TResult"/> is a <see cref="Task"/>, a <see cref="ValueTask"/> or a <see cref="ValueTask{TResult}"/>: <c>Match</c> does not await what a handler returns, so an exception inside it would be lost, and there is no asynchronous <c>Match</c>. Await the result first, or <see langword="switch"/> on it and await the arm.</exception>
	/// <seealso cref="Match{T, TResult}(ValueTask{DbResult{T}}, Func{T, TResult}, Func{TResult}, Func{Exception, TResult})"/>
	public static ValueTask<TResult> Match<T, TResult>(
		this ValueTask<DbResult<T>> task,
		Func<T, TResult> value,
		Func<TResult> none)
	{
		DbResultExtensions.Need(value, nameof(value));
		DbResultExtensions.Need(none, nameof(none));
		HandlerResult<TResult>.Check();

		if (!task.IsCompletedSuccessfully)
		{
			return MatchAsync(task, value, none);
		}

		try
		{
			return new(DbResultOps.Match(task.Result, value, none));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<TResult>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<TResult> MatchAsync<T, TResult>(
		ValueTask<DbResult<T>> task,
		Func<T, TResult> value,
		Func<TResult> none)
		=> DbResultOps.Match(await task.ConfigureAwait(false), value, none);

	/// <summary>
	/// <see cref="DbResultExtensions.Match{T, TResult}(DbResult{T}, Func{T, TResult}, Func{TResult}, Func{Exception, TResult})"/> on the task of a result: a handler for each of the three cases.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TResult">The type the handlers return.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="value">Handles the value; a found NULL is passed to it as <see langword="null"/>.</param>
	/// <param name="none">Handles no row.</param>
	/// <param name="failure">Handles a failure, which includes a result that was never assigned: that gives it the "never assigned" exception.</param>
	/// <returns>A task of what the handler of the case returns; a failure is not thrown. What a handler throws is carried by the task.</returns>
	/// <exception cref="ArgumentNullException">A handler is <see langword="null"/>. This is thrown at the call, before anything runs.</exception>
	/// <exception cref="NotSupportedException"><typeparamref name="TResult"/> is a <see cref="Task"/>, a <see cref="ValueTask"/> or a <see cref="ValueTask{TResult}"/>: <c>Match</c> does not await what a handler returns, so an exception inside it would be lost, and there is no asynchronous <c>Match</c>. Await the result first, or <see langword="switch"/> on it and await the arm.</exception>
	/// <example>
	/// <code language="csharp">
	/// IResult answer = await posts.ById(id)
	///     .Try().SingleAsync(ct)
	///     .Match&lt;Post, IResult&gt;(
	///         static post => Results.Ok(post),
	///         static () => Results.NotFound(),
	///         static ex => Results.Problem());
	/// </code>
	/// </example>
	/// <seealso cref="DbResultExtensions.Match{T, TResult}(DbResult{T}, Func{T, TResult}, Func{TResult}, Func{Exception, TResult})"/>
	/// <seealso cref="Match{T, TResult}(ValueTask{DbResult{T}}, Func{T, TResult}, Func{TResult})"/>
	public static ValueTask<TResult> Match<T, TResult>(
		this ValueTask<DbResult<T>> task,
		Func<T, TResult> value,
		Func<TResult> none,
		Func<Exception, TResult> failure)
	{
		DbResultExtensions.Need(value, nameof(value));
		DbResultExtensions.Need(none, nameof(none));
		DbResultExtensions.Need(failure, nameof(failure));
		HandlerResult<TResult>.Check();

		if (!task.IsCompletedSuccessfully)
		{
			return MatchAsync(task, value, none, failure);
		}

		try
		{
			return new(
				DbResultOps.Match(task.Result, value, none, failure));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<TResult>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<TResult> MatchAsync<T, TResult>(
		ValueTask<DbResult<T>> task,
		Func<T, TResult> value,
		Func<TResult> none,
		Func<Exception, TResult> failure)
		=> DbResultOps.Match(
			await task.ConfigureAwait(false), value, none, failure);
}
