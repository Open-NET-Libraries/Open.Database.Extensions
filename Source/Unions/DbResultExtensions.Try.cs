namespace Open.Database.Extensions;

public static partial class DbResultExtensions
{
	// ---- The other operators of a DbTry ----

	/// <summary>
	/// Runs a side effect on the value, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbTry<T> OnSuccess<T>(
		this DbTry<T> result,
		Action<T> action)
	{
		Need(action, nameof(action));
		return new DbTry<T>(DbResultOps.OnSuccess(result.Core, action));
	}

	/// <summary>
	/// Runs a side effect on the value, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbTry<T> OnSuccess<T, TState>(
		this DbTry<T> result,
		TState state,
		Action<TState, T> action)
	{
		Need(action, nameof(action));
		return new DbTry<T>(DbResultOps.OnSuccess(result.Core, state, action));
	}

	/// <summary>
	/// Runs an async side effect on the value, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OnSuccess<T>(
		this DbTry<T> result,
		Func<T, ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnSuccessAsync<DbTry<T>, T>(result.Core, action);
	}

	/// <summary>
	/// Runs an async side effect on the value, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OnSuccess<T, TState>(
		this DbTry<T> result,
		TState state,
		Func<TState, T, ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnSuccessAsync<DbTry<T>, T, TState>(result.Core, state, action);
	}

	/// <summary>
	/// Runs a side effect on the exception of a failure, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbTry<T> OnFailure<T>(
		this DbTry<T> result,
		Action<Exception> action)
	{
		Need(action, nameof(action));
		return new DbTry<T>(DbResultOps.OnFailure<DbTry<T>, T>(result.Core, action));
	}

	/// <summary>
	/// Runs a side effect on the exception of a failure, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbTry<T> OnFailure<T, TState>(
		this DbTry<T> result,
		TState state,
		Action<TState, Exception> action)
	{
		Need(action, nameof(action));
		return new DbTry<T>(DbResultOps.OnFailure<DbTry<T>, T, TState>(result.Core, state, action));
	}

	/// <summary>
	/// Runs an async side effect on the exception of a failure, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OnFailure<T>(
		this DbTry<T> result,
		Func<Exception, ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnFailureAsync<DbTry<T>, T>(result.Core, action);
	}

	/// <summary>
	/// Runs an async side effect on the exception of a failure, with a state, and passes the result on.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What the delegate gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static ValueTask<DbTry<T>> OnFailure<T, TState>(
		this DbTry<T> result,
		TState state,
		Func<TState, Exception, ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnFailureAsync<DbTry<T>, T, TState>(result.Core, state, action);
	}

	/// <summary>
	/// Keeps the value only when it passes the test: otherwise the result is <see cref="None"/>, so the type widens to <see cref="DbResult{T}"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="test">Tests the value.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbResult<T> OnlyIf<T>(
		this DbTry<T> result,
		Func<T, bool> test)
	{
		Need(test, nameof(test));
		return DbResultOps.OnlyIf(result.Core, test);
	}

	/// <summary>
	/// Turns every failure into a value. One case is left, so this gives the value itself; what <c>recover</c> throws leaves the chain.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="recover">Gets the value to use from the exception.</param>
	/// <returns>The value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static T Catch<T>(
		this DbTry<T> result,
		Func<Exception, T> recover)
	{
		Need(recover, nameof(recover));
		return DbResultOps.CatchToValue<DbTry<T>, T>(result.Core, recover);
	}

	/// <summary>
	/// Turns a failure of one exception type into a value.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TException">The type of exception to catch.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="recover">Gets the value to use from the exception.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbTry<T> Catch<T, TException>(
		this DbTry<T> result,
		Func<TException, T> recover)
		where TException : Exception
	{
		Need(recover, nameof(recover));
		return new DbTry<T>(DbResultOps.Catch(result.Core, recover));
	}

	/// <summary>
	/// Continues from a failure: takes a <see cref="DbTry{T}"/> from another step in its place.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Gets the other result from the exception.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbTry<T> OrElse<T>(
		this DbTry<T> result,
		Func<Exception, DbTry<T>> next)
	{
		Need(next, nameof(next));
		return new DbTry<T>(DbResultOps.OrElseError<T, DbTry<T>>(result.Core, next));
	}

	/// <summary>
	/// Continues from a failure: takes a <see cref="DbResult{T}"/> from another step in its place.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Gets the other result from the exception.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbResult<T> OrElse<T>(
		this DbTry<T> result,
		Func<Exception, DbResult<T>> next)
	{
		Need(next, nameof(next));
		return DbResultOps.OrElseError<T, DbResult<T>>(result.Core, next);
	}

	/// <summary>
	/// Collapses the result to its value. A failure is thrown with its original stack.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <returns>The value.</returns>
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static T OrThrow<T>(
		this DbTry<T> result)
		=> DbResultOps.OrThrow(DbResultOps.Assigned<DbTry<T>, T>(result.Core));

	/// <summary>
	/// Collapses the result to one value, with a handler for each of the two cases.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TResult">The type the handlers return.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="value">Handles the value.</param>
	/// <param name="failure">Handles the failure.</param>
	/// <returns>The value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static TResult Match<T, TResult>(
		this DbTry<T> result,
		Func<T, TResult> value,
		Func<Exception, TResult> failure)
	{
		Need(value, nameof(value));
		Need(failure, nameof(failure));
		HandlerResult<TResult>.Check();
		return DbResultOps.MatchTry<DbTry<T>, T, TResult>(result.Core, value, failure);
	}
}
