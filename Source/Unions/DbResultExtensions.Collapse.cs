namespace Open.Database.Extensions;

public static partial class DbResultExtensions
{
	// ---- Collapse: these return plain values and throw a failure ----

	/// <summary>
	/// Collapses the result to its value, or <see langword="default"/> for no row. A failure is thrown.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <returns>The value; <c>default(T)</c> for <see cref="None"/>, which is 0 for an <see cref="int"/>: it cannot be told from a real 0.</returns>
	/// <exception cref="Exception">The failure of <paramref name="result"/>, thrown again with its original stack; for a result that was never assigned, an <see cref="InvalidOperationException"/>.</exception>
	/// <remarks>
	/// A collapse operator returns a plain value, so it can throw. A found NULL is the value case: it returns <see langword="null"/>.
	/// </remarks>
	/// <example>
	/// <code language="csharp">
	/// Post? post = await posts.ById(id)
	///     .Try().SingleAsync(ct)
	///     .OrDefault();
	/// </code>
	/// </example>
	/// <seealso cref="Or{T}(DbResult{T}, T)"/>
	/// <seealso cref="OrThrow{T}(DbResult{T})"/>
	public static T? OrDefault<T>(this DbResult<T> result)
		=> DbResultOps.OrDefault(result);

	/// <summary>
	/// Collapses a result of a value type to a nullable one: the value, or <see langword="null"/> for no row. A failure is thrown.
	/// </summary>
	/// <typeparam name="T">The type of the value. A result whose type is already nullable does not need this: <c>OrDefault</c> gives <see langword="null"/> for it.</typeparam>
	/// <param name="result">The result.</param>
	/// <returns>The value, or <see langword="null"/> for <see cref="None"/>.</returns>
	/// <remarks>
	/// <c>OrDefault</c> on a <c>DbResult&lt;int&gt;</c> gives <c>0</c> for no row, which a found <c>0</c> also gives; this keeps the two apart.
	/// </remarks>
	/// <exception cref="Exception">The failure of <paramref name="result"/>, thrown again with its original stack. A result that was never assigned throws an <see cref="InvalidOperationException"/>.</exception>
	/// <example>
	/// <code language="csharp">
	/// int? views = await posts.ViewsOf(id)
	///     .Try().ExecuteScalarAsync(ct)
	///     .OrNull();
	/// </code>
	/// </example>
	/// <seealso cref="OrDefault{T}(DbResult{T})"/>
	public static T? OrNull<T>(this DbResult<T> result)
		where T : struct
		=> DbResultOps.OrNull(result);

	/// <summary>
	/// Collapses the result to its value, or <paramref name="fallback"/> for no row. A failure is thrown.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="fallback">The value for <see cref="None"/>.</param>
	/// <returns>The value; <paramref name="fallback"/> for <see cref="None"/>.</returns>
	/// <exception cref="Exception">The failure of <paramref name="result"/>, thrown again with its original stack; for a result that was never assigned, an <see cref="InvalidOperationException"/>.</exception>
	/// <seealso cref="Or{T}(DbResult{T}, Func{T})"/>
	/// <seealso cref="OrDefault{T}(DbResult{T})"/>
	public static T Or<T>(this DbResult<T> result, T fallback)
		=> DbResultOps.Or(result, fallback);

	/// <summary>
	/// Collapses the result to its value, or what <paramref name="fallback"/> returns for no row. A failure is thrown.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="fallback">Makes the value for <see cref="None"/>; it runs only then.</param>
	/// <returns>The value; what <paramref name="fallback"/> returns for <see cref="None"/>.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="fallback"/> is <see langword="null"/>. This is thrown at the call, before anything runs.</exception>
	/// <exception cref="Exception">The failure of <paramref name="result"/>, thrown again with its original stack; for a result that was never assigned, an <see cref="InvalidOperationException"/>. What <paramref name="fallback"/> throws is not caught.</exception>
	/// <seealso cref="Or{T}(DbResult{T}, T)"/>
	public static T Or<T>(this DbResult<T> result, Func<T> fallback)
	{
		Need(fallback, nameof(fallback));
		return DbResultOps.Or(result, fallback);
	}

	/// <summary>
	/// Collapses the result to its value. No row and a failure are thrown.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <returns>The value.</returns>
	/// <exception cref="InvalidOperationException">The result is <see cref="None"/>: the query returned no row. Use <c>OrDefault</c> or <c>Or</c> to accept that, or <c>Match</c> to handle it. A result that was never assigned throws this too.</exception>
	/// <exception cref="Exception">The failure of <paramref name="result"/>, thrown again with its original stack.</exception>
	/// <seealso cref="OrDefault{T}(DbResult{T})"/>
	public static T OrThrow<T>(this DbResult<T> result)
		=> DbResultOps.OrThrow(result);

	/// <summary>
	/// Collapses the result to its value, and throws your own exception for no row. A failure is thrown as it is.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="noRow">Makes the exception to throw for <see cref="None"/>. It runs only for no row.</param>
	/// <returns>The value.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="noRow"/> is <see langword="null"/>.</exception>
	/// <exception cref="InvalidOperationException">The result was never assigned, or <paramref name="noRow"/> returned <see langword="null"/>.</exception>
	/// <exception cref="Exception">What <paramref name="noRow"/> returns, for no row; or the failure of <paramref name="result"/>, thrown again with its original stack.</exception>
	/// <example>
	/// <code language="csharp">
	/// Post post = await posts.ById(id)
	///     .Try().SingleAsync(ct)
	///     .OrThrow(id, static id => new KeyNotFoundException($"No post {id}."));
	/// </code>
	/// </example>
	/// <seealso cref="OrThrow{T}(DbResult{T})"/>
	public static T OrThrow<T>(
		this DbResult<T> result,
		Func<Exception> noRow)
	{
		Need(noRow, nameof(noRow));
		return DbResultOps.OrThrow(result, noRow);
	}

	/// <summary>
	/// <see cref="OrThrow{T}(DbResult{T}, Func{Exception})"/> with a state passed to the function, so a static lambda captures nothing.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What <paramref name="noRow"/> gets, such as the key that was looked for.</param>
	/// <param name="noRow">Makes the exception to throw for <see cref="None"/>. It runs only for no row.</param>
	/// <returns>The value.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="noRow"/> is <see langword="null"/>.</exception>
	/// <exception cref="InvalidOperationException">The result was never assigned, or <paramref name="noRow"/> returned <see langword="null"/>.</exception>
	/// <exception cref="Exception">What <paramref name="noRow"/> returns, for no row; or the failure of <paramref name="result"/>, thrown again with its original stack.</exception>
	/// <seealso cref="OrThrow{T}(DbResult{T}, Func{Exception})"/>
	public static T OrThrow<T, TState>(
		this DbResult<T> result,
		TState state,
		Func<TState, Exception> noRow)
	{
		Need(noRow, nameof(noRow));
		return DbResultOps.OrThrow(result, state, noRow);
	}

	/// <summary>
	/// Collapses the result to one value: one handler for a value and one for no row. A failure is thrown.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TResult">The type the handlers return.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="value">Handles the value; a found NULL is passed to it as <see langword="null"/>.</param>
	/// <param name="none">Handles no row.</param>
	/// <returns>What the handler of the case returns.</returns>
	/// <exception cref="ArgumentNullException">A handler is <see langword="null"/>. This is thrown at the call, before anything runs.</exception>
	/// <exception cref="NotSupportedException"><typeparamref name="TResult"/> is a <see cref="Task"/>, a <see cref="ValueTask"/> or a <see cref="ValueTask{TResult}"/>: <c>Match</c> does not await what a handler returns, so an exception inside it would be lost, and there is no asynchronous <c>Match</c>. Await the result first, or <see langword="switch"/> on it and await the arm.</exception>
	/// <exception cref="Exception">The failure of <paramref name="result"/>, thrown again with its original stack, which the app's exception handler can answer; for a result that was never assigned, an <see cref="InvalidOperationException"/>. What a handler throws is not caught.</exception>
	/// <example>
	/// <code language="csharp">
	/// Results&lt;Ok&lt;Post&gt;, NotFound&gt; answer = await posts.ById(id)
	///     .Try().SingleAsync(ct)
	///     .Match&lt;Post, Results&lt;Ok&lt;Post&gt;, NotFound&gt;&gt;(
	///         static post => TypedResults.Ok(post),
	///         static () => TypedResults.NotFound());
	/// </code>
	/// </example>
	/// <seealso cref="Match{T, TResult}(DbResult{T}, Func{T, TResult}, Func{TResult}, Func{Exception, TResult})"/>
	public static TResult Match<T, TResult>(
		this DbResult<T> result,
		Func<T, TResult> value,
		Func<TResult> none)
	{
		Need(value, nameof(value));
		Need(none, nameof(none));
		HandlerResult<TResult>.Check();
		return DbResultOps.Match(result, value, none);
	}

	/// <summary>
	/// Collapses the result to one value, with a handler for each of the three cases. Nothing is thrown for a failure.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TResult">The type the handlers return.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="value">Handles the value; a found NULL is passed to it as <see langword="null"/>.</param>
	/// <param name="none">Handles no row.</param>
	/// <param name="failure">Handles the failure; a result that was never assigned gives it the "never assigned" exception.</param>
	/// <returns>What the handler of the case returns.</returns>
	/// <exception cref="ArgumentNullException">A handler is <see langword="null"/>. This is thrown at the call, before anything runs.</exception>
	/// <exception cref="NotSupportedException"><typeparamref name="TResult"/> is a <see cref="Task"/>, a <see cref="ValueTask"/> or a <see cref="ValueTask{TResult}"/>: <c>Match</c> does not await what a handler returns, so an exception inside it would be lost, and there is no asynchronous <c>Match</c>. Await the result first, or <see langword="switch"/> on it and await the arm.</exception>
	/// <remarks>What a handler throws is not caught.</remarks>
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;Post&gt; result = await posts.ById(id).Try().SingleAsync(ct);
	/// IResult answer = result.Match&lt;Post, IResult&gt;(
	///     static post => Results.Ok(post),
	///     static () => Results.NotFound(),
	///     static ex => Results.Problem());
	/// </code>
	/// </example>
	/// <seealso cref="Match{T, TResult}(DbResult{T}, Func{T, TResult}, Func{TResult})"/>
	public static TResult Match<T, TResult>(
		this DbResult<T> result,
		Func<T, TResult> value,
		Func<TResult> none,
		Func<Exception, TResult> failure)
	{
		Need(value, nameof(value));
		Need(none, nameof(none));
		Need(failure, nameof(failure));
		HandlerResult<TResult>.Check();
		return DbResultOps.Match(result, value, none, failure);
	}
}
