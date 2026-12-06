namespace Open.Database.Extensions;

/// <summary>
/// <c>.Try()</c>: the one thing this package adds to a query, a scalar call, a write or a command. Its terminals give a <see cref="DbResult{T}"/> instead of throwing.
/// </summary>
/// <remarks>
/// <para>
/// <c>.Try()</c> starts the line it shares with the terminal: <c>.Try().SingleAsync(ct)</c>.
/// It costs nothing at run time; the checks it makes (the type rule, a scalar call with a capture) throw at the call, with the fix in the message.
/// </para>
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
/// <example>
/// <code language="csharp">
/// IResult answer = await posts.ById(id)
///     .Try().SingleAsync(ct)
///     .OnFailure(log, static (log, ex) => log.LogError(ex, "The post could not be read.")) switch
///     {
///         Post post => Results.Ok(post),
///         None => Results.NotFound(),
///         Exception => Results.Problem(),
///     };
/// </code>
/// </example>
/// <seealso cref="DbResult{T}"/>
public static class TryExtensions
{
	/// <summary>
	/// Moves a rows query to its result-giving terminals.
	/// </summary>
	/// <typeparam name="T">The type each row is mapped to. It must not be <see cref="object"/>, <see cref="None"/> or an exception type, whichever terminal follows.</typeparam>
	/// <param name="query">The query.</param>
	/// <returns>The stage with the terminals.</returns>
	/// <exception cref="NotSupportedException"><typeparamref name="T"/> is <see cref="object"/>, <see cref="None"/> or an exception type, which a result could not tell from its other cases. Use the value's own type, or run the call without <c>.Try()</c>.</exception>
	/// <seealso cref="TryQuery{T}"/>
	public static TryQuery<T> Try<T>(this MappedQuery<T> query)
	{
		ResultType<T>.Check(UnionMessages.TryFix);
		return new(query.GetCore());
	}

	/// <inheritdoc cref="Try{T}(MappedQuery{T})"/>
	public static TryQuery<T> Try<T>(this MappedQueryWithSkip<T> query)
	{
		ResultType<T>.Check(UnionMessages.TryFix);
		return new(query.GetCore());
	}

	/// <inheritdoc cref="Try{T}(MappedQuery{T})"/>
	public static TryQuery<T> Try<T>(this MappedQueryWithTake<T> query)
	{
		ResultType<T>.Check(UnionMessages.TryFix);
		return new(query.GetCore());
	}

	/// <inheritdoc cref="Try{T}(MappedQuery{T})"/>
	public static TryQuery<T> Try<T>(this MappedCommand<T> query)
	{
		ResultType<T>.Check(UnionMessages.TryFix);
		return new(query.GetCore());
	}

	/// <inheritdoc cref="Try{T}(MappedQuery{T})"/>
	public static TryQuery<T> Try<T>(this MappedTable<T> query)
	{
		ResultType<T>.Check(UnionMessages.TryFix);
		return new(query.GetCore());
	}

	/// <summary>
	/// Moves a bound scalar call to its result-giving terminal.
	/// </summary>
	/// <typeparam name="T">The type of the value. It must not be <see cref="object"/>, <see cref="None"/> or an exception type.</typeparam>
	/// <param name="call">The bound call.</param>
	/// <returns>The stage with the terminal.</returns>
	/// <exception cref="NotSupportedException"><typeparamref name="T"/> is <see cref="object"/>, <see cref="None"/> or an exception type. Use the value's own type (for example <c>Scalar&lt;int?&gt;()</c> where it was <c>Scalar&lt;object&gt;()</c>), or run the call without <c>.Try()</c>.</exception>
	/// <exception cref="InvalidOperationException">The call carries a capture, which a scalar call does not fill after <c>.Try()</c>. Remove <c>.Try()</c>, or remove the capture and declare the output with <c>Output&lt;TOut&gt;()</c>.</exception>
	/// <seealso cref="TryScalar{T}"/>
	public static TryScalar<T> Try<T>(this BoundCall<ScalarKind<T>> call)
	{
		ResultType<T>.Check(UnionMessages.TryFix);

		if (call.Captures is not null)
		{
			throw new InvalidOperationException(UnionMessages.ScalarWithCapture);
		}

		return new(call);
	}

	/// <summary>
	/// Moves a bound non-query call to its result-giving terminals.
	/// </summary>
	/// <param name="call">The bound call.</param>
	/// <returns>The stage with the terminals.</returns>
	/// <seealso cref="TryNonQuery"/>
	public static TryNonQuery Try(this BoundCall<NonQueryKind> call)
		=> new(call);

	/// <summary>
	/// Moves a bound call that declares output parameters to its result-giving terminal.
	/// </summary>
	/// <typeparam name="TOut">What the outputs are read as. It must not be <see cref="object"/>, <see cref="None"/> or an exception type.</typeparam>
	/// <param name="call">The bound call.</param>
	/// <returns>The stage with the terminal.</returns>
	/// <exception cref="NotSupportedException"><typeparamref name="TOut"/> is <see cref="object"/>, <see cref="None"/> or an exception type. Use the value's own type, or run the call without <c>.Try()</c>.</exception>
	/// <seealso cref="TryOutput{TOut}"/>
	public static TryOutput<TOut> Try<TOut>(this BoundCall<OutputKind<TOut>> call)
	{
		ResultType<TOut>.Check(UnionMessages.TryFix);
		return new(call);
	}

	/// <summary>
	/// Moves an expressive command to its result-giving terminal, which runs it as a non-query.
	/// </summary>
	/// <param name="command">The command.</param>
	/// <returns>The stage with the terminal.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="command"/> is <see langword="null"/>.</exception>
	/// <seealso cref="TryCommand"/>
	public static TryCommand Try(this ExpressiveDbCommand command)
	{
		if (command is null)
		{
			throw UnionMessages.MissingValue(
				nameof(command), "the expressive command to run");
		}

		return new(command);
	}
}
