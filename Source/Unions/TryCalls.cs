namespace Open.Database.Extensions;

/// <summary>
/// The stage after <c>.Try()</c> on a bound scalar call: its terminal reads the one value and gives a <see cref="DbResult{T}"/> instead of throwing.
/// </summary>
/// <typeparam name="T">The type of the value.</typeparam>
/// <remarks>
/// Made by <see cref="TryExtensions.Try{T}(BoundCall{ScalarKind{T}})"/>.
/// Unlike <c>ExecuteScalarAsync</c> on the call, it tells no row (<see cref="None"/>) from a NULL (the value case holding <see langword="null"/>, for a nullable <typeparamref name="T"/>).
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
/// <example>
/// <code language="csharp">
/// DbResult&lt;int?&gt; count = await postCount.Using(connectionFactory)
///     .Try().ExecuteScalarAsync(ct);
/// </code>
/// </example>
/// <seealso cref="DbResult{T}"/>
/// <seealso cref="TryExtensions"/>
public readonly struct TryScalar<T>
{
	readonly BoundCall<ScalarKind<T>> _call;

	internal TryScalar(BoundCall<ScalarKind<T>> call) => _call = call;

	/// <summary>
	/// Runs the query and reads the first column of the first row.
	/// </summary>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>
	/// A task of the result: the value; <see cref="None"/> when there is no row (also for a non-nullable <typeparamref name="T"/>); a value holding <see langword="null"/> for a NULL read into a nullable <typeparamref name="T"/>;
	/// or the failure that was thrown, which is the case for a NULL read into a non-nullable <typeparamref name="T"/> (<see cref="ValueMappingException"/>).
	/// </returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-call']/*" />
	/// <seealso cref="TryExtensions.Try{T}(BoundCall{ScalarKind{T}})"/>
	/// <seealso cref="TryQuery{T}.FirstAsync(CancellationToken)"/>
	public ValueTask<DbResult<T>> ExecuteScalarAsync(
		CancellationToken cancellationToken = default)
	{
		DbQueryCall call = _call.Call;
		DbQuery definition = call.Definition;
		object source = call.SourceCore;

		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			// A capture is refused at .Try(), so none is run here.
			return TryRun.Settle<DbResult<T>, T, TryRun.Passthrough<T>>(
				DbQueryRunner.ExecuteAsync<object?, DbResult<T>>(
					definition,
					source,
					call.Params,
					static (command, token) => command.ExecuteScalarAsync(token),
					static value => value is null
						? DbResult<T>.NoRows
						: new DbResult<T>(RowMap<T>.ConvertScalar(value)),
					cancellationToken),
				cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<T>(ex, cancellationToken));
		}
	}
}

/// <summary>
/// The stage after <c>.Try()</c> on a bound non-query call: its terminals run the write and give a <see cref="DbResult{T}"/> instead of throwing.
/// </summary>
/// <remarks>
/// Made by <see cref="TryExtensions.Try(BoundCall{NonQueryKind})"/>.
/// A capture on the call is filled as it is without <c>.Try()</c>.
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
/// <example>
/// <code language="csharp">
/// DbResult&lt;int&gt; deleted = await deletePost.Using(connectionFactory)
///     .AddParam("id", id)
///     .Try().ExecuteNonQueryAsync(ct);
/// </code>
/// </example>
/// <seealso cref="DbResult{T}"/>
/// <seealso cref="TryExtensions"/>
public readonly struct TryNonQuery
{
	readonly BoundCall<NonQueryKind> _call;

	internal TryNonQuery(BoundCall<NonQueryKind> call) => _call = call;

	/// <summary>
	/// Runs the write.
	/// </summary>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the number of rows affected as the provider reports it (a value even when it is 0, and never <see cref="None"/>); or the failure that was thrown.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-call']/*" />
	/// <seealso cref="ExecuteReturnAsync{T}(CancellationToken)"/>
	public ValueTask<DbResult<int>> ExecuteNonQueryAsync(
		CancellationToken cancellationToken = default)
	{
		TryRun.EnsureBound(_call);
		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<int, int, TryRun.Identity<int>>(
				_call.ExecuteNonQueryAsync(cancellationToken),
				cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<int>(ex, cancellationToken));
		}
	}

	/// <summary>
	/// Runs the write and reads its return code.
	/// </summary>
	/// <typeparam name="T">The type of the return code: a single value such as <see cref="int"/>. It must not be <see cref="object"/>, <see cref="None"/> or an exception type.</typeparam>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the return code, never <see cref="None"/>; or the failure that was thrown.</returns>
	/// <exception cref="NotSupportedException"><typeparamref name="T"/> is <see cref="object"/>, <see cref="None"/> or an exception type, which a result could not tell from its other cases. Ask for the return code's own type (for example <see cref="int"/>).</exception>
	/// <exception cref="InvalidOperationException"><typeparamref name="T"/> is a model, which cannot hold the return code; a capture on the call reads the return code too; or the call is a <see langword="default"/> value, which is bound to nothing. These are thrown by the terminal, as <c>ExecuteReturnAsync</c> throws them, and are not turned into a failure.</exception>
	/// <seealso cref="ExecuteNonQueryAsync(CancellationToken)"/>
	public ValueTask<DbResult<T>> ExecuteReturnAsync<T>(
		CancellationToken cancellationToken = default)
	{
		ResultType<T>.Check(UnionMessages.ReturnFix);

		// The checks Core's own ExecuteReturnAsync makes at the call, so a misuse throws Core's exception and is not a case. Core's call below repeats them, which costs nothing it would notice.
		ReturnCode<T>.ThrowUnlessScalar();
		_call.Captures?.ThrowIfReturnBeside(cancellationToken);
		TryRun.EnsureBound(_call);
		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<T, T, TryRun.Identity<T>>(
				_call.ExecuteReturnAsync<T>(cancellationToken),
				cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<T>(ex, cancellationToken));
		}
	}
}

/// <summary>
/// The stage after <c>.Try()</c> on a bound call that declares output parameters: its terminal runs the write and reads them.
/// </summary>
/// <typeparam name="TOut">What the outputs are read as. It must not be <see cref="object"/>, <see cref="None"/> or an exception type: <c>.Try()</c> throws <see cref="NotSupportedException"/> for them.</typeparam>
/// <remarks>
/// Made by <see cref="TryExtensions.Try{TOut}(BoundCall{OutputKind{TOut}})"/>.
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
/// <example>
/// <code language="csharp">
/// DbResult&lt;NewPost&gt; created = await createPost.Using(connectionFactory)
///     .AddParam("title", title)
///     .Try().ExecuteOutputAsync(ct);
/// </code>
/// </example>
/// <seealso cref="DbResult{T}"/>
/// <seealso cref="TryExtensions"/>
public readonly struct TryOutput<TOut>
{
	readonly BoundCall<OutputKind<TOut>> _call;

	internal TryOutput(BoundCall<OutputKind<TOut>> call) => _call = call;

	/// <summary>
	/// Runs the write and reads its output parameters (and return code) as the definition declared them.
	/// </summary>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the outputs, never <see cref="None"/>; or the failure that was thrown, which is the case for a value that does not convert (<see cref="ValueMappingException"/>) and for an output that matches no parameter, or that more than one parameter matches (Core's <see cref="InvalidOperationException"/>, thrown before the command runs).</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='default-call']/*" />
	/// <seealso cref="TryExtensions.Try{TOut}(BoundCall{OutputKind{TOut}})"/>
	/// <seealso cref="TryNonQuery.ExecuteReturnAsync{T}(CancellationToken)"/>
	public ValueTask<DbResult<TOut>> ExecuteOutputAsync(
		CancellationToken cancellationToken = default)
	{
		TryRun.EnsureBound(_call);
		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<TOut, TOut, TryRun.Identity<TOut>>(
				_call.ExecuteOutputAsync(cancellationToken),
				cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<TOut>(ex, cancellationToken));
		}
	}
}

/// <summary>
/// The stage after <c>.Try()</c> on an expressive command: its terminal runs the command as a non-query and gives a <see cref="DbResult{T}"/> instead of throwing.
/// </summary>
/// <remarks>
/// Made by <see cref="TryExtensions.Try(ExpressiveDbCommand)"/>.
/// For rows, call <c>Map&lt;T&gt;()</c> on the command first: that gives a query, which has its own <c>.Try()</c>.
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
/// <example>
/// <code language="csharp">
/// DbResult&lt;int&gt; removed = await connectionFactory.Command("delete from posts where id = @id")
///     .AddParam("id", id)
///     .Try().ExecuteNonQueryAsync(ct);
/// </code>
/// </example>
/// <seealso cref="DbResult{T}"/>
/// <seealso cref="TryExtensions"/>
public readonly struct TryCommand
{
	readonly ExpressiveDbCommand _command;

	internal TryCommand(ExpressiveDbCommand command) => _command = command;

	/// <summary>
	/// Runs the command.
	/// </summary>
	/// <include file="Unions.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task of the result: the number of rows affected as the provider reports it (a value even when it is 0, and never <see cref="None"/>); or the failure that was thrown.</returns>
	/// <exception cref="InvalidOperationException">The stage is a <see langword="default"/> value: it was not made by <c>.Try()</c> on a command. This is thrown by the terminal, not turned into a failure.</exception>
	/// <seealso cref="TryExtensions.Try(ExpressiveDbCommand)"/>
	/// <seealso cref="TryNonQuery.ExecuteNonQueryAsync(CancellationToken)"/>
	public ValueTask<DbResult<int>> ExecuteNonQueryAsync(
		CancellationToken cancellationToken = default)
	{
		ExpressiveDbCommand command = _command
			?? throw new InvalidOperationException(UnionMessages.DefaultCommand);

		cancellationToken.ThrowIfCancellationRequested();

		try
		{
			return TryRun.Settle<int, int, TryRun.Identity<int>>(
				command.ExecuteNonQueryAsync(cancellationToken),
				cancellationToken);
		}
		catch (Exception ex)
		{
			return new(TryRun.Fail<int>(ex, cancellationToken));
		}
	}
}
