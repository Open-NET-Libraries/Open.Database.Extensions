
namespace Open.Database.Extensions;

/// <summary>
/// Provides extension methods that execute a command and read its results.
/// </summary>
public static partial class CommandExtensions
{

	/// <summary>
	/// Gets the scope of the command's own connection:
	/// it is opened if needed, and closed again if the scope opened it.
	/// </summary>
	/// <remarks>
	/// A command with no connection gets the empty scope,
	/// and the command reports the missing connection itself when it is executed.
	/// </remarks>
	/// <param name="command">The command whose connection to scope.</param>
	/// <returns>The scope of the connection.</returns>
	internal static ConnectionScope<IDbConnection> EnsureOpenScope(this IDbCommand command)
		=> command.Connection is { } connection
			? connection.EnsureOpenScope()
			: default;

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	internal static async ValueTask<ConnectionScope<IDbConnection>> EnsureOpenScopeAsync(
		this IDbCommand command,
		CancellationToken cancellationToken)
		=> command.Connection is { } connection
			? await connection.EnsureOpenScopeAsync(cancellationToken).ConfigureAwait(false)
			: default;

	/// <summary>
	/// Opens the command's connection if it is closed and executes the reader in one step.
	/// </summary>
	/// <remarks>
	/// <see cref="CommandBehavior.CloseConnection"/> closes the connection when the reader is disposed.
	/// When the provider fails to execute there is no reader,
	/// so the connection that was opened here is closed here (never disposed).
	/// A connection the caller had opened is left as it was.
	/// </remarks>
	/// <typeparam name="TCommand">The type of the command.</typeparam>
	/// <typeparam name="TReader">The type of the reader.</typeparam>
	/// <param name="command">The command to execute.</param>
	/// <param name="behavior">The behavior to run the reader with.</param>
	/// <param name="execute">The function that executes the reader.</param>
	/// <returns>The reader.</returns>
	// The execute delegate is passed in rather than a virtual call so that it can be a static lambda: no closure, no cast and no continuation.
	// The two generic helpers are shared by the other packages (SqlClient passes its own command and reader types).
	// A failure to close is ignored so that it cannot replace the exception being reported.
	internal static TReader OpenAndExecuteReader<TCommand, TReader>(TCommand command, CommandBehavior behavior, Func<TCommand, CommandBehavior, TReader> execute)
		where TCommand : IDbCommand
	{
		// A command with no connection is refused by the connection extension: ArgumentNullException named "connection".
		if (!ConnectionExtensions.NeedsOpen(command.Connection!.EnsureOpen()))
			return execute(command, behavior);

		// The connection this call opened is the one it closes if the execute fails.
		IDbConnection connection = command.Connection!;
		try
		{
			return execute(command, behavior | CommandBehavior.CloseConnection);
		}
		catch
		{
			ConnectionExtensions.CloseQuietly(connection);
			throw;
		}
	}

	/// <inheritdoc cref="OpenAndExecuteReader{TCommand, TReader}(TCommand, CommandBehavior, Func{TCommand, CommandBehavior, TReader})"/>
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	internal static async ValueTask<TReader> OpenAndExecuteReaderAsync<TCommand, TReader>(TCommand command, CommandBehavior behavior, Func<TCommand, CommandBehavior, CancellationToken, Task<TReader>> execute, CancellationToken cancellationToken)
		where TCommand : IDbCommand
	{
		ConnectionState prior = await command.Connection!.EnsureOpenAsync(cancellationToken).ConfigureAwait(false);
		if (!ConnectionExtensions.NeedsOpen(prior))
			return await execute(command, behavior, cancellationToken).ConfigureAwait(false);

		// As in OpenAndExecuteReader.
		IDbConnection connection = command.Connection!;
		try
		{
			return await execute(command, behavior | CommandBehavior.CloseConnection, cancellationToken).ConfigureAwait(false);
		}
		catch
		{
			await ConnectionExtensions.CloseQuietlyAsync(connection).ConfigureAwait(false);
			throw;
		}
	}

	internal static IDataReader OpenAndExecuteReader(this IDbCommand command, CommandBehavior behavior)
		=> OpenAndExecuteReader(command, behavior, static (c, b) => c.ExecuteReader(b));

	static ValueTask<DbDataReader> OpenAndExecuteReaderAsync(this DbCommand command, CommandBehavior behavior, CancellationToken cancellationToken)
		=> OpenAndExecuteReaderAsync(command, behavior, static (c, b, ct) => c.ExecuteReaderAsync(b, ct), cancellationToken);

	// Every handler and transform overload ends up in one of these two cores,
	// which own opening the connection and disposing the reader.
	// There are two because a ValueTask cannot wrap a ValueTask<T>
	// without a second state machine.
	// The overload passes its handler as the argument together with a static
	// lambda that calls it, so there is no closure.
	// The null checks are here, inside the async method,
	// so a null is still reported through the returned task.
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
#endif
	static async ValueTask ExecuteReaderCoreAsync<TArg>(
		DbCommand command,
		TArg arg,
		string argName,
		Func<DbDataReader, TArg, ValueTask> handle,
		CommandBehavior behavior,
		CancellationToken cancellationToken)
	{
		if (command is null) throw new ArgumentNullException(nameof(command));
		if (arg is null) throw new ArgumentNullException(argName);
		Contract.EndContractBlock();

#if NETSTANDARD2_0
		using DbDataReader reader = await command.OpenAndExecuteReaderAsync(behavior, cancellationToken).ConfigureAwait(false);
#else
		DbDataReader reader = await command.OpenAndExecuteReaderAsync(behavior, cancellationToken).ConfigureAwait(false);
		await using var readerDisposal = reader.ConfigureAwait(false);
#endif
		await handle(reader, arg).ConfigureAwait(false);
	}

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	static async ValueTask<TResult> ExecuteReaderCoreAsync<TArg, TResult>(
		DbCommand command,
		TArg arg,
		string argName,
		Func<DbDataReader, TArg, ValueTask<TResult>> handle,
		CommandBehavior behavior,
		CancellationToken cancellationToken)
	{
		if (command is null) throw new ArgumentNullException(nameof(command));
		if (arg is null) throw new ArgumentNullException(argName);
		Contract.EndContractBlock();

#if NETSTANDARD2_0
		using DbDataReader reader = await command.OpenAndExecuteReaderAsync(behavior, cancellationToken).ConfigureAwait(false);
#else
		DbDataReader reader = await command.OpenAndExecuteReaderAsync(behavior, cancellationToken).ConfigureAwait(false);
		await using var readerDisposal = reader.ConfigureAwait(false);
#endif
		return await handle(reader, arg).ConfigureAwait(false);
	}

	/// <inheritdoc cref="ExecuteReaderAsync(IDbCommand, CommandBehavior, CancellationToken)" path="/*[not(self::param[@name='behavior'])]"/>
	public static ValueTask<IDataReader> ExecuteReaderAsync(this IDbCommand command,
		CancellationToken cancellationToken = default)
		=> ExecuteReaderAsync(command, CommandBehavior.Default, cancellationToken);

	/// <summary>
	/// Asynchronously executes a reader, calling <see cref="DbCommand.ExecuteReaderAsync(CommandBehavior, CancellationToken)"/>
	/// if the <paramref name="command"/> is derived from <see cref="DbCommand"/>;
	/// otherwise it calls <see cref="IDbCommand.ExecuteReader(CommandBehavior)"/>.
	/// </summary>
	/// <remarks>
	/// This member does not open the connection:
	/// it must already be open, and the caller owns and disposes the reader.
	/// </remarks>
	/// <include file="Readers.docs.xml" path="docs/members[@name='command']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='behavior-required']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='cancellationToken']/*" />
	/// <returns>
	/// A task that represents the asynchronous operation.
	/// Its result is the reader.
	/// </returns>
	/// <include file="Readers.docs.xml" path="docs/members[@name='null-command']/*" />
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public static async ValueTask<IDataReader> ExecuteReaderAsync(this IDbCommand command,
		CommandBehavior behavior,
		CancellationToken cancellationToken = default)
	{
		if (command is null) throw new ArgumentNullException(nameof(command));
		Contract.EndContractBlock();

		return command is DbCommand c
			? await c.ExecuteReaderAsync(behavior, cancellationToken).ConfigureAwait(false)
			: command.ExecuteReader(behavior);
	}

	/// <inheritdoc cref="ExecuteReaderAsync(DbCommand, Action{DbDataReader}, CommandBehavior, CancellationToken)" path="/*[not(self::param[@name='behavior'])]"/>
	public static ValueTask ExecuteReaderAsync(this DbCommand command,
		Action<DbDataReader> handler,
		CancellationToken cancellationToken = default)
		=> ExecuteReaderAsync(command, handler, CommandBehavior.Default, cancellationToken);

	/// <summary>
	/// Asynchronously executes a reader and passes it to a handler.
	/// </summary>
	/// <remarks>
	/// <include file="Readers.docs.xml" path="docs/members[@name='connection']/*" />
	/// </remarks>
	/// <include file="Readers.docs.xml" path="docs/members[@name='dbCommand']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='reader-handler']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='behavior-required']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='cancellationToken']/*" />
	/// <returns>A task that represents the asynchronous operation.</returns>
	/// <include file="Readers.docs.xml" path="docs/members[@name='null-command-handler']/*" />
	public static ValueTask ExecuteReaderAsync(this DbCommand command,
		Action<DbDataReader> handler,
		CommandBehavior behavior,
		CancellationToken cancellationToken = default)
		=> ExecuteReaderCoreAsync(command, handler, nameof(handler),
			static (reader, h) =>
			{
				h(reader);
				return default;
			},
			behavior, cancellationToken);

	/// <inheritdoc cref="ExecuteReaderAsync(IDbCommand, Func{IDataReader, ValueTask}, CommandBehavior, CancellationToken)" path="/*[not(self::param[@name='behavior'])]"/>
	public static ValueTask ExecuteReaderAsync(this IDbCommand command,
		Func<IDataReader, ValueTask> handler,
		CancellationToken cancellationToken = default)
		=> ExecuteReaderAsync(command, handler, CommandBehavior.Default, cancellationToken);

	/// <summary>
	/// Asynchronously executes a reader and passes it to an asynchronous handler.
	/// </summary>
	/// <remarks>
	/// <include file="Readers.docs.xml" path="docs/members[@name='connection']/*" />
	/// </remarks>
	/// <include file="Readers.docs.xml" path="docs/members[@name='command']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='reader-handler']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='behavior-required']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='cancellationToken']/*" />
	/// <returns>A task that represents the asynchronous operation.</returns>
	/// <include file="Readers.docs.xml" path="docs/members[@name='null-command-handler']/*" />
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
#endif
	public static async ValueTask ExecuteReaderAsync(this IDbCommand command,
		Func<IDataReader, ValueTask> handler,
		CommandBehavior behavior,
		CancellationToken cancellationToken = default)
	{
		if (command is null) throw new ArgumentNullException(nameof(command));
		if (handler is null) throw new ArgumentNullException(nameof(handler));
		Contract.EndContractBlock();

		if (command is DbCommand c)
		{
			// The cast selects the DbCommand overload without allocating a closure.
			await c.ExecuteReaderAsync(
				(Func<DbDataReader, ValueTask>)handler,
				behavior, cancellationToken)
				.ConfigureAwait(false);
			return;
		}

		using IDataReader reader = command.OpenAndExecuteReader(behavior);
		await handler(reader).ConfigureAwait(false);
	}

	/// <inheritdoc cref="ExecuteReaderAsync(DbCommand, Func{DbDataReader, ValueTask}, CommandBehavior, CancellationToken)" path="/*[not(self::param[@name='behavior'])]"/>
	public static ValueTask ExecuteReaderAsync(this DbCommand command,
		Func<DbDataReader, ValueTask> handler,
		CancellationToken cancellationToken = default)
		=> ExecuteReaderAsync(command, handler, CommandBehavior.Default, cancellationToken);

	/// <summary>
	/// Asynchronously executes a reader and passes it to an asynchronous handler.
	/// </summary>
	/// <remarks>
	/// <include file="Readers.docs.xml" path="docs/members[@name='connection']/*" />
	/// </remarks>
	/// <include file="Readers.docs.xml" path="docs/members[@name='dbCommand']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='reader-handler']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='behavior-required']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='cancellationToken']/*" />
	/// <returns>A task that represents the asynchronous operation.</returns>
	/// <include file="Readers.docs.xml" path="docs/members[@name='null-command-handler']/*" />
	public static ValueTask ExecuteReaderAsync(this DbCommand command,
		Func<DbDataReader, ValueTask> handler,
		CommandBehavior behavior,
		CancellationToken cancellationToken = default)
		=> ExecuteReaderCoreAsync(command, handler, nameof(handler),
			static (reader, h) => h(reader),
			behavior, cancellationToken);

	/// <inheritdoc cref="ExecuteReaderAsync{T}(DbCommand, Func{DbDataReader, T}, CommandBehavior, CancellationToken)" path="/*[not(self::param[@name='behavior'])]"/>
	public static ValueTask<T> ExecuteReaderAsync<T>(this DbCommand command,
		Func<DbDataReader, T> transform,
		CancellationToken cancellationToken = default)
		=> ExecuteReaderAsync(command, transform, CommandBehavior.Default, cancellationToken);

	/// <summary>
	/// Asynchronously executes a reader and returns the result of a transform function applied to it.
	/// </summary>
	/// <remarks>
	/// <include file="Readers.docs.xml" path="docs/members[@name='connection']/*" />
	/// </remarks>
	/// <include file="Readers.docs.xml" path="docs/members[@name='transform-T']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='dbCommand']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='reader-transform']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='behavior-required']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='cancellationToken']/*" />
	/// <returns>
	/// A task that represents the asynchronous operation.
	/// Its result is the result of the transform.
	/// </returns>
	/// <include file="Readers.docs.xml" path="docs/members[@name='null-command-transform']/*" />
	public static ValueTask<T> ExecuteReaderAsync<T>(this DbCommand command,
		Func<DbDataReader, T> transform,
		CommandBehavior behavior,
		CancellationToken cancellationToken = default)
		=> ExecuteReaderCoreAsync(command, transform, nameof(transform),
			static (reader, t) => new ValueTask<T>(t(reader)),
			behavior, cancellationToken);

	/// <inheritdoc cref="ExecuteReaderAsync{T}(IDbCommand, Func{IDataReader, ValueTask{T}}, CommandBehavior, CancellationToken)" path="/*[not(self::param[@name='behavior'])]"/>
	public static ValueTask<T> ExecuteReaderAsync<T>(this IDbCommand command,
		Func<IDataReader, ValueTask<T>> transform,
		CancellationToken cancellationToken = default)
		=> ExecuteReaderAsync(command, transform, CommandBehavior.Default, cancellationToken);

	/// <include file="Readers.docs.xml" path="docs/members[@name='command']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='reader-transform']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='behavior-required']/*" />
	/// <include file="Readers.docs.xml" path="docs/members[@name='cancellationToken']/*" />
	/// <inheritdoc cref="ExecuteReaderAsync{T}(DbCommand, Func{DbDataReader, T}, CommandBehavior, CancellationToken)" path="/*[not(self::param)]"/>
	public static ValueTask<T> ExecuteReaderAsync<T>(this IDbCommand command,
		Func<IDataReader, ValueTask<T>> transform,
		CommandBehavior behavior,
		CancellationToken cancellationToken = default)
	{
		if (command is null) throw new ArgumentNullException(nameof(command));
		if (transform is null) throw new ArgumentNullException(nameof(transform));
		Contract.EndContractBlock();

		return command is DbCommand c
			// The cast selects the DbCommand overload without allocating a closure.
			? ExecuteReaderAsync(
				c,
				(Func<DbDataReader, ValueTask<T>>)transform,
				behavior, cancellationToken)
			: ExecuteReaderAsyncCore(command, transform, behavior);

#if NET6_0_OR_GREATER
		[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
		static async ValueTask<T> ExecuteReaderAsyncCore(IDbCommand command, Func<IDataReader, ValueTask<T>> transform, CommandBehavior behavior)
		{
			using IDataReader reader = command.OpenAndExecuteReader(behavior);
			return await transform(reader).ConfigureAwait(false);
		}
	}

	/// <inheritdoc cref="ExecuteReaderAsync{T}(DbCommand, Func{DbDataReader, ValueTask{T}}, CommandBehavior, CancellationToken)" path="/*[not(self::param[@name='behavior'])]"/>
	public static ValueTask<T> ExecuteReaderAsync<T>(this DbCommand command,
		Func<DbDataReader, ValueTask<T>> transform,
		CancellationToken cancellationToken = default)
		=> ExecuteReaderAsync(command, transform, CommandBehavior.Default, cancellationToken);

	/// <inheritdoc cref="ExecuteReaderAsync{T}(DbCommand, Func{DbDataReader, T}, CommandBehavior, CancellationToken)"/>
	public static ValueTask<T> ExecuteReaderAsync<T>(this DbCommand command,
		Func<DbDataReader, ValueTask<T>> transform,
		CommandBehavior behavior,
		CancellationToken cancellationToken = default)
		=> ExecuteReaderCoreAsync(command, transform, nameof(transform),
			static (reader, t) => t(reader),
			behavior, cancellationToken);
}
