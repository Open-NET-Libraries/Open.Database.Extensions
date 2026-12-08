namespace Open.Database.Extensions;

// The runs of a definition's call that read output parameters: the outputs of
// an Output<T>() definition, and the captures of a call. A call without
// either never comes here: it runs the methods of DbQueryRunner._.cs, which are
// untouched.
static partial class DbQueryRunner
{
	/// <summary>
	/// The layout of the return code of <c>ExecuteReturnAsync&lt;T&gt;</c>, per
	/// type.
	/// </summary>
	/// <typeparam name="T">The type of the return code.</typeparam>
	static class ReturnOutput<T>
	{
		public static readonly string Display
			= $"ExecuteReturnAsync<{Shape.TypeName(typeof(T))}>()";

		public static readonly OutputLayout Layout = ReturnLayout(Display);
	}

	static OutputLayout ReturnLayout(string display)
		=> new(
			display,
			[new OutputMember(OutputLayout.ReturnValue, display, named: true)],
			[0],
			[OutputLayout.ReturnValue]);

	// The captures' values one after another, then the return code.
	static OutputLayout WithReturn<T>(OutputLayout layout)
		=> new(
			layout.Model,
			layout.Members.Add(
				new OutputMember(
					OutputLayout.ReturnValue,
					ReturnOutput<T>.Display,
					named: true)),
			new int[layout.Members.Length + 1],
			[]);

	// A call that reads an output parameter of a procedure is checked against
	// the procedure's parameter metadata, as a command's call is: read once for
	// a procedure's own set of names, then kept with it.
	static ValueTask EnsureMetadataAsync(
		DbConnection connection,
		DbQuery definition,
		NameSet? names,
		OutputRun output,
		CancellationToken cancellationToken)
		=> output.Layout.HasOutputParameter
			&& names is { NeedsMetadata: true }
			? ProcedureParameterMetadata.EnsureAsync(
				connection,
				definition.CommandText,
				names,
				cancellationToken)
			: default;

	// As Make, then the outputs: resolved with the names and added after the
	// values, which a value of the same name turns into InputOutput.
	static DbCommand MakeWithOutput(
		DbConnection connection,
		DbTransaction? transaction,
		DbQuery definition,
		ParamList call,
		NameSet? names,
		OutputRun output,
		ref BindState bind)
	{
		// The declared delegates wait: an output parameter of the same name is set up first, and they have the last word.
		bind.DeferConfigure = true;
		DbCommand command = Make(
			connection, transaction, definition,
			call, names, ref bind);
		try
		{
			OutputBinding.Resolve(
				output,
				names,
				definition.Kind,
				definition.CommandText);
			int values = command.Parameters.Count;
			OutputBinding.Add(
				command,
				output,
				new OutputBinding.CommandInputs(command, definition, call));
			definition.Configure(command, values);
			return command;
		}
		catch
		{
			command.Dispose();
			throw;
		}
	}

	/// <summary>
	/// Asynchronously runs the output model or the one named output of a
	/// definition made by <c>Output</c>.
	/// </summary>
	/// <typeparam name="TOut">The type read.</typeparam>
	/// <param name="definition">The definition, with its outputs.</param>
	/// <param name="source">The connection, transaction, pool or factory.</param>
	/// <param name="call">The bound parameters.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-call']/*" />
	/// <returns>A task that represents the asynchronous operation; its result is the value.</returns>
	public static ValueTask<TOut> OutputAsync<TOut>(
		DbQuery definition,
		object source,
		ParamList call,
		CancellationToken cancellationToken)
	{
		OutputLayout layout = definition.Output
			?? throw new InvalidOperationException(
				"This call's definition declares no outputs: make it with Output<T>().");
		return ExecuteWithOutputAsync(
			definition, source, call,
			new OutputRun(layout),
			static (command, token) => command.ExecuteNonQueryAsync(token),
			static (_, run) => run.Layout.Members[0].Named
				? Single<TOut>(run)
				: run.Map<TOut>(),
			cancellationToken);
	}

	// A decimal read as decimal (not decimal?) refuses NULL with the message of
	// the declared form.
	static T Single<T>(OutputRun run)
	{
		object? value = run.Value(0);
		return typeof(T) == typeof(decimal) && value is DBNull
			? throw OutputArguments.DecimalNull(
				run.Layout.Members[0].Name,
				OutputForm.Definition)
			: run.Single<T>();
	}

	/// <summary>
	/// Asynchronously runs a write and reads the return code.
	/// </summary>
	/// <typeparam name="T">The type of the return code.</typeparam>
	/// <param name="definition">The definition.</param>
	/// <param name="source">The connection, transaction, pool or factory.</param>
	/// <param name="call">The bound parameters.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-call']/*" />
	/// <param name="captures">The captures beside it, or <see langword="null"/>.</param>
	/// <returns>A task that represents the asynchronous operation; its result is the return code.</returns>
	public static ValueTask<T> ReturnAsync<T>(
		DbQuery definition,
		object source,
		ParamList call,
		CaptureSet? captures,
		CancellationToken cancellationToken)
		=> captures is null
			? ExecuteWithOutputAsync(
				definition, source, call,
				new OutputRun(ReturnOutput<T>.Layout),
				static (command, token) => command.ExecuteNonQueryAsync(token),
				static (_, run) => run.Single<T>(),
				cancellationToken)
			: CapturedAsync(
				definition, source, call,
				captures, WithReturn<T>,
				static (command, token) => command.ExecuteNonQueryAsync(token),
				static (_, run) => RowMap<T>.ConvertScalar(
					run.Value(run.Layout.Members.Length - 1)),
				cancellationToken);

	/// <summary>Asynchronously runs a write that fills captures.</summary>
	/// <param name="definition">The definition.</param>
	/// <param name="source">The connection, transaction, pool or factory.</param>
	/// <param name="call">The bound parameters.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-call']/*" />
	/// <param name="captures">The captures.</param>
	/// <returns>A task that represents the asynchronous operation; its result is the number of rows affected.</returns>
	public static ValueTask<int> NonQueryCapturedAsync(
		DbQuery definition,
		object source,
		ParamList call,
		CaptureSet captures,
		CancellationToken cancellationToken)
		=> CapturedAsync(
			definition, source, call,
			captures, static layout => layout,
			static (command, token) => command.ExecuteNonQueryAsync(token),
			static (count, _) => count,
			cancellationToken);

	/// <summary>Asynchronously runs a scalar query that fills captures.</summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="definition">The definition.</param>
	/// <param name="source">The connection, transaction, pool or factory.</param>
	/// <param name="call">The bound parameters.</param>
	/// <param name="captures">The captures.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-call']/*" />
	/// <returns>A task that represents the asynchronous operation; its result is the value.</returns>
	public static ValueTask<T> ScalarCapturedAsync<T>(
		DbQuery definition,
		object source,
		ParamList call,
		CaptureSet captures,
		CancellationToken cancellationToken)
		=> CapturedAsync(
			definition, source, call,
			captures, static layout => layout,
			static (command, token) => command.ExecuteScalarAsync(token),
			static (value, _) => RowMap<T>.ConvertScalar(
				value,
				nameof(BoundCallExtensions.ExecuteScalarAsync)),
			cancellationToken);

	// Claims the captures, runs, and completes every capture on every exit:
	// the claim is the first statement, reached synchronously from the
	// terminal. The layout function gives what the run reads: the captures'
	// layout as is, or with the return code after it.
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	static async ValueTask<TResult> CapturedAsync<TValue, TResult>(
		DbQuery definition,
		object source,
		ParamList call,
		CaptureHolder captures,
		Func<OutputLayout, OutputLayout> layout,
		Func<DbCommand, CancellationToken, Task<TValue>> execute,
		Func<TValue, OutputRun, TResult> convert,
		CancellationToken cancellationToken)
	{
		CaptureRun run = captures.Start(cancellationToken);
		try
		{
			return await ExecuteWithOutputAsync(
					definition, source, call,
					new OutputRun(layout(run.Set.Layout)),
					execute,
					(value, output) =>
					{
						// The conversion of each capture happens once, there. The
						// terminal's own conversion may still throw: the terminal
						// throws, and the captures keep the values already
						// delivered.
						run.Deliver(output);
						return convert(value, output);
					},
					cancellationToken)
				.ConfigureAwait(false);
		}
		catch (Exception ex)
		{
			run.Fail(ex);
			throw;
		}
		// A finally, not a dispose: whatever the run left pending is completed on
		// every exit, which a dispose cannot express.
		finally
		{
			run.Backstop();
		}
	}

	// A scalar and a write that read outputs: the run of ExecuteAsync, with
	// the outputs resolved and copied off the command before it is disposed.
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	static async ValueTask<TResult> ExecuteWithOutputAsync<TValue, TResult>(
		DbQuery definition,
		object source,
		ParamList call,
		OutputRun output,
		Func<DbCommand, CancellationToken, Task<TValue>> execute,
		Func<TValue, OutputRun, TResult> convert,
		CancellationToken cancellationToken)
	{
		// Cancelled awaited tasks throw, so this does too.
		cancellationToken.ThrowIfCancellationRequested();

		TValue value;
		// The run is a block of its own, so everything is released at its end.
		{
			Lease lease = await Lease
				.OpenAsync(source, cancellationToken)
				.ConfigureAwait(false);
			await using var leaseDisposal = lease.ConfigureAwait(false);
			NameSet? names = null;
			DbCommand built;
			BindState bind = default;
			try
			{
				names = await NamesForAsync(definition, source, lease.Connection, needed: true, cancellationToken)
					.ConfigureAwait(false);
				await EnsureMetadataAsync(
						lease.Connection, definition, names, output,
						cancellationToken)
					.ConfigureAwait(false);
				built = MakeWithOutput(
					lease.Connection, lease.Transaction,
					definition, call, names, output, ref bind);
			}
			catch (Exception ex) when (ProcedureParameterNames.ForgetAfter(names, ex))
			{
				throw;
			}

			if (bind.OverLong is { } over)
			{
				built.Dispose();
				NameSet? fresh = await RereadAsync(names!, definition, source, lease.Connection, cancellationToken)
					.ConfigureAwait(false);
				built = BuildAgain(fresh, over, lease.Connection, lease.Transaction, definition, call, output, ref names);
			}

#if NETSTANDARD2_0
			using DbCommand command = built;
#else
			DbCommand command = built;
			await using var commandDisposal = command.ConfigureAwait(false);
#endif
			try
			{
				value = await execute(command, cancellationToken)
					.ConfigureAwait(false);
			}
			catch (Exception ex) when (ProcedureParameterNames.ForgetAfter(names, ex))
			{
				throw;
			}

			output.Snapshot();
		}

		return convert(value, output);
	}

	/// <summary>
	/// Asynchronously runs the query of a definition's call, passes the reader
	/// to a function and fills captures.
	/// </summary>
	/// <typeparam name="TState">The type of the state passed to the function.</typeparam>
	/// <typeparam name="TResult">The type of the result.</typeparam>
	/// <param name="definition">The definition.</param>
	/// <param name="source">The connection, transaction, pool or factory.</param>
	/// <param name="call">The bound parameters.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-call']/*" />
	/// <param name="captures">The captures: a set to claim, or a run a stream or a buffer has claimed.</param>
	/// <param name="state">The state to pass to <paramref name="transform"/>.</param>
	/// <param name="transform">The function that reads the reader.</param>
	/// <param name="behavior">The behavior to run the reader with.</param>
	/// <returns>A task that represents the asynchronous operation; its result is the result of <paramref name="transform"/>.</returns>
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public static async ValueTask<TResult> RunCapturedAsync<TState, TResult>(
		DbQuery definition,
		object source,
		ParamList call,
		CaptureHolder captures,
		TState state,
		Func<IDataReader, TState, ValueTask<TResult>> transform,
		CommandBehavior behavior,
		CancellationToken cancellationToken)
	{
		CaptureRun run = captures.Start(cancellationToken);
		try
		{
			// Cancelled awaited tasks throw, so this does too.
			cancellationToken.ThrowIfCancellationRequested();
			var output = new OutputRun(run.Set.Layout);

			TResult result;
			{
				Lease lease = await Lease
					.OpenAsync(source, cancellationToken)
					.ConfigureAwait(false);
				await using var leaseDisposal = lease.ConfigureAwait(false);
				NameSet? names = null;
				DbCommand built;
				BindState bind = default;
				try
				{
					names = await NamesForAsync(definition, source, lease.Connection, needed: true, cancellationToken)
						.ConfigureAwait(false);
					await EnsureMetadataAsync(
							lease.Connection, definition, names, output,
							cancellationToken)
						.ConfigureAwait(false);
					built = MakeWithOutput(
						lease.Connection, lease.Transaction,
						definition, call, names, output, ref bind);
				}
				catch (Exception ex) when (ProcedureParameterNames.ForgetAfter(names, ex))
				{
					throw;
				}

				if (bind.OverLong is { } over)
				{
					built.Dispose();
					NameSet? fresh = await RereadAsync(names!, definition, source, lease.Connection, cancellationToken)
						.ConfigureAwait(false);
					built = BuildAgain(fresh, over, lease.Connection, lease.Transaction, definition, call, output, ref names);
				}

#if NETSTANDARD2_0
				using DbCommand command = built;
#else
				DbCommand command = built;
				await using var commandDisposal = command.ConfigureAwait(false);
#endif
				try
				{
					ReaderAbandon.ArmFor(transform, command);
					CommandBehavior b = lease.Behavior(behavior);
					try
					{
						// The reader is closed before the outputs are copied.
						{
							DbDataReader opened;
							try
							{
								opened = await command
									.ExecuteReaderAsync(b, cancellationToken)
									.ConfigureAwait(false);
							}
							catch (Exception ex) when (ProcedureParameterNames.ForgetAfter(names, ex))
							{
								throw;
							}

#if NETSTANDARD2_0
							using DbDataReader reader = opened;
#else
							DbDataReader reader = opened;
							await using var readerDisposal = reader.ConfigureAwait(false);
#endif
							result = await transform(reader, state)
								.ConfigureAwait(false);
						}

						output.Snapshot();
					}
					catch (OperationCanceledException) when (run.StoppedByConsumer)
					{
						// The consumer stopped early (a break, a dispose): the
						// outputs are there because closing the reader drained
						// the rest of the response, and the stream's own stop
						// is not the caller's failure.
						output.Snapshot();
						run.Deliver(output);
						throw;
					}
				}
				catch (DbException ex) when (ProcedureParameterNames.ForgetAfter(names, ex))
				{
					throw;
				}
			}

			run.Deliver(output);
			return result;
		}
		catch (Exception ex)
		{
			run.Fail(ex);
			throw;
		}
		// A finally, not a dispose: whatever the run left pending is completed on
		// every exit, which a dispose cannot express.
		finally
		{
			run.Backstop();
		}
	}
}
