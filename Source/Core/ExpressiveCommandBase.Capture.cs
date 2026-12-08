using System.Diagnostics;
using System.Globalization;

namespace Open.Database.Extensions;

/// <summary>
/// A command or the call of a command that a mapped query can hand its captures
/// to.
/// </summary>
/// <remarks>
/// Implemented by the expressive commands only, which add the output
/// parameters; a mapped query over any other source refuses a capture at the
/// capture call.
/// </remarks>
interface ICaptureRunner
{
	/// <summary>Gets the captures attached to the command, or
	/// <see langword="null"/>.</summary>
	CaptureSet? Captures { get; }

	/// <summary>Gets whether the command's type re-implements
	/// <see cref="IExecuteReader"/>, which a capture cannot read
	/// through.</summary>
	/// <exception cref="InvalidOperationException">The type could not be
	/// examined.</exception>
	bool ReplacesReader { get; }

	/// <summary>Executes a reader on the command, filling the given
	/// captures.</summary>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <typeparam name="TResult">The type of the result.</typeparam>
	/// <param name="captures">The captures: a set to claim, or a run a stream
	/// or a buffer has claimed.</param>
	/// <param name="state">The state.</param>
	/// <param name="transform">The function that reads the rows.</param>
	/// <param name="behavior">The behavior the reader is asked for.</param>
	/// <param name="cancellationToken">The token that governs the call.</param>
	/// <returns>A task that produces the result of
	/// <paramref name="transform"/>.</returns>
	ValueTask<TResult> ExecuteReaderAsync<TState, TResult>(
		CaptureHolder captures,
		TState state,
		Func<IDataReader, TState, ValueTask<TResult>> transform,
		CommandBehavior behavior,
		CancellationToken cancellationToken);
}

// The captures of a command, and the run that fills the captures of a command
// or of a mapped query over it. A call without a capture pays one null check
// where it starts: ExecuteCoreAsync, ExecuteCore, ExecuteAsync,
// ExecuteReturnAsync.
public abstract partial class ExpressiveCommandBase<
	TConnection,
	TCommand,
	TReader,
	TDbType,
	TThis>
		: ICaptureRunner
		where TConnection : class, IDbConnection
		where TCommand : class, IDbCommand
		where TReader : class, IDataReader
		where TDbType : struct
		where TThis : ExpressiveCommandBase<
			TConnection,
			TCommand,
			TReader,
			TDbType,
			TThis>
{
	/// <summary>
	/// The captures attached to this command, or <see langword="null"/>.
	/// </summary>
	/// <remarks>
	/// A capture call replaces it with a new set (the command is mutable, as
	/// <c>AddParam</c> is); a query made by <c>Map</c> runs on the
	/// command and so uses it too, and the first run, by either route, claims
	/// it.
	/// </remarks>
	CaptureSet? _captures;

	/// <summary>
	/// Reads the command's output parameters into a <typeparamref name="TOut"/>
	/// when the next terminal runs it: a model by its members, or one value by
	/// the name of the variable.
	/// </summary>
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-model']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='out-name-param']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-returns-command']/*" />
	public TThis CaptureOutput<TOut>(
		out DbCapture<TOut> output,
		[CallerArgumentExpression(nameof(output))] string? name = null)
	{
		CaptureSource<TOut> source = Captures.Output<TOut>(name);
		Attach(source);
		output = new(source);
		return (TThis)this;
	}

	/// <summary>
	/// Reads one <see cref="decimal"/> output parameter of the given precision
	/// and scale when the next terminal runs the command.
	/// </summary>
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-shaped']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='out-name-param']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-returns-command']/*" />
	public TThis CaptureOutput(
		out DbCapture<decimal> value,
		byte precision,
		byte scale,
		[CallerArgumentExpression(nameof(value))] string? name = null)
	{
		CaptureSource<decimal> source = Captures.Shaped(name, precision, scale);
		Attach(source);
		value = new(source);
		return (TThis)this;
	}

	/// <summary>
	/// Reads one <see cref="decimal"/> output parameter of the given precision
	/// and scale, as <see langword="null"/> when it is NULL, when the next
	/// terminal runs the command.
	/// </summary>
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-decimal']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='out-name-param']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-returns-command']/*" />
	public TThis CaptureOutputDecimal(
		out DbCapture<decimal?> value,
		byte precision,
		byte scale,
		[CallerArgumentExpression(nameof(value))] string? name = null)
	{
		CaptureSource<decimal?> source = Captures.Decimal(name, precision, scale);
		Attach(source);
		value = new(source);
		return (TThis)this;
	}

	/// <summary>
	/// Reads the stored procedure's return code, converted to
	/// <typeparamref name="TValue"/>, when the next terminal runs the command.
	/// </summary>
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-return']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-returns-command']/*" />
	public TThis CaptureReturn<TValue>(out DbCapture<TValue> returnCode)
	{
		CaptureSource<TValue> source = Captures.Return<TValue>();
		Attach(source);
		returnCode = new(source);
		return (TThis)this;
	}

	void Attach(ICaptureSource source)
		=> _captures = CaptureSet.WithOnCommand(_captures, source);

	CaptureSet? ICaptureRunner.Captures
		=> _captures;

	/// <summary>
	/// Gets whether this is exactly one of the library's own command types,
	/// which never re-implement the reader, so a capture needs no lookup.
	/// </summary>
	/// <remarks>
	/// Overridden by each concrete library command as an exact type test
	/// (those types are not sealed, and a subclass is looked up).
	/// </remarks>
	internal virtual bool IsLibraryCommand
		=> false;

	bool ICaptureRunner.ReplacesReader
		=> !IsLibraryCommand && ReaderReplacement.Of(GetType());

	ValueTask<TResult> ICaptureRunner.ExecuteReaderAsync<TState, TResult>(
		CaptureHolder captures,
		TState state,
		Func<IDataReader, TState, ValueTask<TResult>> transform,
		CommandBehavior behavior,
		CancellationToken cancellationToken)
		=> ExecuteReaderCoreAsync(
			state,
			transform,
			behavior,
			cancellationToken,
			captures);

	/// <summary>
	/// Runs a function on the command for a call that fills captures.
	/// </summary>
	/// <remarks>
	/// Its first statement is the claim (the arm), reached synchronously from
	/// every async terminal.
	/// The state of the command's own run is a
	/// <see cref="CapturedCall{TState, TResult}"/>, so the build step adds the
	/// captures' parameters,
	/// and the captures are completed when the function returns, after the
	/// reader is closed.
	/// Every exit completes every capture: a failure faults them (or cancels
	/// them, for the caller's cancel), and the backstop in the
	/// <see langword="finally"/> completes any the run missed.
	/// </remarks>
	/// <typeparam name="TState">The type of the state of the
	/// terminal.</typeparam>
	/// <typeparam name="TResult">The type of the result.</typeparam>
	/// <param name="captures">The captures: a set to claim, or a run a stream
	/// or a buffer has claimed.</param>
	/// <param name="state">The state of the terminal.</param>
	/// <param name="func">The function of the terminal.</param>
	/// <param name="cancellationToken">The token that governs the call.</param>
	/// <returns>A task that produces the result of
	/// <paramref name="func"/>.</returns>
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	async ValueTask<TResult> ExecuteCapturedAsync<TState, TResult>(
		CaptureHolder captures,
		TState state,
		Func<TCommand, ConnectionState, TState, ValueTask<TResult>> func,
		CancellationToken cancellationToken)
	{
		CaptureRun run = captures.Start(cancellationToken);
		try
		{
			Debug.Assert(
				typeof(TState) != typeof(OutputRun),
				"ExecuteOutputAsync refuses a command that carries a capture "
				+ "at its call.");

			// Checked here, not at the capture call: the command's type can be
			// set after a capture is added.
			if (run.Set.ReadsReturn)
			{
				ThrowIfNoReturnCode();
			}

			return await ExecutePlainAsync(
					new CapturedCall<TState, TResult>(run, state, func),
					CapturedCall<TState, TResult>.Invoke,
					cancellationToken)
				.ConfigureAwait(false);
		}
		catch (Exception ex)
		{
			run.Fail(ex);
			throw;
		}
		finally
		{
			run.Backstop();
		}
	}

	/// <summary>
	/// A call that fills captures: the captures' output parameters, and the
	/// terminal's own state and function.
	/// </summary>
	/// <typeparam name="TState">The type of the state of the
	/// terminal.</typeparam>
	/// <typeparam name="TResult">The type of the result.</typeparam>
	sealed class CapturedCall<TState, TResult>(
		CaptureRun run,
		TState state,
		Func<TCommand, ConnectionState, TState, ValueTask<TResult>> func)
		: OutputRun(run.Set.Layout)
	{
		readonly CaptureRun _run = run;
		readonly TState _state = state;
		readonly Func<TCommand, ConnectionState, TState, ValueTask<TResult>>
			_func = func;

		/// <summary>The function the command's run calls: the terminal's
		/// function, then the captures.</summary>
		public static readonly
			Func<TCommand, ConnectionState, OutputRun, ValueTask<TResult>>
			Invoke = InvokeAsync;

#if NET6_0_OR_GREATER
		[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
		static async ValueTask<TResult> InvokeAsync(
			TCommand command,
			ConnectionState prior,
			OutputRun output)
		{
			var call = (CapturedCall<TState, TResult>)output;
			TResult result;
			try
			{
				result = await call._func(command, prior, call._state)
					.ConfigureAwait(false);
			}
			catch (OperationCanceledException)
				when (call._run.StoppedByConsumer)
			{
				// The consumer stopped early (a break, a dispose), so no
				// read-through ran: the outputs are there because the
				// provider's close of the reader drained the rest of the
				// response (SqlClient does). The stream's own stop is not
				// the caller's failure.
				call._run.Deliver(call);
				throw;
			}

			call._run.Deliver(call);
			return result;
		}
	}

	/// <summary>
	/// Refuses <c>ExecuteOutputAsync</c> on a command that carries a capture:
	/// two readers of one parameter set.
	/// </summary>
	/// <param name="callFormat">The <c>ExecuteOutputAsync</c> form, for the
	/// message, with <c>{0}</c> where the model goes.</param>
	/// <param name="model">The model's type name, or the parameter's name in
	/// the named form.</param>
	/// <exception cref="InvalidOperationException">The command carries a
	/// capture; the capture is completed with the same exception.</exception>
	// The text is formatted only on the refusal: a call without a capture
	// allocates nothing here.
	void RefuseBesideCaptures(string callFormat, string model)
	{
		if (_captures is { } captures)
		{
			string call = string.Format(
				CultureInfo.InvariantCulture,
				callFormat,
				model);
			throw captures.Refuse(
				new InvalidOperationException(
					CaptureMessages.OutputBeside(captures, call)));
		}
	}

	/// <summary>
	/// Throws when the command's token or the call's is canceled; a capture on
	/// the command is completed as canceled.
	/// </summary>
	/// <param name="callToken">The token passed to the terminal.</param>
	/// <exception cref="OperationCanceledException">A token is
	/// canceled.</exception>
	void ThrowIfCanceled(CancellationToken callToken)
	{
		CancellationToken canceled = CancellationToken.IsCancellationRequested
			? CancellationToken
			: callToken;
		if (!canceled.IsCancellationRequested) return;

		var exception = new OperationCanceledException(canceled);
		if (_captures is { } captures)
		{
			throw captures.Refuse(exception, canceled);
		}

		throw exception;
	}
}
