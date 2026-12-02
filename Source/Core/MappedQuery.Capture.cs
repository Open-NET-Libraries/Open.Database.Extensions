namespace Open.Database.Extensions;

// The captures of a mapped query (see Capture.cs). A query keeps only its own
// captures in MappedQueryCore; a run combines them with the command's current
// ones, the command's first. A query without its own runs on its command,
// which fills the command's; a query from a definition has no command and
// fills only its own. Every builder carries them, and they are part of the
// equality by reference. The async run hands them to the command
// (ICaptureRunner); a synchronous run refuses them.
readonly partial struct MappedQueryCore<T>
{
	/// <summary>
	/// Gets the captures a run of this query fills: its own, or else its
	/// command's.
	/// </summary>
	/// <returns>The captures, or <see langword="null"/>.</returns>
	// Every run checks it: the two chokes, the streams, the buffer and
	// CancelOnEarlyStop(). Without a capture it costs a type check of the
	// command and a field read.
	CaptureHolder? Captured()
	{
		if (_captures is not CaptureSet own)
		{
			return _captures ?? (_command as ICaptureRunner)?.Captures;
		}

		// The command's captures as they are now, then the query's own: a
		// capture added to the command after the query was made is filled too.
		return _command is ICaptureRunner { Captures: { } command }
			? own.CombinedWith(command)
			: own;
	}

	/// <summary>
	/// Gets the run a stream or a buffer claimed, or <see langword="null"/>.
	/// </summary>
	public CaptureRun? CapturedRun
		=> _captures as CaptureRun;

	// A query from a definition has no command, so no token of its own.
	CancellationToken CommandToken
		=> _call.IsBound ? default : _command!.CancellationToken;

	/// <summary>
	/// Returns the query with one more capture.
	/// </summary>
	/// <param name="source">The capture, its arguments checked.</param>
	/// <returns>A copy of the query that carries the capture.</returns>
	/// <exception cref="InvalidOperationException">A default value, or a
	/// capture that reads what another one reads.</exception>
	/// <exception cref="InvalidOperationException">The command's type could not
	/// be examined for a re-implemented reader (see
	/// <see cref="ReaderReplacement.Of"/>).</exception>
	/// <exception cref="NotSupportedException">The query does not read from an
	/// expressive command, or the command's type re-implements
	/// <see cref="IExecuteReader"/>, which a capture cannot read
	/// through.</exception>
	public MappedQueryCore<T> WithCapture(ICaptureSource source)
	{
		EnsureCommand();
		if (_call.IsBound)
		{
			// A definition's kind is immutable, so the return code is checked
			// here; a command's type can change, so its check is at the run.
			// A query from a definition has no command: its captures are its
			// own, with nothing to combine and no reader to refuse.
			return new(
				null, _call, _source,
				_skip, _take, Options, Config,
				CaptureSet.WithOnDefinition(
					_captures as CaptureSet, source, _call.Definition.Kind));
		}
		if (_command is not ICaptureRunner runner)
		{
			throw new NotSupportedException(
				CaptureMessages.NotFromCommand(source, _command!.GetType()));
		}
		if (runner.ReplacesReader)
		{
			throw new NotSupportedException(
				CaptureMessages.ReplacedReader(
					source.Display,
					_command!.GetType()));
		}

		// The query keeps only its own. A run takes the command's captures as
		// they are then, first, so the query and the command share the first
		// capture and one run claims them. A conflict with what the command
		// has now is refused here, without storing it.
		if (runner.Captures is { } current)
		{
			foreach (ICaptureSource other in current.Sources)
				CaptureSet.ThrowIfSameOwner(other, source, "query");
		}

		CaptureSet captures = CaptureSet.With(
			_captures as CaptureSet,
			source, onQuery: true);
		return new(
			_command, _call, _source,
			_skip, _take, Options, Config, captures);
	}

	/// <summary>
	/// Returns the query over the run a stream or a buffer claimed; never
	/// handed to a caller.
	/// </summary>
	/// <param name="run">The run.</param>
	/// <returns>The query for the stream or the buffer to read.</returns>
	MappedQueryCore<T> WithRun(CaptureRun run)
		=> new(
			_command, _call, _source,
			_skip, _take, Options, Config, run);

	/// <summary>
	/// Makes the run of a stream, claimed later by its
	/// <c>GetAsyncEnumerator</c>.
	/// </summary>
	/// <param name="captures">The captures.</param>
	/// <param name="cancellationToken">The caller's token.</param>
	/// <returns>The run, not claimed yet.</returns>
	CaptureRun StreamRun(
		CaptureSet captures,
		CancellationToken cancellationToken)
	{
		var run = new CaptureRun(captures);
		run.Owners(cancellationToken, default, CommandToken);
		return run;
	}

	/// <summary>
	/// Starts a pooled buffer that fills captures: claimed at the call, since
	/// the buffer starts its read at the call.
	/// </summary>
	/// <param name="captures">The captures.</param>
	/// <param name="cancellationToken">The caller's token.</param>
	/// <returns>The buffer, already reading.</returns>
	PooledBuffer<T> CapturedBuffer(
		CaptureSet captures,
		CancellationToken cancellationToken)
	{
		CaptureRun run = captures.Claim(cancellationToken);
		run.Owners(cancellationToken, default, CommandToken);
		try
		{
			return new(WithRun(run), Config, cancellationToken);
		}
		catch (Exception ex)
		{
			// The read did not start (a scheduler that refused it): the
			// captures are completed with its failure.
			run.Fail(ex);
			throw;
		}
	}
}

public readonly partial record struct MappedQuery<T>
{
	/// <summary>
	/// Reads the command's output parameters into a <typeparamref name="TOut"/>
	/// when the query's terminal runs: a model by its members, or one value by
	/// the name of the variable.
	/// </summary>
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-model']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='out-name-param']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-query']/*" />
	public MappedQuery<T> CaptureOutput<TOut>(
		out DbCapture<TOut> output,
		[CallerArgumentExpression(nameof(output))] string? name = null)
	{
		CaptureSource<TOut> source = Captures.Output<TOut>(name);
		MappedQuery<T> captured = new(_core.WithCapture(source));
		output = new(source);
		return captured;
	}

	/// <summary>
	/// Reads one <see cref="decimal"/> output parameter of the given precision
	/// and scale when the query's terminal runs.
	/// </summary>
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-shaped']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='out-name-param']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-query']/*" />
	public MappedQuery<T> CaptureOutput(
		out DbCapture<decimal> value,
		byte precision,
		byte scale,
		[CallerArgumentExpression(nameof(value))] string? name = null)
	{
		CaptureSource<decimal> source = Captures.Shaped(name, precision, scale);
		MappedQuery<T> captured = new(_core.WithCapture(source));
		value = new(source);
		return captured;
	}

	/// <summary>
	/// Reads one <see cref="decimal"/> output parameter of the given precision
	/// and scale when the query's terminal runs.
	/// </summary>
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-decimal']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='out-name-param']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-query']/*" />
	public MappedQuery<T> CaptureOutputDecimal(
		out DbCapture<decimal?> value,
		byte precision,
		byte scale,
		[CallerArgumentExpression(nameof(value))] string? name = null)
	{
		CaptureSource<decimal?> source = Captures.Decimal(name, precision, scale);
		MappedQuery<T> captured = new(_core.WithCapture(source));
		value = new(source);
		return captured;
	}

	/// <summary>
	/// Reads the stored procedure's return code, converted to
	/// <typeparamref name="TValue"/>, when the query's terminal runs.
	/// </summary>
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-return']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-query']/*" />
	public MappedQuery<T> CaptureReturn<TValue>(
		out DbCapture<TValue> returnCode)
	{
		CaptureSource<TValue> source = Captures.Return<TValue>();
		MappedQuery<T> captured = new(_core.WithCapture(source));
		returnCode = new(source);
		return captured;
	}
}

public readonly partial record struct MappedQueryWithSkip<T>
{
	/// <inheritdoc
	///  cref="MappedQuery{T}.CaptureOutput{TOut}(out DbCapture{TOut}, string)"/>
	public MappedQueryWithSkip<T> CaptureOutput<TOut>(
		out DbCapture<TOut> output,
		[CallerArgumentExpression(nameof(output))] string? name = null)
	{
		CaptureSource<TOut> source = Captures.Output<TOut>(name);
		MappedQueryWithSkip<T> captured = new(_core.WithCapture(source));
		output = new(source);
		return captured;
	}

	/// <inheritdoc
	///  cref="MappedQuery{T}.CaptureOutput(out DbCapture{decimal}, byte, byte, string)"/>
	public MappedQueryWithSkip<T> CaptureOutput(
		out DbCapture<decimal> value,
		byte precision,
		byte scale,
		[CallerArgumentExpression(nameof(value))] string? name = null)
	{
		CaptureSource<decimal> source = Captures.Shaped(name, precision, scale);
		MappedQueryWithSkip<T> captured = new(_core.WithCapture(source));
		value = new(source);
		return captured;
	}

	/// <inheritdoc
	///  cref="MappedQuery{T}.CaptureOutputDecimal(out DbCapture{decimal?}, byte, byte, string)"/>
	public MappedQueryWithSkip<T> CaptureOutputDecimal(
		out DbCapture<decimal?> value,
		byte precision,
		byte scale,
		[CallerArgumentExpression(nameof(value))] string? name = null)
	{
		CaptureSource<decimal?> source = Captures.Decimal(name, precision, scale);
		MappedQueryWithSkip<T> captured = new(_core.WithCapture(source));
		value = new(source);
		return captured;
	}

	/// <inheritdoc
	///  cref="MappedQuery{T}.CaptureReturn{TValue}(out DbCapture{TValue})"/>
	public MappedQueryWithSkip<T> CaptureReturn<TValue>(
		out DbCapture<TValue> returnCode)
	{
		CaptureSource<TValue> source = Captures.Return<TValue>();
		MappedQueryWithSkip<T> captured = new(_core.WithCapture(source));
		returnCode = new(source);
		return captured;
	}
}

public readonly partial record struct MappedQueryWithTake<T>
{
	/// <inheritdoc
	///  cref="MappedQuery{T}.CaptureOutput{TOut}(out DbCapture{TOut}, string)"/>
	public MappedQueryWithTake<T> CaptureOutput<TOut>(
		out DbCapture<TOut> output,
		[CallerArgumentExpression(nameof(output))] string? name = null)
	{
		CaptureSource<TOut> source = Captures.Output<TOut>(name);
		MappedQueryWithTake<T> captured = new(_core.WithCapture(source));
		output = new(source);
		return captured;
	}

	/// <inheritdoc
	///  cref="MappedQuery{T}.CaptureOutput(out DbCapture{decimal}, byte, byte, string)"/>
	public MappedQueryWithTake<T> CaptureOutput(
		out DbCapture<decimal> value,
		byte precision,
		byte scale,
		[CallerArgumentExpression(nameof(value))] string? name = null)
	{
		CaptureSource<decimal> source = Captures.Shaped(name, precision, scale);
		MappedQueryWithTake<T> captured = new(_core.WithCapture(source));
		value = new(source);
		return captured;
	}

	/// <inheritdoc
	///  cref="MappedQuery{T}.CaptureOutputDecimal(out DbCapture{decimal?}, byte, byte, string)"/>
	public MappedQueryWithTake<T> CaptureOutputDecimal(
		out DbCapture<decimal?> value,
		byte precision,
		byte scale,
		[CallerArgumentExpression(nameof(value))] string? name = null)
	{
		CaptureSource<decimal?> source = Captures.Decimal(name, precision, scale);
		MappedQueryWithTake<T> captured = new(_core.WithCapture(source));
		value = new(source);
		return captured;
	}

	/// <inheritdoc
	///  cref="MappedQuery{T}.CaptureReturn{TValue}(out DbCapture{TValue})"/>
	public MappedQueryWithTake<T> CaptureReturn<TValue>(
		out DbCapture<TValue> returnCode)
	{
		CaptureSource<TValue> source = Captures.Return<TValue>();
		MappedQueryWithTake<T> captured = new(_core.WithCapture(source));
		returnCode = new(source);
		return captured;
	}
}

