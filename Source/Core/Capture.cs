using System.Diagnostics;

namespace Open.Database.Extensions;

// The captures (CaptureOutput, CaptureOutputDecimal, CaptureReturn) of a
// command or a mapped query, and the run that fills them.
//
// A capture call makes one source (a TaskCompletionSource the run completes)
// and attaches it to the chain as a new, immutable CaptureSet: the sources so
// far plus the new one. The command holds its set in one field; a mapped
// query keeps only its own in MappedQueryCore, and a run combines them with
// the command's current set, the command's first. A query without its own runs
// on its command's set: Map<T>() shares the command's capture, and the first
// run by either route takes it. A query from a definition has no command.
//
// The claim (the arm) is a compare-exchange on the set's first source. A set
// only ever grows at its end, so two chain values that share a capture share
// that first source, and one run wins whatever route it takes; the loser throws
// the second-run message and touches nothing. The claim makes a CaptureRun: the
// state of the one run that fills the sources.
//
// The run is ExpressiveCommandBase.ExecuteCapturedAsync. It passes a
// CapturedCall, which is an OutputRun of the set's combined layout, as the
// state of the command's own run, so the build step adds the captures'
// parameters exactly as it does for ExecuteOutputAsync (matching, the wire
// rules, the InputOutput merge, the messages). The sources are completed when
// the command's function returns, after the reader is closed: once for the
// whole set, before the terminal's own task completes.
/// <summary>
/// What a capture reads.
/// </summary>
enum CaptureKind : byte
{
	/// <summary>An output model: <c>CaptureOutput(out DbCapture&lt;TOut&gt;)</c>.</summary>
	Model,

	/// <summary>One output parameter by name:
	/// <c>CaptureOutput(out DbCapture&lt;int&gt; total)</c> and
	/// <c>CaptureOutputDecimal</c>.</summary>
	Named,

	/// <summary>The return code: <c>CaptureReturn&lt;TValue&gt;</c>.</summary>
	Return,
}

/// <summary>
/// One capture, without its type: what it reads, and its state.
/// </summary>
interface ICaptureSource
{
	/// <summary>Gets the capture for the messages, such as
	/// <c>CaptureOutput&lt;PageInfo&gt;</c>.</summary>
	string Display { get; }

	/// <summary>Gets what the capture reads.</summary>
	CaptureKind Kind { get; }

	/// <summary>Gets the parameter's name of a named capture, or
	/// <see langword="null"/>.</summary>
	string? Name { get; }

	/// <summary>Gets the type the capture reads into, for the
	/// messages.</summary>
	string Model { get; }

	/// <summary>Gets the values the capture adds to the call, in
	/// order.</summary>
	ImmutableArray<OutputMember> Members { get; }

	/// <summary>Gets whether the capture reads the return code
	/// (<c>CaptureReturn</c>, or a model with a <c>ReturnValue</c>
	/// member).</summary>
	bool ReadsReturn { get; }

	/// <summary>Gets whether the capture is complete.</summary>
	bool IsCompleted { get; }

	/// <summary>Moves the capture from not started to armed.</summary>
	/// <returns><see langword="true"/> if this call armed it;
	/// <see langword="false"/> if it was armed before.</returns>
	bool TryArm();

	/// <summary>Marks the capture as belonging to a stream whose enumerator is
	/// open.</summary>
	void BeginStream();

	/// <summary>Marks the capture's stream as no longer open.</summary>
	void EndStream();

	/// <summary>Completes the capture from the values of the call, once the
	/// response is complete.</summary>
	/// <param name="call">The call.</param>
	/// <param name="start">The index of the capture's first value in the
	/// call.</param>
	void Deliver(OutputRun call, int start);

	/// <summary>Faults the capture, if it is not complete.</summary>
	/// <param name="exception">The exception.</param>
	/// <returns><see langword="true"/> if this call completed it.</returns>
	bool TrySetException(Exception exception);

	/// <summary>Cancels the capture, if it is not complete.</summary>
	/// <param name="cancellationToken">The token that was canceled.</param>
	/// <returns><see langword="true"/> if this call completed it.</returns>
	bool TrySetCanceled(CancellationToken cancellationToken);

	/// <summary>Marks a fault of the capture as seen, so it is not reported
	/// again as unobserved.</summary>
	void Observe();
}

/// <summary>
/// One capture: the task the run completes, and the state the awaiters check.
/// </summary>
/// <typeparam name="T">The type of the value.</typeparam>
/// <param name="display">The capture for the messages.</param>
/// <param name="kind">What the capture reads.</param>
abstract class CaptureSource<T>(string display, CaptureKind kind)
	: TaskCompletionSource<T>(
		TaskCreationOptions.RunContinuationsAsynchronously),
		ICaptureSource
{
	const int NotStarted = 0;
	const int Armed = 1;
	const int StreamOpen = 2;

	// Only moves forward from NotStarted; StreamOpen and Armed alternate while
	// a stream's enumerator is open.
	int _state;

	public string Display { get; } = display;

	public CaptureKind Kind { get; } = kind;

	public virtual string? Name => null;

	public string Model => Shape.TypeName(typeof(T));

	public abstract ImmutableArray<OutputMember> Members { get; }

	public virtual bool ReadsReturn => Kind == CaptureKind.Return;

	public bool IsCompleted => Task.IsCompleted;

	public bool TryArm()
		=> Interlocked.CompareExchange(ref _state, Armed, NotStarted)
			== NotStarted;

	public void BeginStream()
		=> Volatile.Write(ref _state, StreamOpen);

	public void EndStream()
		=> Volatile.Write(ref _state, Armed);

	public void Observe()
		=> _ = Task.Exception;

	public void Deliver(OutputRun call, int start)
	{
		// The conversion happens once, here; its failure is the capture's,
		// never the terminal's.
		T value;
		try
		{
			value = Read(call, start);
		}
		catch (Exception ex)
		{
			TrySetException(ex);
			return;
		}

		TrySetResult(value);
	}

	/// <summary>Reads the capture's value from the call.</summary>
	/// <param name="call">The call, its values delivered.</param>
	/// <param name="start">The index of the capture's first value.</param>
	/// <returns>The value.</returns>
	protected abstract T Read(OutputRun call, int start);

	/// <summary>
	/// Gets the task of a capture whose terminal was called, for
	/// <c>AsTask</c>, which a stream's loop may hand on.
	/// </summary>
	/// <returns>The task.</returns>
	/// <exception cref="InvalidOperationException">The terminal was not
	/// called.</exception>
	public Task<T> Started()
	{
		if (Volatile.Read(ref _state) == NotStarted)
		{
			throw new InvalidOperationException(
				CaptureMessages.NotStarted(Display));
		}

		return Task;
	}

	/// <summary>
	/// Gets the task of a capture that may be awaited now, for
	/// <c>GetAwaiter</c> and <c>ConfigureAwait</c>: refuses one whose terminal
	/// was not called, and one whose stream is still open.
	/// </summary>
	/// <returns>The task.</returns>
	/// <exception cref="InvalidOperationException">The terminal was not called,
	/// or the stream is still open.</exception>
	public Task<T> Awaited()
	{
		Task<T> task = Started();
		if (!task.IsCompleted && Volatile.Read(ref _state) == StreamOpen)
		{
			throw new InvalidOperationException(
				CaptureMessages.StreamOpen(Display));
		}

		return task;
	}
}

/// <summary>
/// A capture of an output model.
/// </summary>
/// <typeparam name="TOut">The model type.</typeparam>
/// <param name="layout">The model's layout.</param>
/// <param name="receivedName">The name the capture was given, which a model does not use, or <see langword="null"/>.</param>
sealed class ModelCapture<TOut>(OutputLayout layout, string? receivedName)
	: CaptureSource<TOut>(CaptureCall(), CaptureKind.Model)
{
	static string CaptureCall()
		=> $"CaptureOutput(out DbCapture<{Shape.TypeName(typeof(TOut))}>)";

	// The members named for the messages as members of this capture.
	public override ImmutableArray<OutputMember> Members { get; }
		= Named(layout, receivedName);

	public override bool ReadsReturn => layout.HasReturnValue;

	static ImmutableArray<OutputMember> Named(
		OutputLayout layout,
		string? receivedName)
	{
		string capture = CaptureCall();
		var members = ImmutableArray.CreateBuilder<OutputMember>(
			layout.Members.Length);
		foreach (OutputMember member in layout.Members)
		{
			members.Add(new OutputMember(
				member,
				$"{member.Display} of {capture}",
				OutputForm.Capture,
				receivedName));
		}

		return members.MoveToImmutable();
	}

	// As OutputRun.Map, over this capture's own values.
	protected override TOut Read(OutputRun call, int start)
	{
		var row = new object?[layout.Labels.Length];
		for (int i = 0; i < layout.Members.Length; i++)
		{
			row[layout.Cells[i]] = call.Value(start + i);
		}

		return RowMap<TOut>.Default.ArrayMapper(layout.Labels)(row);
	}
}

/// <summary>
/// A capture of one output parameter by name.
/// </summary>
/// <typeparam name="TValue">The type of the value.</typeparam>
/// <param name="layout">The layout of the one value.</param>
/// <param name="name">The parameter's name.</param>
/// <param name="display">The capture for the messages.</param>
sealed class NamedCapture<TValue>(
	OutputLayout layout,
	string name,
	string display)
	: CaptureSource<TValue>(display, CaptureKind.Named)
{
	public override string? Name => name;

	public override ImmutableArray<OutputMember> Members => layout.Members;

	// As OutputRun.Single; a decimal (not decimal?) refuses NULL with the
	// message of the named form.
	protected override TValue Read(OutputRun call, int start)
	{
		object? value = call.Value(start);
		if (typeof(TValue) == typeof(decimal) && value is DBNull)
		{
			throw OutputArguments.DecimalNull(name, OutputForm.Capture);
		}

		return RowMap<TValue>.ConvertScalar(value);
	}
}

/// <summary>
/// A capture of the return code.
/// </summary>
/// <typeparam name="TValue">The type of the value.</typeparam>
sealed class ReturnCapture<TValue>()
	: CaptureSource<TValue>(
		Call(),
		CaptureKind.Return)
{
	public override ImmutableArray<OutputMember> Members { get; }
		= [new OutputMember(
			OutputLayout.ReturnValue,
			Call(),
			named: true)];

	// How the messages name the call.
	static string Call()
		=> $"CaptureReturn<{Shape.TypeName(typeof(TValue))}>";

	// As ExecuteReturnAsync<T>().
	protected override TValue Read(OutputRun call, int start)
		=> RowMap<TValue>.ConvertScalar(call.Value(start));
}

/// <summary>
/// The captures a chain carries: what attaches them (<see cref="CaptureSet"/>),
/// or one run that fills them (<see cref="CaptureRun"/>).
/// </summary>
abstract class CaptureHolder
{
	/// <summary>Gets the captures.</summary>
	public abstract CaptureSet Set { get; }

	/// <summary>Takes the captures for the run that is starting: claims them,
	/// or enters the run that already did.</summary>
	/// <param name="cancellationToken">The token that governs the call.</param>
	/// <returns>The run.</returns>
	/// <exception cref="InvalidOperationException">The captures were used by an
	/// earlier run.</exception>
	public abstract CaptureRun Start(CancellationToken cancellationToken);

	/// <summary>Refuses the call: claims the captures (or throws that they were
	/// used) and completes every one with the exception.</summary>
	/// <param name="exception">The exception the call throws.</param>
	/// <param name="cancellationToken">The token, for a refusal that is a
	/// cancel.</param>
	/// <returns><paramref name="exception"/>, to throw.</returns>
	/// <exception cref="InvalidOperationException">The captures were used by an
	/// earlier run.</exception>
	public abstract Exception Refuse(
		Exception exception,
		CancellationToken cancellationToken = default);

	/// <summary>Makes the exception of a synchronous terminal, which claims
	/// nothing.</summary>
	/// <returns>The exception.</returns>
	public InvalidOperationException SyncRefused()
		=> new(CaptureMessages.Sync(Set));
}

/// <summary>
/// The captures attached to a chain value: immutable, so a copy made before a
/// capture has none.
/// </summary>
sealed class CaptureSet : CaptureHolder
{
	CaptureSet(ICaptureSource[] sources, bool onQuery)
	{
		Sources = sources;
		OnQuery = onQuery;
		Displays = sources.Length == 1
			? sources[0].Display
			: string.Join(" and ", sources.Select(static s => s.Display));

		// One layout for the call, the captures' values one after another.
		var members = ImmutableArray.CreateBuilder<OutputMember>();
		Starts = new int[sources.Length];
		for (int i = 0; i < sources.Length; i++)
		{
			Starts[i] = members.Count;
			members.AddRange(sources[i].Members);
			ReadsReturn |= sources[i].ReadsReturn;
		}

		Layout = new OutputLayout(
			Displays,
			members.ToImmutable(),
			new int[members.Count],
			[]);
	}

	/// <summary>The captures, in the order they were attached.</summary>
	public readonly ICaptureSource[] Sources;

	/// <summary>The index of each capture's first value in
	/// <see cref="Layout"/>.</summary>
	public readonly int[] Starts;

	/// <summary>Every value the captures read, as one call reads
	/// them.</summary>
	public readonly OutputLayout Layout;

	/// <summary>Whether a capture was attached on a mapped query (the messages
	/// say "query"), not on the command.</summary>
	public readonly bool OnQuery;

	/// <summary>Whether a capture reads the return code.</summary>
	public readonly bool ReadsReturn;

	/// <summary>The captures for the messages.</summary>
	public readonly string Displays;

	public override CaptureSet Set => this;

	/// <summary>Gets the word the messages use for the chain: "query" or
	/// "command".</summary>
	public string Noun => OnQuery ? "query" : "command";

	/// <summary>
	/// Returns the captures of a command with one more, after checking that it
	/// reads nothing another one reads.
	/// </summary>
	/// <param name="set">The captures so far, or
	/// <see langword="null"/>.</param>
	/// <param name="source">The new capture.</param>
	/// <returns>The new set.</returns>
	/// <exception cref="InvalidOperationException">The capture reads what
	/// another capture reads.</exception>
	public static CaptureSet WithOnCommand(
		CaptureSet? set,
		ICaptureSource source)
	{
		Debug.Assert(set?.OnQuery != true);
		return set?.Added(source) ?? new([source], onQuery: false);
	}

	/// <summary>
	/// Returns the captures of a mapped query with one more, as
	/// <see cref="WithOnCommand"/> does.
	/// </summary>
	/// <param name="set">The captures so far, or
	/// <see langword="null"/>.</param>
	/// <param name="source">The new capture.</param>
	/// <returns>The new set.</returns>
	/// <exception cref="InvalidOperationException">The capture reads what
	/// another capture reads.</exception>
	public static CaptureSet WithOnQuery(
		CaptureSet? set,
		ICaptureSource source)
	{
		Debug.Assert(set?.OnQuery != false);
		return set?.Added(source) ?? new([source], onQuery: true);
	}

	// The set is on a command or on a query for good: the new one is as well,
	// and the messages say which.
	CaptureSet Added(ICaptureSource source)
	{
		foreach (ICaptureSource other in Sources)
			ThrowIfSameOwner(other, source, Noun);

		return new([.. Sources, source], OnQuery);
	}

	/// <summary>
	/// Returns the captures of a definition's call with one more, as
	/// <see cref="WithOnQuery"/> does.
	/// </summary>
	/// <remarks>
	/// A definition's kind never changes, so a capture of the return code is
	/// checked here, at the call; a command's type can, so a command checks
	/// it when the run starts.
	/// </remarks>
	/// <param name="set">The captures so far, or
	/// <see langword="null"/>.</param>
	/// <param name="source">The new capture.</param>
	/// <param name="kind">The definition's kind.</param>
	/// <returns>The new set.</returns>
	/// <exception cref="InvalidOperationException">The capture reads the
	/// return code of a definition that is not a stored procedure, or reads
	/// what another capture reads.</exception>
	public static CaptureSet WithOnDefinition(
		CaptureSet? set,
		ICaptureSource source,
		CommandType kind)
	{
		if (source.ReadsReturn && kind != CommandType.StoredProcedure)
		{
			throw new InvalidOperationException(
				CaptureMessages.NotProcedure(source));
		}

		return WithOnQuery(set, source);
	}

	/// <summary>
	/// Returns what a run of a query fills when the query has captures of its
	/// own and its command has some too: the command's, then the query's.
	/// </summary>
	/// <param name="command">The command's captures.</param>
	/// <param name="own">The query's own captures.</param>
	/// <returns>A set of the command's sources, then the query's own.</returns>
	/// <exception cref="InvalidOperationException">A capture of the command
	/// and one of the query read the same output or the return code: the
	/// command got its capture after the query was made.</exception>
	public static CaptureSet Combine(CaptureSet command, CaptureSet own)
	{
		foreach (ICaptureSource first in command.Sources)
		{
			foreach (ICaptureSource second in own.Sources)
				ThrowIfSameOwner(first, second, "query");
		}

		return new([.. command.Sources, .. own.Sources], onQuery: true);
	}

	/// <summary>
	/// The last set made by <see cref="CombinedWith"/>, with the command's set
	/// it was made for.
	/// </summary>
	sealed class Combination(CaptureSet command, CaptureSet result)
	{
		public readonly CaptureSet Command = command;

		public readonly CaptureSet Result = result;
	}

	Combination? _combined;

	/// <summary>
	/// Gets what a run fills: the command's captures as they are now,
	/// combined with these (see <see cref="Combine"/>).
	/// </summary>
	/// <remarks>
	/// The last answer is kept for the command's set it was made for, so the
	/// calls of one run (a stream and its reader, say) get the same set.
	/// </remarks>
	/// <param name="command">The command's captures now.</param>
	/// <returns>The set the run claims.</returns>
	/// <exception cref="InvalidOperationException">See
	/// <see cref="Combine"/>.</exception>
	public CaptureSet CombinedWith(CaptureSet command)
	{
		Combination? last = Volatile.Read(ref _combined);
		if (last is not null && ReferenceEquals(last.Command, command))
			return last.Result;

		// Two threads may both combine: the sets are the same.
		var made = new Combination(command, Combine(command, this));
		Volatile.Write(ref _combined, made);
		return made.Result;
	}

	// One owner per output and per return code: a model reads every output, so
	// it shares them with no other capture.
	public static void ThrowIfSameOwner(
		ICaptureSource first,
		ICaptureSource second,
		string noun)
	{
		if (first.Kind == CaptureKind.Model || second.Kind == CaptureKind.Model)
		{
			if (first.Kind != CaptureKind.Return
				&& second.Kind != CaptureKind.Return)
			{
				throw new InvalidOperationException(
					$"This {noun} reads its output parameters twice: "
					+ $"{first.Display} and {second.Display}. "
					+ "Use one of them: one model capture, "
					+ "or named captures only.");
			}
		}
		else if (first.Kind == CaptureKind.Named
			&& second.Kind == CaptureKind.Named
			&& DbQueryBinding.SameName(first.Name!, second.Name!))
		{
			throw new InvalidOperationException(
				$"This {noun} reads output parameter "
				+ $"@{first.Name!.TrimStart('@')} twice: "
				+ $"{first.Display} and {second.Display}. "
				+ "Capture each parameter once.");
		}

		if (!first.ReadsReturn || !second.ReadsReturn) return;

		ICaptureSource model = first.Kind == CaptureKind.Model ? first : second;
		ICaptureSource other = ReferenceEquals(model, first) ? second : first;
		throw new InvalidOperationException(model.Kind == CaptureKind.Model
			? $"This {noun} reads its return code twice: "
			+ $"{other.Display} and the ReturnValue member of {model.Model}. "
			+ "Remove one, "
			+ "or rename the member with [Column] if it is a declared "
			+ "parameter."
			: $"This {noun} reads its return code twice: "
			+ $"{first.Display} and {second.Display}. Remove one.");
	}

	/// <summary>
	/// Claims the captures for one run: the arm, once.
	/// </summary>
	/// <param name="cancellationToken">The token that governs the call.</param>
	/// <returns>The run.</returns>
	/// <exception cref="InvalidOperationException">The captures were used by an
	/// earlier run.</exception>
	public CaptureRun Claim(CancellationToken cancellationToken)
	{
		var run = new CaptureRun(this);
		run.Owners(cancellationToken);
		run.Claim();
		return run;
	}

	public override CaptureRun Start(CancellationToken cancellationToken)
		=> Claim(cancellationToken);

	public override Exception Refuse(
		Exception exception,
		CancellationToken cancellationToken = default)
	{
		Claim(cancellationToken).Fail(exception);
		return exception;
	}

	/// <summary>Makes the exception for a capture that reads the return code of
	/// a command that is not a stored procedure.</summary>
	/// <returns>The exception.</returns>
	public InvalidOperationException NotProcedure()
		=> new(CaptureMessages.NotProcedure(ReturnReader!));

	/// <summary>Refuses a call that reads the return code itself when a capture
	/// reads it too: the capture is completed with the refusal.</summary>
	/// <param name="cancellationToken">The token that governs the call.</param>
	/// <exception cref="InvalidOperationException">A capture reads the return
	/// code.</exception>
	public void ThrowIfReturnBeside(CancellationToken cancellationToken)
	{
		if (ReturnReader is not { } returnReader) return;

		throw Refuse(
			new InvalidOperationException(
				CaptureMessages.ReturnBeside(returnReader)),
			cancellationToken);
	}

	/// <summary>Gets the capture that reads the return code, or
	/// <see langword="null"/>.</summary>
	public ICaptureSource? ReturnReader
	{
		get
		{
			foreach (ICaptureSource source in Sources)
			{
				if (source.ReadsReturn) return source;
			}

			return null;
		}
	}
}

/// <summary>
/// The one run that fills a set of captures: it holds what the run learns and
/// completes every capture, once.
/// </summary>
/// <param name="set">The captures.</param>
sealed class CaptureRun(CaptureSet set) : CaptureHolder
{
	int _claimed;
	int _entered;
	int _stopped;

	// The tokens whose cancel is the caller's: a cancel by one of them
	// completes the captures as canceled. A stream's own stop token is not one
	// of them.
	CancellationToken _first;
	CancellationToken _second;
	CancellationToken _third;

	public override CaptureSet Set => set;

	/// <summary>Sets the tokens whose cancel is the caller's.</summary>
	/// <param name="first">The terminal's token.</param>
	/// <param name="second">The enumeration's token, for a stream.</param>
	/// <param name="third">The command's own token, for a stream.</param>
	public void Owners(
		CancellationToken first,
		CancellationToken second = default,
		CancellationToken third = default)
	{
		_first = first;
		_second = second;
		_third = third;
	}

	/// <summary>Adds the enumeration's token, which a stream learns at
	/// <c>GetAsyncEnumerator</c>.</summary>
	/// <param name="enumeration">The enumeration's token.</param>
	public void Enumerating(CancellationToken enumeration)
		=> _second = enumeration;

	/// <summary>Gets whether a token of the caller is canceled.</summary>
	public bool OwnerCanceled
		=> _first.IsCancellationRequested
			|| _second.IsCancellationRequested
			|| _third.IsCancellationRequested;

	CancellationToken CanceledOwner()
		=> _first.IsCancellationRequested ? _first
		: _second.IsCancellationRequested ? _second
		: _third;

	/// <summary>Gets or sets whether the consumer stopped early (a
	/// <c>break</c>, a dispose), which delivers.</summary>
	public bool ConsumerStopped
	{
		get => Volatile.Read(ref _stopped) != 0;
		set => Volatile.Write(ref _stopped, value ? 1 : 0);
	}

	/// <summary>Gets whether the run stopped because the consumer stopped, and
	/// not because a token of the caller was canceled.</summary>
	public bool StoppedByConsumer
		=> ConsumerStopped && !OwnerCanceled;

	/// <summary>Gets whether the command's run has started.</summary>
	public bool Entered
		=> Volatile.Read(ref _entered) != 0;

	/// <summary>
	/// The claim: arms the first capture with a compare-exchange, then the
	/// others.
	/// </summary>
	/// <exception cref="InvalidOperationException">The captures were used by an
	/// earlier run; nothing is touched.</exception>
	public void Claim()
	{
		ICaptureSource[] sources = set.Sources;
		if (Interlocked.Exchange(ref _claimed, 1) != 0 || !sources[0].TryArm())
			throw new InvalidOperationException(CaptureMessages.SecondRun(set));

		for (int i = 1; i < sources.Length; i++) _ = sources[i].TryArm();
	}

	public override CaptureRun Start(CancellationToken cancellationToken)
	{
		// A stream or a buffer claimed these at its call; the command's run
		// enters once.
		if (Volatile.Read(ref _claimed) == 0
			|| Interlocked.Exchange(ref _entered, 1) != 0)
		{
			throw new InvalidOperationException(CaptureMessages.SecondRun(set));
		}

		return this;
	}

	public override Exception Refuse(
		Exception exception,
		CancellationToken cancellationToken = default)
	{
		Fail(exception);
		return exception;
	}

	/// <summary>Marks every capture as belonging to a stream whose enumerator
	/// is open.</summary>
	public void BeginStream()
	{
		foreach (ICaptureSource source in set.Sources)
		{
			source.BeginStream();
		}
	}

	/// <summary>Marks every capture's stream as no longer open.</summary>
	public void EndStream()
	{
		foreach (ICaptureSource source in set.Sources)
		{
			source.EndStream();
		}
	}

	/// <summary>
	/// Completes the captures from the call, once the response is complete.
	/// </summary>
	/// <param name="call">The call.</param>
	public void Deliver(OutputRun call)
	{
		// Before any conversion: a value that never arrived means the response
		// did not complete, for the whole set.
		int count = set.Layout.Members.Length;
		for (int i = 0; i < count; i++)
		{
			if (call.Delivered(i)) continue;

			foreach (ICaptureSource source in set.Sources)
			{
				source.TrySetException(new InvalidOperationException(
					CaptureMessages.NotDelivered(source)));
			}

			return;
		}

		for (int i = 0; i < set.Sources.Length; i++)
			set.Sources[i].Deliver(call, set.Starts[i]);
	}

	/// <summary>
	/// Completes every capture that is not complete with the run's failure:
	/// canceled when a token of the caller is, else faulted.
	/// </summary>
	/// <param name="exception">The failure, which the terminal throws too, so
	/// it is marked as seen.</param>
	public void Fail(Exception exception)
	{
		CancellationToken canceled = exception is OperationCanceledException
			&& OwnerCanceled
			? CanceledOwner()
			: default;

		foreach (ICaptureSource source in set.Sources)
		{
			bool completed = canceled.IsCancellationRequested
				? source.TrySetCanceled(canceled)
				: source.TrySetException(exception);

			if (completed) source.Observe();
		}
	}

	/// <summary>
	/// Completes any capture the run left pending. It never should: the run
	/// completes them all.
	/// </summary>
	public void Backstop()
	{
		foreach (ICaptureSource source in set.Sources)
		{
			if (!source.IsCompleted)
			{
				source.TrySetException(new InvalidOperationException(
					CaptureMessages.Internal(source)));
			}
		}
	}

	/// <summary>
	/// Completes the captures of a stream or a buffer whose run ended (or never
	/// started) without completing them.
	/// </summary>
	/// <param name="error">The read's error, or <see langword="null"/>.</param>
	public void Settle(Exception? error)
	{
		if (error is not null) Fail(error);
		if (Entered)
		{
			Backstop();
			return;
		}

		// The command never ran: canceled when a token of the caller is, else
		// the query never ran.
		CancellationToken canceled = CanceledOwner();
		foreach (ICaptureSource source in set.Sources)
		{
			if (source.IsCompleted) continue;

			if (canceled.IsCancellationRequested)
			{
				source.TrySetCanceled(canceled);
			}
			else
			{
				source.TrySetException(new InvalidOperationException(
					CaptureMessages.NotRun(source)));
			}
		}
	}
}

/// <summary>
/// The ways to make a capture: each checks its arguments and its type at the
/// call, before anything is attached.
/// </summary>
static class Captures
{
	/// <summary>Makes the capture of an output model.</summary>
	/// <typeparam name="TOut">The model type.</typeparam>
	/// <param name="receivedName">The name the capture was given, which a model
	/// does not use, or <see langword="null"/>.</param>
	/// <returns>The capture.</returns>
	/// <exception cref="InvalidOperationException"><typeparamref name="TOut"/>
	/// cannot be read from output parameters.</exception>
	public static CaptureSource<TOut> Model<TOut>(string? receivedName = null)
		=> new ModelCapture<TOut>(
			OutputLayout<TOut>.Get(OutputForm.Capture),
			receivedName);

	/// <summary>Makes the capture of an output model, or, when
	/// <typeparamref name="TOut"/> is a single value, of the parameter its name
	/// gives.</summary>
	/// <typeparam name="TOut">The model type, or the type of the value.</typeparam>
	/// <param name="name">The text of the capture's name argument: the
	/// variable's declaration, or what the caller typed. A model never derives
	/// or refuses a name.</param>
	/// <returns>The capture.</returns>
	/// <exception cref="ArgumentException">A single value has no name in
	/// <paramref name="name"/>.</exception>
	public static CaptureSource<TOut> Output<TOut>(string? name)
		=> Shape.IsScalar(typeof(TOut))
			? Named<TOut>(CaptureNames.From(name))
			: Model<TOut>(CaptureNames.TryFrom(name)?.Name);

	/// <summary>Makes the capture of one output parameter by name.</summary>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <param name="name">The parameter's name.</param>
	/// <returns>The capture.</returns>
	public static CaptureSource<TValue> Named<TValue>(CaptureName name)
	{
		OutputLayout layout = OutputValue<TValue>.Get(
			name.Name,
			OutputForm.Capture,
			name.Candidates);
		return new NamedCapture<TValue>(
			layout,
			name.Name,
			layout.Members[0].Display);
	}

	/// <summary>Makes the capture of one decimal output parameter, read as a
	/// <see cref="decimal"/>.</summary>
	/// <param name="name">The text of the capture's name argument.</param>
	/// <param name="precision">The precision.</param>
	/// <param name="scale">The scale.</param>
	/// <returns>The capture.</returns>
	public static CaptureSource<decimal> Shaped(
		string? name,
		byte precision,
		byte scale)
	{
		CaptureName derived = CaptureNames.From(name);
		return Decimal<decimal>(
			derived,
			precision,
			scale,
			$"CaptureOutput(out DbCapture<decimal> {derived.Name}, "
				+ $"{precision}, {scale})");
	}

	/// <summary>Makes the capture of one decimal output parameter, read as a
	/// <see cref="Nullable{T}"/> of <see cref="decimal"/>.</summary>
	/// <param name="name">The text of the capture's name argument.</param>
	/// <param name="precision">The precision.</param>
	/// <param name="scale">The scale.</param>
	/// <returns>The capture.</returns>
	public static CaptureSource<decimal?> Decimal(
		string? name,
		byte precision,
		byte scale)
	{
		CaptureName derived = CaptureNames.From(name);
		return Decimal<decimal?>(
			derived,
			precision,
			scale,
			$"CaptureOutputDecimal(out DbCapture<decimal?> {derived.Name}, "
				+ $"{precision}, {scale})");
	}

	// The one implementation of both decimal forms.
	static NamedCapture<TValue> Decimal<TValue>(
		CaptureName name,
		byte precision,
		byte scale,
		string display)
	{
		OutputArguments.ThrowIfBadShape(
			name.Name,
			precision,
			scale,
			OutputForm.Capture);
		return new NamedCapture<TValue>(
			OutputValue<decimal?>.Shaped(
				name.Name, precision, scale,
				display, OutputForm.Capture, name.Candidates),
			name.Name,
			display);
	}

	/// <summary>Makes the capture of the return code.</summary>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <returns>The capture.</returns>
	/// <exception cref="InvalidOperationException">
	/// <typeparamref name="TValue"/>
	/// is a model.</exception>
	public static CaptureSource<TValue> Return<TValue>()
	{
		if (!ReturnCode<TValue>.IsValue)
		{
			throw new InvalidOperationException(
				CaptureMessages.ReturnModel(Shape.TypeName(typeof(TValue))));
		}

		return new ReturnCapture<TValue>();
	}
}

/// <summary>
/// The messages of the captures: each names the capture, says what is wrong and
/// what to do.
/// </summary>
static class CaptureMessages
{

	/// <summary>
	/// The async form of a query terminal, named in the message of a sync call.
	/// </summary>
	public const string ToListInstead
		= "ToListAsync instead of ToList";

	/// <summary>
	/// The async form of a command terminal, named in the message of a sync call.
	/// </summary>
	public const string ExecuteNonQueryInstead
		= "ExecuteNonQueryAsync instead of ExecuteNonQuery";

	/// <summary>
	/// Why a text command cannot give a return code, in the messages that
	/// need a stored procedure.
	/// </summary>
	public const string NoReturnCodeInText
		= "a text command has no return code, "
		+ "and the provider would report 0. ";

	/// <summary>The fix of a message that needs a stored procedure.</summary>
	public const string CallByName
		= "Call the procedure by name with StoredProcedure(…), ";

	/// <summary>The last resort of a message about a capture.</summary>
	public const string OrRemoveTheCapture
		= "or remove the capture.";

	/// <summary>
	/// The last resort of a message about a capture that has no command to fill.
	/// </summary>
	public const string OrReadWithExecuteOutputAsync
		= "or read the outputs with ExecuteOutputAsync.";

	/// <summary>
	/// The fact a sync call of a command with a capture runs into,
	/// in the message of that call.
	/// </summary>
	public const string OnlyAsyncTerminals
		= "captures only work with async terminals";

	public static string NotStarted(string display)
		=> $"{display} has not started: "
		+ "the query it belongs to has not been run, "
		+ "so awaiting it would wait forever. "
		+ "Call the query's terminal first (for example ToListAsync, "
		+ "ExecuteNonQueryAsync or start the await foreach), "
		+ "then await the capture.";

	public static string NotComplete(string display)
		=> $"{display} is not complete yet, and blocking on it can deadlock. "
		+ "Use await on the capture; "
		+ "it completes when the query's results have been read to the end.";

	public static string Default(string type)
		=> $"This DbCapture<{type}> was never assigned. "
		+ "Declare it as the out argument of CaptureOutput(out …) "
		+ "or CaptureReturn(out …) on a query, "
		+ "then run that query before awaiting it.";

	public static string StreamOpen(string display)
		=> $"{display} completes when the stream has been read to the end, "
		+ "so awaiting it inside the loop would wait forever. "
		+ "Await it after the loop, or pass AsTask() "
		+ "on to code that runs after the loop.";

	public static string Sync(CaptureSet set)
		=> $"This {set.Noun} has {set.Displays}, "
		+ $"and {OnlyAsyncTerminals}. "
		+ $"Use the async form of this call (for example {(set.OnQuery
			? ToListInstead
			: ExecuteNonQueryInstead)}), "
		+ OrRemoveTheCapture;

	public static string SecondRun(CaptureSet set)
	{
		string was = set.Sources.Length == 1 ? "was" : "were";
		return set.OnQuery
			? $"{set.Displays} {was} already used by an earlier run of this "
			+ "query. "
			+ "A query with a capture runs once; build the query again, "
			+ "with a new capture, to run it again."
			: $"{set.Displays} {was} already used by an earlier run of this "
			+ "command. "
			+ "Build the command again, with a new capture, "
			+ "to run it again.";
	}

	[SuppressMessage("Roslynator", AnalyzerIds.RCS1047)]
	public static string ExecuteAsync(CaptureSet set)
		=> $"{set.Displays} cannot be filled by ExecuteAsync(command => ...), "
		+ "because your code runs the command. "
		+ "Read the parameters from the command inside your function, "
		+ "or use a terminal such as ExecuteNonQueryAsync.";

	public static string OutputBeside(CaptureSet set, string call)
		=> "This command reads its output parameters twice: "
		+ $"{set.Displays} and {call}. "
		+ "Read the outputs with the capture or with ExecuteOutputAsync, "
		+ "not both.";

	public static string ReturnBeside(ICaptureSource source)
		=> "This command reads its return code twice: "
		+ $"{source.Display} and ExecuteReturnAsync. "
		+ "Remove one: await the capture, "
		+ "or remove the capture and use what ExecuteReturnAsync returns.";

	public static string CancelOnEarlyStop(CaptureSet set)
		=> $"{set.Displays} cannot be used with CancelOnEarlyStop(): "
		+ "a canceled command does not give its output parameters. "
		+ "Remove CancelOnEarlyStop(), or remove the capture.";

	public static string NotProcedure(ICaptureSource source)
		=> source.Kind == CaptureKind.Return
			? $"{source.Display} needs a stored procedure: "
			+ NoReturnCodeInText
			+ CallByName
			+ OrRemoveTheCapture
			: $"{source.Display} reads the return code into the ReturnValue "
			+ $"member of {source.Model}, "
			+ "which needs a stored procedure: "
			+ NoReturnCodeInText
			+ CallByName
			+ "or give the member [Column(\"name\")] to read an output "
			+ "parameter instead.";

	public static string NotDelivered(ICaptureSource source)
		=> (source.Kind == CaptureKind.Return
			? $"The return code of {source.Display} was never delivered"
			: $"The output parameters of {source.Display} were never delivered")
		+ ": the response ended without them (a later statement failed, "
		+ "or the call was cut short). The procedure may still have run. "
		+ OutputRun.ReadToTheEnd;

	public static string NotRun(ICaptureSource source)
		=> $"{source.Display} has no value: "
		+ "the query never ran: its stream was disposed, or its target "
		+ "closed, before the first row. "
		+ "Read the stream (await foreach) to the end, or give the target "
		+ "room, then await the capture.";

	public static string Internal(ICaptureSource source)
		=> $"{source.Display} was armed, "
		+ "but its run ended without completing it, "
		+ "which is a defect in this library. "
		+ "Run the query again with a new capture, and report the defect.";

	public static string ReturnModel(string type)
		=> "The return code is one integer, "
		+ $"so CaptureReturn<{type}> cannot hold it. "
		+ "Use CaptureReturn<int> (or int?, long, an enum), "
		+ "or a ReturnValue member on the output model.";

	public static string NotFromCommand(ICaptureSource source, Type reader)
		=> $"{source.Display} needs a query built from an expressive command "
		+ "(connection.Command(…).Map<T>()), "
		+ "which adds the output parameters; "
		+ $"this query reads from {reader.Name}, which cannot. "
		+ "Build it from an expressive command, "
		+ OrReadWithExecuteOutputAsync;

	public static string ReplacedReader(string display, Type command)
		=> $"{display} reads through the library's reader, "
		+ $"which {command.Name} replaces by re-implementing IExecuteReader, "
		+ "so the outputs would never be read. "
		+ "Capture on a command that does not re-implement IExecuteReader, "
		+ OrReadWithExecuteOutputAsync;

	public static string ReplacementUnknown(Type command, string reason)
		=> $"Could not tell whether {command.Name} re-implements "
		+ $"IExecuteReader, which a capture needs to know ({reason}). "
		+ "Read the outputs with ExecuteOutputAsync, "
		+ "or capture on a command type that can be examined "
		+ "(reflection on its interfaces must be allowed).";
}
