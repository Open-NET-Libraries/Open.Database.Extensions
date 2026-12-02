using Open.Database.Extensions.Synchronous;

namespace Open.Database.Extensions;

public static partial class CoreExtensions
{
	/// <summary>
	/// Locks in a mapping to model type <typeparamref name="T"/> and returns a
	/// deferred <see cref="MappedQuery{T}"/>.
	/// Nothing runs until a terminal, such as
	/// <see cref="MappedQuery{T}.ToListAsync(CancellationToken)"/>, is invoked.
	/// </summary>
	/// <remarks>
	/// <para>
	/// The mapping is compiled once per result-set shape and cached.
	/// </para>
	/// <para>
	/// A type with a public parameterless constructor is built with
	/// <c>new T()</c>, and its public settable properties
	/// (<see langword="init"/> and <see langword="required"/> ones too)
	/// are set from the columns.
	/// Any other type is built through its one public constructor
	/// (a positional record, a record struct, a class with one constructor),
	/// and the properties the constructor does not cover are set afterwards.
	/// A <see langword="required"/> property needs a column.
	/// A single value such as <see cref="int"/>
	/// (a primitive, an enum, <see cref="string"/>, <see cref="decimal"/>,
	/// a date or time, <see cref="Guid"/>, <c>byte[]</c>
	/// or a <see cref="Nullable{T}"/> of one)
	/// is read from the first column of each row,
	/// converted as a property of that type is;
	/// a NULL into a non-nullable value type throws <see cref="ValueMappingException"/> naming the type and the row,
	/// so declare <c>int?</c> when a NULL is expected.
	/// A <typeparamref name="T"/> that cannot be mapped
	/// (an interface, an abstract class,
	/// a type with two or more public constructors and none without parameters)
	/// throws <see cref="InvalidOperationException"/> when the map is built or
	/// <see cref="RowMap{T}.Default"/> is read,
	/// which the overloads without a <see cref="RowMap{T}"/> do at the call.
	/// See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/mapping.html#records-and-constructors">Records and constructors</see>.
	/// </para>
	/// <para>
	/// Pass a <see cref="RowMap{T}"/> to read columns whose names differ from the
	/// properties; the overload without a map reads by column name.
	/// Columns match a property exactly, else ignoring case, else ignoring case
	/// and underscores (<c>author_id</c> feeds <c>AuthorId</c>).
	/// Declare the <see cref="RowMap{T}"/> once and pass it: a map built in the
	/// call (a <c>new RowMap&lt;T&gt;(...)</c> or a collection expression in the
	/// argument) is rebuilt, and its row reader compiled, on every call; see
	/// <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/mapping.html#columns-named-differently">Columns named differently</see>.
	/// </para>
	/// <para>
	/// A terminal returns the rows of the first result set only
	/// (a <em>result</em> here is one whole result set, what
	/// <see cref="IDataReader.NextResult"/> moves between; never a row)
	/// and never maps a later set.
	/// It then reads through the later sets without reading their rows, so a
	/// failure in a later statement is thrown as the provider raised it.
	/// That is not done with <c>SingleResult()</c>, written before <c>Map</c>
	/// (<c>command.SingleResult().Map&lt;T&gt;()</c>, see
	/// <see cref="SingleResult(IExecuteReader)"/>) or after it
	/// (<c>command.Map&lt;T&gt;().SingleResult()</c>, the same),
	/// when the caller stops reading early,
	/// when <c>CancelOnEarlyStop()</c> canceled the command,
	/// or when the mapping, a selector or the caller's handler throws.
	/// A later failure can follow a write that already committed, so a caller
	/// that retries can repeat it, and the rows read are lost when it throws.
	/// </para>
	/// </remarks>
	/// <param name="command">The command to read from.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='map-overload']/*" />
	/// <exception cref="ArgumentNullException"><paramref name="command"/> is <see langword="null"/>.</exception>
	/// <seealso cref="RowMap{T}"/>
	// Typed getters read each value without boxing.
	// The resolved layout is cached per result-set layout.
	// Measured: about 29 KB and a reader compile per one-row call (12-property model) with a map built in the call, 464 B with a declared map.
	[OverloadResolutionPriority(1)]
	public static MappedQuery<T> Map<T>(
		this IExecuteReader command,
		RowMap<T>? map)
	{
		if (command is null) throw new ArgumentNullException(nameof(command));
		Contract.EndContractBlock();

		// No map reads exactly as Map<T>() does:
		// a single value from the first column, a model by name.
		return map is null
			? Map<T>(command)
			: new MappedQuery<T>(Views.QueryCore(command, map));
	}

	/// <inheritdoc cref="Map{T}(IExecuteReader, RowMap{T}?)"/>
	[OverloadResolutionPriority(4)]
	public static MappedQuery<T> Map<T>(
		this IExecuteReader command)
	{
		if (command is null) throw new ArgumentNullException(nameof(command));
		Contract.EndContractBlock();

		return new MappedQuery<T>(
			Views.QueryCore(command, Views.DefaultSource<T>()));
	}

	/// <summary>
	/// Locks in a custom projection and returns a deferred
	/// <see cref="MappedQuery{T}"/>.
	/// Nothing runs until a terminal is invoked;
	/// <paramref name="selector"/> is applied per row as the reader streams.
	/// </summary>
	/// <param name="command">The command to read from.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='map-selector']/*" />
	/// <exception cref="ArgumentNullException"><paramref name="command"/> or <paramref name="selector"/> is <see langword="null"/>.</exception>
	[OverloadResolutionPriority(-1)]
	public static MappedQuery<T> Map<T>(
		this IExecuteReader command,
		Func<IDataRecord, T> selector)
	{
		if (command is null) throw new ArgumentNullException(nameof(command));
		if (selector is null) throw new ArgumentNullException(nameof(selector));
		Contract.EndContractBlock();

		return new MappedQuery<T>(Views.QueryCore(command, new SelectorSource<T>(selector)));
	}
}

/// <summary>
/// The implementation shared by every mapped query type: the command, how
/// the rows are mapped, and the pending skip and take.
/// </summary>
/// <remarks>
/// The execution itself is the command's own <c>ExecuteReader</c> or
/// <c>ExecuteReaderAsync</c>.
/// Terminals run the read loops in <see cref="RowReader"/> directly against
/// the live reader (real async when the reader is a
/// <see cref="DbDataReader"/>).
/// Skipped rows are advanced without mapping; a take stops reading once
/// satisfied.
/// </remarks>
/// <typeparam name="T">The type each row is mapped to.</typeparam>
/// <param name="command">The command the rows are read from, or <see langword="null"/> when the query holds a call.</param>
/// <param name="call">The query, when it was made from a <see cref="DbQuery"/> definition: held as it is, not boxed, and then <paramref name="command"/> is <see langword="null"/>.</param>
/// <param name="source">Reads and maps one row.</param>
/// <param name="skip">The number of rows to skip before the first mapped row.</param>
/// <param name="take">The maximum number of rows to map, or -1 for no limit.</param>
/// <param name="options">
/// The switches of the query: <c>SingleResult()</c>, <c>AsyncReads()</c>,
/// <c>CancelOnEarlyStop()</c> and <c>SequentialAccess()</c>.
/// </param>
/// <param name="config">The pool, the clear rule, the chunk sizes and the bin the pooling terminals use.</param>
/// <param name="captures">The captures attached on the query, a run its stream
/// or buffer claimed, or <see langword="null"/> (a query without its own runs
/// on its command, which uses the command's).</param>
readonly partial struct MappedQueryCore<T>(
	IExecuteReader? command,
	DbQueryCall call,
	IRowSource<T> source,
	int skip,
	int take,
	QueryOptions options,
	ChunkConfig<T> config,
	CaptureHolder? captures = null)
	: IEquatable<MappedQueryCore<T>>
{
	readonly IRowSource<T> _source = source;
	readonly int _skip = skip;
	readonly int _take = take; // -1 == unbounded.
	// See MappedQuery.Capture.cs; part of the equality, by reference.
	readonly CaptureHolder? _captures = captures;

	/// <summary>Gets the switches of the query.</summary>
	// SingleResult(), AsyncReads(), CancelOnEarlyStop() and SequentialAccess():
	// see QueryOptions.
	public QueryOptions Options { get; } = options;

	// A switch is read with a mask, never with HasFlag, which boxes on the
	// older targets.
	bool SingleResult => (Options & QueryOptions.SingleResult) != 0;

	bool AsyncReads => (Options & QueryOptions.AsyncReads) != 0;

	bool CancelOnEarlyStop => (Options & QueryOptions.CancelOnEarlyStop) != 0;

	bool SequentialAccess => (Options & QueryOptions.SequentialAccess) != 0;

	/// <summary>
	/// The command, or <see langword="null"/> for a default value.
	/// </summary>
	/// <remarks>
	/// A default struct has no command: any use of it says so, the same way for
	/// every type of the family.
	/// </remarks>
	readonly IExecuteReader? _command = command;

	/// <summary>
	/// The query made from a <see cref="DbQuery"/> definition, or a default value when the query reads from the command.
	/// </summary>
	readonly DbQueryCall _call = call;

	/// <summary>
	/// Gets the command the query reads from: its own command, or the call of a <see cref="DbQuery"/> definition.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	// The call is boxed here.
	public IExecuteReader Command
		=> _command ?? (_call.IsBound
			? _call
			: throw Default());

	/// <summary>
	/// Throws when this is a default value, which has no command.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	public void EnsureCommand()
	{
		if (_command is null && !_call.IsBound) throw Default();
	}

	static InvalidOperationException Default()
		=> new("This query was not created by Map<T>(); a default value cannot be used.");

	// Returns the query it was given, after refusing a default value, which has no command.
	MappedQueryCore<T> Checked(MappedQueryCore<T> next)
	{
		EnsureCommand();
		return next;
	}

	/// <summary>
	/// Gets the query as a call when it was made from a <see cref="DbQuery"/> definition.
	/// </summary>
	/// <param name="call">The call.</param>
	/// <returns><see langword="true"/> if the query was made from a definition; otherwise, <see langword="false"/>.</returns>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	public bool TryGetCall(out DbQueryCall call)
	{
		EnsureCommand();
		call = _call;
		return _call.IsBound;
	}

	/// <summary>
	/// Determines whether another query is the same query: the same command and
	/// source, skip, take and flags, and the same configuration instance.
	/// </summary>
	/// <param name="other">The query to compare with.</param>
	/// <returns><see langword="true"/> if <paramref name="other"/> is the same query; otherwise, <see langword="false"/>.</returns>
	// Equality is for a caller that keys on the whole query; it never runs on the path that executes one.
	// Without it a record struct holding this would compare and hash its fields by reflection.
	public bool Equals(MappedQueryCore<T> other)
		=> Equals(_command, other._command)
		&& _call.Equals(other._call)
		&& Equals(_source, other._source)
		&& _skip == other._skip
		&& _take == other._take
		&& Options == other.Options
		&& ReferenceEquals(Config, other.Config)
		&& ReferenceEquals(_captures, other._captures);

	public override bool Equals(object? obj)
		=> obj is MappedQueryCore<T> other && Equals(other);

	public override int GetHashCode()
	{
		unchecked
		{
			int h = _command?.GetHashCode() ?? _call.GetHashCode();
			h = h * 31 + (_source?.GetHashCode() ?? 0);
			h = h * 31 + _skip;
			h = h * 31 + _take;
			return h * 31
				+ (int)Options
				// Reference equality, null for a default value.
				+ RuntimeHelpers.GetHashCode(Config)
				// Reference equality, null without a capture.
				+ RuntimeHelpers.GetHashCode(_captures) * 7;
		}
	}

	/// <summary>
	/// Gets the <see cref="CommandBehavior"/> the reader is asked for.
	/// </summary>
	// Without SingleResult() the reader is asked for every result set, because a terminal reads through the later ones to report their failures.
	// SequentialAccess() called on the command is added by the command itself when it opens the reader.
	CommandBehavior Behavior
		=> (SingleResult
			? CommandBehavior.SingleResult
			: CommandBehavior.Default)
		| (SequentialAccess
			? CommandBehavior.SequentialAccess
			: CommandBehavior.Default);

	/// <summary>
	/// Returns the query with these switches and no others, whatever it had.
	/// </summary>
	/// <param name="options">The switches the query is to have.</param>
	/// <returns>A copy of the query with <paramref name="options"/>.</returns>
	public MappedQueryCore<T> WithOptions(QueryOptions options)
		=> Checked(new(
			_command, _call, _source,
			_skip, _take, options, Config, _captures));

	/// <summary>
	/// Returns the query with one more switch set, and the others as they were.
	/// </summary>
	/// <param name="option">The switch to set.</param>
	/// <returns>A copy of the query with the switch on.</returns>
	public MappedQueryCore<T> WithOption(QueryOptions option)
		=> WithOptions(Options | option);

	/// <summary>
	/// Gets the configuration the query was given.
	/// </summary>
	/// <remarks>
	/// It holds the pool every pooling terminal rents from and whether it
	/// clears, provided when the query is made (the default of the entry point,
	/// or <c>UsePool</c>).
	/// </remarks>
	ChunkConfig<T> Config { get; } = config;

	public MappedQueryCore<T> WithPool(ArrayPool<T> pool, bool clearOnReturn)
	{
		if (pool is null) throw new ArgumentNullException(nameof(pool));
		Contract.EndContractBlock();

		// A default value has no command: say so the way the whole family does,
		// before anything reads its (null) configuration.
		EnsureCommand();

		// The pool is the caller's; the sizes and the bin stay what the query had.
		return WithConfig(new ChunkConfig<T>(
			pool, clearOnReturn,
			Config.Sizes, Config.Bin, Config.DeferFromClearedBytes));
	}

	/// <summary>
	/// Returns the query with a whole configuration
	/// (the pool, the clear, the chunk sizes, the bin).
	/// </summary>
	/// <param name="config">The configuration to use.</param>
	/// <returns>A copy of the query that uses <paramref name="config"/>.</returns>
	public MappedQueryCore<T> WithConfig(ChunkConfig<T> config)
		=> Checked(new(
			_command, _call, _source,
			_skip, _take, Options, config, _captures));

	/// <summary>Returns the same query over another call.</summary>
	// The captures go with it, so a capture before or after AddParam is the
	// same call.
	public MappedQueryCore<T> WithCall(DbQueryCall call)
		=> new(null, call, _source, _skip, _take, Options, Config, _captures);

	public MappedQueryCore<T> WithSkip(int count)
		=> count >= 0
			? Checked(new(
				_command, _call, _source,
				_skip + count, _take, Options, Config, _captures))
			: throw new ArgumentOutOfRangeException(nameof(count), count, "Cannot be negative.");

	/// <summary>
	/// Returns the query limited to at most <paramref name="count"/> rows.
	/// </summary>
	/// <param name="count">The maximum number of rows to map.</param>
	/// <returns>A copy of the query with the limit.</returns>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="count"/> is negative.</exception>
	// Take is set exactly once (the staging structs only expose it before any take exists), so this just records the limit;
	// it applies after the skip, as Enumerable.Skip(a).Take(b) does.
	public MappedQueryCore<T> WithTake(int count)
		=> count >= 0
			? Checked(new(
				_command, _call, _source,
				_skip, count, Options, Config, _captures))
			: throw new ArgumentOutOfRangeException(nameof(count), count, "Cannot be negative.");

	/// <summary>
	/// Combines the token passed to a terminal with the command's own.
	/// </summary>
	/// <remarks>
	/// One token governs a whole call: the one passed to the terminal together
	/// with the command's own (either cancels), for the connection open, the
	/// name lookup, the execute and the reads.
	/// Two different tokens need a linked source, which the call disposes when
	/// it ends.
	/// </remarks>
	/// <param name="cancellationToken">The token passed to the terminal.</param>
	/// <param name="linked">The linked source to dispose when the call ends, or <see langword="null"/> when none was needed.</param>
	/// <returns>The token that governs the call.</returns>
	// No token, one token, or the same token twice needs no source, so those calls allocate nothing for it.
	CancellationToken Combine(CancellationToken cancellationToken, out CancellationTokenSource? linked)
		=> CancellationTokens.Combine(_call.IsBound ? default : Command.CancellationToken, cancellationToken, out linked);

	/// <summary>
	/// Executes the command asynchronously and passes the reader to
	/// <paramref name="transform"/>.
	/// </summary>
	/// <remarks>
	/// <paramref name="token"/> is the combined token; it is also in
	/// <paramref name="state"/>, which the terminal's <see langword="static"/> lambda reads it
	/// from.
	/// </remarks>
	/// <typeparam name="TState">The type of the state passed to the transform.</typeparam>
	/// <typeparam name="TResult">The type the transform returns.</typeparam>
	/// <param name="state">The state to pass to the transform.</param>
	/// <param name="transform">The function that reads the rows from the reader.</param>
	/// <param name="behavior">The behavior the reader is asked for.</param>
	/// <param name="linked">The linked source to dispose when the call ends, or <see langword="null"/>.</param>
	/// <param name="token">The combined token.</param>
	/// <returns>A task that produces the result of the transform.</returns>
	ValueTask<TResult> ExecuteAsync<TState, TResult>(TState state, Func<IDataReader, TState, ValueTask<TResult>> transform, CommandBehavior behavior, CancellationTokenSource? linked, CancellationToken token)
		=> linked is null
			? ExecuteReaderAsync(state, transform, behavior, token)
			: ExecuteLinkedAsync(this, state, transform, behavior, linked, token);

	static async ValueTask<TResult> ExecuteLinkedAsync<TState, TResult>(MappedQueryCore<T> self, TState state, Func<IDataReader, TState, ValueTask<TResult>> transform, CommandBehavior behavior, CancellationTokenSource linked, CancellationToken token)
	{
		using (linked)
			return await self.ExecuteReaderAsync(state, transform, behavior, token).ConfigureAwait(false);
	}

	/// <summary>
	/// Runs a direct terminal: the transform reads the first result set, then
	/// the later sets are read through.
	/// </summary>
	/// <remarks>
	/// The later sets are read through unless <c>SingleResult()</c> was called
	/// or the command was canceled (see <see cref="ReaderAbandon"/>),
	/// so a failure in one is thrown.
	/// Nothing is read through when the transform throws, so the caller's own
	/// exception is never replaced.
	/// </remarks>
	/// <typeparam name="TState">The type of the state passed to the transform.</typeparam>
	/// <typeparam name="TResult">The type the transform returns.</typeparam>
	/// <param name="state">The state to pass to the transform.</param>
	/// <param name="transform">The function that reads the rows from the reader.</param>
	/// <param name="behavior">The behavior the reader is asked for.</param>
	/// <param name="abandon">The execution's <see cref="ReaderAbandon"/>, or <see langword="null"/> without <c>CancelOnEarlyStop()</c>.</param>
	/// <returns>The result of the transform.</returns>
	// With an abandon, its own method reads through, so the lambda here carries nothing for it.
	TResult Run<TState, TResult>(TState state, Func<IDataReader, TState, TResult> transform, CommandBehavior behavior, ReaderAbandon? abandon)
		=> abandon is not null
			? ExecuteAbandonable(
				state, transform, behavior, abandon, !SingleResult)
			: SingleResult
				? ExecuteReader(state, transform, behavior)
				: ExecuteReader((state, transform), static (reader, s) =>
				{
					TResult result = s.transform(reader, s.state);
					RowReader.ReadThrough(reader);
					return result;
				}, behavior);

	ValueTask<TResult> RunAsync<TState, TResult>(TState state, Func<IDataReader, TState, ValueTask<TResult>> transform, CommandBehavior behavior, ReaderAbandon? abandon, CancellationTokenSource? linked, CancellationToken token)
		=> abandon is not null
			? ExecuteAbandonableAsync(
				state, transform, behavior, abandon,
				!SingleResult, linked, token)
			: SingleResult
				? ExecuteAsync(state, transform, behavior, linked, token)
				: ExecuteAsync((state, transform, token), static async (reader, s) =>
				{
					TResult result = await s.transform(reader, s.state).ConfigureAwait(false);
					await RowReader.ReadThroughAsync(reader, s.token).ConfigureAwait(false);
					return result;
				}, behavior, linked, token);

	// Made on the thread that calls the terminal (see ReaderAbandon). A read that is started on another thread makes it before it goes there.
	public ReaderAbandon? NewAbandon()
		=> CancelOnEarlyStop ? new ReaderAbandon() : null;

	/// <summary>Runs the reader function of a terminal that reads through by itself, if at all.</summary>
	TResult ExecuteReader<TState, TResult>(TState state, Func<IDataReader, TState, TResult> transform, CommandBehavior behavior, ReaderAbandon? abandon)
		=> abandon is null
			? ExecuteReader(state, transform, behavior)
			: ExecuteAbandonable(state, transform, behavior, abandon, false);

	/// <summary>The asynchronous form, which disposes <paramref name="linked"/> as <c>ExecuteAsync</c> does.</summary>
	ValueTask<TResult> ExecuteAsync<TState, TResult>(TState state, Func<IDataReader, TState, ValueTask<TResult>> transform, CommandBehavior behavior, ReaderAbandon? abandon, CancellationTokenSource? linked, CancellationToken token)
		=> abandon is null
			? ExecuteAsync(state, transform, behavior, linked, token)
			: ExecuteAbandonableAsync(state, transform, behavior, abandon, false, linked, token);

	/// <summary>Runs the reader function on the call, held as it is, or on the command.</summary>
	// Captures are async only: a synchronous run is refused before anything
	// runs, and nothing is claimed. The command's captures are checked here
	// too, so a command that re-implements the reader cannot skip the check.
	TResult ExecuteReader<TState, TResult>(TState state, Func<IDataReader, TState, TResult> transform, CommandBehavior behavior)
		=> Captured() is { } captures
			? throw captures.SyncRefused()
			: _call.IsBound
				? _call.Run(state, transform, behavior)
				: Command.AsSync().ExecuteReader(state, transform, behavior);

	/// <summary>Runs the asynchronous reader function on the call, held as it is, or on the command.</summary>
	// With captures (the query's or its command's), the command's own reader
	// path fills them, or the definition's runner when the query has no command.
	// A command that re-implements IExecuteReader is refused here, when a
	// mapped query over it runs with captures: a capture made on the command,
	// not the query, is not checked at a capture call, and the command's own
	// terminals do not use the re-implemented reader. Its own reader would
	// skip the output parameters. The refusal is the task's exception, and
	// completes every capture. A definition's call has no command to refuse.
	ValueTask<TResult> ExecuteReaderAsync<TState, TResult>(TState state, Func<IDataReader, TState, ValueTask<TResult>> transform, CommandBehavior behavior, CancellationToken token)
	{
		if (Captured() is not { } captures)
		{
			return _call.IsBound
				? _call.RunAsync(state, transform, behavior, token)
				: Command.ExecuteReaderAsync(state, transform, behavior, token);
		}

		if (_call.IsBound)
		{
			return _call.RunCapturedAsync(
				captures, state, transform, behavior, token);
		}

		var runner = (ICaptureRunner)_command!;
		Exception? refusal = ReaderRefusal(runner, captures, token);
		return refusal is null
			? runner.ExecuteReaderAsync(
				captures, state, transform, behavior, token)
			: new ValueTask<TResult>(Task.FromException<TResult>(refusal));
	}

	// The exception that refuses a captured run on a command that replaces its
	// reader, or null. A type that cannot be examined is refused too.
	Exception? ReaderRefusal(
		ICaptureRunner runner,
		CaptureHolder captures,
		CancellationToken token)
	{
		Exception refusal;
		try
		{
			if (!runner.ReplacesReader)
			{
				return null;
			}

			refusal = new InvalidOperationException(
				CaptureMessages.ReplacedReader(
					captures.Set.Displays,
					_command!.GetType()));
		}
		catch (InvalidOperationException ex)
		{
			refusal = ex;
		}

		return captures.Refuse(refusal, token);
	}

	/// <summary>
	/// Runs an execution that opted in with <c>CancelOnEarlyStop()</c>.
	/// The transform is run by a method of <paramref name="abandon"/>, which is how the executor comes to arm it
	/// (see <see cref="ReaderAbandon.ArmFor"/>) and how a read that ends in an exception cancels the command.
	/// </summary>
	/// <exception cref="InvalidOperationException">The source hands out no command, or the command does not allow a cancel.</exception>
	TResult ExecuteAbandonable<TState, TResult>(TState state, Func<IDataReader, TState, TResult> transform, CommandBehavior behavior, ReaderAbandon abandon, bool readThrough)
		=> _call.IsBound || Command is ICommandHandOut
			? ExecuteReader((state, transform, readThrough), abandon.Read, behavior)
			: throw ReaderAbandon.NoCommand();

	/// <inheritdoc cref="ExecuteAbandonable"/>
	// Async, so a refusal is the task's exception, as the executors' own refusals are.
	async ValueTask<TResult> ExecuteAbandonableAsync<TState, TResult>(TState state, Func<IDataReader, TState, ValueTask<TResult>> transform, CommandBehavior behavior, ReaderAbandon abandon, bool readThrough, CancellationTokenSource? linked, CancellationToken token)
	{
		using (linked)
		{
			// A canceled command does not give its output parameters: refused,
			// and every capture completed with the refusal.
			if (Captured() is { } captures)
			{
				throw captures.Refuse(
					new InvalidOperationException(
						CaptureMessages.CancelOnEarlyStop(captures.Set)),
					token);
			}

			return _call.IsBound || Command is ICommandHandOut
				? await ExecuteReaderAsync((state, transform, readThrough, token), abandon.ReadAsync, behavior, token).ConfigureAwait(false)
				: throw ReaderAbandon.NoCommand();
		}
	}

	// The terminals pass their inputs to the command as state and use static lambdas, so running a
	// query allocates no closures or delegates of its own.

	#region Handler (streaming) terminals

	public void Read(Action<IEnumerable<T>> handler)
	{
		ReaderAbandon? abandon = NewAbandon();
		ExecuteReader(
			(handler, _source, _skip, _take, SingleResult, abandon),
			static (reader, s) =>
			{
				s.handler(RowReader.Stream(
					s._source, reader, s._skip, s._take,
					!s.SingleResult, s.abandon));
				return false;
			},
			Behavior,
			abandon);
	}

	public TResult Read<TResult>(Func<IEnumerable<T>, TResult> handler)
	{
		ReaderAbandon? abandon = NewAbandon();
		return ExecuteReader(
			(handler, _source, _skip, _take, SingleResult, abandon),
			static (reader, s) => s.handler(RowReader.Stream(
				s._source,
				reader,
				s._skip,
				s._take,
				!s.SingleResult,
				s.abandon)),
			Behavior,
			abandon);
	}

	public ValueTask ReadAsync(Func<IAsyncEnumerable<T>, CancellationToken, ValueTask> handler, CancellationToken cancellationToken)
		=> ReadAsync(handler, NewAbandon(), cancellationToken);

	/// <summary>Runs <see cref="ReadAsync(Func{IAsyncEnumerable{T}, CancellationToken, ValueTask}, CancellationToken)"/> with an <see cref="ReaderAbandon"/> that is already made.</summary>
	/// <param name="handler">Reads the rows.</param>
	/// <param name="abandon">What <see cref="NewAbandon"/> gave on the thread that started the read.</param>
	/// <param name="cancellationToken">The token passed to the read.</param>
	/// <returns>A task that represents the read.</returns>
	public ValueTask ReadAsync(Func<IAsyncEnumerable<T>, CancellationToken, ValueTask> handler, ReaderAbandon? abandon, CancellationToken cancellationToken)
	{
		CancellationToken token = Combine(cancellationToken, out CancellationTokenSource? linked);
		return ValueTaskHelpers.Discard(ExecuteAsync(
			(handler, _source, _skip, _take,
				SingleResult, AsyncReads, abandon, token),
			static async (reader, s) =>
			{
				await s.handler(
					StreamAsync(
						s._source, reader, s._skip, s._take,
						s.SingleResult, s.AsyncReads, s.abandon, s.token),
					s.token).ConfigureAwait(false);
				return false;
			},
			Behavior,
			abandon,
			linked,
			token));
	}

	public ValueTask<TResult> ReadAsync<TResult>(Func<IAsyncEnumerable<T>, CancellationToken, ValueTask<TResult>> handler, CancellationToken cancellationToken)
	{
		ReaderAbandon? abandon = NewAbandon();
		CancellationToken token = Combine(cancellationToken, out CancellationTokenSource? linked);
		return ExecuteAsync(
			(handler, _source, _skip, _take,
				SingleResult, AsyncReads, abandon, token),
			static (reader, s) => s.handler(
				StreamAsync(
					s._source,
					reader,
					s._skip,
					s._take,
					s.SingleResult,
					s.AsyncReads,
					s.abandon,
					s.token),
				s.token),
			Behavior,
			abandon,
			linked,
			token);
	}

	/// <summary>
	/// Streams the rows asynchronously.
	/// </summary>
	/// <remarks>
	/// The streams read through the later result sets after the last row, so a
	/// caller who enumerates to the end (or to the take limit) sees a later
	/// failure.
	/// An enumeration the caller abandons, or whose handler throws, is disposed
	/// before that point and reads nothing more.
	/// </remarks>
	/// <param name="source">Reads and maps one row.</param>
	/// <param name="reader">The reader the rows are read from.</param>
	/// <param name="skip">The number of rows to skip.</param>
	/// <param name="take">The maximum number of rows to map, or -1 for no limit.</param>
	/// <param name="singleResult"><see langword="true"/> to stop after the first result set; otherwise, <see langword="false"/>, which reads through the later ones.</param>
	/// <param name="useAsync"><see langword="true"/> to read the rows with <c>ReadAsync</c>; otherwise, <see langword="false"/>.</param>
	/// <param name="abandon">Cancels the command at an early stop, or <see langword="null"/>.</param>
	/// <param name="token">The combined token that governs the call.</param>
	/// <returns>The rows as an asynchronous sequence.</returns>
	static IAsyncEnumerable<T> StreamAsync(IRowSource<T> source, IDataReader reader, int skip, int take, bool singleResult, bool useAsync, ReaderAbandon? abandon, CancellationToken token)
		=> reader is DbDataReader db
			? RowReader.StreamAsync(source, db, skip, take, useAsync, !singleResult, abandon, token)
			: RowReader
				.Stream(source, reader, skip, take, !singleResult, abandon, token)
				.ToAsyncEnumerable();

	#endregion

	#region Direct terminals

	public List<T> ToList()
	{
		ReaderAbandon? abandon = NewAbandon();
		return Run((_source, _skip, _take, Config, abandon), static (reader, s)
			=> RowReader.ToList(s._source, reader, s._skip, s._take, s.Config, s.abandon), Behavior, abandon);
	}

	public T[] ToArray()
	{
		ReaderAbandon? abandon = NewAbandon();
		return Run((_source, _skip, _take, Config, abandon), static (reader, s)
			=> RowReader.ToArray(s._source, reader, s._skip, s._take, s.Config, s.abandon), Behavior, abandon);
	}

	public T? FirstOrDefault()
	{
		ReaderAbandon? abandon = NewAbandon();
		return Run((_source, _skip, _take, abandon), static (reader, s)
			=> RowReader.TryFirst(s._source, reader, s._skip, s._take, out T? item, s.abandon) ? item : default, FirstBehavior, abandon);
	}

	/// <summary>
	/// Gets the behavior for the first-row terminals.
	/// </summary>
	/// <remarks>
	/// <see cref="CommandBehavior.SingleRow"/> tells the provider that only one
	/// row is needed.
	/// It is added only when nothing is skipped, <c>SingleResult()</c> was
	/// called and <c>CancelOnEarlyStop()</c> was not.
	/// </remarks>
	// Not with CancelOnEarlyStop(): SqlClient, asked for a single row, drains the others inside the next Read(),
	// which is the one that decides whether to cancel; it would read them all and report the end.
	CommandBehavior FirstBehavior => UseSingleRow ? Behavior | CommandBehavior.SingleRow : Behavior;

	bool UseSingleRow => _skip == 0 && SingleResult && !CancelOnEarlyStop;

	public T? SingleOrDefault()
	{
		ReaderAbandon? abandon = NewAbandon();
		return Run((_source, _skip, _take, abandon), static (reader, s)
			=> RowReader.TrySingle(s._source, reader, s._skip, s._take, out T? item, s.abandon) ? item : default, Behavior, abandon);
	}

	/// <summary>
	/// Reads the first row; throws if there is none.
	/// </summary>
	/// <remarks>
	/// The throwing twins (<see cref="First"/>, <see cref="Single"/>) read
	/// exactly as the <c>OrDefault</c> forms do.
	/// They throw for no rows only after the call has cleaned up (the
	/// connection closed if this call opened it, the later result sets read
	/// through, unless the command was canceled), so a failure from a later result set is thrown instead.
	/// </remarks>
	/// <returns>The first row.</returns>
	public T First()
	{
		ReaderAbandon? abandon = NewAbandon();
		(bool found, T? row) = Run(
			(_source, _skip, _take, abandon),
			static (reader, s) => RowReader.TryFirst(
				s._source, reader, s._skip, s._take, out T? item, s.abandon)
				? (true, item)
				: (false, default),
			FirstBehavior,
			abandon);

		return found ? row! : throw RowReader.NoRows(nameof(First));
	}

	public T Single()
	{
		ReaderAbandon? abandon = NewAbandon();
		(bool found, T? row) = Run(
			(_source, _skip, _take, abandon),
			static (reader, s) => RowReader.TrySingle(
				s._source, reader, s._skip, s._take, out T? item, s.abandon)
				? (true, item)
				: (false, default),
			Behavior,
			abandon);

		return found ? row! : throw RowReader.NoRows(nameof(Single));
	}

	/// <summary>
	/// Reads the rows into a chain of pooled arrays and builds the result from
	/// it, asynchronously.
	/// </summary>
	/// <remarks>
	/// The connection is released when the call returns.
	/// </remarks>
	/// <typeparam name="TBuild">The type of the build, a struct that makes the result from the chain.</typeparam>
	/// <typeparam name="TResult">The type of the result.</typeparam>
	/// <param name="build">The build that makes the result.</param>
	/// <param name="cancellationToken">The token passed to the terminal.</param>
	/// <returns>A task that produces the result.</returns>
	// The collecting terminals (ToList, ToArray, HashSet, Dictionary, async) read into a chain of pooled arrays (ChunkChain)
	// and build the result from it in the same read method, right after the last row (one memcpy for a list or an array).
	// The read and the build are one async state machine (RowReader.CollectAsync).
	// The build is a struct (IChainBuild), so it rides in the state tuple at no more than its own fields,
	// and the lambdas are static: a call allocates no closure or delegate.
	public ValueTask<TResult> CollectAsync<TBuild, TResult>(
		TBuild build,
		CancellationToken cancellationToken)
		where TBuild : struct, IChainBuild<T, TResult>
	{
		ReaderAbandon? abandon = NewAbandon();
		CancellationToken token = Combine(
			cancellationToken, out CancellationTokenSource? linked);
		return RunAsync(
			(_source, _skip, _take, AsyncReads, Config, token, build, abandon),
			static (reader, s) => reader is DbDataReader db
				? RowReader.CollectAsync<T, TBuild, TResult>(
					s._source, db, s._skip, s._take, s.AsyncReads,
					s.build, s.Config, s.token, s.abandon)
				: new ValueTask<TResult>(RowReader.Collect<T, TBuild, TResult>(
					s._source, reader, s._skip, s._take, s.build,
					s.Config, s.abandon, s.token)),
			Behavior, abandon, linked, token);
	}

	public TResult Collect<TBuild, TResult>(TBuild build)
		where TBuild : struct, IChainBuild<T, TResult>
	{
		ReaderAbandon? abandon = NewAbandon();
		return Run(
			(_source, _skip, _take, Config, build, abandon),
			static (reader, s) => RowReader.Collect<T, TBuild, TResult>(
				s._source, reader, s._skip, s._take, s.build,
				s.Config, s.abandon),
			Behavior,
			abandon);
	}

	public ValueTask<List<T>> ToListAsync(CancellationToken cancellationToken)
		=> CollectAsync<ListBuild<T>, List<T>>(default, cancellationToken);

	public ValueTask<T[]> ToArrayAsync(CancellationToken cancellationToken)
		=> CollectAsync<ArrayBuild<T>, T[]>(default, cancellationToken);

	public ValueTask<T?> FirstOrDefaultAsync(CancellationToken cancellationToken)
	{
		ReaderAbandon? abandon = NewAbandon();
		CancellationToken token = Combine(cancellationToken, out CancellationTokenSource? linked);
		return RunAsync(
			(_source, _skip, _take, AsyncReads, abandon, token),
			static async (reader, s) =>
			{
				if (reader is DbDataReader db)
				{
					(bool found, T? item) = await RowReader.TryFirstAsync(
						s._source, db, s._skip, s._take,
						s.AsyncReads, s.token, s.abandon).ConfigureAwait(false);
					return found ? item : default;
				}

				return RowReader.TryFirst(
					s._source, reader, s._skip, s._take,
					out T? i, s.abandon, s.token)
					? i
					: default;
			},
			FirstBehavior,
			abandon,
			linked,
			token);
	}

	public ValueTask<T?> SingleOrDefaultAsync(CancellationToken cancellationToken)
	{
		ReaderAbandon? abandon = NewAbandon();
		CancellationToken token = Combine(cancellationToken, out CancellationTokenSource? linked);
		return RunAsync(
			(_source, _skip, _take, AsyncReads, abandon, token),
			static async (reader, s) =>
			{
				if (reader is DbDataReader db)
				{
					(bool found, T? item) = await RowReader.TrySingleAsync(
						s._source, db, s._skip, s._take,
						s.AsyncReads, s.token, s.abandon).ConfigureAwait(false);
					return found ? item : default;
				}

				return RowReader.TrySingle(
					s._source, reader, s._skip, s._take,
					out T? i, s.abandon, s.token)
					? i
					: default;
			},
			Behavior,
			abandon,
			linked,
			token);
	}

	public async ValueTask<T> FirstAsync(CancellationToken cancellationToken)
	{
		ReaderAbandon? abandon = NewAbandon();
		CancellationToken token = Combine(
			cancellationToken, out CancellationTokenSource? linked);

		(bool found, T? row) = await RunAsync(
			(_source, _skip, _take, AsyncReads, abandon, token),
			static async (reader, s) =>
			{
				if (reader is DbDataReader db)
				{
					return await RowReader.TryFirstAsync(
						s._source, db, s._skip, s._take,
						s.AsyncReads, s.token, s.abandon).ConfigureAwait(false);
				}

				bool has = RowReader.TryFirst(
					s._source, reader, s._skip, s._take, out T? item, s.abandon, s.token);
				return (has, item);
			},
			FirstBehavior, abandon, linked, token).ConfigureAwait(false);

		return found ? row! : throw RowReader.NoRows(nameof(FirstAsync));
	}

	public async ValueTask<T> SingleAsync(CancellationToken cancellationToken)
	{
		ReaderAbandon? abandon = NewAbandon();
		CancellationToken token = Combine(
			cancellationToken, out CancellationTokenSource? linked);

		(bool found, T? row) = await RunAsync(
			(_source, _skip, _take, AsyncReads, abandon, token),
			static async (reader, s) =>
			{
				if (reader is DbDataReader db)
				{
					return await RowReader.TrySingleAsync(
						s._source, db, s._skip, s._take,
						s.AsyncReads, s.token, s.abandon).ConfigureAwait(false);
				}

				bool has = RowReader.TrySingle(
					s._source, reader, s._skip, s._take, out T? item, s.abandon, s.token);
				return (has, item);
			},
			Behavior, abandon, linked, token).ConfigureAwait(false);

		return found ? row! : throw RowReader.NoRows(nameof(SingleAsync));
	}

	public ValueTask<bool> AnyAsync(CancellationToken cancellationToken)
	{
		ReaderAbandon? abandon = NewAbandon();
		CancellationToken token = Combine(
			cancellationToken, out CancellationTokenSource? linked);
		return RunAsync(
			(_skip, _take, AsyncReads, abandon, token),
			static (reader, s) => RowReader.AnyAsync(
				reader, s._skip, s._take, s.AsyncReads, s.token, s.abandon),
			FirstBehavior,
			abandon, linked, token);
	}

	public ValueTask<int> CountAsync(CancellationToken cancellationToken)
	{
		ReaderAbandon? abandon = NewAbandon();
		CancellationToken token = Combine(
			cancellationToken, out CancellationTokenSource? linked);
		return RunAsync(
			(_skip, _take, AsyncReads, abandon, token),
			static (reader, s) => RowReader.CountAsync(
				reader, s._skip, s._take, s.AsyncReads, s.token, s.abandon),
			Behavior, abandon, linked, token);
	}

	public ImmutableArray<T> ToImmutableArray()
	{
		T[] array = ToArray();
#if NET8_0_OR_GREATER
		return System.Runtime.InteropServices.ImmutableCollectionsMarshal.AsImmutableArray(array);
#else
		return ImmutableArray.Create(array);
#endif
	}

	/// <summary>
	/// Reads the rows as <c>ToArrayAsync</c> does and wraps the array in an
	/// <see cref="ImmutableArray{T}"/>.
	/// </summary>
	/// <param name="cancellationToken">The token passed to the terminal.</param>
	/// <returns>A task that produces the immutable array.</returns>
	// The array is wrapped in the build, with no async method of its own around it, which a read that really suspends would box.
	public ValueTask<ImmutableArray<T>> ToImmutableArrayAsync(CancellationToken cancellationToken)
		=> CollectAsync<ImmutableArrayBuild<T>, ImmutableArray<T>>(
			default, cancellationToken);

	/// <summary>
	/// Reads the rows into a dictionary keyed by <paramref name="keySelector"/>.
	/// </summary>
	/// <remarks>
	/// A duplicate key throws after every row has been read, and the selectors run after the read.
	/// </remarks>
	/// <typeparam name="TKey">The type of the dictionary key.</typeparam>
	/// <param name="keySelector">Produces the key for each mapped row.</param>
	/// <param name="comparer">The comparer for the keys, or <see langword="null"/> to use the default comparer.</param>
	/// <returns>A dictionary of all the rows.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="keySelector"/> is <see langword="null"/>.</exception>
	// The dictionary and hash set terminals read the rows into the chain, then add them with the exact capacity known.
	public Dictionary<TKey, T> ToDictionary<TKey>(
		Func<T, TKey> keySelector,
		IEqualityComparer<TKey>? comparer)
		where TKey : notnull
	{
		if (keySelector is null) throw new ArgumentNullException(nameof(keySelector));
		Contract.EndContractBlock();

		return Collect<DictionaryBuild<T, TKey>, Dictionary<TKey, T>>(
			new(keySelector, comparer));
	}

	public ValueTask<Dictionary<TKey, T>> ToDictionaryAsync<TKey>(
		Func<T, TKey> keySelector,
		IEqualityComparer<TKey>? comparer,
		CancellationToken cancellationToken)
		where TKey : notnull
	{
		if (keySelector is null) throw new ArgumentNullException(nameof(keySelector));
		Contract.EndContractBlock();

		return CollectAsync<DictionaryBuild<T, TKey>, Dictionary<TKey, T>>(
			new(keySelector, comparer), cancellationToken);
	}

	public Dictionary<TKey, TValue> ToDictionary<TKey, TValue>(
		Func<T, TKey> keySelector,
		Func<T, TValue> valueSelector,
		IEqualityComparer<TKey>? comparer)
		where TKey : notnull
	{
		if (keySelector is null) throw new ArgumentNullException(nameof(keySelector));
		if (valueSelector is null) throw new ArgumentNullException(nameof(valueSelector));
		Contract.EndContractBlock();

		return Collect<
			DictionaryValueBuild<T, TKey, TValue>,
			Dictionary<TKey, TValue>>(
			new(keySelector, valueSelector, comparer));
	}

	public ValueTask<Dictionary<TKey, TValue>> ToDictionaryAsync<TKey, TValue>(
		Func<T, TKey> keySelector,
		Func<T, TValue> valueSelector,
		IEqualityComparer<TKey>? comparer,
		CancellationToken cancellationToken)
		where TKey : notnull
	{
		if (keySelector is null) throw new ArgumentNullException(nameof(keySelector));
		if (valueSelector is null) throw new ArgumentNullException(nameof(valueSelector));
		Contract.EndContractBlock();

		return CollectAsync<
			DictionaryValueBuild<T, TKey, TValue>,
			Dictionary<TKey, TValue>>(
			new(keySelector, valueSelector, comparer), cancellationToken);
	}

	public HashSet<T> ToHashSet(IEqualityComparer<T>? comparer)
		=> Collect<HashSetBuild<T>, HashSet<T>>(new(comparer));

	public ValueTask<HashSet<T>> ToHashSetAsync(
		IEqualityComparer<T>? comparer,
		CancellationToken cancellationToken)
		=> CollectAsync<HashSetBuild<T>, HashSet<T>>(
			new(comparer), cancellationToken);

	#endregion

	#region Buffer terminals

	/// <summary>
	/// Reads every row into a sink.
	/// </summary>
	/// <remarks>
	/// The connection, the read mode, <c>Skip</c>, <c>Take</c> and the read-through are the same as for <c>ToArrayAsync</c>.
	/// </remarks>
	/// <typeparam name="TSink">The type of the sink.</typeparam>
	/// <param name="sink">The sink the rows are written to.</param>
	/// <param name="abandon">What <see cref="NewAbandon"/> gave on the thread that started the read.</param>
	/// <param name="cancellationToken">The token passed to the terminal.</param>
	/// <returns>A task that produces <see langword="true"/> when the read has completed.</returns>
	// The producer reads straight into a sink by the same path as ToArrayAsync (RowReader.FillAsync / Fill); there is no per-row enumerator.
	// The sink is a struct (so the loop specializes) that holds a reference to its state, so the copy the loop passes across awaits is harmless.
	public ValueTask<bool> FillAsync<TSink>(
		TSink sink,
		ReaderAbandon? abandon,
		CancellationToken cancellationToken)
		where TSink : struct, IRowSink<T>
	{
		CancellationToken token = Combine(
			cancellationToken, out CancellationTokenSource? linked);
		return RunAsync(
			(_source, _skip, _take, AsyncReads, token, sink, abandon),
			static async (reader, s) =>
			{
				if (reader is DbDataReader db)
				{
					await RowReader.FillAsync(
						s._source, db, s._skip, s._take,
						s.AsyncReads, s.sink, s.token, s.abandon)
						.ConfigureAwait(false);
				}
				else
				{
					TSink copy = s.sink;
					RowReader.Fill(
						s._source, reader, s._skip, s._take,
						ref copy, s.abandon, s.token);
				}

				return true;
			},
			Behavior, abandon, linked, token);
	}

	/// <summary>
	/// Starts reading the rows into a pooled buffer.
	/// </summary>
	/// <remarks>
	/// The buffer terminals of every view run the query through the sink path above.
	/// <c>ToPooledBuffer</c> starts at the call; the two streams start at the
	/// first <see cref="IAsyncEnumerator{T}.MoveNextAsync"/>.
	/// A default struct is refused here, at the call, as everywhere else.
	/// They rent from the pool of <c>UsePool</c> (the shared array pool when
	/// there was none).
	/// </remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-read']/*" />
	/// <returns>The buffer, already reading.</returns>
	// The producer is in ChunkProducer.cs; the clear follows the rule of PoolClearing.
	public PooledBuffer<T> ToPooledBuffer(
		CancellationToken cancellationToken)
	{
		EnsureCommand();
		return Captured() is CaptureSet captures
			? CapturedBuffer(captures, cancellationToken)
			: new(this, Config, cancellationToken);
	}

	public IAsyncEnumerable<ReadOnlyMemory<T>> ToPooledBufferStream(
		CancellationToken cancellationToken)
	{
		EnsureCommand();
		if (Captured() is not CaptureSet captures)
		{
			return new ChunkStream<T>(this, Config, cancellationToken);
		}

		CaptureRun run = StreamRun(captures, cancellationToken);
		return new CapturedStream<ReadOnlyMemory<T>>(
			new ChunkStream<T>(WithRun(run), Config, cancellationToken),
			run);
	}

	public IAsyncEnumerable<T> ToPooledStream(
		CancellationToken cancellationToken)
	{
		EnsureCommand();
		CaptureRun? run = Captured() is CaptureSet captures
			? StreamRun(captures, cancellationToken)
			: null;

		// The stream carries the caller's token; the token Flatten takes is
		// the enumeration's own (WithCancellation), so none is passed here.
		IAsyncEnumerable<T> rows = Flatten(
			new ChunkStream<T>(
				run is null ? this : WithRun(run),
				Config, cancellationToken),
			CancellationToken.None);

		// Captured: the claim is at the flattened stream's GetAsyncEnumerator.
		return run is null ? rows : new CapturedStream<T>(rows, run);
	}

	/// <summary>
	/// Reads the rows one at a time, lazily, stopping the read when the consumer goes <paramref name="stallTimeout"/> without a pull.
	/// </summary>
	/// <remarks>
	/// While the rows are pulled, the reader and its connection stay open.
	/// Prefer <see cref="MappedQuery{T}.ToArrayAsync(CancellationToken)"/> for a buffered read.
	/// </remarks>
	/// <param name="stallTimeout">The longest the consumer may go without pulling the next row, or <see cref="Timeout.InfiniteTimeSpan"/>.</param>
	/// <param name="cancellationToken">The caller's token.</param>
	/// <returns>The rows.</returns>
	public IAsyncEnumerable<T> Stream(
		TimeSpan stallTimeout,
		CancellationToken cancellationToken)
		=> StreamCore(stallTimeout, 0, cancellationToken);

	/// <summary>
	/// Reads the rows lazily through a bounded buffer of <paramref name="bufferSize"/> rows,
	/// stopping the read when the consumer goes <paramref name="stallTimeout"/> without a pull once the buffer is full.
	/// </summary>
	/// <param name="stallTimeout">The longest the consumer may go without pulling the next row once the buffer is full, or <see cref="Timeout.InfiniteTimeSpan"/>.</param>
	/// <param name="bufferSize">The most rows the read runs ahead of the consumer, besides the one it holds while it waits for room; 0 reads as <c>Stream</c> does (no channel, nothing ahead), and a negative size throws.</param>
	/// <param name="cancellationToken">The caller's token.</param>
	/// <returns>The rows.</returns>
	public IAsyncEnumerable<T> StreamBuffered(
		TimeSpan stallTimeout,
		int bufferSize,
		CancellationToken cancellationToken)
	{
		if (bufferSize < 0)
		{
			throw new ArgumentOutOfRangeException(
				nameof(bufferSize),
				bufferSize,
				"The buffer size must be 0 or more rows.");
		}

		// 0 asks for no buffer: that is Stream, with no channel and no producer task.
		return StreamCore(stallTimeout, bufferSize, cancellationToken);
	}

	IAsyncEnumerable<T> StreamCore(
		TimeSpan stallTimeout,
		int bufferSize,
		CancellationToken cancellationToken)
	{
		if (stallTimeout != Timeout.InfiniteTimeSpan && stallTimeout <= TimeSpan.Zero)
		{
			throw new ArgumentOutOfRangeException(
				nameof(stallTimeout),
				stallTimeout,
				"The stall timeout must be a positive span, or Timeout.InfiniteTimeSpan.");
		}

		EnsureCommand();
		if (Captured() is not CaptureSet captures)
		{
			return bufferSize == 0
				? new DirectStream<T>(this, stallTimeout, cancellationToken)
				: new StallStream<T>(
					this, stallTimeout, bufferSize, cancellationToken);
		}

		CaptureRun run = StreamRun(captures, cancellationToken);
		MappedQueryCore<T> claimed = WithRun(run);
		return new CapturedStream<T>(
			bufferSize == 0
				? new DirectStream<T>(claimed, stallTimeout, cancellationToken)
				: new StallStream<T>(
					claimed, stallTimeout, bufferSize, cancellationToken),
			run);
	}

	/// <summary>
	/// Yields the elements of a chunk stream one by one.
	/// </summary>
	/// <param name="chunks">The chunk stream to flatten.</param>
	/// <param name="cancellationToken">The token of the enumeration.</param>
	/// <returns>The elements of the chunks, in order.</returns>
	// Each element is copied into a local before it is yielded, so no span lives across a yield;
	// the chunk's array goes back at the next chunk step, as for the chunk stream, and the one-shot guard is the chunk stream's.
	static async IAsyncEnumerable<T> Flatten(
		IAsyncEnumerable<ReadOnlyMemory<T>> chunks,
		[EnumeratorCancellation] CancellationToken cancellationToken = default)
	{
		await foreach (ReadOnlyMemory<T> chunk in chunks
			.WithCancellation(cancellationToken)
			.ConfigureAwait(false))
		{
			for (int i = 0; i < chunk.Length; ++i)
			{
				T item = chunk.Span[i];
				yield return item;
			}
		}
	}

	#endregion
}

/// <summary>A deferred, type-locked query over any <see cref="IExecuteReader"/>. Terminals are methods here.</summary>
/// <include file="Mapped.docs.xml" path="docs/members[@name='row-type']/*" />
public readonly partial record struct MappedQuery<T>
	: IMappedQuery<T>
{
	readonly MappedQueryCore<T> _core;
	internal MappedQuery(MappedQueryCore<T> core) => _core = core;

	/// <summary>
	/// Gets the command this query reads from.
	/// </summary>
	/// <value>The command the query reads from.</value>
	/// <remarks>
	/// Use it to key a cache on the query. Nothing runs by reading it.
	/// </remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	public IExecuteReader Command => _core.Command;

	/// <summary>Skips the first <paramref name="count"/> mapped rows.</summary>
	/// <param name="count">The number of rows to skip.</param>
	/// <returns>A query that can still be limited with <see cref="MappedQueryWithSkip{T}.Take(int)"/>.</returns>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="count"/> is negative.</exception>
	public MappedQueryWithSkip<T> Skip(int count) => new(_core.WithSkip(count));

	/// <summary>Limits the result to at most <paramref name="count"/> mapped rows.</summary>
	/// <remarks>The limit applies after any skip.</remarks>
	/// <param name="count">The maximum number of rows to map.</param>
	/// <returns>A query that is ready for a terminal.</returns>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="count"/> is negative.</exception>
	public MappedQueryWithTake<T> Take(int count) => new(_core.WithTake(count));

	/// <summary>Stops after the first result set and does not read through the later ones.</summary>
	/// <remarks>
	/// A <em>result</em> here is one whole result set, what <see cref="IDataReader.NextResult"/> moves between; never a row.
	/// By default a terminal returns the rows of the first result set only, then reads through the later ones without mapping them, so a failure in a later statement is thrown instead of lost.
	/// A later failure can follow a write that already committed, so a caller that retries can repeat it, and the rows read are lost when it throws.
	/// This call asserts nothing: it does not check that there is only one result set. It stops after the first, and a later failure goes unseen.
	/// A read-through also does not happen when the caller stops reading early or the mapping, the selector or the caller's handler throws.
	/// <c>FirstOrDefault</c>, <c>First</c> and <c>AnyAsync</c> with nothing skipped also ask the provider for a single row (not with <see cref="CancelOnEarlyStop"/>).
	/// <c>command.SingleResult().Map&lt;T&gt;()</c> (see <see cref="CoreExtensions.SingleResult(IExecuteReader)"/>) is the same as <c>command.Map&lt;T&gt;().SingleResult()</c>.
	/// </remarks>
	/// <returns>The same query, without the read-through.</returns>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='see-with-options']/*" />
	public MappedQuery<T> SingleResult()
		=> new(_core.WithOption(QueryOptions.SingleResult));

	/// <summary>
	/// Cancels the command when a terminal stops before the last row, so the rows nobody asked for are discarded instead of being read off the wire. Off by default.
	/// </summary>
	/// <remarks>
	/// <para>
	/// Use it when the query can return far more rows than the terminal needs and the SQL cannot limit them:
	/// on SQL Server LocalDB, <c>FirstOrDefaultAsync</c> over 3 million rows took 202 ms without it and 0.4 ms with it
	/// (with <c>SingleResult()</c> too, in either order).
	/// Do not use it for a <c>TOP 1</c> or key lookup: there is nothing to save.
	/// A one-row lookup there took about 80 microseconds with or without it, and allocated a few hundred bytes more with it.
	/// <c>SingleResult()</c> is not a substitute: alone it took the same 202 ms, because it does not avoid reading the unread rows.
	/// The single row it asks the provider for is a hint, not a limit on what the server sends.
	/// </para>
	/// <para>The command is canceled at a stop that may leave rows unread:</para>
	/// <list type="bullet">
	/// <item><description><c>First</c>, <c>FirstOrDefault</c> and <c>AnyAsync</c> with a row;</description></item>
	/// <item><description><c>Single</c> and <c>SingleOrDefault</c> on a second row;</description></item>
	/// <item><description>a <c>Take</c> at its limit (<c>CountAsync</c> too), and a <c>Take(0)</c>;</description></item>
	/// <item><description>a stream that is broken, disposed, stalled (its <c>stallTimeout</c> expired) or canceled by its token;</description></item>
	/// <item><description>a read that ends in an exception.</description></item>
	/// </list>
	/// <para>
	/// A result seen to its end is not canceled: <c>First</c>, <c>AnyAsync</c> and a <c>Take</c> at its limit read one more row first, and cancel only if there is one.
	/// A terminal that reads every row (<c>ToListAsync</c>, <c>CountAsync</c>, a stream read to its end) cancels only if the read itself fails, or at a <c>Take</c> limit with rows left;
	/// the refusals below apply to it too.
	/// </para>
	/// <para>Before you use it:</para>
	/// <list type="bullet">
	/// <item><description>
	/// After a cancel, a later statement of the batch may or may not run, and its error is not reported either way.
	/// SQL Server does not run what it has not reached, but after a small result it may have run it already; SQLite runs it all the same.
	/// </description></item>
	/// <item><description>
	/// A terminal throws <see cref="InvalidOperationException"/>, before the command runs, when the command has a <c>Transaction</c>
	/// or an output, input-output or return-value parameter, inside a <c>TransactionScope</c> (<c>Transaction.Current</c> is set),
	/// and when the source hands out no command (a data reader, a <see cref="DataTable"/>, your own <see cref="IExecuteReader"/>).
	/// A stream throws it at its first pull, and <c>ToPooledBuffer</c> through the buffer.
	/// </description></item>
	/// <item><description>A <c>BEGIN TRAN</c> inside the SQL and <c>XACT_ABORT</c> are not detected: do not use it with them.</description></item>
	/// <item><description>The reader's <see cref="IDataReader.RecordsAffected"/> is lost.</description></item>
	/// <item><description>A command of your own (<c>Map</c> on an <see cref="IDbCommand"/>) is canceled too.</description></item>
	/// <item><description>It is verified on SQL Server LocalDB, and with SQLite for usability only.</description></item>
	/// </list>
	/// <para>
	/// A provider whose <c>Cancel</c> throws is treated as not canceled: the reader is closed and the later result sets read through as without this.
	/// A provider that ignores <c>Cancel</c> but returns normally drains the rows as without this, and the later result sets are still skipped.
	/// With this, the provider is not asked for <see cref="CommandBehavior.SingleRow"/>.
	/// </para>
	/// </remarks>
	/// <returns>The same query, canceling its command on an early stop.</returns>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='see-with-options']/*" />
	public MappedQuery<T> CancelOnEarlyStop()
		=> new(_core.WithOption(QueryOptions.CancelOnEarlyStop));

	/// <summary>Reads the rows of an async terminal with <c>ReadAsync</c> instead of <c>Read</c>.</summary>
	/// <remarks>
	/// By default every terminal, async ones included, executes asynchronously and reads the rows with <c>Read</c>.
	/// This opts in to <c>ReadAsync</c> (the getters stay synchronous) for this call only.
	/// It changes only how the rows are read: an async terminal reads through the later result sets with <c>NextResultAsync</c> either way.
	/// It changes nothing on a synchronous terminal. It can be called in any order with <c>Skip</c>, <c>Take</c> and <c>SingleResult</c>.
	/// </remarks>
	/// <returns>The same query, reading its rows asynchronously.</returns>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='see-with-options']/*" />
	// A selector map (Map(Func)) on one very large value reads slower and uses more memory with ReadAsync.
	public MappedQuery<T> AsyncReads()
		=> new(_core.WithOption(QueryOptions.AsyncReads));

	/// <summary>Asks the reader for <see cref="CommandBehavior.SequentialAccess"/>, for very large text or binary values.</summary>
	/// <remarks>
	/// The provider then streams each row instead of buffering it, and a column can be read once, in ascending order:
	/// a selector given to <c>Map</c> must read the columns in that order, or the provider throws.
	/// Without it the library reads with the default access mode. It can be called in any order with <c>Skip</c>, <c>Take</c> and <c>SingleResult</c>.
	/// To read one large value as a stream, call <c>SequentialAccess()</c> on the command and use <c>reader.GetStream</c> in a reader callback.
	/// </remarks>
	/// <returns>The same query, reading with sequential access.</returns>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='see-with-options']/*" />
	public MappedQuery<T> SequentialAccess()
		=> new(_core.WithOption(QueryOptions.SequentialAccess));

	/// <summary>
	/// Returns a query whose switches are exactly <paramref name="options"/>.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='options']/*" />
	/// <returns>The same query, with exactly these switches.</returns>
	public MappedQuery<T> WithOptions(QueryOptions options)
		=> new(_core.WithOptions(Views.CheckedOptions(options)));

	/// <summary>
	/// Chooses the pool this query's pooled arrays are rented from, and
	/// whether their rows are cleared when they go back.
	/// </summary>
	/// <remarks>
	/// <para>
	/// Call it after <c>Map</c> (the pool is typed by the row).
	/// Both arguments are required: <c>.UsePool(ArrayPool&lt;Post&gt;.Shared, clearOnReturn: true)</c>.
	/// <paramref name="clearOnReturn"/> controls the rows that hold no references;
	/// rows that hold references are always cleared.
	/// An explicit <c>clearOnReturn: false</c> wins over the app-wide switch for this
	/// query, and an explicit <c>clearOnReturn: true</c> clears whatever the switch
	/// says.
	/// A query that does not call <c>UsePool</c> has no say, and its collecting terminals
	/// (the ones that copy the rows out) clear the value rows too, whatever the switch says.
	/// </para>
	/// <para>
	/// It applies to every terminal of this query that rents pooled arrays,
	/// the synchronous ones of <see cref="Synchronous.SyncMappedViewExtensions"/> included:
	/// </para>
	/// <list type="bullet">
	/// <item><description><see cref="ToArrayAsync(CancellationToken)"/></description></item>
	/// <item><description><see cref="ToListAsync(CancellationToken)"/></description></item>
	/// <item><description><see cref="ToImmutableArrayAsync(CancellationToken)"/></description></item>
	/// <item><description><see cref="ToHashSetAsync(IEqualityComparer{T}, CancellationToken)"/></description></item>
	/// <item><description><see cref="ToDictionaryAsync{TKey}(Func{T, TKey}, IEqualityComparer{TKey}, CancellationToken)"/></description></item>
	/// <item><description><see cref="ToDictionaryAsync{TKey, TValue}(Func{T, TKey}, Func{T, TValue}, IEqualityComparer{TKey}, CancellationToken)"/></description></item>
	/// <item><description><see cref="ToPooledBuffer(CancellationToken)"/></description></item>
	/// <item><description><see cref="ToPooledBufferStream(CancellationToken)"/></description></item>
	/// <item><description><see cref="ToPooledStream(CancellationToken)"/></description></item>
	/// </list>
	/// <include file="PooledMemory.docs.xml" path="docs/members[@name='pooled']/*" />
	/// </remarks>
	/// <param name="pool">
	/// The pool to rent from and give back to. It is yours: ODX never
	/// disposes it. <see cref="ArrayPool{T}.Shared"/> is what a query without
	/// <c>UsePool</c> uses.
	/// </param>
	/// <param name="clearOnReturn">
	/// <see langword="true"/> to clear the used rows of every array before it
	/// goes back, value rows included; otherwise, <see langword="false"/>,
	/// which does not clear rows that hold no references, whatever the
	/// app-wide switch says.
	/// </param>
	/// <returns>The same query, renting from <paramref name="pool"/>.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="pool"/> is <see langword="null"/>.</exception>
	// There is no overload without clearOnReturn, so the choice is always visible at the call, and it is written by name.
	public MappedQuery<T> UsePool(ArrayPool<T> pool, bool clearOnReturn)
		=> new(_core.WithPool(pool, clearOnReturn));

	/// <summary>Gets the query as a call when it was made from a <see cref="DbQuery"/> definition.</summary>
	internal bool TryGetCall(out DbQueryCall call)
		=> _core.TryGetCall(out call);

	/// <summary>Returns the same query over another call.</summary>
	internal MappedQuery<T> WithCall(DbQueryCall call)
		=> new(_core.WithCall(call));

	internal List<T> ToList() => _core.ToList();
	/// <summary>
	/// Asynchronously reads every mapped row into a new <see cref="List{T}"/>.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task that produces a list of all the rows, in the order the database returned them.</returns>
	/// <remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='buffered']/*" />
	/// <include file="PooledMemory.docs.xml" path="docs/members[@name='pooled']/*" />
	/// </remarks>
	/// <seealso cref="Synchronous.SyncMappedViewExtensions.ToList{T}(MappedQuery{T})"/>
	/// <seealso cref="MappedQuery{T}.ToArrayAsync(CancellationToken)"/>
	public ValueTask<List<T>> ToListAsync(CancellationToken cancellationToken = default) => _core.ToListAsync(cancellationToken);
	internal T[] ToArray() => _core.ToArray();
	/// <summary>
	/// Asynchronously reads every mapped row into a new array.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task that produces an array of all the rows, in the order the database returned them.</returns>
	/// <remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='buffered']/*" />
	/// <para>
	/// A result with rows is a new array, exactly as long as the number of rows, and nothing else refers to it: keep it, change it or hand it on.
	/// For an immutable array use <see cref="MappedQuery{T}.ToImmutableArrayAsync(CancellationToken)"/>.
	/// An empty result is the shared empty array, which has nothing to change.
	/// </para>
	/// <include file="PooledMemory.docs.xml" path="docs/members[@name='pooled']/*" />
	/// </remarks>
	/// <seealso cref="Synchronous.SyncMappedViewExtensions.ToArray{T}(MappedQuery{T})"/>
	/// <seealso cref="MappedQuery{T}.ToListAsync(CancellationToken)"/>
	public ValueTask<T[]> ToArrayAsync(CancellationToken cancellationToken = default) => _core.ToArrayAsync(cancellationToken);
	internal T? FirstOrDefault() => _core.FirstOrDefault();
	/// <summary>
	/// Asynchronously reads the first mapped row.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task that produces the first row, or <see langword="default"/> if the query returns no rows.</returns>
	/// <remarks>
	/// <para>
	/// Rows after the first are not mapped. Add an <c>ORDER BY</c> to the SQL when "first" must be deterministic.
	/// </para>
	/// </remarks>
	/// <seealso cref="Synchronous.SyncMappedViewExtensions.FirstOrDefault{T}(MappedQuery{T})"/>
	/// <seealso cref="MappedQuery{T}.SingleOrDefaultAsync(CancellationToken)"/>
	public ValueTask<T?> FirstOrDefaultAsync(CancellationToken cancellationToken = default) => _core.FirstOrDefaultAsync(cancellationToken);
	internal T? SingleOrDefault() => _core.SingleOrDefault();
	/// <summary>
	/// Asynchronously reads the only mapped row.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task that produces the single row, or <see langword="default"/> if the query returns no rows.</returns>
	/// <exception cref="InvalidOperationException">The query returns more than one row.</exception>
	/// <seealso cref="Synchronous.SyncMappedViewExtensions.SingleOrDefault{T}(MappedQuery{T})"/>
	/// <seealso cref="MappedQuery{T}.FirstOrDefaultAsync(CancellationToken)"/>
	public ValueTask<T?> SingleOrDefaultAsync(CancellationToken cancellationToken = default) => _core.SingleOrDefaultAsync(cancellationToken);
	internal T First()
		=> _core.First();
	/// <summary>
	/// Asynchronously reads the first mapped row; throws if the query returns no rows.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task that produces the first row.</returns>
	/// <exception cref="InvalidOperationException">The query returns no rows.</exception>
	/// <remarks>
	/// <para>
	/// Rows after the first are not mapped. Add an <c>ORDER BY</c> to the SQL when "first" must be deterministic.
	/// </para>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='null-row']/*" />
	/// <include file="Mapped.docs.xml" path="docs/members[@name='no-rows']/*" />
	/// </remarks>
	/// <seealso cref="Synchronous.SyncMappedViewExtensions.First{T}(MappedQuery{T})"/>
	/// <seealso cref="MappedQuery{T}.FirstOrDefaultAsync(CancellationToken)"/>
	/// <seealso cref="MappedQuery{T}.SingleAsync(CancellationToken)"/>
	public ValueTask<T> FirstAsync(
		CancellationToken cancellationToken = default)
		=> _core.FirstAsync(cancellationToken);
	internal T Single()
		=> _core.Single();
	/// <summary>
	/// Asynchronously reads the only mapped row; throws if the query returns no rows or more than one.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task that produces the single row.</returns>
	/// <exception cref="InvalidOperationException">The query returns no rows, or more than one row.</exception>
	/// <remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='null-row']/*" />
	/// <include file="Mapped.docs.xml" path="docs/members[@name='no-rows']/*" />
	/// <para>
	/// The more-than-one error is thrown at the second row, before the later result sets are read, so it is never replaced by a later failure.
	/// </para>
	/// </remarks>
	/// <seealso cref="Synchronous.SyncMappedViewExtensions.Single{T}(MappedQuery{T})"/>
	/// <seealso cref="MappedQuery{T}.SingleOrDefaultAsync(CancellationToken)"/>
	/// <seealso cref="MappedQuery{T}.FirstAsync(CancellationToken)"/>
	// The provider is not asked for a single row, because it could then hide the second one.
	public ValueTask<T> SingleAsync(
		CancellationToken cancellationToken = default)
		=> _core.SingleAsync(cancellationToken);
	/// <summary>
	/// Asynchronously determines whether the query returns a row.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task that produces <see langword="true"/> if there is a row; otherwise, <see langword="false"/>.</returns>
	/// <remarks>
	/// No row is mapped and no column is read. <c>Skip</c> and <c>Take</c> apply.
	/// It stops at the first row, as <c>First</c> does, and the later result sets are then treated as for every other terminal (see <c>Map</c>).
	/// </remarks>
	/// <seealso cref="MappedQuery{T}.CountAsync(CancellationToken)"/>
	public ValueTask<bool> AnyAsync(
		CancellationToken cancellationToken = default)
		=> _core.AnyAsync(cancellationToken);
	/// <summary>
	/// Asynchronously counts the rows the query returns.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task that produces the number of rows.</returns>
	/// <remarks>
	/// The rows of the first result set are read and counted here, not by the database; none is mapped and no column is read.
	/// <c>Skip</c> and <c>Take</c> apply.
	/// The later result sets are then treated as for every other terminal (see <c>Map</c>).
	/// </remarks>
	/// <exception cref="OverflowException">There are more than <see cref="int.MaxValue"/> rows.</exception>
	/// <seealso cref="MappedQuery{T}.AnyAsync(CancellationToken)"/>
	public ValueTask<int> CountAsync(
		CancellationToken cancellationToken = default)
		=> _core.CountAsync(cancellationToken);
	internal ImmutableArray<T> ToImmutableArray() => _core.ToImmutableArray();
	/// <summary>
	/// Asynchronously reads every mapped row into a new <see cref="ImmutableArray{T}"/>.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task that produces an immutable array of all the rows, in the order the database returned them.</returns>
	/// <remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='buffered']/*" />
	/// <include file="PooledMemory.docs.xml" path="docs/members[@name='pooled']/*" />
	/// </remarks>
	/// <seealso cref="Synchronous.SyncMappedViewExtensions.ToImmutableArray{T}(MappedQuery{T})"/>
	/// <seealso cref="MappedQuery{T}.ToArrayAsync(CancellationToken)"/>
	// ToImmutableArrayAsync wraps the array without copying it on .NET 8 and later (the netstandard builds copy it once).
	public ValueTask<ImmutableArray<T>> ToImmutableArrayAsync(CancellationToken cancellationToken = default) => _core.ToImmutableArrayAsync(cancellationToken);
	internal Dictionary<TKey, T> ToDictionary<TKey>(Func<T, TKey> keySelector, IEqualityComparer<TKey>? comparer = null) where TKey : notnull => _core.ToDictionary(keySelector, comparer);
	/// <inheritdoc cref="ToDictionaryAsync{TKey}(Func{T, TKey}, IEqualityComparer{TKey}, CancellationToken)" path="/*[not(self::param[@name='comparer'])]"/>
	public ValueTask<Dictionary<TKey, T>> ToDictionaryAsync<TKey>(Func<T, TKey> keySelector, CancellationToken cancellationToken = default) where TKey : notnull
		=> ToDictionaryAsync<TKey>(keySelector, null, cancellationToken);

	/// <summary>
	/// Asynchronously reads every mapped row into a new <see cref="Dictionary{TKey, TValue}"/>, keyed by <paramref name="keySelector"/>.
	/// </summary>
	/// <typeparam name="TKey">The type of the dictionary key.</typeparam>
	/// <param name="keySelector">Produces the key for each mapped row.</param>
	/// <param name="comparer">The comparer for the keys, or <see langword="null"/> to use the default comparer.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task that produces a dictionary of all the rows.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="keySelector"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException">Two rows produce the same key.</exception>
	/// <remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='buffered']/*" />
	/// <para>
	/// The built-in queries read every row first and add them after the last one, so a duplicate key (or a <see langword="null"/> key) throws only after the whole read.
	/// </para>
	/// <include file="PooledMemory.docs.xml" path="docs/members[@name='pooled']/*" />
	/// </remarks>
	/// <seealso cref="Synchronous.SyncMappedViewExtensions.ToDictionary{T, TKey}(MappedQuery{T}, Func{T, TKey}, IEqualityComparer{TKey})"/>
	/// <seealso cref="MappedQuery{T}.ToListAsync(CancellationToken)"/>
	public ValueTask<Dictionary<TKey, T>> ToDictionaryAsync<TKey>(Func<T, TKey> keySelector, IEqualityComparer<TKey>? comparer, CancellationToken cancellationToken = default) where TKey : notnull => _core.ToDictionaryAsync(keySelector, comparer, cancellationToken);
	internal Dictionary<TKey, TValue> ToDictionary<TKey, TValue>(
		Func<T, TKey> keySelector,
		Func<T, TValue> valueSelector,
		IEqualityComparer<TKey>? comparer = null)
		where TKey : notnull
		=> _core.ToDictionary(keySelector, valueSelector, comparer);
	/// <inheritdoc cref="ToDictionaryAsync{TKey, TValue}(Func{T, TKey}, Func{T, TValue}, IEqualityComparer{TKey}, CancellationToken)" path="/*[not(self::param[@name='comparer'])]"/>
	public ValueTask<Dictionary<TKey, TValue>> ToDictionaryAsync<TKey, TValue>(
		Func<T, TKey> keySelector,
		Func<T, TValue> valueSelector,
		CancellationToken cancellationToken = default)
		where TKey : notnull
		=> ToDictionaryAsync<TKey, TValue>(keySelector, valueSelector, null, cancellationToken);

	/// <summary>
	/// Asynchronously reads every mapped row into a new <see cref="Dictionary{TKey, TValue}"/>,
	/// keyed by <paramref name="keySelector"/>, with the value
	/// <paramref name="valueSelector"/> returns for the row.
	/// </summary>
	/// <typeparam name="TKey">The type of the dictionary key.</typeparam>
	/// <typeparam name="TValue">The type of the dictionary value.</typeparam>
	/// <param name="keySelector">Produces the key for each mapped row.</param>
	/// <param name="valueSelector">Produces the value for each mapped row.</param>
	/// <param name="comparer">The comparer for the keys, or <see langword="null"/> to use the default comparer.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task that produces a dictionary of all the rows.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="keySelector"/> or <paramref name="valueSelector"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException">Two rows produce the same key.</exception>
	/// <remarks>
	/// <para>
	/// Each selector is called once per row, key first. The built-in queries read every row first and build the dictionary right after the last one, so a duplicate key (or a <see langword="null"/> key) throws, and the selectors run, only after the whole read.
	/// A duplicate key throws, as it does for <see cref="MappedQuery{T}.ToDictionaryAsync{TKey}(Func{T, TKey}, IEqualityComparer{TKey}, CancellationToken)"/>.
	/// </para>
	/// <include file="PooledMemory.docs.xml" path="docs/members[@name='pooled']/*" />
	/// </remarks>
	/// <seealso cref="Synchronous.SyncMappedViewExtensions.ToDictionary{T, TKey, TValue}(MappedQuery{T}, Func{T, TKey}, Func{T, TValue}, IEqualityComparer{TKey})"/>
	/// <seealso cref="MappedQuery{T}.ToListAsync(CancellationToken)"/>
	public ValueTask<Dictionary<TKey, TValue>> ToDictionaryAsync<TKey, TValue>(
		Func<T, TKey> keySelector,
		Func<T, TValue> valueSelector,
		IEqualityComparer<TKey>? comparer,
		CancellationToken cancellationToken = default)
		where TKey : notnull
		=> _core.ToDictionaryAsync(
			keySelector, valueSelector, comparer, cancellationToken);
	internal HashSet<T> ToHashSet(IEqualityComparer<T>? comparer = null) => _core.ToHashSet(comparer);
	/// <inheritdoc cref="ToHashSetAsync(IEqualityComparer{T}, CancellationToken)" path="/*[not(self::param[@name='comparer'])]"/>
	public ValueTask<HashSet<T>> ToHashSetAsync(CancellationToken cancellationToken = default)
		=> ToHashSetAsync(null, cancellationToken);

	/// <summary>
	/// Asynchronously reads every mapped row into a new <see cref="HashSet{T}"/>.
	/// </summary>
	/// <param name="comparer">The comparer for the rows, or <see langword="null"/> to use the default comparer.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>A task that produces a set of the distinct rows.</returns>
	/// <remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='buffered']/*" />
	/// <include file="PooledMemory.docs.xml" path="docs/members[@name='pooled']/*" />
	/// </remarks>
	/// <seealso cref="Synchronous.SyncMappedViewExtensions.ToHashSet{T}(MappedQuery{T}, IEqualityComparer{T})"/>
	/// <seealso cref="MappedQuery{T}.ToListAsync(CancellationToken)"/>
	public ValueTask<HashSet<T>> ToHashSetAsync(IEqualityComparer<T>? comparer, CancellationToken cancellationToken = default) => _core.ToHashSetAsync(comparer, cancellationToken);

	#region Buffer terminals

	/// <summary>
	/// Reads every row into pooled arrays and keeps them until the
	/// returned buffer is disposed.
	/// </summary>
	/// <remarks>
	/// <para>
	/// The call returns at once and starts the read on a background
	/// producer, once, even if nobody reads the buffer yet
	/// (it may finish before any read happens).
	/// Loop over <see cref="PooledBuffer{T}.AsAsyncEnumerable"/> to get rows
	/// while the query is still running, as often as you like until the
	/// buffer is disposed, or await
	/// <see cref="PooledBuffer{T}.Items"/> for the complete result.
	/// </para>
	/// <para>
	/// The rows stay valid until the buffer is disposed:
	/// dispose it (<see langword="await"/> <see langword="using"/>) when you are done.
	/// Disposing it while the read is still running cancels the
	/// query; after the read finished it only releases the arrays.
	/// A buffer that is never disposed holds its arrays until the
	/// garbage collector takes it (there is no finalizer).
	/// The connection ODX opened is closed when the read ends,
	/// however slowly the buffer is read.
	/// The producer is unbounded: it never waits for a reader, so a
	/// slow reader lets rows pile up in memory (the read finishes at
	/// full speed and frees the connection, while memory grows with
	/// the backlog), as with an unbounded channel.
	/// </para>
	/// <para>
	/// Use it when the rows are looped over more than once, or wanted
	/// as a list with an indexer, and so must be kept.
	/// To read them once and keep none,
	/// <see cref="ToPooledBufferStream(CancellationToken)"/> gives them
	/// an array at a time and
	/// <see cref="ToPooledStream(CancellationToken)"/> one at a time.
	/// </para>
	/// <include file="PooledMemory.docs.xml" path="docs/members[@name='pooled']/*" />
	/// <para>
	/// Here the clearing happens when the buffer, or the
	/// <see cref="PooledArray{T}"/> view of it, is disposed.
	/// </para>
	/// </remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='buffer-token']/*" />
	/// <returns>The buffer, already reading.</returns>
	// An array of ChunkConfig<T>.DefaultDeferFromClearedBytes (128 KB) or more, value rows included, goes to the background RecycleBin
	// (RecycleBin.DefaultCapacity, 10,240 entries); a smaller one is cleared where it is released.
	// A full bin, or one that cannot take the work, clears where it is released too, so a dirty array never reaches the pool.
	public PooledBuffer<T> ToPooledBuffer(
		CancellationToken cancellationToken = default)
		=> _core.ToPooledBuffer(cancellationToken);

	/// <summary>
	/// Reads the query in a rolling stream of pooled arrays,
	/// once, for one consumer: it buffers the result in pooled arrays (from an array pool), not a channel of rows.
	/// </summary>
	/// <remarks>
	/// <para>
	/// Lazy: nothing executes until the first
	/// <see cref="IAsyncEnumerator{T}.MoveNextAsync"/>.
	/// The stream can be enumerated once:
	/// a second <see cref="IAsyncEnumerable{T}.GetAsyncEnumerator(CancellationToken)"/> throws
	/// <see cref="InvalidOperationException"/>.
	/// </para>
	/// <para>
	/// Each <see cref="ReadOnlyMemory{T}"/> holds exactly the rows of
	/// one chunk and is valid until the next
	/// <see cref="IAsyncEnumerator{T}.MoveNextAsync"/> or the end of the enumeration,
	/// when its array goes back to the pool:
	/// copy what you keep.
	/// Nothing guards a memory held longer (it then reads rows
	/// that were reused), so do not buffer the chunks themselves, for
	/// example with <c>ToListAsync</c> or <c>Buffer</c>.
	/// An enumerator that is never disposed never returns its arrays
	/// (there is no finalizer): they go to the garbage collector.
	/// A producer reads ahead without waiting for the consumer
	/// (the queue is unbounded), so the connection ODX opened is
	/// closed when the read ends, not when the consumer is done,
	/// while memory grows with the backlog: a slow consumer lets
	/// chunks pile up, as with an unbounded channel.
	/// </para>
	/// <para>
	/// Disposing the enumerator, which a <see langword="break"/> out of
	/// <see langword="await"/> <see langword="foreach"/> always does, cancels the query and
	/// returns every array still queued.
	/// </para>
	/// <para>
	/// Use it for sequential, read-only access to the elements through the buffers.
	/// <see cref="ToPooledStream(CancellationToken)"/> is
	/// the same without buffers;
	/// <see cref="ToPooledBuffer(CancellationToken)"/> keeps the
	/// rows as a list.
	/// </para>
	/// <include file="PooledMemory.docs.xml" path="docs/members[@name='pooled']/*" />
	/// <para>
	/// Here the clearing happens as each chunk goes back, once the consumer
	/// is done with it.
	/// </para>
	/// </remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='buffer-token']/*" />
	/// <returns>The lazy, single-use stream.</returns>
	// A chunk of ChunkConfig<T>.DefaultDeferFromClearedBytes (128 KB) or more, value rows included, goes to the background RecycleBin
	// (RecycleBin.DefaultCapacity, 10,240 entries); a smaller one is cleared where it is released.
	// A full bin, or one that cannot take the work, clears where it is released too, so a dirty array never reaches the pool.
	public IAsyncEnumerable<ReadOnlyMemory<T>> ToPooledBufferStream(
		CancellationToken cancellationToken = default)
		=> _core.ToPooledBufferStream(cancellationToken);

	/// <summary>
	/// Reads the rows one at a time off the open reader, lazily, as you pull them: on your own thread, with nothing read ahead.
	/// </summary>
	/// <remarks>
	/// While you pull rows, this holds the reader and the connection open, and each row is read when you pull it, on your own thread: there is no producer task and no channel.
	/// That is not the best way to read rows: to read all of them use <c>ToArrayAsync</c> or <c>ToListAsync</c>; to read while the query runs use <c>StreamBuffered</c> or <c>ToPooledStream</c>.
	/// To read the rows as a list or an array, use <see cref="MappedQuery{T}.ToListAsync(CancellationToken)"/>
	/// or <see cref="MappedQuery{T}.ToArrayAsync(CancellationToken)"/>: they release the connection before the task completes.
	/// To read while the query runs, use <see cref="MappedQuery{T}.ToPooledBufferStream(CancellationToken)"/>, which releases it when the read ends.
	/// If you go <paramref name="stallTimeout"/> without pulling the next row, the read stops, the command is cancelled,
	/// the connection this library opened is closed, and your next pull throws <see cref="TimeoutException"/>.
	/// Dispose the enumeration (<c>await foreach</c> does).
	/// The rows are read with <c>Read()</c> on your thread unless the query asked for <c>AsyncReads()</c>, so a slow database read blocks your thread for its wait; a cancel cannot interrupt a read the provider is blocked in, so the command's <c>CommandTimeout</c> bounds it, and a cancel while you hold a row is seen at your next pull.
	/// A timer checks the stall timeout, so an expiry is found up to about a quarter of the timeout (at least 10 ms) after the timeout has passed, never before it.
	/// <include file="Mapped.docs.xml" path="docs/members[@name='stream-models']/*" />
	/// </remarks>
	/// <param name="stallTimeout">
	/// The longest you may go without pulling the next row. Required; there is no default.
	/// <see cref="Timeout.InfiniteTimeSpan"/> (or a span over <see cref="int.MaxValue"/> milliseconds, about 24.8 days) accepts an unbounded hold.
	/// It does not limit the whole call: use a token from <c>CancellationTokenSource.CancelAfter</c> for that.
	/// </param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-read-throws']/*" />
	/// <returns>The rows, in the order the reader returns them. The enumeration can be taken once.</returns>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="stallTimeout"/> is zero or negative and not <see cref="Timeout.InfiniteTimeSpan"/>.</exception>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-or-second']/*" />
	public IAsyncEnumerable<T> Stream(
		TimeSpan stallTimeout,
		CancellationToken cancellationToken = default)
		=> _core.Stream(stallTimeout, cancellationToken);

	/// <summary>
	/// Reads the rows lazily through a bounded channel that buffers up to 1,024 rows (the read holds one more while it waits for room), stopping the read when you stop pulling once the buffer is full.
	/// </summary>
	/// <remarks>
	/// The buffer is a ceiling that keeps a read from outrunning its consumer without bound, not a target.
	/// It counts rows, not bytes: narrow rows cost little, wide rows (blobs) cost memory, for each stream running at once.
	/// A consumer that keeps up leaves it nearly empty; a larger buffer lets the read ride out a slow consumer instead of waiting on every row.
	/// A result that fits is read whole, the later result sets included, and the connection released before you have pulled every row; while rows remain unread, this holds the reader and the connection open.
	/// Breaking out early never throws for rows or result sets you did not reach.
	/// If the buffer is full and you go <paramref name="stallTimeout"/> without pulling the next row, the read stops, the command is cancelled,
	/// the connection this library opened is closed, and your next pull throws <see cref="TimeoutException"/>.
	/// Rows still waiting in the buffer when the stall trips are discarded, not delivered.
	/// Dispose the enumeration (<c>await foreach</c> does).
	/// The rows are read with <c>Read()</c> on your thread unless the query asked for <c>AsyncReads()</c>, so a slow database read blocks your thread for its wait; a cancel cannot interrupt a read the provider is blocked in, so the command's <c>CommandTimeout</c> bounds it, and a cancel while you hold a row is seen at your next pull.
	/// A timer checks the stall timeout, so an expiry is found up to about a quarter of the timeout (at least 10 ms) after the timeout has passed, never before it.
	/// <include file="Mapped.docs.xml" path="docs/members[@name='stream-models']/*" />
	/// </remarks>
	/// <param name="stallTimeout">
	/// The longest you may go without pulling the next row once the buffer is full. Required; there is no default.
	/// <see cref="Timeout.InfiniteTimeSpan"/> (or a span over <see cref="int.MaxValue"/> milliseconds, about 24.8 days) accepts an unbounded hold.
	/// </param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-read-throws']/*" />
	/// <returns>The rows, in the order the reader returns them. The enumeration can be taken once.</returns>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="stallTimeout"/> is zero or negative and not <see cref="Timeout.InfiniteTimeSpan"/>.</exception>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-or-second']/*" />
	public IAsyncEnumerable<T> StreamBuffered(
		TimeSpan stallTimeout,
		CancellationToken cancellationToken = default)
		=> _core.StreamBuffered(stallTimeout, StallStream.DefaultBufferSize, cancellationToken);

	/// <summary>
	/// Reads the rows lazily through a bounded channel that buffers up to <paramref name="bufferSize"/> rows; a size of 0 reads as <c>Stream</c> does, with no channel.
	/// </summary>
	/// <remarks>
	/// As <see cref="StreamBuffered(TimeSpan, CancellationToken)"/>, with a buffer size of your choice.
	/// <paramref name="bufferSize"/> counts rows, not bytes.
	/// </remarks>
	/// <param name="stallTimeout">The longest you may go without pulling the next row once the buffer is full. Required; there is no default.</param>
	/// <param name="bufferSize">The most rows the read runs ahead of your loop, besides the one it holds while it waits for room; 0 reads as <c>Stream</c> does (no channel, nothing ahead), and a negative size throws.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-read-throws']/*" />
	/// <returns>The rows, in the order the reader returns them. The enumeration can be taken once.</returns>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="stallTimeout"/> is zero or negative and not <see cref="Timeout.InfiniteTimeSpan"/>, or <paramref name="bufferSize"/> is negative.</exception>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-or-second']/*" />
	public IAsyncEnumerable<T> StreamBuffered(
		TimeSpan stallTimeout,
		int bufferSize,
		CancellationToken cancellationToken = default)
		=> _core.StreamBuffered(stallTimeout, bufferSize, cancellationToken);

	/// <summary>
	/// Reads the query in a rolling stream of pooled arrays,
	/// once, and yields the elements one by one: it buffers the result in pooled arrays (from an array pool), not a channel of rows.
	/// </summary>
	/// <remarks>
	/// <para>
	/// The same pipeline as
	/// <see cref="ToPooledBufferStream(CancellationToken)"/>
	/// (lazy, one consumer, a background producer, rolling pooled
	/// chunks, a <see langword="break"/> or a dispose cancels the query),
	/// but each chunk is flattened into its elements,
	/// so there is no buffer to handle and the stream works with
	/// <c>System.Linq.Async</c>.
	/// Each element is copied out before it is yielded, so it has
	/// no lifetime to mind.
	/// The producer is unbounded, as for that stream: a slow consumer
	/// lets chunks pile up in memory.
	/// A second enumeration throws
	/// <see cref="InvalidOperationException"/> at its first
	/// <see cref="IAsyncEnumerator{T}.MoveNextAsync"/> (not at <see cref="IAsyncEnumerable{T}.GetAsyncEnumerator(CancellationToken)"/>).
	/// </para>
	/// <para>
	/// Which one to use:
	/// <see cref="ToPooledBufferStream(CancellationToken)"/> is
	/// sequential, read-only access to the elements through the
	/// buffers;
	/// this method is the same, without buffers;
	/// <see cref="ToPooledBuffer(CancellationToken)"/> is a
	/// reusable, potentially indexable list to work with for a while.
	/// </para>
	/// <include file="PooledMemory.docs.xml" path="docs/members[@name='pooled']/*" />
	/// <para>
	/// Here the clearing happens as each chunk goes back, once the consumer
	/// is done with its elements.
	/// </para>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='stream-models']/*" />
	/// </remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='buffer-token']/*" />
	/// <returns>The lazy, single-use stream of elements.</returns>
	// A chunk of ChunkConfig<T>.DefaultDeferFromClearedBytes (128 KB) or more, value rows included, goes to the background RecycleBin
	// (RecycleBin.DefaultCapacity, 10,240 entries); a smaller one is cleared where it is released.
	// A full bin, or one that cannot take the work, clears where it is released too, so a dirty array never reaches the pool.
	public IAsyncEnumerable<T> ToPooledStream(
		CancellationToken cancellationToken = default)
		=> _core.ToPooledStream(cancellationToken);

	#endregion
}

/// <summary>A <see cref="MappedQuery{T}"/> with a pending skip; can still be limited with <see cref="Take(int)"/>.</summary>
/// <include file="Mapped.docs.xml" path="docs/members[@name='row-type']/*" />
public readonly partial record struct MappedQueryWithSkip<T>
	: IMappedQuery<T>
{
	readonly MappedQueryCore<T> _core;
	internal MappedQueryWithSkip(MappedQueryCore<T> core) => _core = core;

	/// <inheritdoc cref="MappedQuery{T}.Command"/>
	public IExecuteReader Command => _core.Command;

	/// <inheritdoc cref="MappedQuery{T}.Take(int)"/>
	public MappedQueryWithTake<T> Take(int count) => new(_core.WithTake(count));

	/// <inheritdoc cref="MappedQuery{T}.SingleResult"/>
	public MappedQueryWithSkip<T> SingleResult()
		=> new(_core.WithOption(QueryOptions.SingleResult));

	/// <inheritdoc cref="MappedQuery{T}.CancelOnEarlyStop"/>
	public MappedQueryWithSkip<T> CancelOnEarlyStop()
		=> new(_core.WithOption(QueryOptions.CancelOnEarlyStop));

	/// <inheritdoc cref="MappedQuery{T}.AsyncReads"/>
	public MappedQueryWithSkip<T> AsyncReads()
		=> new(_core.WithOption(QueryOptions.AsyncReads));

	/// <inheritdoc cref="MappedQuery{T}.SequentialAccess"/>
	public MappedQueryWithSkip<T> SequentialAccess()
		=> new(_core.WithOption(QueryOptions.SequentialAccess));

	/// <inheritdoc cref="MappedQuery{T}.WithOptions(QueryOptions)"/>
	public MappedQueryWithSkip<T> WithOptions(QueryOptions options)
		=> new(_core.WithOptions(Views.CheckedOptions(options)));

	/// <inheritdoc cref="MappedQuery{T}.UsePool(ArrayPool{T}, bool)"/>
	public MappedQueryWithSkip<T> UsePool(ArrayPool<T> pool, bool clearOnReturn)
		=> new(_core.WithPool(pool, clearOnReturn));

	internal List<T> ToList() => _core.ToList();
	/// <inheritdoc cref="MappedQuery{T}.ToListAsync"/>
	public ValueTask<List<T>> ToListAsync(CancellationToken cancellationToken = default) => _core.ToListAsync(cancellationToken);
	internal T[] ToArray() => _core.ToArray();
	/// <inheritdoc cref="MappedQuery{T}.ToArrayAsync"/>
	public ValueTask<T[]> ToArrayAsync(CancellationToken cancellationToken = default) => _core.ToArrayAsync(cancellationToken);
	internal T? FirstOrDefault() => _core.FirstOrDefault();
	/// <inheritdoc cref="MappedQuery{T}.FirstOrDefaultAsync(CancellationToken)"/>
	public ValueTask<T?> FirstOrDefaultAsync(CancellationToken cancellationToken = default) => _core.FirstOrDefaultAsync(cancellationToken);
	internal T? SingleOrDefault() => _core.SingleOrDefault();
	/// <inheritdoc cref="MappedQuery{T}.SingleOrDefaultAsync(CancellationToken)"/>
	public ValueTask<T?> SingleOrDefaultAsync(CancellationToken cancellationToken = default) => _core.SingleOrDefaultAsync(cancellationToken);
	internal T First()
		=> _core.First();
	/// <inheritdoc cref="MappedQuery{T}.FirstAsync(CancellationToken)"/>
	public ValueTask<T> FirstAsync(
		CancellationToken cancellationToken = default)
		=> _core.FirstAsync(cancellationToken);
	internal T Single()
		=> _core.Single();
	/// <inheritdoc cref="MappedQuery{T}.SingleAsync(CancellationToken)"/>
	public ValueTask<T> SingleAsync(
		CancellationToken cancellationToken = default)
		=> _core.SingleAsync(cancellationToken);
	/// <inheritdoc cref="MappedQuery{T}.AnyAsync(CancellationToken)"/>
	public ValueTask<bool> AnyAsync(
		CancellationToken cancellationToken = default)
		=> _core.AnyAsync(cancellationToken);
	/// <inheritdoc cref="MappedQuery{T}.CountAsync(CancellationToken)"/>
	public ValueTask<int> CountAsync(
		CancellationToken cancellationToken = default)
		=> _core.CountAsync(cancellationToken);
	internal ImmutableArray<T> ToImmutableArray() => _core.ToImmutableArray();
	/// <inheritdoc cref="MappedQuery{T}.ToImmutableArrayAsync"/>
	public ValueTask<ImmutableArray<T>> ToImmutableArrayAsync(CancellationToken cancellationToken = default) => _core.ToImmutableArrayAsync(cancellationToken);
	internal Dictionary<TKey, T> ToDictionary<TKey>(Func<T, TKey> keySelector, IEqualityComparer<TKey>? comparer = null) where TKey : notnull => _core.ToDictionary(keySelector, comparer);
	/// <inheritdoc cref="ToDictionaryAsync{TKey}(Func{T, TKey}, IEqualityComparer{TKey}, CancellationToken)" path="/*[not(self::param[@name='comparer'])]"/>
	public ValueTask<Dictionary<TKey, T>> ToDictionaryAsync<TKey>(Func<T, TKey> keySelector, CancellationToken cancellationToken = default) where TKey : notnull
		=> ToDictionaryAsync<TKey>(keySelector, null, cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.ToDictionaryAsync{TKey}(Func{T, TKey}, IEqualityComparer{TKey}, CancellationToken)"/>
	public ValueTask<Dictionary<TKey, T>> ToDictionaryAsync<TKey>(Func<T, TKey> keySelector, IEqualityComparer<TKey>? comparer, CancellationToken cancellationToken = default) where TKey : notnull => _core.ToDictionaryAsync(keySelector, comparer, cancellationToken);
	internal Dictionary<TKey, TValue> ToDictionary<TKey, TValue>(
		Func<T, TKey> keySelector,
		Func<T, TValue> valueSelector,
		IEqualityComparer<TKey>? comparer = null)
		where TKey : notnull
		=> _core.ToDictionary(keySelector, valueSelector, comparer);
	/// <inheritdoc cref="ToDictionaryAsync{TKey, TValue}(Func{T, TKey}, Func{T, TValue}, IEqualityComparer{TKey}, CancellationToken)" path="/*[not(self::param[@name='comparer'])]"/>
	public ValueTask<Dictionary<TKey, TValue>> ToDictionaryAsync<TKey, TValue>(
		Func<T, TKey> keySelector,
		Func<T, TValue> valueSelector,
		CancellationToken cancellationToken = default)
		where TKey : notnull
		=> ToDictionaryAsync<TKey, TValue>(keySelector, valueSelector, null, cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.ToDictionaryAsync{TKey, TValue}(Func{T, TKey}, Func{T, TValue}, IEqualityComparer{TKey}, CancellationToken)"/>
	public ValueTask<Dictionary<TKey, TValue>> ToDictionaryAsync<TKey, TValue>(
		Func<T, TKey> keySelector,
		Func<T, TValue> valueSelector,
		IEqualityComparer<TKey>? comparer,
		CancellationToken cancellationToken = default)
		where TKey : notnull
		=> _core.ToDictionaryAsync(
			keySelector, valueSelector, comparer, cancellationToken);
	internal HashSet<T> ToHashSet(IEqualityComparer<T>? comparer = null) => _core.ToHashSet(comparer);
	/// <inheritdoc cref="ToHashSetAsync(IEqualityComparer{T}, CancellationToken)" path="/*[not(self::param[@name='comparer'])]"/>
	public ValueTask<HashSet<T>> ToHashSetAsync(CancellationToken cancellationToken = default)
		=> ToHashSetAsync(null, cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.ToHashSetAsync(IEqualityComparer{T}, CancellationToken)"/>
	public ValueTask<HashSet<T>> ToHashSetAsync(IEqualityComparer<T>? comparer, CancellationToken cancellationToken = default) => _core.ToHashSetAsync(comparer, cancellationToken);

	#region Buffer terminals

	/// <inheritdoc cref="MappedQuery{T}.ToPooledBuffer(CancellationToken)"/>
	public PooledBuffer<T> ToPooledBuffer(
		CancellationToken cancellationToken = default)
		=> _core.ToPooledBuffer(cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.ToPooledBufferStream(CancellationToken)"/>
	public IAsyncEnumerable<ReadOnlyMemory<T>> ToPooledBufferStream(
		CancellationToken cancellationToken = default)
		=> _core.ToPooledBufferStream(cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.Stream(TimeSpan, CancellationToken)"/>
	public IAsyncEnumerable<T> Stream(
		TimeSpan stallTimeout,
		CancellationToken cancellationToken = default)
		=> _core.Stream(stallTimeout, cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.StreamBuffered(TimeSpan, CancellationToken)"/>
	public IAsyncEnumerable<T> StreamBuffered(
		TimeSpan stallTimeout,
		CancellationToken cancellationToken = default)
		=> _core.StreamBuffered(stallTimeout, StallStream.DefaultBufferSize, cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.StreamBuffered(TimeSpan, int, CancellationToken)"/>
	public IAsyncEnumerable<T> StreamBuffered(
		TimeSpan stallTimeout,
		int bufferSize,
		CancellationToken cancellationToken = default)
		=> _core.StreamBuffered(stallTimeout, bufferSize, cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.ToPooledStream(CancellationToken)"/>
	public IAsyncEnumerable<T> ToPooledStream(
		CancellationToken cancellationToken = default)
		=> _core.ToPooledStream(cancellationToken);

	#endregion
}

/// <summary>A <see cref="MappedQuery{T}"/> with a take (and any preceding skip), ready for a terminal.</summary>
/// <include file="Mapped.docs.xml" path="docs/members[@name='row-type']/*" />
public readonly partial record struct MappedQueryWithTake<T>
	: IMappedQuery<T>
{
	readonly MappedQueryCore<T> _core;
	internal MappedQueryWithTake(MappedQueryCore<T> core) => _core = core;

	/// <inheritdoc cref="MappedQuery{T}.Command"/>
	public IExecuteReader Command => _core.Command;

	/// <inheritdoc cref="MappedQuery{T}.SingleResult"/>
	public MappedQueryWithTake<T> SingleResult()
		=> new(_core.WithOption(QueryOptions.SingleResult));

	/// <inheritdoc cref="MappedQuery{T}.CancelOnEarlyStop"/>
	public MappedQueryWithTake<T> CancelOnEarlyStop()
		=> new(_core.WithOption(QueryOptions.CancelOnEarlyStop));

	/// <inheritdoc cref="MappedQuery{T}.AsyncReads"/>
	public MappedQueryWithTake<T> AsyncReads()
		=> new(_core.WithOption(QueryOptions.AsyncReads));

	/// <inheritdoc cref="MappedQuery{T}.SequentialAccess"/>
	public MappedQueryWithTake<T> SequentialAccess()
		=> new(_core.WithOption(QueryOptions.SequentialAccess));

	/// <inheritdoc cref="MappedQuery{T}.WithOptions(QueryOptions)"/>
	public MappedQueryWithTake<T> WithOptions(QueryOptions options)
		=> new(_core.WithOptions(Views.CheckedOptions(options)));

	/// <inheritdoc cref="MappedQuery{T}.UsePool(ArrayPool{T}, bool)"/>
	public MappedQueryWithTake<T> UsePool(ArrayPool<T> pool, bool clearOnReturn)
		=> new(_core.WithPool(pool, clearOnReturn));

	internal List<T> ToList() => _core.ToList();
	/// <inheritdoc cref="MappedQuery{T}.ToListAsync"/>
	public ValueTask<List<T>> ToListAsync(CancellationToken cancellationToken = default) => _core.ToListAsync(cancellationToken);
	internal T[] ToArray() => _core.ToArray();
	/// <inheritdoc cref="MappedQuery{T}.ToArrayAsync"/>
	public ValueTask<T[]> ToArrayAsync(CancellationToken cancellationToken = default) => _core.ToArrayAsync(cancellationToken);
	internal T? FirstOrDefault() => _core.FirstOrDefault();
	/// <inheritdoc cref="MappedQuery{T}.FirstOrDefaultAsync(CancellationToken)"/>
	public ValueTask<T?> FirstOrDefaultAsync(CancellationToken cancellationToken = default) => _core.FirstOrDefaultAsync(cancellationToken);
	internal T? SingleOrDefault() => _core.SingleOrDefault();
	/// <inheritdoc cref="MappedQuery{T}.SingleOrDefaultAsync(CancellationToken)"/>
	public ValueTask<T?> SingleOrDefaultAsync(CancellationToken cancellationToken = default) => _core.SingleOrDefaultAsync(cancellationToken);
	internal T First()
		=> _core.First();
	/// <inheritdoc cref="MappedQuery{T}.FirstAsync(CancellationToken)"/>
	public ValueTask<T> FirstAsync(
		CancellationToken cancellationToken = default)
		=> _core.FirstAsync(cancellationToken);
	internal T Single()
		=> _core.Single();
	/// <inheritdoc cref="MappedQuery{T}.SingleAsync(CancellationToken)"/>
	public ValueTask<T> SingleAsync(
		CancellationToken cancellationToken = default)
		=> _core.SingleAsync(cancellationToken);
	/// <inheritdoc cref="MappedQuery{T}.AnyAsync(CancellationToken)"/>
	public ValueTask<bool> AnyAsync(
		CancellationToken cancellationToken = default)
		=> _core.AnyAsync(cancellationToken);
	/// <inheritdoc cref="MappedQuery{T}.CountAsync(CancellationToken)"/>
	public ValueTask<int> CountAsync(
		CancellationToken cancellationToken = default)
		=> _core.CountAsync(cancellationToken);
	internal ImmutableArray<T> ToImmutableArray() => _core.ToImmutableArray();
	/// <inheritdoc cref="MappedQuery{T}.ToImmutableArrayAsync"/>
	public ValueTask<ImmutableArray<T>> ToImmutableArrayAsync(CancellationToken cancellationToken = default) => _core.ToImmutableArrayAsync(cancellationToken);
	internal Dictionary<TKey, T> ToDictionary<TKey>(Func<T, TKey> keySelector, IEqualityComparer<TKey>? comparer = null) where TKey : notnull => _core.ToDictionary(keySelector, comparer);
	/// <inheritdoc cref="ToDictionaryAsync{TKey}(Func{T, TKey}, IEqualityComparer{TKey}, CancellationToken)" path="/*[not(self::param[@name='comparer'])]"/>
	public ValueTask<Dictionary<TKey, T>> ToDictionaryAsync<TKey>(Func<T, TKey> keySelector, CancellationToken cancellationToken = default) where TKey : notnull
		=> ToDictionaryAsync<TKey>(keySelector, null, cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.ToDictionaryAsync{TKey}(Func{T, TKey}, IEqualityComparer{TKey}, CancellationToken)"/>
	public ValueTask<Dictionary<TKey, T>> ToDictionaryAsync<TKey>(Func<T, TKey> keySelector, IEqualityComparer<TKey>? comparer, CancellationToken cancellationToken = default) where TKey : notnull => _core.ToDictionaryAsync(keySelector, comparer, cancellationToken);
	internal Dictionary<TKey, TValue> ToDictionary<TKey, TValue>(
		Func<T, TKey> keySelector,
		Func<T, TValue> valueSelector,
		IEqualityComparer<TKey>? comparer = null)
		where TKey : notnull
		=> _core.ToDictionary(keySelector, valueSelector, comparer);
	/// <inheritdoc cref="ToDictionaryAsync{TKey, TValue}(Func{T, TKey}, Func{T, TValue}, IEqualityComparer{TKey}, CancellationToken)" path="/*[not(self::param[@name='comparer'])]"/>
	public ValueTask<Dictionary<TKey, TValue>> ToDictionaryAsync<TKey, TValue>(
		Func<T, TKey> keySelector,
		Func<T, TValue> valueSelector,
		CancellationToken cancellationToken = default)
		where TKey : notnull
		=> ToDictionaryAsync<TKey, TValue>(keySelector, valueSelector, null, cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.ToDictionaryAsync{TKey, TValue}(Func{T, TKey}, Func{T, TValue}, IEqualityComparer{TKey}, CancellationToken)"/>
	public ValueTask<Dictionary<TKey, TValue>> ToDictionaryAsync<TKey, TValue>(
		Func<T, TKey> keySelector,
		Func<T, TValue> valueSelector,
		IEqualityComparer<TKey>? comparer,
		CancellationToken cancellationToken = default)
		where TKey : notnull
		=> _core.ToDictionaryAsync(
			keySelector, valueSelector, comparer, cancellationToken);
	internal HashSet<T> ToHashSet(IEqualityComparer<T>? comparer = null) => _core.ToHashSet(comparer);
	/// <inheritdoc cref="ToHashSetAsync(IEqualityComparer{T}, CancellationToken)" path="/*[not(self::param[@name='comparer'])]"/>
	public ValueTask<HashSet<T>> ToHashSetAsync(CancellationToken cancellationToken = default)
		=> ToHashSetAsync(null, cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.ToHashSetAsync(IEqualityComparer{T}, CancellationToken)"/>
	public ValueTask<HashSet<T>> ToHashSetAsync(IEqualityComparer<T>? comparer, CancellationToken cancellationToken = default) => _core.ToHashSetAsync(comparer, cancellationToken);

	#region Buffer terminals

	/// <inheritdoc cref="MappedQuery{T}.ToPooledBuffer(CancellationToken)"/>
	public PooledBuffer<T> ToPooledBuffer(
		CancellationToken cancellationToken = default)
		=> _core.ToPooledBuffer(cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.ToPooledBufferStream(CancellationToken)"/>
	public IAsyncEnumerable<ReadOnlyMemory<T>> ToPooledBufferStream(
		CancellationToken cancellationToken = default)
		=> _core.ToPooledBufferStream(cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.Stream(TimeSpan, CancellationToken)"/>
	public IAsyncEnumerable<T> Stream(
		TimeSpan stallTimeout,
		CancellationToken cancellationToken = default)
		=> _core.Stream(stallTimeout, cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.StreamBuffered(TimeSpan, CancellationToken)"/>
	public IAsyncEnumerable<T> StreamBuffered(
		TimeSpan stallTimeout,
		CancellationToken cancellationToken = default)
		=> _core.StreamBuffered(stallTimeout, StallStream.DefaultBufferSize, cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.StreamBuffered(TimeSpan, int, CancellationToken)"/>
	public IAsyncEnumerable<T> StreamBuffered(
		TimeSpan stallTimeout,
		int bufferSize,
		CancellationToken cancellationToken = default)
		=> _core.StreamBuffered(stallTimeout, bufferSize, cancellationToken);

	/// <inheritdoc cref="MappedQuery{T}.ToPooledStream(CancellationToken)"/>
	public IAsyncEnumerable<T> ToPooledStream(
		CancellationToken cancellationToken = default)
		=> _core.ToPooledStream(cancellationToken);

	#endregion
}
