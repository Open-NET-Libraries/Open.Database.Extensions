using Open.Database.Extensions.Synchronous;

namespace Open.Database.Extensions;

/// <summary>
/// Represents a <see cref="DbQuery"/> bound to a source with some values
/// added.
/// A <see langword="readonly"/> <see langword="struct"/>: each
/// <c>AddParam</c> returns a new one and leaves this one unchanged, so a call
/// can be kept and branched.
/// </summary>
/// <remarks>
/// <para>
/// A call that is kept and added to twice does not interfere with itself: the
/// second addition works on a copy.
/// A value that is an object, and the object of <c>AddParams</c>, is read when the query runs.
/// </para>
/// <para>
/// Map it with <c>Map&lt;T&gt;()</c>, then run a terminal. Nothing touches the database before that.
/// </para>
/// </remarks>
// The values of a call and of every call made from it by adding values are kept
// in one array sized from the definition, so a chain of AddParam allocates one
// array, not one object per value.
public readonly struct DbQueryCall
	: IExecuteReaderAsync, IExecuteReaderSync, IEquatable<DbQueryCall>
{
	readonly DbQuery? _definition;
	readonly object? _source;

	internal DbQueryCall(DbQuery definition, object source, ParamList parameters)
	{
		_definition = definition;
		_source = source;
		Params = parameters;
	}

	internal bool IsBound => _definition is not null;

	internal DbQuery Definition
		=> _definition ?? throw DbQueryRunner.Unbound();

	internal object SourceCore
		=> _source ?? throw DbQueryRunner.Unbound();

	internal ParamList Params { get; }

	/// <summary>
	/// The connection, transaction, pool or factory the query is bound to.
	/// </summary>
	/// <value>The connection, transaction, pool or factory the query was bound to with <c>Using</c>.</value>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	public object Source => SourceCore;

	/// <inheritdoc cref="DbQueryUsing.AddParams{T}(T)"/>
	public DbQueryCall AddParams<T>(T values)
		where T : notnull
		=> new(
			Definition,
			SourceCore,
			Params.AddMembers(Definition, values));

	/// <inheritdoc cref="DbQueryUsing.AddParam{T}(string, T)"/>
	public DbQueryCall AddParam<T>(string name, T value)
		=> new(
			Definition,
			SourceCore,
			Params.AddNamed(Definition, CheckedName(name), value));

	/// <inheritdoc cref="DbQueryUsing.AddParam{TValue}(string, TValue, DbType, int, byte?, byte?)"/>
	public DbQueryCall AddParam<TValue>(
		string name,
		TValue value,
		DbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> AddParam(name, value, ParamSpec.Of(type, size, precision, scale));

	/// <summary>Adds a parameter with a type as a provider package makes it.</summary>
	internal DbQueryCall AddParam<TValue>(string name, TValue value, in ParamSpec spec)
		=> new(
			Definition,
			SourceCore,
			Params.AddTyped(Definition, CheckedName(name), value, spec));
	/// <inheritdoc cref="DbQueryUsing.AddParam(string, string?)"/>
	public DbQueryCall AddParam(string name, string? value)
		=> new(
			Definition,
			SourceCore,
			Params.AddNamed(Definition, CheckedName(name), value));

	/// <inheritdoc cref="DbQueryUsing.AddParam{T}(T, string?)"/>
	[OverloadResolutionPriority(-1)]
	public DbQueryCall AddParam<T>(
		T value,
		[CallerArgumentExpression(nameof(value))] string? expression = null)
		=> new(
			Definition,
			SourceCore,
			Params.AddDerived(Definition, CheckedExpression(expression), value));

	/// <summary>
	/// Maps each row to a <typeparamref name="T"/> by column name (a single
	/// value such as <see cref="int"/> is read from the first column), and
	/// returns the mapped query.
	/// </summary>
	/// <remarks>
	/// The same as <see cref="CoreExtensions.Map{T}(IExecuteReader)"/>.
	/// </remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='row-type']/*" />
	/// <include file="Mapped.docs.xml" path="docs/members[@name='returns-mapped-query']/*" />
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	// The query holds this call as it is; the value is not boxed.
	public MappedQuery<T> Map<T>()
		=> new(Views.QueryCore(Bound(), Views.DefaultSource<T>()));

	/// <summary>
	/// Maps each row to a <typeparamref name="T"/> with a map the caller
	/// declared, and returns the mapped query.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='map-overload']/*" />
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	// A bare null does not compile here (it also fits the selector overload):
	// write (RowMap<T>?)null.
	public MappedQuery<T> Map<T>(RowMap<T>? map)
		=> map is null
		? Map<T>()
		: new(Views.QueryCore(Bound(), map));

	/// <summary>Maps each row with a selector, and returns the mapped query.</summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='row-type']/*" />
	/// <param name="selector">Called for each row, from any thread and by overlapping calls, so it must be safe for concurrent use.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='returns-mapped-query']/*" />
	/// <exception cref="ArgumentNullException"><paramref name="selector"/> is <see langword="null"/>.</exception>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	public MappedQuery<T> Map<T>(Func<IDataRecord, T> selector)
	{
		if (selector is null) throw new ArgumentNullException(nameof(selector));
		Contract.EndContractBlock();

		return new(Views.QueryCore(Bound(), new SelectorSource<T>(selector)));
	}

	/// <summary>
	/// Reads each row without a model, as an array of its values.
	/// </summary>
	/// <remarks>
	/// The same as <see cref="CoreExtensions.AsObjectArrays(IExecuteReader)"/>.
	/// </remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='returns-mapped-query']/*" />
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	public MappedQuery<object?[]> AsObjectArrays()
		=> new(Views.QueryCore(Bound(), ObjectArraySource.Instance));

	/// <summary>
	/// Reads each row without a model, as a <see cref="DictionaryRow"/>.
	/// </summary>
	/// <remarks>
	/// The same as
	/// <see cref="CoreExtensions.AsDictionaryRows(IExecuteReader)"/>.
	/// </remarks>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='returns-mapped-query']/*" />
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	public MappedQuery<DictionaryRow> AsDictionaryRows()
		=> new(Views.QueryCore(Bound(), DictionaryRowSource.Instance));

	/// <inheritdoc cref="DbQueryUsing.AnyAsync(CancellationToken)"/>
	public ValueTask<bool> AnyAsync(
		CancellationToken cancellationToken = default)
		=> Views.QueryCore(Bound(), ObjectArraySource.Instance)
			.AnyAsync(cancellationToken);

	/// <inheritdoc cref="DbQueryUsing.CountAsync(CancellationToken)"/>
	public ValueTask<int> CountAsync(
		CancellationToken cancellationToken = default)
		=> Views.QueryCore(Bound(), ObjectArraySource.Instance)
			.CountAsync(cancellationToken);

	DbQueryCall Bound()
	{
		_ = Definition;
		return this;
	}

	internal static string CheckedName(string name)
		=> CheckedText(name, nameof(name), ParameterNameMessages.Blank);

	/// <summary>Checks a text that must be given and not blank.</summary>
	/// <param name="text">The text.</param>
	/// <param name="paramName">The name of the argument, for the exception.</param>
	/// <param name="emptyMessage">The message when the text is empty or white space.</param>
	/// <returns><paramref name="text"/>.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="text"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException"><paramref name="text"/> is empty or white space.</exception>
	internal static string CheckedText(
		string text,
		string paramName,
		string emptyMessage)
	{
		if (text is null) throw new ArgumentNullException(paramName);
		if (string.IsNullOrWhiteSpace(text)) throw Blank(emptyMessage, paramName);

		return text;
	}

	// Out of line, so the check above stays small enough to inline.
	[MethodImpl(MethodImplOptions.NoInlining)]
	static ArgumentException Blank(string message, string paramName)
		=> new(message, paramName);

	/// <summary>
	/// Checks the text of the argument of <c>AddParam(value)</c>, which the
	/// compiler supplies.
	/// </summary>
	/// <param name="expression">The text of the argument.</param>
	/// <returns>The facts of the expression.</returns>
	/// <exception cref="ArgumentException">A name cannot be derived from the expression.</exception>
	// The facts of an expression are worked out once per text. The name it
	// stands for is settled when the query runs.
	[SuppressMessage(
		"Usage",
		AnalyzerIds.CA2208)]
	internal static ParameterNames.DerivedExpression CheckedExpression(
		string? expression)
		=> ParameterNames.Describe(expression)
			?? throw (expression is null
				? new ArgumentException(
					ParameterNameMessages.NotSupplied,
					"value")
				: new ArgumentException(
					ParameterNameMessages.CannotDerive(expression),
					"value"));

	/// <inheritdoc />
	public bool Equals(DbQueryCall other)
		=> SameTarget(_definition, _source, other._definition, other._source)
		&& Params.SameEntries(_definition, other.Params, other._definition);

	/// <inheritdoc />
	public override bool Equals(object? obj)
		=> obj is DbQueryCall other && Equals(other);

	/// <summary>Determines whether two calls are the same definition on the same source with the same values added.</summary>
	/// <param name="left">The first call.</param>
	/// <param name="right">The second call.</param>
	/// <returns><see langword="true"/> if they are equal; otherwise, <see langword="false"/>.</returns>
	public static bool operator ==(DbQueryCall left, DbQueryCall right)
		=> left.Equals(right);

	/// <summary>Determines whether two calls differ.</summary>
	/// <param name="left">The first call.</param>
	/// <param name="right">The second call.</param>
	/// <returns><see langword="true"/> if they are not equal; otherwise, <see langword="false"/>.</returns>
	public static bool operator !=(DbQueryCall left, DbQueryCall right)
		=> !left.Equals(right);

	/// <inheritdoc />
	public override int GetHashCode()
	{
		unchecked
		{
			return TargetHash(_definition, _source) * 31 + Params.EntriesHash(_definition);
		}
	}

	// What a bound query and a call share: the definition and the source.
	internal static bool SameTarget(
		DbQuery? definition,
		object? source,
		DbQuery? otherDefinition,
		object? otherSource)
		=> Equals(definition, otherDefinition)
		&& Equals(source, otherSource);

	internal static int TargetHash(DbQuery? definition, object? source)
	{
		unchecked
		{
			return (definition?.GetHashCode() ?? 0) * 31
				+ (source?.GetHashCode() ?? 0);
		}
	}

	CancellationToken IExecuteReader.CancellationToken => default;

	bool IExecuteReaderAsync.UseAsyncRead => false;

	TResult IExecuteReaderSync.ExecuteReader<TState, TResult>(
		TState state,
		Func<IDataReader, TState, TResult> transform,
		CommandBehavior behavior)
		=> Run(state, transform, behavior);

	ValueTask<TResult> IExecuteReader.ExecuteReaderAsync<TState, TResult>(
		TState state,
		Func<IDataReader, TState, ValueTask<TResult>> transform,
		CommandBehavior behavior,
		CancellationToken cancellationToken)
		=> RunAsync(state, transform, behavior, cancellationToken);

	ValueTask<TResult> IExecuteReader.ExecuteReaderAsync<TState, TResult>(
		TState state,
		Func<IDataReader, TState, ValueTask<TResult>> transform,
		CommandBehavior behavior)
		=> RunAsync(state, transform, behavior, default);

	void IExecuteReaderSync.ExecuteReader(
		Action<IDataReader> handler,
		CommandBehavior behavior)
		=> DbQueryRunner.Run(
			Definition,
			SourceCore,
			Params,
			handler,
			behavior);

	T IExecuteReaderSync.ExecuteReader<T>(
		Func<IDataReader, T> transform,
		CommandBehavior behavior)
		=> DbQueryRunner.Run(
			Definition,
			SourceCore,
			Params,
			transform,
			behavior);

	ValueTask IExecuteReader.ExecuteReaderAsync(
		Func<IDataReader, ValueTask> handler,
		CommandBehavior behavior)
		=> DbQueryRunner.RunAsync(
			Definition,
			SourceCore,
			Params,
			handler,
			behavior);

	ValueTask<T> IExecuteReader.ExecuteReaderAsync<T>(
		Func<IDataReader, ValueTask<T>> transform,
		CommandBehavior behavior)
		=> DbQueryRunner.RunAsync(
			Definition,
			SourceCore,
			Params,
			transform,
			behavior);

	/// <summary>Runs the query with the given state.</summary>
	// Called without the interface, so a holder of this value does not box it.
	internal TResult Run<TState, TResult>(
		TState state,
		Func<IDataReader, TState, TResult> transform,
		CommandBehavior behavior)
		=> DbQueryRunner.Run(
			Definition,
			SourceCore,
			Params,
			state,
			transform,
			behavior);

	/// <summary>Runs the query with the given state and fills captures.</summary>
	internal ValueTask<TResult> RunCapturedAsync<TState, TResult>(
		CaptureHolder captures,
		TState state,
		Func<IDataReader, TState, ValueTask<TResult>> transform,
		CommandBehavior behavior,
		CancellationToken cancellationToken)
		=> DbQueryRunner.RunCapturedAsync(
			Definition, SourceCore, Params, captures,
			state, transform, behavior, cancellationToken);

	/// <inheritdoc cref="Run{TState, TResult}(TState, Func{IDataReader, TState, TResult}, CommandBehavior)"/>
	internal ValueTask<TResult> RunAsync<TState, TResult>(
		TState state,
		Func<IDataReader, TState, ValueTask<TResult>> transform,
		CommandBehavior behavior,
		CancellationToken cancellationToken)
		=> DbQueryRunner.RunAsync(
			Definition,
			SourceCore,
			Params,
			state,
			transform,
			behavior,
			cancellationToken);
}
