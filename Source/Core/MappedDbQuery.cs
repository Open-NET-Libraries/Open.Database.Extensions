using System.Diagnostics;

namespace Open.Database.Extensions;

/// <summary>
/// A <see cref="DbQuery"/> that is already mapped: the command text, the kind, the timeout, the
/// map that turns a row into a <typeparamref name="T"/>, and the options that never change from one
/// call to the next. It has no connection yet and cannot be read until it has one.
/// </summary>
/// <remarks>
/// <para>
/// It is immutable, so a static field holds it:
/// <c>static readonly MappedDbQuery&lt;Post&gt; ByAuthor = DbQuery.Procedure("ByAuthor").Map&lt;Post&gt;();</c>.
/// What is set here applies to every query made from it.
/// </para>
/// <para>
/// <see cref="Using(DbConnection)"/> returns the ordinary <see cref="MappedQuery{T}"/> view, with the options of this definition applied.
/// The parameters can be added before or after <c>Using</c>; the command is the same.
/// See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/expressive-commands.html#map-the-definition-too">Map the definition too</see>.
/// </para>
/// </remarks>
/// <typeparam name="T">The type each row is mapped to.</typeparam>
public sealed class MappedDbQuery<T>
{
	readonly IRowSource<T> _source;
	readonly QueryOptions _options;
	readonly ArrayPool<T>? _pool;
	readonly bool _clearOnReturn;

	internal MappedDbQuery(DbQuery definition, IRowSource<T> source)
		: this(definition, source, default, null, false)
	{
	}

	MappedDbQuery(
		DbQuery definition,
		IRowSource<T> source,
		QueryOptions options,
		ArrayPool<T>? pool,
		bool clearOnReturn)
	{
		Debug.Assert(definition is not null);
		Debug.Assert(source is not null);

		Query = definition;
		_source = source;
		_options = options;
		_pool = pool;
		_clearOnReturn = clearOnReturn;
	}

	/// <summary>Gets the command definition under this mapped one.</summary>
	internal DbQuery Query { get; }

	/// <summary>
	/// Reads only the first result set, in every query made from this definition
	/// (see <see cref="MappedQuery{T}.SingleResult"/>).
	/// </summary>
	/// <returns>A definition that reads only the first result set.</returns>
	/// <seealso cref="WithOptions(QueryOptions)"/>

	public MappedDbQuery<T> SingleResult()
		=> With(_options | QueryOptions.SingleResult);

	/// <summary>
	/// Cancels the command when a terminal stops before the last row, in every query made from this definition
	/// (see <see cref="MappedQuery{T}.CancelOnEarlyStop"/> for when to use it and what it costs).
	/// </summary>
	/// <returns>A definition whose queries cancel their command on an early stop.</returns>
	/// <seealso cref="WithOptions(QueryOptions)"/>
	public MappedDbQuery<T> CancelOnEarlyStop()
		=> With(_options | QueryOptions.CancelOnEarlyStop);

	/// <summary>
	/// Reads the rows with the asynchronous read of the provider, in every query made from this definition
	/// (see <see cref="MappedQuery{T}.AsyncReads"/>).
	/// </summary>
	/// <returns>A definition that reads asynchronously.</returns>
	/// <seealso cref="WithOptions(QueryOptions)"/>
	public MappedDbQuery<T> AsyncReads()
		=> With(_options | QueryOptions.AsyncReads);

	/// <summary>
	/// Asks the reader for sequential access, in every query made from this definition
	/// (see <see cref="MappedQuery{T}.SequentialAccess"/> for when to use it).
	/// </summary>
	/// <returns>A definition whose queries read with sequential access.</returns>
	/// <seealso cref="WithOptions(QueryOptions)"/>
	public MappedDbQuery<T> SequentialAccess()
		=> With(_options | QueryOptions.SequentialAccess);

	/// <summary>
	/// Returns a definition whose switches, in every query made from it, are
	/// exactly <paramref name="options"/>.
	/// </summary>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='options']/*" />
	/// <returns>A definition with exactly these switches.</returns>
	public MappedDbQuery<T> WithOptions(QueryOptions options)
		=> With(Views.CheckedOptions(options));

	// The same definition with other switches.
	MappedDbQuery<T> With(QueryOptions options)
		=> new(Query, _source, options, _pool, _clearOnReturn);

	/// <summary>
	/// Takes the arrays that hold the rows from <paramref name="pool"/>, in every query made from this definition
	/// (see <see cref="MappedQuery{T}.UsePool(ArrayPool{T}, bool)"/>).
	/// </summary>
	/// <param name="pool">The pool the arrays come from and go back to.</param>
	/// <param name="clearOnReturn">Whether the rows are cleared when the arrays go back.</param>
	/// <returns>A definition that uses the pool.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="pool"/> is <see langword="null"/>.</exception>
	public MappedDbQuery<T> UsePool(ArrayPool<T> pool, bool clearOnReturn)
	{
		if (pool is null) throw new ArgumentNullException(nameof(pool));
		Contract.EndContractBlock();

		return new(Query, _source, _options, pool, clearOnReturn);
	}

	/// <inheritdoc cref="DbQuery.Params{TParams}"/>
	/// <returns>The typed definition, with the map and the options of this one.</returns>
	public MappedDbQuery<TParams, T> Params<TParams>()
		where TParams : struct, IEquatable<TParams>
		=> new(this);

	/// <summary>Reads the query on a connection the caller owns.</summary>
	/// <param name="connection">The connection. It is opened if it is not open, and closed again if the query opened it.</param>
	/// <returns>The mapped query, to be read with a terminal.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="connection"/> is <see langword="null"/>.</exception>
	public MappedQuery<T> Using(DbConnection connection)
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> View(Query.Using(connection).ToCall());

	/// <summary>Reads the query inside a transaction the caller owns.</summary>
	/// <param name="transaction">The transaction. Its connection must be open when a terminal runs; it is used and left open.</param>
	/// <returns>The mapped query, to be read with a terminal.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="transaction"/> is <see langword="null"/>.</exception>
	public MappedQuery<T> Using(DbTransaction transaction)
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> View(Query.Using(transaction).ToCall());

	/// <summary>Reads the query on a connection taken from a pool.</summary>
	/// <typeparam name="TConnection">The connection type.</typeparam>
	/// <param name="pool">The pool. A connection is taken for the call and given back when it ends.</param>
	/// <returns>The mapped query, to be read with a terminal.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="pool"/> is <see langword="null"/>.</exception>
	public MappedQuery<T> Using<TConnection>(IDbConnectionPool<TConnection> pool)
		where TConnection : DbConnection
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> View(Query.Using(pool).ToCall());

	/// <summary>Reads the query on a connection made by a factory.</summary>
	/// <typeparam name="TConnection">The connection type.</typeparam>
	/// <param name="factory">The factory. A connection is made for the call and disposed when it ends.</param>
	/// <returns>The mapped query, to be read with a terminal.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="factory"/> is <see langword="null"/>.</exception>
	public MappedQuery<T> Using<TConnection>(IDbConnectionFactory<TConnection> factory)
		where TConnection : DbConnection
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> View(Query.Using(factory).ToCall());

	/// <summary>Adds a named parameter before the source is known.</summary>
	/// <remarks>
	/// For fewer allocations, declare the values with <see cref="DbQuery.Params{TParams}"/> and a <see langword="readonly"/> <see langword="record"/> <see langword="struct"/>.
	/// </remarks>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <param name="name">The name of the parameter, with or without its prefix.</param>
	/// <param name="value">The value.</param>
	/// <returns>The parameters so far, to be given a source with <c>Using</c>.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="name"/> is <see langword="null"/>.</exception>
	public UnboundCall<T> AddParam<TValue>(string name, TValue value)
		=> new(this, default(ParamList).AddNamed(Query, DbQueryCall.CheckedName(name), value));

	/// <inheritdoc cref="DbQueryUsing.AddParam{TValue}(string, TValue, DbType, int, byte?, byte?)"/>
	public UnboundCall<T> AddParam<TValue>(
		string name,
		TValue value,
		DbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> AddParam(name, value, ParamSpec.Of(type, size, precision, scale));

	/// <summary>Adds a parameter with a type as a provider package makes it.</summary>
	internal UnboundCall<T> AddParam<TValue>(string name, TValue value, in ParamSpec spec)
		=> new(this, default(ParamList).AddTyped(Query, DbQueryCall.CheckedName(name), value, spec));

	/// <inheritdoc cref="AddParam{TValue}(string, TValue)"/>
	public UnboundCall<T> AddParam(string name, string? value)
		=> new(this, default(ParamList).AddNamed(Query, DbQueryCall.CheckedName(name), value));

	/// <summary>Adds a parameter whose name is derived from the argument's expression, before the source is known.</summary>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <param name="value">The value.</param>
	/// <param name="expression">The text of the argument, filled in by the compiler.</param>
	/// <returns>The parameters so far, to be given a source with <c>Using</c>.</returns>
	/// <exception cref="ArgumentException">A name cannot be derived from the argument.</exception>
	[OverloadResolutionPriority(-1)]
	public UnboundCall<T> AddParam<TValue>(
		TValue value,
		[CallerArgumentExpression(nameof(value))] string? expression = null)
		=> new(this, default(ParamList).AddDerived(Query, DbQueryCall.CheckedExpression(expression), value));

	/// <summary>Adds the members of an object as parameters, before the source is known.</summary>
	/// <remarks>
	/// For fewer allocations, use a typed <see cref="DbQuery.Params{TParams}"/> definition with a <see langword="readonly"/> <see langword="record"/> <see langword="struct"/>.
	/// </remarks>
	/// <typeparam name="TValues">The type of the object.</typeparam>
	/// <param name="values">The object whose members are the parameters.</param>
	/// <returns>The parameters so far, to be given a source with <c>Using</c>.</returns>
	public UnboundCall<T> AddParams<TValues>(TValues values)
		where TValues : notnull
		=> new(this, default(ParamList).AddMembers(Query, values));

	/// <summary>Makes the view over a command made from this definition, with the options of this definition.</summary>
	internal MappedQuery<T> View(DbQueryCall call)
	{
		MappedQuery<T> view = new(Views.QueryCore(call, _source, _options));
		return _pool is null ? view : view.UsePool(_pool, _clearOnReturn);
	}
}

/// <summary>
/// A <see cref="MappedDbQuery{T}"/> whose parameters are one typed struct, so the compiler checks them.
/// </summary>
/// <typeparam name="TParams">The struct that holds the parameters.</typeparam>
/// <typeparam name="T">The type each row is mapped to.</typeparam>
public sealed class MappedDbQuery<TParams, T>
	where TParams : struct, IEquatable<TParams>
{
	readonly MappedDbQuery<T> _definition;

	internal MappedDbQuery(MappedDbQuery<T> definition)
	{
		Debug.Assert(definition is not null);
		_definition = definition;
	}

	/// <inheritdoc cref="MappedDbQuery{T}.SingleResult"/>
	public MappedDbQuery<TParams, T> SingleResult()
		=> new(_definition.SingleResult());

	/// <inheritdoc cref="MappedDbQuery{T}.CancelOnEarlyStop"/>
	public MappedDbQuery<TParams, T> CancelOnEarlyStop()
		=> new(_definition.CancelOnEarlyStop());

	/// <inheritdoc cref="MappedDbQuery{T}.AsyncReads"/>
	public MappedDbQuery<TParams, T> AsyncReads()
		=> new(_definition.AsyncReads());

	/// <inheritdoc cref="MappedDbQuery{T}.SequentialAccess"/>
	public MappedDbQuery<TParams, T> SequentialAccess()
		=> new(_definition.SequentialAccess());

	/// <inheritdoc cref="MappedDbQuery{T}.WithOptions(QueryOptions)"/>
	public MappedDbQuery<TParams, T> WithOptions(QueryOptions options)
		// The definition throws ArgumentOutOfRangeException for a bad value.
		=> new(_definition.WithOptions(options));

	/// <inheritdoc cref="MappedDbQuery{T}.UsePool(ArrayPool{T}, bool)"/>
	public MappedDbQuery<TParams, T> UsePool(ArrayPool<T> pool, bool clearOnReturn)
		// The definition throws ArgumentNullException for a null pool.
		=> new(_definition.UsePool(pool, clearOnReturn));

	/// <summary>Adds the parameters before the source is known.</summary>
	/// <param name="values">The parameters.</param>
	/// <returns>The parameters, to be given a source with <c>Using</c>.</returns>
	public UnboundCall<TParams, T> AddParams(TParams values)
		=> new(_definition, values);

	/// <inheritdoc cref="MappedDbQuery{T}.Using(DbConnection)"/>
	public MappedDbQueryUsing<TParams, T> Using(DbConnection connection)
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition, _definition.Query.Using(connection));

	/// <inheritdoc cref="MappedDbQuery{T}.Using(DbTransaction)"/>
	public MappedDbQueryUsing<TParams, T> Using(DbTransaction transaction)
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition, _definition.Query.Using(transaction));

	/// <inheritdoc cref="MappedDbQuery{T}.Using{TConnection}(IDbConnectionPool{TConnection})"/>
	public MappedDbQueryUsing<TParams, T> Using<TConnection>(IDbConnectionPool<TConnection> pool)
		where TConnection : DbConnection
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition, _definition.Query.Using(pool));

	/// <inheritdoc cref="MappedDbQuery{T}.Using{TConnection}(IDbConnectionFactory{TConnection})"/>
	public MappedDbQueryUsing<TParams, T> Using<TConnection>(IDbConnectionFactory<TConnection> factory)
		where TConnection : DbConnection
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition, _definition.Query.Using(factory));
}

/// <summary>
/// A typed mapped query that has a source and waits for its parameters.
/// </summary>
/// <typeparam name="TParams">The struct that holds the parameters.</typeparam>
/// <typeparam name="T">The type each row is mapped to.</typeparam>
public readonly struct MappedDbQueryUsing<TParams, T>
	where TParams : struct, IEquatable<TParams>
{
	readonly MappedDbQuery<T>? _definition;
	readonly DbQueryUsing _using;

	internal MappedDbQueryUsing(MappedDbQuery<T> definition, DbQueryUsing source)
	{
		Debug.Assert(definition is not null);
		_definition = definition;
		_using = source;
	}

	/// <summary>Adds the parameters.</summary>
	/// <param name="values">The parameters.</param>
	/// <returns>The mapped query, to be read with a terminal.</returns>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	public MappedQuery<T> AddParams(TParams values)
		=> (_definition ?? throw DbQueryRunner.Unbound()).View(_using.AddParams(values));
}

/// <summary>
/// The parameters of a <see cref="MappedDbQuery{T}"/>, added before it has a source.
/// It has no terminals: it cannot be read until <c>Using</c> gives it a source.
/// </summary>
/// <typeparam name="T">The type each row is mapped to.</typeparam>
public readonly struct UnboundCall<T>
{
	MappedDbQuery<T>? Held { get; }
	readonly ParamList _list;

	internal UnboundCall(MappedDbQuery<T> definition, ParamList list)
	{
		Debug.Assert(definition is not null);

		Held = definition;
		_list = list;
	}

	MappedDbQuery<T> Definition
		=> Held ?? throw DbQueryRunner.Unbound();

	/// <inheritdoc cref="MappedDbQuery{T}.AddParam{TValue}(string, TValue)"/>
	public UnboundCall<T> AddParam<TValue>(string name, TValue value)
		=> new(Definition, _list.AddNamed(Definition.Query, DbQueryCall.CheckedName(name), value));

	/// <inheritdoc cref="DbQueryUsing.AddParam{TValue}(string, TValue, DbType, int, byte?, byte?)"/>
	public UnboundCall<T> AddParam<TValue>(
		string name,
		TValue value,
		DbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> AddParam(name, value, ParamSpec.Of(type, size, precision, scale));

	/// <summary>Adds a parameter with a type as a provider package makes it.</summary>
	internal UnboundCall<T> AddParam<TValue>(string name, TValue value, in ParamSpec spec)
		=> new(Definition, _list.AddTyped(Definition.Query, DbQueryCall.CheckedName(name), value, spec));

	/// <inheritdoc cref="MappedDbQuery{T}.AddParam{TValue}(string, TValue)"/>
	public UnboundCall<T> AddParam(string name, string? value)
		=> new(Definition, _list.AddNamed(Definition.Query, DbQueryCall.CheckedName(name), value));

	/// <inheritdoc cref="MappedDbQuery{T}.AddParam{TValue}(TValue, string?)"/>
	[OverloadResolutionPriority(-1)]
	public UnboundCall<T> AddParam<TValue>(
		TValue value,
		[CallerArgumentExpression(nameof(value))] string? expression = null)
		=> new(Definition, _list.AddDerived(Definition.Query, DbQueryCall.CheckedExpression(expression), value));

	/// <inheritdoc cref="MappedDbQuery{T}.AddParams{TValues}(TValues)"/>
	public UnboundCall<T> AddParams<TValues>(TValues values)
		where TValues : notnull
		=> new(Definition, _list.AddMembers(Definition.Query, values));

	/// <summary>Gives the parameters a connection the caller owns.</summary>
	/// <param name="connection">The connection. It is opened if it is not open, and closed again if the query opened it.</param>
	/// <returns>The mapped query, to be read with a terminal.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="connection"/> is <see langword="null"/>.</exception>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	public MappedQuery<T> Using(DbConnection connection)
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> Bind(Definition.Query.Using(connection));

	/// <summary>Gives the parameters a transaction the caller owns.</summary>
	/// <param name="transaction">The transaction. Its connection must be open when a terminal runs; it is used and left open.</param>
	/// <returns>The mapped query, to be read with a terminal.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="transaction"/> is <see langword="null"/>.</exception>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	public MappedQuery<T> Using(DbTransaction transaction)
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> Bind(Definition.Query.Using(transaction));

	/// <summary>Gives the parameters a connection taken from a pool.</summary>
	/// <typeparam name="TConnection">The connection type.</typeparam>
	/// <param name="pool">The pool. A connection is taken for the call and given back when it ends.</param>
	/// <returns>The mapped query, to be read with a terminal.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="pool"/> is <see langword="null"/>.</exception>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	public MappedQuery<T> Using<TConnection>(IDbConnectionPool<TConnection> pool)
		where TConnection : DbConnection
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> Bind(Definition.Query.Using(pool));

	/// <summary>Gives the parameters a connection made by a factory.</summary>
	/// <typeparam name="TConnection">The connection type.</typeparam>
	/// <param name="factory">The factory. A connection is made for the call and disposed when it ends.</param>
	/// <returns>The mapped query, to be read with a terminal.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="factory"/> is <see langword="null"/>.</exception>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='default-bound']/*" />
	public MappedQuery<T> Using<TConnection>(IDbConnectionFactory<TConnection> factory)
		where TConnection : DbConnection
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> Bind(Definition.Query.Using(factory));

	// Definition throws for a default value before this is reached.
	MappedQuery<T> Bind(DbQueryUsing root)
		=> Definition.View(root.WithParams(_list));
}

/// <summary>
/// The typed parameters of a <see cref="MappedDbQuery{TParams, T}"/>, added before it has a source.
/// It has no terminals: it cannot be read until <c>Using</c> gives it a source.
/// </summary>
/// <typeparam name="TParams">The struct that holds the parameters.</typeparam>
/// <typeparam name="T">The type each row is mapped to.</typeparam>
public readonly struct UnboundCall<TParams, T>
	where TParams : struct, IEquatable<TParams>
{
	MappedDbQuery<T>? Held { get; }
	readonly TParams _values;

	internal UnboundCall(MappedDbQuery<T> definition, TParams values)
	{
		Debug.Assert(definition is not null);

		Held = definition;
		_values = values;
	}

	MappedDbQuery<T> Definition
		=> Held ?? throw DbQueryRunner.Unbound();

	/// <inheritdoc cref="UnboundCall{T}.Using(DbConnection)"/>
	public MappedQuery<T> Using(DbConnection connection)
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> Definition.View(Definition.Query.Using(connection).AddParams(_values));

	/// <inheritdoc cref="UnboundCall{T}.Using(DbTransaction)"/>
	public MappedQuery<T> Using(DbTransaction transaction)
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> Definition.View(Definition.Query.Using(transaction).AddParams(_values));

	/// <inheritdoc cref="UnboundCall{T}.Using{TConnection}(IDbConnectionPool{TConnection})"/>
	public MappedQuery<T> Using<TConnection>(IDbConnectionPool<TConnection> pool)
		where TConnection : DbConnection
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> Definition.View(Definition.Query.Using(pool).AddParams(_values));

	/// <inheritdoc cref="UnboundCall{T}.Using{TConnection}(IDbConnectionFactory{TConnection})"/>
	public MappedQuery<T> Using<TConnection>(IDbConnectionFactory<TConnection> factory)
		where TConnection : DbConnection
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> Definition.View(Definition.Query.Using(factory).AddParams(_values));
}

/// <summary>
/// Adds parameters to a <see cref="MappedQuery{T}"/> made from a <see cref="DbQuery"/> definition.
/// </summary>
/// <remarks>
/// Each call returns a new query over the command with the parameter added and keeps every option of the
/// query (the map, <c>SingleResult</c>, <c>AsyncReads</c>, the pool). It applies only to a query that came from
/// a <see cref="DbQuery"/> definition; a query over an expressive command takes its parameters on the command,
/// before <c>Map</c>, and these throw <see cref="InvalidOperationException"/> for it.
/// </remarks>
public static class MappedDbQueryExtensions
{

	internal const string _notFromADefinition
		= "AddParam after Map applies only to a query made from a DbQuery definition; "
		+ "for a command, call AddParam before Map.";
	static DbQueryCall CallOf<T>(MappedQuery<T> query)
		=> query.TryGetCall(out DbQueryCall call)
			? call
			: throw new InvalidOperationException(_notFromADefinition);

	/// <summary>Adds a named parameter to the query.</summary>
	/// <typeparam name="T">The type each row is mapped to.</typeparam>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <param name="query">The query, made from a <see cref="DbQuery"/> definition: by <c>Using</c> on a <see cref="MappedDbQuery{T}"/>, or after an earlier <c>AddParam</c>.</param>
	/// <param name="name">The name of the parameter, with or without its prefix.</param>
	/// <param name="value">The value.</param>
	/// <returns>A new query with the parameter; <paramref name="query"/> is not changed.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="name"/> is <see langword="null"/>.</exception>
	/// <exception cref="InvalidOperationException"><paramref name="query"/> was not made from a <see cref="DbQuery"/> definition.</exception>
	public static MappedQuery<T> AddParam<T, TValue>(this MappedQuery<T> query, string name, TValue value)
		=> query.WithCall(CallOf(query).AddParam(name, value));

	/// <inheritdoc cref="DbQueryUsing.AddParam{TValue}(string, TValue, DbType, int, byte?, byte?)"/>
	public static MappedQuery<T> AddParam<T, TValue>(
		this MappedQuery<T> query,
		string name,
		TValue value,
		DbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> AddParam(query, name, value, ParamSpec.Of(type, size, precision, scale));

	/// <summary>Adds a parameter with a type as a provider package makes it.</summary>
	internal static MappedQuery<T> AddParam<T, TValue>(MappedQuery<T> query, string name, TValue value, in ParamSpec spec)
		=> query.WithCall(CallOf(query).AddParam(name, value, spec));

	/// <inheritdoc cref="AddParam{T, TValue}(MappedQuery{T}, string, TValue)"/>
	public static MappedQuery<T> AddParam<T>(this MappedQuery<T> query, string name, string? value)
		=> query.WithCall(CallOf(query).AddParam(name, value));

	/// <summary>Adds a parameter whose name is derived from the argument's expression.</summary>
	/// <typeparam name="T">The type each row is mapped to.</typeparam>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <param name="query">The query, made from a <see cref="DbQuery"/> definition: by <c>Using</c> on a <see cref="MappedDbQuery{T}"/>, or after an earlier <c>AddParam</c>.</param>
	/// <param name="value">The value.</param>
	/// <param name="expression">The text of the argument, supplied by the compiler. Do not pass it.</param>
	/// <returns>A new query with the parameter; <paramref name="query"/> is not changed.</returns>
	/// <exception cref="ArgumentException">A name cannot be derived from the argument.</exception>
	/// <exception cref="InvalidOperationException"><paramref name="query"/> was not made from a <see cref="DbQuery"/> definition.</exception>
	[OverloadResolutionPriority(-1)]
	public static MappedQuery<T> AddParam<T, TValue>(
		this MappedQuery<T> query,
		TValue value,
		[CallerArgumentExpression(nameof(value))] string? expression = null)
		=> query.WithCall(CallOf(query).AddParam(value, expression));

	/// <summary>Adds the members of an object as parameters.</summary>
	/// <typeparam name="T">The type each row is mapped to.</typeparam>
	/// <typeparam name="TValues">The type of the object.</typeparam>
	/// <param name="query">The query, made from a <see cref="DbQuery"/> definition: by <c>Using</c> on a <see cref="MappedDbQuery{T}"/>, or after an earlier <c>AddParam</c>.</param>
	/// <param name="values">The object whose members are the parameters.</param>
	/// <returns>A new query with the parameters; <paramref name="query"/> is not changed.</returns>
	/// <exception cref="InvalidOperationException"><paramref name="query"/> was not made from a <see cref="DbQuery"/> definition.</exception>
	public static MappedQuery<T> AddParams<T, TValues>(this MappedQuery<T> query, TValues values)
		where TValues : notnull
		=> query.WithCall(CallOf(query).AddParams(values));
}
