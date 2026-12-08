using System.Diagnostics;

namespace Open.Database.Extensions;

/// <summary>
/// A write defined once: the command text (or stored procedure name) and its
/// timeout, with no connection.
/// Immutable and safe to keep in a <see langword="static"/> field and share.
/// </summary>
/// <remarks>
/// <para>
/// Bind it with <c>Using</c>, add the values with <c>AddParam</c> (or
/// <c>AddParams</c>), then run it with <c>ExecuteNonQueryAsync</c>, which
/// returns the number of rows affected:
/// </para>
/// <code language="csharp">
/// static readonly DbNonQuery SetTitle
///     = DbNonQuery.Text("update Posts set Title = @title where Id = @id");
///
/// int rows = await SetTitle.Using(db)
///     .AddParam(id)
///     .AddParam(title)
///     .ExecuteNonQueryAsync(cancellationToken);
/// </code>
/// <para>
/// For rows use <see cref="DbQuery.Map{T}()"/>, and for one value
/// <see cref="DbQuery.Scalar{T}"/>.
/// The connection is opened late and released as <see cref="DbQuery"/> releases
/// it.
/// Outputs are read by <see cref="Output{TOut}()"/> (a model) or
/// <see cref="Output{T}(string)"/> (one value), and the return code by
/// <c>ExecuteReturnAsync</c> on the bound call.
/// </para>
/// </remarks>
public sealed class DbNonQuery : IEquatable<DbNonQuery>
{
	// The text, the kind, the timeout and the names are held, and run, as a
	// query's are.
	readonly DbQuery _definition;

	DbNonQuery(DbQuery definition) => _definition = definition;

	/// <summary>Defines a write from SQL text.</summary>
	/// <inheritdoc cref="DbQuery.Text(string)"/>
	public static DbNonQuery Text(string sql)
		=> new(DbQuery.Text(sql));

	/// <summary>Defines a write that calls a stored procedure.</summary>
	/// <inheritdoc cref="DbQuery.Procedure(string)"/>
	public static DbNonQuery Procedure(string name)
		=> new(DbQuery.Procedure(name));

	/// <inheritdoc cref="DbQuery.SetTimeout(ushort)"/>
	public DbNonQuery SetTimeout(ushort seconds)
		=> new(_definition.SetTimeout(seconds));

	/// <inheritdoc cref="DbQuery.ParamType(string, DbType, int, byte?, byte?)"/>
	public DbNonQuery ParamType(
		string name,
		DbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> new(_definition.ParamType(name, type, size, precision, scale));

	/// <inheritdoc cref="DbQuery.ParamType(string, Action{DbParameter})"/>
	public DbNonQuery ParamType(string name, Action<DbParameter> configure)
		=> new(_definition.ParamType(name, configure));

	/// <summary>Declares a type as a provider package makes it.</summary>
	internal DbNonQuery ParamType(string name, in ParamSpec spec)
		=> new(_definition.ParamType(name, spec));

	PendingCall<NonQueryKind> Pending => new(_definition);

	/// <inheritdoc cref="DbQuery.Params{TParams}"/>
	public DbNonQuery<TParams> Params<TParams>()
		where TParams : struct, IEquatable<TParams>
		=> new(_definition.Params<TParams>());

	/// <summary>
	/// Declares that the definition reads its output parameters and return code
	/// into a <typeparamref name="TOut"/>.
	/// </summary>
	/// <remarks>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-model']/*" />
	/// </remarks>
	/// <typeparam name="TOut">The model the outputs are read into.</typeparam>
	/// <returns>The definition, to be run with <c>ExecuteOutputAsync</c>.</returns>
	/// <exception cref="InvalidOperationException">
	/// <typeparamref name="TOut"/> has no member to read, is a single value, or has a <see cref="decimal"/> member without its type name.
	/// The message names the definition and the model.
	/// </exception>
	public OutputDbNonQuery<TOut> Output<TOut>()
		=> new(OutputDefinitions.Model<TOut>(_definition));

	/// <summary>
	/// Declares that the definition reads one output parameter, converted to
	/// <typeparamref name="T"/>.
	/// </summary>
	/// <remarks>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-named']/*" />
	/// </remarks>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-name-param']/*" />
	/// <returns>The definition, to be run with <c>ExecuteOutputAsync</c>.</returns>
	/// <exception cref="InvalidOperationException"><typeparamref name="T"/> is not a single value, is a <see cref="decimal"/>, or has no database type.</exception>
	public OutputDbNonQuery<T> Output<T>(string name)
		=> new(OutputDefinitions.Named<T>(_definition, name));

	/// <summary>
	/// Declares that the definition reads one <see cref="decimal"/> output
	/// parameter of the given precision and scale, converted to
	/// <typeparamref name="T"/>.
	/// </summary>
	/// <remarks>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-decimal']/*" />
	/// </remarks>
	/// <typeparam name="T"><see cref="decimal"/>, or a <see cref="Nullable{T}"/> of it.</typeparam>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-name-param']/*" />
	/// <param name="precision">The precision, from 1 to 38.</param>
	/// <param name="scale">The scale, up to the precision.</param>
	/// <returns>The definition, to be run with <c>ExecuteOutputAsync</c>.</returns>
	/// <exception cref="InvalidOperationException"><typeparamref name="T"/> is not a <see cref="decimal"/>.</exception>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="precision"/> is 0 or more than 38, or <paramref name="scale"/> is more than <paramref name="precision"/>.</exception>
	public OutputDbNonQuery<T> Output<T>(
		string name,
		byte precision,
		byte scale)
		=> new(OutputDefinitions.Shaped<T>(_definition, name, precision, scale));

	/// <summary>
	/// Declares that the definition reads one <see cref="decimal"/> output
	/// parameter of the given precision and scale, as a
	/// <see cref="Nullable{T}"/> of <see cref="decimal"/>.
	/// </summary>
	/// <remarks>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-decimal']/*" />
	/// </remarks>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-name-param']/*" />
	/// <param name="precision">The precision, from 1 to 38.</param>
	/// <param name="scale">The scale, up to the precision.</param>
	/// <returns>The definition, to be run with <c>ExecuteOutputAsync</c>; NULL reads as <see langword="null"/>.</returns>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="precision"/> is 0 or more than 38, or <paramref name="scale"/> is more than <paramref name="precision"/>.</exception>
	public OutputDbNonQuery<decimal?> OutputDecimal(
		string name,
		byte precision,
		byte scale)
		=> new(OutputDefinitions.Decimal(_definition, name, precision, scale));

	/// <inheritdoc cref="DbQuery.Using(DbConnection)"/>
	/// <returns>The write, bound.</returns>
	public BoundCall<NonQueryKind> Using(DbConnection connection)
		// Every Using overload of this type: DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition.Using(connection).ToCall());

	/// <inheritdoc cref="DbQuery.Using(DbTransaction)"/>
	/// <returns>The write, bound.</returns>
	public BoundCall<NonQueryKind> Using(DbTransaction transaction)
		=> new(_definition.Using(transaction).ToCall());

	/// <inheritdoc cref="DbQuery.Using{TConnection}(IDbConnectionPool{TConnection})"/>
	/// <returns>The write, bound.</returns>
	public BoundCall<NonQueryKind> Using<TConnection>(
		IDbConnectionPool<TConnection> pool)
		where TConnection : DbConnection
		=> new(_definition.Using(pool).ToCall());

	/// <inheritdoc cref="DbQuery.Using{TConnection}(IDbConnectionFactory{TConnection})"/>
	/// <returns>The write, bound.</returns>
	public BoundCall<NonQueryKind> Using<TConnection>(
		IDbConnectionFactory<TConnection> factory)
		where TConnection : DbConnection
		=> new(_definition.Using(factory).ToCall());

	/// <inheritdoc cref="DbQueryUsing.AddParam{T}(string, T)"/>
	public PendingCall<NonQueryKind> AddParam<TValue>(string name, TValue value)
		=> Pending.AddParam(name, value);

	/// <inheritdoc cref="DbQueryUsing.AddParam{TValue}(string, TValue, DbType, int, byte?, byte?)"/>
	public PendingCall<NonQueryKind> AddParam<TValue>(
		string name,
		TValue value,
		DbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> AddParam(name, value, ParamSpec.Of(type, size, precision, scale));

	/// <summary>Adds a parameter with a type as a provider package makes it.</summary>
	internal PendingCall<NonQueryKind> AddParam<TValue>(string name, TValue value, in ParamSpec spec)
		=> Pending.AddParam(name, value, spec);

	/// <inheritdoc cref="DbQueryUsing.AddParam(string, string?)"/>
	public PendingCall<NonQueryKind> AddParam(string name, string? value)
		=> Pending.AddParam(name, value);

	/// <inheritdoc cref="DbQueryUsing.AddParam{T}(T, string?)"/>
	[OverloadResolutionPriority(-1)]
	public PendingCall<NonQueryKind> AddParam<TValue>(
		TValue value,
		[CallerArgumentExpression(nameof(value))] string? expression = null)
		=> Pending.AddParam(value, expression);

	/// <inheritdoc cref="DbQueryUsing.AddParams{T}(T)"/>
	public PendingCall<NonQueryKind> AddParams<TValues>(TValues values)
		where TValues : notnull
		=> Pending.AddParams(values);

	/// <inheritdoc />
	public bool Equals(DbNonQuery? other)
		=> other is not null && _definition.Equals(other._definition);

	/// <inheritdoc />
	public override bool Equals(object? obj)
		=> Equals(obj as DbNonQuery);

	/// <inheritdoc />
	public override int GetHashCode()
		=> _definition.GetHashCode();
}

/// <summary>
/// A <see cref="DbNonQuery"/> that declared the type of its values.
/// </summary>
/// <typeparam name="TParams">
/// The type of the values: a <see langword="struct"/> whose public
/// properties and fields are the parameters.
/// </typeparam>
public sealed class DbNonQuery<TParams>
	where TParams : struct, IEquatable<TParams>
{
	readonly DbQuery<TParams> _definition;

	internal DbNonQuery(DbQuery<TParams> definition)
	{
		Debug.Assert(definition is not null);
		_definition = definition;
	}

	/// <summary>Adds the values before the source is known.</summary>
	/// <param name="values">The values.</param>
	/// <returns>The values, to be given a source with <c>Using</c>.</returns>
	public PendingParams<NonQueryKind, TParams> AddParams(TParams values)
		=> new(_definition, values);

	/// <inheritdoc cref="DbQuery.Using(DbConnection)"/>
	/// <returns>The write, bound.</returns>
	public BoundParams<NonQueryKind, TParams> Using(DbConnection connection)
		// Every Using overload of this type: DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition.Using(connection));

	/// <inheritdoc cref="DbQuery.Using(DbTransaction)"/>
	/// <returns>The write, bound.</returns>
	public BoundParams<NonQueryKind, TParams> Using(DbTransaction transaction)
		=> new(_definition.Using(transaction));

	/// <inheritdoc cref="DbQuery.Using{TConnection}(IDbConnectionPool{TConnection})"/>
	/// <returns>The write, bound.</returns>
	public BoundParams<NonQueryKind, TParams> Using<TConnection>(
		IDbConnectionPool<TConnection> pool)
		where TConnection : DbConnection
		=> new(_definition.Using(pool));

	/// <inheritdoc cref="DbQuery.Using{TConnection}(IDbConnectionFactory{TConnection})"/>
	/// <returns>The write, bound.</returns>
	public BoundParams<NonQueryKind, TParams> Using<TConnection>(
		IDbConnectionFactory<TConnection> factory)
		where TConnection : DbConnection
		=> new(_definition.Using(factory));

	/// <summary>
	/// Declares that the definition reads its output parameters and return code
	/// into a <typeparamref name="TOut"/>.
	/// </summary>
	/// <remarks>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-model']/*" />
	/// </remarks>
	/// <typeparam name="TOut">The model the outputs are read into.</typeparam>
	/// <returns>The definition, to be run with <c>ExecuteOutputAsync</c>.</returns>
	/// <exception cref="InvalidOperationException">
	/// <typeparamref name="TOut"/> has no member to read, is a single value, or has a <see cref="decimal"/> member without its type name.
	/// The message names the definition and the model.
	/// </exception>
	public OutputDbNonQuery<TParams, TOut> Output<TOut>()
		=> new(new DbQuery<TParams>(OutputDefinitions.Model<TOut>(_definition.Definition)));

	/// <summary>
	/// Declares that the definition reads one output parameter, converted to
	/// <typeparamref name="T"/>.
	/// </summary>
	/// <remarks>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-named']/*" />
	/// </remarks>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-name-param']/*" />
	/// <returns>The definition, to be run with <c>ExecuteOutputAsync</c>.</returns>
	/// <exception cref="InvalidOperationException"><typeparamref name="T"/> is not a single value, is a <see cref="decimal"/>, or has no database type.</exception>
	public OutputDbNonQuery<TParams, T> Output<T>(string name)
		=> new(new DbQuery<TParams>(OutputDefinitions.Named<T>(_definition.Definition, name)));

	/// <summary>
	/// Declares that the definition reads one <see cref="decimal"/> output
	/// parameter of the given precision and scale, converted to
	/// <typeparamref name="T"/>.
	/// </summary>
	/// <remarks>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-decimal']/*" />
	/// </remarks>
	/// <typeparam name="T"><see cref="decimal"/>, or a <see cref="Nullable{T}"/> of it.</typeparam>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-name-param']/*" />
	/// <param name="precision">The precision, from 1 to 38.</param>
	/// <param name="scale">The scale, up to the precision.</param>
	/// <returns>The definition, to be run with <c>ExecuteOutputAsync</c>.</returns>
	/// <exception cref="InvalidOperationException"><typeparamref name="T"/> is not a <see cref="decimal"/>.</exception>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="precision"/> is 0 or more than 38, or <paramref name="scale"/> is more than <paramref name="precision"/>.</exception>
	public OutputDbNonQuery<TParams, T> Output<T>(
		string name,
		byte precision,
		byte scale)
		=> new(new DbQuery<TParams>(OutputDefinitions.Shaped<T>(_definition.Definition, name, precision, scale)));

	/// <summary>
	/// Declares that the definition reads one <see cref="decimal"/> output
	/// parameter of the given precision and scale, as a
	/// <see cref="Nullable{T}"/> of <see cref="decimal"/>.
	/// </summary>
	/// <remarks>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-decimal']/*" />
	/// </remarks>
	/// <include file="Output.docs.xml" path="docs/members[@name='def-name-param']/*" />
	/// <param name="precision">The precision, from 1 to 38.</param>
	/// <param name="scale">The scale, up to the precision.</param>
	/// <returns>The definition, to be run with <c>ExecuteOutputAsync</c>; NULL reads as <see langword="null"/>.</returns>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="precision"/> is 0 or more than 38, or <paramref name="scale"/> is more than <paramref name="precision"/>.</exception>
	public OutputDbNonQuery<TParams, decimal?> OutputDecimal(
		string name,
		byte precision,
		byte scale)
		=> new(new DbQuery<TParams>(OutputDefinitions.Decimal(_definition.Definition, name, precision, scale)));
}
