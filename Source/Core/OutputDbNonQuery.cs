using System.Diagnostics;

namespace Open.Database.Extensions;

/// <summary>
/// Declares the outputs of a definition, and checks them when it is declared.
/// </summary>
/// <remarks>
/// Only what the model and the definition decide is checked here: no
/// provider and no server is needed. A bad declaration in a
/// <see langword="static"/> field arrives as a
/// <see cref="TypeInitializationException"/> whose inner exception has the
/// message.
/// </remarks>
static class OutputDefinitions
{
	/// <summary>
	/// Names a definition for a message: the procedure, or the start of the
	/// text.
	/// </summary>
	/// <param name="definition">The definition.</param>
	/// <returns>The name.</returns>
	public static string Describe(DbQuery definition)
	{
		if (definition.Kind == CommandType.StoredProcedure)
			return $"the procedure {definition.CommandText}";

		string text = definition.CommandText.Trim();
		return text.Length <= 40
			? $"the text \"{text}\""
			: $"the text \"{text[..40]}…\"";
	}

	public static DbQuery Model<TOut>(DbQuery definition)
	{
		string model = Shape.TypeName(typeof(TOut));
		OutputLayout layout = Wrap(
			definition,
			OutputArguments.ModelCall(OutputForm.Definition, model),
			static () => OutputLayout<TOut>.Get(OutputForm.Definition));

		return definition.WithOutput(layout);
	}

	public static DbQuery Named<T>(DbQuery definition, string name)
	{
		OutputArguments.ThrowIfNoName(name, OutputForm.Definition);
		return definition.WithOutput(Wrap(
			definition,
			$"Output<{Shape.TypeName(typeof(T))}>(\"{name}\")",
			() => OutputValue<T>.Get(name, OutputForm.Definition)));
	}

	public static DbQuery Shaped<T>(
		DbQuery definition,
		string name,
		byte precision,
		byte scale)
	{
		OutputArguments.ThrowIfNoName(name, OutputForm.Definition);
		string type = Shape.TypeName(typeof(T));
		return definition.WithOutput(Wrap(
			definition,
			$"Output<{type}>(\"{name}\")",
			() =>
			{
				OutputValue<T>.ThrowUnlessDecimal(name, OutputForm.Definition);
				return DecimalLayout(
					name, precision, scale,
					$"Output<{type}>(\"{name}\", {precision}, {scale})");
			}));
	}

	public static DbQuery Decimal(
		DbQuery definition,
		string name,
		byte precision,
		byte scale)
	{
		OutputArguments.ThrowIfNoName(name, OutputForm.Definition);
		return definition.WithOutput(DecimalLayout(
			name, precision, scale,
			$"OutputDecimal(\"{name}\", {precision}, {scale})"));
	}

	static OutputLayout DecimalLayout(
		string name,
		byte precision,
		byte scale,
		string display)
	{
		OutputArguments.ThrowIfBadShape(name, precision, scale, OutputForm.Definition);
		return OutputValue<decimal?>.Shaped(
			name,
			precision,
			scale,
			display,
			OutputForm.Definition);
	}

	// Names the definition in the message of a refusal.
	static OutputLayout Wrap(
		DbQuery definition,
		string call,
		Func<OutputLayout> declare)
	{
		try
		{
			return declare();
		}
		catch (InvalidOperationException ex)
		{
			throw new InvalidOperationException(
				$"{call} on {Describe(definition)} cannot be declared: {ex.Message}",
				ex);
		}
	}
}

/// <summary>
/// A write defined once that reads output parameters: the command text (or
/// stored procedure name) and what it reads back. It has no connection yet.
/// </summary>
/// <remarks>
/// <para>
/// Made by <see cref="DbNonQuery.Output{TOut}()"/>. It is immutable, so a
/// <see langword="static"/> field holds it:
/// </para>
/// <code language="csharp">
/// record AddPostResult(int Id);
///
/// static readonly OutputDbNonQuery&lt;AddPostResult&gt; AddPost
///     = DbNonQuery.Procedure("[dbo].[AddPost]")
///         .Output&lt;AddPostResult&gt;();
///
/// AddPostResult created = await AddPost.Using(db)
///     .AddParam(title)
///     .ExecuteOutputAsync(cancellationToken);
/// </code>
/// <para>
/// The values can be added before or after <c>Using</c>.
/// Set the timeout on the <see cref="DbNonQuery"/> first.
/// </para>
/// </remarks>
/// <typeparam name="TOut">What the outputs are read as.</typeparam>
public sealed class OutputDbNonQuery<TOut>
{
	// Carries the outputs it reads.
	readonly DbQuery _definition;

	internal OutputDbNonQuery(DbQuery definition) => _definition = definition;

	PendingCall<OutputKind<TOut>> Pending => new(_definition);

	/// <inheritdoc cref="DbQuery.Params{TParams}"/>
	public OutputDbNonQuery<TParams, TOut> Params<TParams>()
		where TParams : struct, IEquatable<TParams>
		=> new(_definition.Params<TParams>());

	/// <inheritdoc cref="DbQuery.Using(DbConnection)"/>
	public BoundCall<OutputKind<TOut>> Using(DbConnection connection)
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition.Using(connection).ToCall());

	/// <inheritdoc cref="DbQuery.Using(DbTransaction)"/>
	public BoundCall<OutputKind<TOut>> Using(DbTransaction transaction)
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition.Using(transaction).ToCall());

	/// <inheritdoc cref="DbQuery.Using{TConnection}(IDbConnectionPool{TConnection})"/>
	public BoundCall<OutputKind<TOut>> Using<TConnection>(
		IDbConnectionPool<TConnection> pool)
		where TConnection : DbConnection
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition.Using(pool).ToCall());

	/// <inheritdoc cref="DbQuery.Using{TConnection}(IDbConnectionFactory{TConnection})"/>
	public BoundCall<OutputKind<TOut>> Using<TConnection>(
		IDbConnectionFactory<TConnection> factory)
		where TConnection : DbConnection
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition.Using(factory).ToCall());

	/// <inheritdoc cref="DbQueryUsing.AddParam{T}(string, T)"/>
	public PendingCall<OutputKind<TOut>> AddParam<TValue>(
		string name,
		TValue value)
		=> Pending.AddParam(name, value);

	/// <inheritdoc cref="DbQueryUsing.AddParam{TValue}(string, TValue, DbType, int, byte?, byte?)"/>
	public PendingCall<OutputKind<TOut>> AddParam<TValue>(
		string name,
		TValue value,
		DbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> AddParam(name, value, ParamSpec.Of(type, size, precision, scale));

	/// <summary>Adds a parameter with a type as a provider package makes it.</summary>
	internal PendingCall<OutputKind<TOut>> AddParam<TValue>(string name, TValue value, in ParamSpec spec)
		=> Pending.AddParam(name, value, spec);

	/// <inheritdoc cref="DbQueryUsing.AddParam(string, string?)"/>
	public PendingCall<OutputKind<TOut>> AddParam(string name, string? value)
		=> Pending.AddParam(name, value);

	/// <inheritdoc cref="DbQueryUsing.AddParam{T}(T, string?)"/>
	[OverloadResolutionPriority(-1)]
	public PendingCall<OutputKind<TOut>> AddParam<TValue>(
		TValue value,
		[CallerArgumentExpression(nameof(value))] string? expression = null)
		=> Pending.AddParam(value, expression);

	/// <inheritdoc cref="DbQueryUsing.AddParams{T}(T)"/>
	public PendingCall<OutputKind<TOut>> AddParams<TValues>(TValues values)
		where TValues : notnull
		=> Pending.AddParams(values);
}

/// <summary>
/// An <see cref="OutputDbNonQuery{TOut}"/> whose values are one typed struct,
/// so the compiler checks them.
/// </summary>
/// <typeparam name="TParams">The type of the values.</typeparam>
/// <typeparam name="TOut">What the outputs are read as.</typeparam>
public sealed class OutputDbNonQuery<TParams, TOut>
	where TParams : struct, IEquatable<TParams>
{
	readonly DbQuery<TParams> _definition;

	internal OutputDbNonQuery(DbQuery<TParams> definition)
	{
		Debug.Assert(definition is not null);
		_definition = definition;
	}

	/// <summary>Adds the values before the source is known.</summary>
	/// <param name="values">The values.</param>
	/// <returns>The values, to be given a source with <c>Using</c>.</returns>
	public PendingParams<OutputKind<TOut>, TParams> AddParams(TParams values)
		=> new(_definition, values);

	/// <inheritdoc cref="DbQuery.Using(DbConnection)"/>
	public BoundParams<OutputKind<TOut>, TParams> Using(DbConnection connection)
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition.Using(connection));

	/// <inheritdoc cref="DbQuery.Using(DbTransaction)"/>
	public BoundParams<OutputKind<TOut>, TParams> Using(
		DbTransaction transaction)
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition.Using(transaction));

	/// <inheritdoc cref="DbQuery.Using{TConnection}(IDbConnectionPool{TConnection})"/>
	public BoundParams<OutputKind<TOut>, TParams> Using<TConnection>(
		IDbConnectionPool<TConnection> pool)
		where TConnection : DbConnection
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition.Using(pool));

	/// <inheritdoc cref="DbQuery.Using{TConnection}(IDbConnectionFactory{TConnection})"/>
	public BoundParams<OutputKind<TOut>, TParams> Using<TConnection>(
		IDbConnectionFactory<TConnection> factory)
		where TConnection : DbConnection
		// DbQuery.Using throws ArgumentNullException for a null source.
		=> new(_definition.Using(factory));
}
