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
		OutputLayout layout;
		try
		{
			layout = OutputLayout<TOut>.Get(OutputForm.Definition);
		}
		catch (InvalidOperationException ex)
		{
			throw new InvalidOperationException(
				$"Output<{model}>() on {Describe(definition)} cannot be declared: {ex.Message}",
				ex);
		}

		if (layout.HasReturnValue && definition.Kind != CommandType.StoredProcedure)
		{
			string member = layout.Members.First(static m => m.IsReturnValue).Display;
			throw new InvalidOperationException(
				$"Output<{model}>() on {Describe(definition)} reads the return code through {member}, but a text definition has no return code: the provider reports 0. "
				+ "Declare the definition with DbNonQuery.Procedure(name), or give the member [Column(\"name\")] to read an output parameter declared @name OUTPUT in the text.");
		}

		return definition.WithOutput(layout);
	}

	public static DbQuery Named<T>(DbQuery definition, string name)
	{
		OutputArguments.ThrowIfNoName(name, OutputForm.Definition);
		return definition.WithOutput(Wrap<T>(
			definition,
			name,
			static (n) => OutputValue<T>.Get(n, OutputForm.Definition)));
	}

	public static DbQuery Shaped<T>(
		DbQuery definition,
		string name,
		byte precision,
		byte scale)
	{
		OutputArguments.ThrowIfNoName(name, OutputForm.Definition);
		Check<T>(
			definition,
			name,
			static n => OutputValue<T>.ThrowUnlessDecimal(
				n,
				OutputForm.Definition));
		OutputArguments.ThrowIfBadShape(name, precision, scale, OutputForm.Definition);
		return definition.WithOutput(OutputValue<decimal?>.Shaped(
			name,
			precision,
			scale,
			$"Output<{Shape.TypeName(typeof(T))}>(\"{name}\", {precision}, {scale})",
			OutputForm.Definition));
	}

	public static DbQuery Decimal(
		DbQuery definition,
		string name,
		byte precision,
		byte scale)
	{
		OutputArguments.ThrowIfNoName(name, OutputForm.Definition);
		OutputArguments.ThrowIfBadShape(name, precision, scale, OutputForm.Definition);
		return definition.WithOutput(OutputValue<decimal?>.Shaped(
			name,
			precision,
			scale,
			$"OutputDecimal(\"{name}\", {precision}, {scale})",
			OutputForm.Definition));
	}

	// The same, for a check that returns nothing.
	static void Check<T>(DbQuery definition, string name, Action<string> check)
		=> Wrap<T>(
			definition,
			name,
			n =>
			{
				check(n);
				return null!;
			});

	// Names the definition in the message of a refusal.
	static OutputLayout Wrap<T>(
		DbQuery definition,
		string name,
		Func<string, OutputLayout> check)
	{
		try
		{
			return check(name);
		}
		catch (InvalidOperationException ex)
		{
			throw new InvalidOperationException(
				$"Output<{Shape.TypeName(typeof(T))}>(\"{name}\") on {Describe(definition)} cannot be declared: {ex.Message}",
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
