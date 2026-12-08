namespace Open.Database.Extensions;

// The hook of a provider package. Consumed by Open.Database.Extensions.MSSqlClient (SqlParamTypes) through InternalsVisibleTo:
// a change to these types is a change to that package. Core names no database, no type name and no provider.

/// <summary>What the binder, the procedure read and the name cache ask a provider package.</summary>
abstract class ProviderParamType
{
	/// <summary>Gets the connection class the provider speaks for.</summary>
	public abstract Type ConnectionType { get; }

	/// <summary>Gets the name of the ADO.NET provider, for messages.</summary>
	public abstract string Provider { get; }

	/// <summary>Sets the provider's type on the parameter; <see langword="false"/> when the parameter is not the provider's.</summary>
	public abstract bool TryApply(DbParameter parameter, int type);

	/// <summary>Gets the exact or nearest <see cref="DbType"/>, or <see langword="null"/> when there is none.</summary>
	public abstract DbType? Equivalent(int type);

	/// <summary>Gets the type as written in code, such as "SqlDbType.VarChar".</summary>
	public abstract string Describe(int type);

	/// <summary>
	/// Reads one row of the provider's <c>ProcedureParameters</c> schema table: how the procedure declares that parameter.
	/// </summary>
	/// <param name="parameter">The row. Core asks only about rows whose mode is <c>IN</c>.</param>
	/// <param name="declared">The type, with the size (in the unit <see cref="DbParameter.Size"/> uses, -1 for max) or precision and scale. The SQL Server package gives no precision or scale.</param>
	/// <param name="declaredAs">The declaration as written in the provider's language, for a message.</param>
	/// <returns><see langword="false"/> when nothing is known of the row; the parameter is then bound by its value alone.</returns>
	public abstract bool TryReadDeclared(DataRow parameter, out ParamSpec declared, out string declaredAs);

	/// <summary>
	/// Determines whether a failure says nothing about a procedure's parameters (a timeout, say), so the cached ones stay.
	/// </summary>
	public abstract bool SaysNothingAboutParameters(DbException failure);
}

/// <summary>The typed layer a provider package derives from: it only ever sees its own enum.</summary>
/// <typeparam name="TDbType">The provider's type enum.</typeparam>
abstract class ProviderParamType<TDbType> : ProviderParamType
	where TDbType : struct, Enum
{
	/// <summary>Gets the number of a type: a cast, which is not boxing.</summary>
	protected abstract int Store(TDbType type);

	/// <summary>Gets the type of a number.</summary>
	protected abstract TDbType Load(int type);

	protected abstract bool TryApply(DbParameter parameter, TDbType type);

	protected abstract DbType? Equivalent(TDbType type);

	/// <summary>Makes the facts of one of the provider's types.</summary>
	public ParamSpec Spec(TDbType type, int size = 0, byte? precision = null, byte? scale = null)
		=> new(this, Store(type), size, precision, scale);

	public sealed override bool TryApply(DbParameter parameter, int type)
		=> TryApply(parameter, Load(type));

	public sealed override DbType? Equivalent(int type)
		=> Equivalent(Load(type));

	public sealed override string Describe(int type)
		=> $"{typeof(TDbType).Name}.{Load(type)}";
}
