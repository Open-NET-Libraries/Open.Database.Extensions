namespace Open.Database.Extensions;

/// <summary>
/// Gives a parameter its type as a <see cref="SqlDbType"/>, on a definition or on a call.
/// </summary>
/// <remarks>
/// <para>
/// The rules are those of the <see cref="DbType"/> forms: what a call states wins over the definition, one fact at a time, and a string or binary value longer than a stated size throws <see cref="ParamException"/> before anything is sent.
/// </para>
/// <para>
/// On a command that does not create a <see cref="SqlParameter"/> (a wrapped connection), the nearest <see cref="DbType"/> is set instead; <see cref="SqlDbType.Structured"/>, <see cref="SqlDbType.Udt"/>, JSON and vector have none and throw <see cref="ParamException"/>.
/// </para>
/// </remarks>
public static class SqlParamExtensions
{
	/// <summary>Returns a new definition that declares the type of a parameter; <paramref name="definition"/> is not changed.</summary>
	/// <param name="definition">The definition.</param>
	/// <param name="name">The name of the parameter, with or without its <c>@</c>.</param>
	/// <param name="type">The SQL Server type.</param>
	/// <param name="size">The size in characters for text and in bytes for binary; -1 for max, 0 to leave it out.</param>
	/// <param name="precision">The precision of a decimal, or <see langword="null"/> to leave it out. Give it with <paramref name="scale"/>.</param>
	/// <param name="scale">The scale, or <see langword="null"/> to leave it out.</param>
	/// <returns>The new definition.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="definition"/> or <paramref name="name"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException">
	/// <paramref name="name"/> is empty or white space, is not a parameter of the command text, or already has a type.
	/// </exception>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="size"/> is below -1.</exception>
	/// <seealso href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/parameters.html#give-a-parameter-its-type">Give a parameter its type</seealso>
	public static DbQuery ParamType(
		this DbQuery definition,
		string name,
		SqlDbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> definition is null
			? throw new ArgumentNullException(nameof(definition))
			: definition.ParamType(name, SqlParamTypes.Instance.Spec(type, size, precision, scale));

	/// <inheritdoc cref="ParamType(DbQuery, string, SqlDbType, int, byte?, byte?)"/>
	public static DbNonQuery ParamType(
		this DbNonQuery definition,
		string name,
		SqlDbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> definition is null
			? throw new ArgumentNullException(nameof(definition))
			: definition.ParamType(name, SqlParamTypes.Instance.Spec(type, size, precision, scale));

	/// <summary>Adds an input parameter with a SQL Server type, and the size, precision or scale given with it.</summary>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <param name="call">The query to add to.</param>
	/// <param name="name">The name of the parameter, with or without its <c>@</c>.</param>
	/// <param name="value">The value of the parameter.</param>
	/// <param name="type">The SQL Server type.</param>
	/// <param name="size">The size in characters for text and in bytes for binary; -1 for max, 0 to leave it out.</param>
	/// <param name="precision">The precision of a decimal, or <see langword="null"/> to leave it out. Give it with <paramref name="scale"/>.</param>
	/// <param name="scale">The scale, or <see langword="null"/> to leave it out.</param>
	/// <returns>A new query holding the value; <paramref name="call"/> is not changed.</returns>
	/// <exception cref="ArgumentNullException"><paramref name="call"/> or <paramref name="name"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException"><paramref name="name"/> is empty or white space.</exception>
	/// <exception cref="ArgumentOutOfRangeException"><paramref name="size"/> is below -1.</exception>
	/// <exception cref="ParamException">A string or binary value is longer than <paramref name="size"/>.</exception>
	/// <seealso href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/parameters.html#sql-server">Parameters: SQL Server</seealso>
	public static DbQueryCall AddParam<TValue>(
		this DbQueryUsing call,
		string name,
		TValue value,
		SqlDbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> call.AddParam(name, value, SqlParamTypes.Instance.Spec(type, size, precision, scale));

	/// <inheritdoc cref="AddParam{TValue}(DbQueryUsing, string, TValue, SqlDbType, int, byte?, byte?)"/>
	public static DbQueryCall AddParam<TValue>(
		this DbQueryCall call,
		string name,
		TValue value,
		SqlDbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> call.AddParam(name, value, SqlParamTypes.Instance.Spec(type, size, precision, scale));

	/// <typeparam name="TKind">What the call returns.</typeparam>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <inheritdoc cref="AddParam{TValue}(DbQueryUsing, string, TValue, SqlDbType, int, byte?, byte?)" path="/*[not(self::typeparam)]"/>
	public static BoundCall<TKind> AddParam<TKind, TValue>(
		this BoundCall<TKind> call,
		string name,
		TValue value,
		SqlDbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> call.AddParam(name, value, SqlParamTypes.Instance.Spec(type, size, precision, scale));

	/// <typeparam name="TKind">What the call returns.</typeparam>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <inheritdoc cref="AddParam{TValue}(DbQueryUsing, string, TValue, SqlDbType, int, byte?, byte?)" path="/*[not(self::typeparam)]"/>
	public static PendingCall<TKind> AddParam<TKind, TValue>(
		this PendingCall<TKind> call,
		string name,
		TValue value,
		SqlDbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> call.AddParam(name, value, SqlParamTypes.Instance.Spec(type, size, precision, scale));

	/// <inheritdoc cref="AddParam{TValue}(DbQueryUsing, string, TValue, SqlDbType, int, byte?, byte?)"/>
	public static PendingCall<NonQueryKind> AddParam<TValue>(
		this DbNonQuery call,
		string name,
		TValue value,
		SqlDbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> call is null
			? throw new ArgumentNullException(nameof(call))
			: call.AddParam(name, value, SqlParamTypes.Instance.Spec(type, size, precision, scale));

	/// <typeparam name="T">The type of the scalar.</typeparam>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <inheritdoc cref="AddParam{TValue}(DbQueryUsing, string, TValue, SqlDbType, int, byte?, byte?)" path="/*[not(self::typeparam)]"/>
	public static PendingCall<ScalarKind<T>> AddParam<T, TValue>(
		this ScalarDbQuery<T> call,
		string name,
		TValue value,
		SqlDbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> call is null
			? throw new ArgumentNullException(nameof(call))
			: call.AddParam(name, value, SqlParamTypes.Instance.Spec(type, size, precision, scale));

	/// <typeparam name="T">The type each row is mapped to.</typeparam>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <inheritdoc cref="AddParam{TValue}(DbQueryUsing, string, TValue, SqlDbType, int, byte?, byte?)" path="/*[not(self::typeparam)]"/>
	public static UnboundCall<T> AddParam<T, TValue>(
		this MappedDbQuery<T> call,
		string name,
		TValue value,
		SqlDbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> call is null
			? throw new ArgumentNullException(nameof(call))
			: call.AddParam(name, value, SqlParamTypes.Instance.Spec(type, size, precision, scale));

	/// <typeparam name="T">The type each row is mapped to.</typeparam>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <inheritdoc cref="AddParam{TValue}(DbQueryUsing, string, TValue, SqlDbType, int, byte?, byte?)" path="/*[not(self::typeparam)]"/>
	public static UnboundCall<T> AddParam<T, TValue>(
		this UnboundCall<T> call,
		string name,
		TValue value,
		SqlDbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> call.AddParam(name, value, SqlParamTypes.Instance.Spec(type, size, precision, scale));

	/// <typeparam name="TOut">The type of the outputs.</typeparam>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <inheritdoc cref="AddParam{TValue}(DbQueryUsing, string, TValue, SqlDbType, int, byte?, byte?)" path="/*[not(self::typeparam)]"/>
	public static PendingCall<OutputKind<TOut>> AddParam<TOut, TValue>(
		this OutputDbNonQuery<TOut> call,
		string name,
		TValue value,
		SqlDbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> call is null
			? throw new ArgumentNullException(nameof(call))
			: call.AddParam(name, value, SqlParamTypes.Instance.Spec(type, size, precision, scale));

	/// <typeparam name="T">The type each row is mapped to.</typeparam>
	/// <typeparam name="TValue">The type of the value.</typeparam>
	/// <exception cref="InvalidOperationException">The query was not made from a <see cref="DbQuery"/> definition.</exception>
	/// <inheritdoc cref="AddParam{TValue}(DbQueryUsing, string, TValue, SqlDbType, int, byte?, byte?)" path="/*[not(self::typeparam)]"/>
	public static MappedQuery<T> AddParam<T, TValue>(
		this MappedQuery<T> call,
		string name,
		TValue value,
		SqlDbType type,
		int size = 0,
		byte? precision = null,
		byte? scale = null)
		=> MappedDbQueryExtensions.AddParam(call, name, value, SqlParamTypes.Instance.Spec(type, size, precision, scale));
}
