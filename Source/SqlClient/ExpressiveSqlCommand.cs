using System.Collections.Immutable;

namespace Open.Database.Extensions;

/// <summary>
/// A deferred, fluent command for running SQL through a <see cref="SqlConnection"/>, <see cref="SqlTransaction"/>, connection factory, or connection pool, with parameters typed by <see cref="SqlDbType"/>.
/// </summary>
/// <remarks>
/// <para>
/// Nothing touches the database until an execute method is called. Create one with the <c>Command</c> and <c>StoredProcedure</c> extension methods in <see cref="SqlConnectionExtensions"/>, add parameters with <c>AddParam</c>, optionally set a timeout and cancellation token, then run it with one of the execute methods (for example <c>ExecuteNonQuery</c>, <c>ExecuteScalar</c>, <c>ExecuteReader</c>, or <c>Map&lt;T&gt;()</c>).
/// </para>
/// <para>
/// Connections follow the same "get in, get out" model as <see cref="ExpressiveDbCommand"/>: each execution takes a connection, opens it only if needed, runs the command, and releases the connection. A connection supplied directly is closed again only if this execution opened it and is never disposed; a connection from a factory is disposed, and one from a pool is given back.
/// </para>
/// </remarks>
/// <seealso cref="ExpressiveDbCommand"/>
/// <seealso cref="SqlConnectionExtensions"/>
[Obsolete(SqlClientObsolete._message)]
public class ExpressiveSqlCommand : ExpressiveDbCommandBase<SqlConnection, SqlCommand, SqlDataReader, SqlDbType, ExpressiveSqlCommand>
{
	/// <summary>
	/// Constructs a command that takes its connections from a connection pool.
	/// </summary>
	/// <param name="connectionPool">The pool to take connections from. Each execution takes one and gives it back when finished.</param>
	/// <param name="type">The command type.</param>
	/// <param name="command">The command text, or the stored procedure name when <paramref name="type"/> is <see cref="CommandType.StoredProcedure"/>.</param>
	/// <param name="params">The initial parameters. They are copied, so later changes to the source collection do not affect the command.</param>
	/// <exception cref="ArgumentNullException"><paramref name="connectionPool"/> or <paramref name="command"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException"><paramref name="command"/> is empty or white space.</exception>
	public ExpressiveSqlCommand(
		IDbConnectionPool<SqlConnection> connectionPool,
		CommandType type,
		string command,
		IEnumerable<Param>? @params = null)
		: base(connectionPool, type, command, @params)
	{
	}

	/// <summary>
	/// Constructs a command that creates a new connection from a connection factory for each execution.
	/// </summary>
	/// <param name="connFactory">The factory that creates the connections. Each execution creates a connection, opens it if needed, and disposes it when finished.</param>
	/// <param name="type">The command type.</param>
	/// <param name="command">The command text, or the stored procedure name when <paramref name="type"/> is <see cref="CommandType.StoredProcedure"/>.</param>
	/// <param name="params">The initial parameters. They are copied, so later changes to the source collection do not affect the command.</param>
	/// <exception cref="ArgumentNullException"><paramref name="connFactory"/> or <paramref name="command"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException"><paramref name="command"/> is empty or white space.</exception>
	public ExpressiveSqlCommand(
		IDbConnectionFactory<SqlConnection> connFactory,
		CommandType type,
		string command,
		IEnumerable<Param>? @params = null)
		: base(connFactory, type, command, @params)
	{
	}

	/// <summary>
	/// Constructs a command that executes on an existing connection, optionally within a transaction.
	/// </summary>
	/// <param name="connection">The connection to execute on. It is opened only if it is closed, closed again afterwards if the command opened it, and never disposed.</param>
	/// <param name="transaction">The optional transaction to execute the command in.</param>
	/// <param name="type">The command type.</param>
	/// <param name="command">The command text, or the stored procedure name when <paramref name="type"/> is <see cref="CommandType.StoredProcedure"/>.</param>
	/// <param name="params">The initial parameters. They are copied, so later changes to the source collection do not affect the command.</param>
	/// <exception cref="ArgumentNullException"><paramref name="connection"/> or <paramref name="command"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException"><paramref name="command"/> is empty or white space.</exception>
	public ExpressiveSqlCommand(
		SqlConnection connection,
		IDbTransaction? transaction,
		CommandType type,
		string command,
		IEnumerable<Param>? @params = null)
		: base(connection, transaction, type, command, @params)
	{
	}

	/// <summary>
	/// Constructs a command that executes on an existing connection.
	/// </summary>
	/// <param name="connection">The connection to execute on. It is opened only if it is closed, closed again afterwards if the command opened it, and never disposed.</param>
	/// <param name="type">The command type.</param>
	/// <param name="command">The command text, or the stored procedure name when <paramref name="type"/> is <see cref="CommandType.StoredProcedure"/>.</param>
	/// <param name="params">The initial parameters. They are copied, so later changes to the source collection do not affect the command.</param>
	/// <exception cref="ArgumentNullException"><paramref name="connection"/> or <paramref name="command"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException"><paramref name="command"/> is empty or white space.</exception>
	public ExpressiveSqlCommand(
		SqlConnection connection,
		CommandType type,
		string command,
		IEnumerable<Param>? @params = null)
		: base(connection, type, command, @params)
	{
	}

	/// <summary>
	/// Constructs a command that executes within a transaction, on the transaction's connection.
	/// </summary>
	/// <param name="transaction">The transaction to execute the command in. Its <see cref="IDbTransaction.Connection"/> is used for execution.</param>
	/// <param name="type">The command type.</param>
	/// <param name="command">The command text, or the stored procedure name when <paramref name="type"/> is <see cref="CommandType.StoredProcedure"/>.</param>
	/// <param name="params">The initial parameters. They are copied, so later changes to the source collection do not affect the command.</param>
	/// <exception cref="ArgumentNullException"><paramref name="transaction"/> or <paramref name="command"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException"><paramref name="command"/> is empty or white space.</exception>
	public ExpressiveSqlCommand(
		IDbTransaction transaction,
		CommandType type,
		string command,
		IEnumerable<Param>? @params = null)
		: base(transaction, type, command, @params)
	{
	}

	/// <summary>
	/// Handles adding the list of parameters to a new command.
	/// </summary>
	protected override void AddParams(SqlCommand command)
	{
		if (command is null) throw new ArgumentNullException(nameof(command));
		Contract.EndContractBlock();

		foreach (Param p in Params)
		{
			SqlParameter np = command.Parameters.AddWithValue(p.Name, p.Value);

			if (p.Type.HasValue)
				np.SqlDbType = p.Type.Value;
			else if (p.NullDbType is { } nullType)
				np.DbType = nullType; // a NULL carries no type, so give it the argument's

			if (p.Size != 0) np.Size = p.Size;
			if (p.Precision is { } precision) np.Precision = precision;
			if (p.Scale is { } scale) np.Scale = scale;
		}
	}

	/// <summary>
	/// Reads the parameter names a stored procedure declares from <c>sys.all_parameters</c>, so parameters added with <c>AddParam(value)</c> find their real names.
	/// </summary>
	/// <remarks>The procedure is looked up in the connection's current database; a name that does not resolve there (a missing procedure, no permission to see it) gives no names, and a name with a database part (<c>otherdb.dbo.proc</c>) is not looked up at all, because the lookup runs in the current database: in both cases the last member of each argument is used as written.
	/// The lookup runs with the command's timeout (<c>SetTimeout</c>). A failure of the lookup is thrown as it is (a <see cref="SqlException"/> stays a <see cref="SqlException"/>, so a retry policy still sees it), with the procedure's name added to <see cref="Exception.Data"/> under the key <c>Procedure</c>.</remarks>
	/// <inheritdoc />
	protected override ImmutableArray<string> GetProcedureParameterNames(SqlConnection connection, string procedure)
	{
		try
		{
			using SqlCommand command = ProcedureNamesCommand(connection, procedure);
			using SqlDataReader reader = command.ExecuteReader();
			return ReadNames(reader);
		}
		catch (Exception ex) when (ex is not OperationCanceledException)
		{
			ex.Data["Procedure"] = procedure;
			throw;
		}
	}

	/// <inheritdoc cref="GetProcedureParameterNames(SqlConnection, string)"/>
	protected override async ValueTask<ImmutableArray<string>> GetProcedureParameterNamesAsync(SqlConnection connection, string procedure, CancellationToken cancellationToken)
	{
		try
		{
#if NETSTANDARD2_0
			using SqlCommand command = ProcedureNamesCommand(connection, procedure);
			using SqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
#else
			SqlCommand command = ProcedureNamesCommand(connection, procedure);
			await using var commandDisposal = command.ConfigureAwait(false);
			SqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
			await using var readerDisposal = reader.ConfigureAwait(false);
#endif
			return await ReadNamesAsync(reader, cancellationToken).ConfigureAwait(false);
		}
		catch (Exception ex) when (ex is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
		{
			ex.Data["Procedure"] = procedure;
			throw;
		}
	}

	// The parameter names of a procedure, in ordinal order: it takes the procedure's name as @procedure
	// and answers nothing for a name that has a database part.
	const string ProcedureNamesQuery
		= "select name from sys.all_parameters "
		+ "where object_id = object_id(@procedure) "
		+ "and parsename(@procedure, 3) is null "
		+ "and parameter_id > 0 "
		+ "order by parameter_id";

	SqlCommand ProcedureNamesCommand(SqlConnection connection, string procedure)
	{
		SqlCommand command = connection.CreateCommand();
		command.CommandText = ProcedureNamesQuery;
		command.CommandTimeout = Timeout; // the command's own timeout (SetTimeout), not the provider's default
		command.Parameters.Add("@procedure", SqlDbType.NVarChar, 776).Value = procedure;
		if (Transaction is SqlTransaction transaction) command.Transaction = transaction;
		return command;
	}

	static ImmutableArray<string> ReadNames(SqlDataReader reader)
	{
		ImmutableArray<string>.Builder names = ImmutableArray.CreateBuilder<string>();
		while (reader.Read()) names.Add(reader.GetString(0));
		return names.ToImmutable();
	}

	static async Task<ImmutableArray<string>> ReadNamesAsync(SqlDataReader reader, CancellationToken cancellationToken)
	{
		ImmutableArray<string>.Builder names = ImmutableArray.CreateBuilder<string>();
		while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false)) names.Add(reader.GetString(0));
		return names.ToImmutable();
	}

	/// <summary>
	/// Gets whether this is exactly <see cref="ExpressiveSqlCommand"/>, which a capture
	/// needs no lookup for.
	/// </summary>
	internal override bool IsLibraryCommand
		=> GetType() == typeof(ExpressiveSqlCommand);
}
