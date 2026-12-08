using System.Text;

namespace Open.Database.Extensions;

/// <summary>
/// Reads the parameter names of a stored procedure through the ADO.NET schema collection <c>ProcedureParameters</c>, which SQL Server (and any other provider that implements the collection) answers.
/// </summary>
/// <remarks>
/// "Not known" is an empty or default array: a procedure name with a database part (the lookup would run in the current database), a provider without the collection,
/// a procedure the provider does not list, and a name that exists in more than one schema when none was given. A failure of the lookup itself is thrown as it is, except that a <see cref="NotSupportedException"/>, a <see cref="NotImplementedException"/> or an <see cref="ArgumentException"/> is taken as "the provider does not support the collection".
/// </remarks>
static class ProcedureSchemaNames
{
	/// <summary>
	/// The name of the ADO.NET schema collection.
	/// </summary>
	public const string Collection = "ProcedureParameters";

	/// <summary>
	/// The query of the two SQL Server packages for the parameter names of a
	/// procedure, in ordinal order: it takes the procedure's name as
	/// <c>@procedure</c> and answers nothing for a name that has a database part.
	/// </summary>
	public const string SqlServerQuery
		= "select name from sys.all_parameters "
		+ "where object_id = object_id(@procedure) "
		+ "and parsename(@procedure, 3) is null "
		+ "and parameter_id > 0 "
		+ "order by parameter_id";

	/// <summary>
	/// The column of the collection with a parameter's name.
	/// </summary>
	public const string ParameterNameColumn
		= "PARAMETER_NAME";

	/// <summary>
	/// The column of the collection with a parameter's position, 0 for the
	/// return value.
	/// </summary>
	public const string OrdinalPositionColumn
		= "ORDINAL_POSITION";

	/// <summary>
	/// The column of the collection with the schema of the procedure.
	/// </summary>
	public const string SpecificSchemaColumn
		= "SPECIFIC_SCHEMA";

	/// <summary>
	/// The column of the collection with a parameter's mode.
	/// </summary>
	public const string ParameterModeColumn
		= "PARAMETER_MODE";

	/// <summary>
	/// The column of the collection with a parameter's numeric scale.
	/// </summary>
	public const string NumericScaleColumn
		= "NUMERIC_SCALE";

	/// <summary>
	/// Gets the names of the parameters a stored procedure declares.
	/// </summary>
	/// <remarks>
	/// A failure of the lookup is thrown with the procedure's name added to
	/// <see cref="Exception.Data"/> under the key <c>Procedure</c>; an
	/// <see cref="OperationCanceledException"/> is thrown as it is.
	/// </remarks>
	/// <param name="connection">An open connection to run the lookup on.</param>
	/// <param name="procedure">The procedure name as given to the command.</param>
	/// <returns>The names in ordinal order, or an empty or default array when they are not known.</returns>
	public static ImmutableArray<string> Get(DbConnection connection, string procedure)
	{
		if (Restrictions(procedure) is not { } restrictions) return default;

		using DataTable? table = Table(connection, procedure, restrictions);
		return Names(Parameters(table, schemaGiven: restrictions[1] is not null));
	}

	/// <summary>
	/// Reads the names and, from the same rows, what the procedure declares for each. See <see cref="Get"/>.
	/// </summary>
	/// <param name="connection">An open connection to run the lookup on.</param>
	/// <param name="procedure">The procedure name as given to the command.</param>
	/// <returns>What was read.</returns>
	public static ProcedureRead Read(DbConnection connection, string procedure)
	{
		// Taken once, before the lookup: a provider that registers during it is picked up by one more read.
		ProviderParamType? provider = ProviderParamTypes.Current;
		if (Restrictions(procedure) is not { } restrictions) return new(default, typesTried: provider is not null);

		using DataTable? table = Table(connection, procedure, restrictions);
		return Parse(table, schemaGiven: restrictions[1] is not null, connection, provider);
	}

	// null: the provider does not support the collection.
	static DataTable? Table(DbConnection connection, string procedure, string?[] restrictions)
	{
		try
		{
			return connection.GetSchema(Collection, restrictions);
		}
		catch (Exception ex) when (ex is NotSupportedException or NotImplementedException or ArgumentException)
		{
			return null;
		}
		catch (Exception ex) when (ex is not OperationCanceledException)
		{
			ex.Data["Procedure"] = procedure;
			throw;
		}
	}

#if !NET10_0_OR_GREATER
	// DbConnection.GetSchemaAsync does not exist on the netstandard targets.
	/// <summary>
	/// Asynchronously gets the names of the parameters a stored procedure
	/// declares. See <see cref="Get"/>.
	/// </summary>
	/// <param name="connection">An open connection to run the lookup on.</param>
	/// <param name="procedure">The procedure name as given to the command.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-call']/*" />
	/// <returns>A task that represents the asynchronous operation; its result is the names in ordinal order, or an empty or default array when they are not known.</returns>
	public static ValueTask<ImmutableArray<string>> GetAsync(DbConnection connection, string procedure, CancellationToken cancellationToken)
	{
		cancellationToken.ThrowIfCancellationRequested();
		return new(Get(connection, procedure));
	}

	/// <summary>Asynchronously reads the names and declarations. See <see cref="Read"/>.</summary>
	/// <param name="connection">An open connection to run the lookup on.</param>
	/// <param name="procedure">The procedure name as given to the command.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-call']/*" />
	/// <returns>A task that represents the asynchronous operation; its result is what was read.</returns>
	public static ValueTask<ProcedureRead> ReadAsync(DbConnection connection, string procedure, CancellationToken cancellationToken)
	{
		cancellationToken.ThrowIfCancellationRequested();

		// This read cannot be cancelled while it runs: the token is looked at again after it.
		ProcedureRead read = Read(connection, procedure);
		cancellationToken.ThrowIfCancellationRequested();
		return new(read);
	}
#else
	/// <summary>
	/// Asynchronously gets the names of the parameters a stored procedure
	/// declares. See <see cref="Get"/>.
	/// </summary>
	/// <param name="connection">An open connection to run the lookup on.</param>
	/// <param name="procedure">The procedure name as given to the command.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-call']/*" />
	/// <returns>A task that represents the asynchronous operation; its result is the names in ordinal order, or an empty or default array when they are not known.</returns>
	public static async ValueTask<ImmutableArray<string>> GetAsync(DbConnection connection, string procedure, CancellationToken cancellationToken)
	{
		if (Restrictions(procedure) is not { } restrictions) return default;

		using DataTable? table = await TableAsync(connection, procedure, restrictions, cancellationToken)
			.ConfigureAwait(false);
		return Names(Parameters(table, schemaGiven: restrictions[1] is not null));
	}

	/// <summary>Asynchronously reads the names and declarations. See <see cref="Read"/>.</summary>
	/// <param name="connection">An open connection to run the lookup on.</param>
	/// <param name="procedure">The procedure name as given to the command.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-call']/*" />
	/// <returns>A task that represents the asynchronous operation; its result is what was read.</returns>
	public static async ValueTask<ProcedureRead> ReadAsync(DbConnection connection, string procedure, CancellationToken cancellationToken)
	{
		ProviderParamType? provider = ProviderParamTypes.Current;
		if (Restrictions(procedure) is not { } restrictions) return new(default, typesTried: provider is not null);

		using DataTable? table = await TableAsync(connection, procedure, restrictions, cancellationToken)
			.ConfigureAwait(false);
		return Parse(table, schemaGiven: restrictions[1] is not null, connection, provider);
	}

	static async ValueTask<DataTable?> TableAsync(DbConnection connection, string procedure, string?[] restrictions, CancellationToken cancellationToken)
	{
		try
		{
			return await connection.GetSchemaAsync(Collection, restrictions, cancellationToken)
				.ConfigureAwait(false);
		}
		catch (Exception ex) when (ex is NotSupportedException or NotImplementedException or ArgumentException)
		{
			// A cancellation that surfaced as one of these is a cancellation, not
			// "no names": nothing is kept.
			cancellationToken.ThrowIfCancellationRequested();
			return null;
		}
		catch (Exception ex) when (ex is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
		{
			ex.Data["Procedure"] = procedure;
			throw;
		}
	}
#endif

	/// <summary>
	/// Makes the restrictions of the schema lookup: catalog, schema, name and
	/// parameter.
	/// </summary>
	/// <param name="procedure">The procedure name as given to the command.</param>
	/// <returns>The restrictions; <see langword="null"/> when the name is not looked up (a database part, or an empty or unclosed part).</returns>
	public static string?[]? Restrictions(string procedure)
	{
		List<string>? parts = Split(procedure);
		if (parts is null || parts.Count > 2 || parts.Exists(static p => p.Length == 0)) return null;

		return parts.Count == 1
			? [null, null, parts[0], null]
			: [null, parts[0], parts[1], null];
	}

	/// <summary>
	/// Splits a name on the dots outside <c>[brackets]</c> and <c>"quotes"</c>,
	/// which are removed (a doubled closing character inside is one character
	/// of the name).
	/// </summary>
	/// <param name="name">The name.</param>
	/// <returns>The parts; <see langword="null"/> when a bracket or quote is not closed.</returns>
	static List<string>? Split(string name)
	{
		List<string> parts = [];
		var part = new StringBuilder();
		for (int i = 0; i < name.Length; i++)
		{
			char c = name[i];
			if (c is '[' or '"')
			{
				char close = c == '[' ? ']' : '"';
				for (i++; ; i++)
				{
					if (i >= name.Length) return null;
					if (name[i] != close)
					{
						part.Append(name[i]);
					}
					else if (i + 1 < name.Length && name[i + 1] == close)
					{
						part.Append(close);
						i++;
					}
					else
					{
						break;
					}
				}
			}
			else if (c == '.')
			{
				parts.Add(part.ToString());
				part.Clear();
			}
			else
			{
				part.Append(c);
			}
		}

		parts.Add(part.ToString());
		return parts;
	}

	static ProcedureRead Parse(DataTable? table, bool schemaGiven, DbConnection connection, ProviderParamType? provider)
	{
		bool tried = provider is not null;
		if (Parameters(table, schemaGiven) is not { } rows) return new(default, typesTried: tried);

		// An output call checks the mode and scale: they are in the same rows, so it needs no read of its own.
		ImmutableArray<string> names = Names(rows);
		return new(
			names,
			Declared(rows, connection, provider),
			ProcedureParameterMetadata.ReadRows(table!, new NameSet(names)),
			tried);
	}

	// What the provider reads of each input, in the order of the rows; null when it tells nothing.
	static DeclaredParam?[]? Declared(List<KeyValuePair<int, DataRow>> rows, DbConnection connection, ProviderParamType? provider)
	{
		if (provider is null
			|| !provider.ConnectionType.IsInstanceOfType(connection)
			|| !rows[0].Value.Table.Columns.Contains(ParameterModeColumn))
		{
			return null;
		}

		DeclaredParam?[]? declared = null;
		for (int i = 0; i < rows.Count; i++)
		{
			// Only an input is answered for: the mode is exactly IN.
			DataRow row = rows[i].Value;
			if (row[ParameterModeColumn] is "IN" && provider.TryReadDeclared(row, out ParamSpec spec, out string declaredAs))
			{
				declared ??= new DeclaredParam?[rows.Count];
				declared[i] = new(spec, declaredAs);
			}
		}

		return declared;
	}

	/// <summary>
	/// Gets the rows with a name and an ordinal above 0 (ordinal 0 is the return value), in ordinal order.
	/// </summary>
	/// <remarks>
	/// When no schema was given, rows from more than one schema are ambiguous.
	/// </remarks>
	/// <param name="table">The schema table.</param>
	/// <param name="schemaGiven"><see langword="true"/> if the procedure name included a schema; otherwise, <see langword="false"/>.</param>
	/// <returns>The rows, each with its ordinal; <see langword="null"/> when there are none, or they are not known or ambiguous.</returns>
	static List<KeyValuePair<int, DataRow>>? Parameters(DataTable? table, bool schemaGiven)
	{
		if (table is null) return null;

		DataColumnCollection columns = table.Columns;
		if (!columns.Contains(ParameterNameColumn) || !columns.Contains(OrdinalPositionColumn)) return null;

		if (!schemaGiven && SpansSchemas(table)) return null;

		List<KeyValuePair<int, DataRow>> found = [];
		foreach (DataRow row in table.Rows)
		{
			if (row[ParameterNameColumn] is not string { Length: > 0 } || row[OrdinalPositionColumn] is DBNull) continue;

			// A value that is not a number that fits is not known, as the metadata read of the column treats it.
			if (!ProcedureParameterMetadata.TryInt(row[OrdinalPositionColumn], out int ordinal)) continue;

			if (ordinal > 0) found.Add(new(ordinal, row));
		}

		if (found.Count == 0) return null;

		found.Sort(static (a, b) => a.Key.CompareTo(b.Key));
		return found;
	}

	static ImmutableArray<string> Names(List<KeyValuePair<int, DataRow>>? rows)
	{
		if (rows is null) return default;

		ImmutableArray<string>.Builder names = ImmutableArray.CreateBuilder<string>(rows.Count);
		foreach (KeyValuePair<int, DataRow> pair in rows) names.Add((string)pair.Value[ParameterNameColumn]);
		return names.MoveToImmutable();
	}

	// Rows from more than one schema make a name given without a schema
	// ambiguous.
	public static bool SpansSchemas(DataTable table)
	{
		if (!table.Columns.Contains(SpecificSchemaColumn)) return false;

		string? schema = null;
		foreach (DataRow row in table.Rows)
		{
			string current = row[SpecificSchemaColumn] as string ?? "";
			schema ??= current;
			if (!string.Equals(
					schema, current,
					StringComparison.OrdinalIgnoreCase))
			{
				return true;
			}
		}

		return false;
	}
}

/// <summary>What one read of a procedure's parameters told.</summary>
/// <param name="names">The names in ordinal order; empty or default when they are not known.</param>
/// <param name="declared">How the procedure declares each name, or <see langword="null"/>.</param>
/// <param name="metadata">The mode and scale of each name, or <see langword="null"/>.</param>
/// <param name="typesTried">Whether a provider package was there to ask for the declarations.</param>
readonly struct ProcedureRead(
	ImmutableArray<string> names,
	DeclaredParam?[]? declared = null,
	ParameterMetadata? metadata = null,
	bool typesTried = false)
{
	public ImmutableArray<string> Names { get; } = names;

	public DeclaredParam?[]? Declared { get; } = declared;

	public ParameterMetadata? Metadata { get; } = metadata;

	public bool TypesTried { get; } = typesTried;
}
