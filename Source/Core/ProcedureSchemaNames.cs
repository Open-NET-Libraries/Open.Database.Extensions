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

		try
		{
			using DataTable table
				= connection.GetSchema(Collection, restrictions);
			return Names(table, schemaGiven: restrictions[1] is not null);
		}
		catch (Exception ex) when (ex is NotSupportedException or NotImplementedException or ArgumentException)
		{
			return default;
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

		try
		{
			using DataTable table = await connection.GetSchemaAsync(
					Collection, restrictions, cancellationToken)
				.ConfigureAwait(false);
			return Names(table, schemaGiven: restrictions[1] is not null);
		}
		catch (Exception ex) when (ex is NotSupportedException or NotImplementedException or ArgumentException)
		{
			// A cancellation that surfaced as one of these is a cancellation, not
			// "no names": nothing is kept.
			cancellationToken.ThrowIfCancellationRequested();
			return default;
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

	/// <summary>
	/// Gets the names of the rows with a name and an ordinal above 0 (ordinal
	/// 0 is the return value), in ordinal order.
	/// </summary>
	/// <remarks>
	/// When no schema was given, rows from more than one schema are ambiguous.
	/// </remarks>
	/// <param name="table">The schema table.</param>
	/// <param name="schemaGiven"><see langword="true"/> if the procedure name included a schema; otherwise, <see langword="false"/>.</param>
	/// <returns>The names; default when they are not known or ambiguous.</returns>
	static ImmutableArray<string> Names(DataTable? table, bool schemaGiven)
	{
		if (table is null) return default;

		DataColumnCollection columns = table.Columns;
		if (!columns.Contains(ParameterNameColumn) || !columns.Contains(OrdinalPositionColumn)) return default;

		if (!schemaGiven && SpansSchemas(table)) return default;

		List<KeyValuePair<int, string>> found = [];
		foreach (DataRow row in table.Rows)
		{
			if (row[ParameterNameColumn] is not string { Length: > 0 } name || row[OrdinalPositionColumn] is DBNull) continue;

			// A value that is not a number that fits is not known, as the metadata read of the column treats it.
			if (!ProcedureParameterMetadata.TryInt(row[OrdinalPositionColumn], out int ordinal)) continue;

			if (ordinal > 0) found.Add(new(ordinal, name));
		}

		if (found.Count == 0) return default;

		found.Sort(static (a, b) => a.Key.CompareTo(b.Key));
		ImmutableArray<string>.Builder names = ImmutableArray.CreateBuilder<string>(found.Count);
		foreach (KeyValuePair<int, string> pair in found) names.Add(pair.Value);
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
