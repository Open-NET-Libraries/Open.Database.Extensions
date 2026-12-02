using System.Globalization;

namespace Open.Database.Extensions;

/// <summary>
/// What the database says about each parameter of a stored procedure that a
/// call with output parameters checks before it runs.
/// </summary>
/// <remarks>
/// Immutable once built. Anything the database did not report is "not
/// known", and a check never fails a call over what is not known.
/// </remarks>
/// <param name="modeIn">Whether each parameter's mode is <c>IN</c>, aligned with the names of a set.</param>
/// <param name="scales">The scale of each parameter, or <see cref="NoScale"/>.</param>
sealed class ParameterMetadata(bool[] modeIn, int[] scales)
{
	/// <summary>The scale of a parameter whose scale is not known.</summary>
	public const int NoScale = -1;

	/// <summary>
	/// What is kept when the lookup was made and nothing came of it (the
	/// provider has no such collection, or reported nothing usable).
	/// </summary>
	// Compared by reference: a lookup that found nothing is never repeated.
	public static readonly ParameterMetadata Unknown = new([], []);

	readonly bool[] _modeIn = modeIn;
	readonly int[] _scales = scales;

	/// <summary>Gets whether anything is known.</summary>
	public bool IsKnown
		=> !ReferenceEquals(this, Unknown);

	/// <summary>Gets whether the database reports a parameter's mode as <c>IN</c>.</summary>
	/// <param name="index">The place of the parameter in the set's names.</param>
	/// <returns><see langword="true"/> only when the mode is exactly <c>IN</c>.</returns>
	public bool IsModeIn(int index)
		=> _modeIn[index];

	/// <summary>Gets the scale the database reports for a parameter.</summary>
	/// <param name="index">The place of the parameter in the set's names.</param>
	/// <returns>The scale, or <see cref="NoScale"/> when it is not known.</returns>
	public int Scale(int index)
		=> _scales[index];
}

/// <summary>
/// Reads, for the parameters a stored procedure declares, whether each has the
/// mode <c>IN</c> and its numeric scale, from the ADO.NET schema collection
/// <c>ProcedureParameters</c> (see <see cref="ProcedureSchemaNames"/>).
/// </summary>
/// <remarks>
/// Metadata is optional: a lookup never fails a call. Without the collection (or
/// a <see cref="DbConnection"/>) the answer is kept as not known; a lookup that
/// fails any other way is not kept, so the next call asks again; only a
/// cancellation is thrown.
/// </remarks>
static class ProcedureParameterMetadata
{
	const string Collection = "ProcedureParameters";

	/// <summary>
	/// Reads the metadata of a procedure's parameters into its set, unless the set
	/// already holds them.
	/// </summary>
	/// <remarks>
	/// Two calls may both read; one answer is kept. An exception raised while
	/// the token is canceled that is not an
	/// <see cref="OperationCanceledException"/> is thrown with the procedure's
	/// name added to <see cref="Exception.Data"/> under the key
	/// <c>Procedure</c>.
	/// </remarks>
	/// <param name="connection">An open connection to run the lookup on.</param>
	/// <param name="procedure">The procedure name as given to the command.</param>
	/// <param name="names">The procedure's set; its names are not empty.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-call']/*" />
	/// <returns>A task that represents the asynchronous operation.</returns>
	public static async ValueTask EnsureAsync(
		object connection, string procedure,
		NameSet names, CancellationToken cancellationToken)
	{
		if (names.Metadata is not null) return;

		if (ProcedureSchemaNames.Restrictions(procedure) is not { } restrictions
			|| connection is not DbConnection db)
		{
			names.KeepMetadata(ParameterMetadata.Unknown);
			return;
		}

		ParameterMetadata metadata;
		try
		{
#if NET10_0_OR_GREATER
			using DataTable table = await db.GetSchemaAsync(
					Collection, restrictions, cancellationToken)
				.ConfigureAwait(false);
#else
			// DbConnection.GetSchemaAsync does not exist on the netstandard
			// targets.
			cancellationToken.ThrowIfCancellationRequested();
			using DataTable table = db.GetSchema(Collection, restrictions);
#endif
			metadata = restrictions[1] is not null
				? ReadForSchema(table, names)
				: ReadForAnySchema(table, names);
		}
		catch (Exception ex) when (
			ex is NotSupportedException
				or NotImplementedException
				or ArgumentException
			&& !cancellationToken.IsCancellationRequested)
		{
			// Not while the call is canceled: a cancellation surfaced as one of
			// these stores nothing.
			metadata = ParameterMetadata.Unknown;
		}
		catch (Exception ex) when (ex is not OperationCanceledException)
		{
			if (cancellationToken.IsCancellationRequested)
			{
				ex.Data["Procedure"] = procedure;
				throw;
			}

			// Any other failure (for example a refusal inside a pending
			// transaction): the call runs without the metadata and the next call
			// asks.
			return;
		}

		names.KeepMetadata(metadata);
	}

	/// <summary>
	/// Works out the metadata of the set's parameters from the schema table of a
	/// procedure whose name included its schema.
	/// </summary>
	/// <param name="table">The schema table.</param>
	/// <param name="names">The procedure's set.</param>
	/// <returns>The metadata; <see cref="ParameterMetadata.Unknown"/> when the table tells nothing usable.</returns>
	static ParameterMetadata ReadForSchema(DataTable? table, NameSet names)
		=> table is null
			? ParameterMetadata.Unknown
			: ReadRows(table, names);

	/// <summary>
	/// Works out the metadata of the set's parameters from the schema table of a
	/// procedure whose name had no schema: rows from more than one schema are
	/// ambiguous, and nothing is known.
	/// </summary>
	/// <param name="table">The schema table.</param>
	/// <param name="names">The procedure's set.</param>
	/// <returns>The metadata; <see cref="ParameterMetadata.Unknown"/> when the table tells nothing usable or spans schemas.</returns>
	static ParameterMetadata ReadForAnySchema(DataTable? table, NameSet names)
		=> table is null || SpansSchemas(table)
			? ParameterMetadata.Unknown
			: ReadRows(table, names);

	static bool SpansSchemas(DataTable table)
	{
		if (!table.Columns.Contains("SPECIFIC_SCHEMA")) return false;

		string? schema = null;
		foreach (DataRow row in table.Rows)
		{
			string current = row["SPECIFIC_SCHEMA"] as string ?? "";
			schema ??= current;
			if (!string.Equals(
					schema,
					current,
					StringComparison.OrdinalIgnoreCase))
			{
				return true;
			}
		}

		return false;
	}

	/// <summary>
	/// Reads the rows of a schema table into the metadata of the set's parameters.
	/// </summary>
	/// <remarks>
	/// Rows are matched to the set's names by name, as the set finds a name
	/// (ignoring case and a leading <c>@</c>; the first row of a name wins), never
	/// by position.
	/// </remarks>
	/// <param name="table">The schema table.</param>
	/// <param name="names">The procedure's set.</param>
	/// <returns>The metadata; <see cref="ParameterMetadata.Unknown"/> when the table tells nothing usable.</returns>
	static ParameterMetadata ReadRows(DataTable table, NameSet names)
	{
		DataColumnCollection columns = table.Columns;
		bool hasMode = columns.Contains("PARAMETER_MODE");
		bool hasScale = columns.Contains("NUMERIC_SCALE");
		if (!columns.Contains("PARAMETER_NAME") || !hasMode && !hasScale)
		{
			return ParameterMetadata.Unknown;
		}

		bool hasOrdinal = columns.Contains("ORDINAL_POSITION");
		int count = names.Names.Length;
		bool[] modeIn = new bool[count];
		int[] scales = new int[count];
		bool[] seen = new bool[count];
		for (int i = 0; i < count; i++) scales[i] = ParameterMetadata.NoScale;
		bool any = false;
		foreach (DataRow row in table.Rows)
		{
			// The ordinal 0 row is the return value, never a declared
			// parameter.
			if (hasOrdinal && IsReturnRow(row["ORDINAL_POSITION"])) continue;

			if (row["PARAMETER_NAME"] is not string { Length: > 0 } name
				|| names.Find(name) is not { } entry
				|| seen[entry.Index])
			{
				continue;
			}

			seen[entry.Index] = true;
			any = true;
			// Only the exact mode IN counts; INOUT (an OUTPUT parameter on SQL
			// Server), OUT, anything unexpected and a missing value do not.
			modeIn[entry.Index] = hasMode
				&& row["PARAMETER_MODE"] is string mode
				&& string.Equals(mode, "IN", StringComparison.Ordinal);
			if (hasScale) scales[entry.Index] = ScaleOf(row["NUMERIC_SCALE"]);
		}

		return any
			? new ParameterMetadata(modeIn, scales)
			: ParameterMetadata.Unknown;
	}

	static bool IsReturnRow(object ordinal)
	{
		if (ordinal is DBNull) return false;

		try
		{
			return Convert.ToInt32(ordinal, CultureInfo.InvariantCulture) == 0;
		}
		catch (Exception ex) when (
			ex is FormatException
				or InvalidCastException
				or OverflowException)
		{
			return false;
		}
	}

	static int ScaleOf(object value)
	{
		if (value is DBNull) return ParameterMetadata.NoScale;

		try
		{
			int scale = Convert.ToInt32(value, CultureInfo.InvariantCulture);
			return scale < 0 ? ParameterMetadata.NoScale : scale;
		}
		catch (Exception ex) when (
			ex is FormatException
				or InvalidCastException
				or OverflowException)
		{
			return ParameterMetadata.NoScale;
		}
	}
}
