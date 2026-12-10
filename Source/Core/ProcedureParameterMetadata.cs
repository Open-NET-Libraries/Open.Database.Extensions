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
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
#endif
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
					ProcedureSchemaNames.Collection, restrictions,
					cancellationToken)
				.ConfigureAwait(false);
#else
			// DbConnection.GetSchemaAsync does not exist on the netstandard
			// targets.
			cancellationToken.ThrowIfCancellationRequested();
			using DataTable table = db.GetSchema(
				ProcedureSchemaNames.Collection, restrictions);
#endif
			bool schemaGiven = restrictions[1] is not null;
			metadata = table is null
				|| !schemaGiven && ProcedureSchemaNames.SpansSchemas(table)
				? ParameterMetadata.Unknown
				: ReadRows(table, names);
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
	public static ParameterMetadata ReadRows(DataTable table, NameSet names)
	{
		DataColumnCollection columns = table.Columns;
		bool hasMode = columns.Contains(ProcedureSchemaNames.ParameterModeColumn);
		bool hasScale = columns.Contains(ProcedureSchemaNames.NumericScaleColumn);
		if (!columns.Contains(ProcedureSchemaNames.ParameterNameColumn) || !hasMode && !hasScale)
		{
			return ParameterMetadata.Unknown;
		}

		bool hasOrdinal = columns.Contains(ProcedureSchemaNames.OrdinalPositionColumn);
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
			if (hasOrdinal && IsReturnRow(row[ProcedureSchemaNames.OrdinalPositionColumn])) continue;

			if (row[ProcedureSchemaNames.ParameterNameColumn] is not string { Length: > 0 } name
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
				&& row[ProcedureSchemaNames.ParameterModeColumn] is string mode
				&& string.Equals(mode, "IN", StringComparison.Ordinal);
			if (hasScale) scales[entry.Index] = ScaleOf(row[ProcedureSchemaNames.NumericScaleColumn]);
		}

		return any
			? new ParameterMetadata(modeIn, scales)
			: ParameterMetadata.Unknown;
	}

	static bool IsReturnRow(object ordinal)
		=> ordinal is not DBNull
			&& TryInt(ordinal, out int position)
			&& position == 0;

	static int ScaleOf(object value)
		=> value is not DBNull
			&& TryInt(value, out int scale)
			&& scale >= 0
			? scale
			: ParameterMetadata.NoScale;

	/// <summary>
	/// Reads a value from the schema table as an <see cref="int"/>; a value that
	/// is not a number that fits is not known, not a failure.
	/// </summary>
	/// <param name="value">The value of a schema table cell.</param>
	/// <param name="result">The number; 0 when it is not known.</param>
	/// <returns><see langword="true"/> if the value is a number that fits; otherwise, <see langword="false"/>.</returns>
	public static bool TryInt(object value, out int result)
	{
		try
		{
			result = Convert.ToInt32(value, CultureInfo.InvariantCulture);
			return true;
		}
		catch (Exception ex) when (
			ex is FormatException
				or InvalidCastException
				or OverflowException)
		{
			result = 0;
			return false;
		}
	}
}
