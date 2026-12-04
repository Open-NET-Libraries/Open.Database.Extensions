namespace Open.Database.Extensions.Tests;

#nullable enable

/// <summary>
/// The stub of the <c>ProcedureParameters</c> schema collection that the
/// fake providers answer with: an empty table with the columns of the
/// collection that the library reads, for a test to add rows to.
/// </summary>
[ExcludeFromCodeCoverage]
internal static class ProcedureParametersTable
{
	/// <summary>
	/// Creates the empty table, with the columns schema, procedure name,
	/// ordinal and parameter name, in that order.
	/// </summary>
	/// <param name="ordinalType">
	/// The type of the ordinal column; <see cref="int"/> when not given.
	/// </param>
	/// <returns>The table.</returns>
	public static DataTable Create(Type? ordinalType = null)
	{
		var table = new DataTable(ProcedureSchemaNames.Collection);
		table.Columns.Add(
			ProcedureSchemaNames.SpecificSchemaColumn,
			typeof(string));
		table.Columns.Add("SPECIFIC_NAME", typeof(string));
		table.Columns.Add(
			ProcedureSchemaNames.OrdinalPositionColumn,
			ordinalType ?? typeof(int));
		table.Columns.Add(
			ProcedureSchemaNames.ParameterNameColumn,
			typeof(string));
		return table;
	}
}
