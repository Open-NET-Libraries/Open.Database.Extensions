// Core's source generator reads this mark and switches the package on in a project that references it, used or not.
[assembly: Open.Database.Extensions.ParamTypeProvider(typeof(Open.Database.Extensions.SqlParamExtensions))]

namespace Open.Database.Extensions;

/// <summary>Switches the package on: tells Core how SQL Server declares and takes parameter types, and which of its commands run a scalar through a reader.</summary>
static class SqlParamSetup
{
	// The runtime runs this once, before the first use of anything in this assembly.
	[ModuleInitializer]
	[SuppressMessage(
		"Usage",
		"CA2255:The 'ModuleInitializer' attribute should not be used in libraries",
		Justification = "Referencing the package is the setup: a stored procedure's types must be read without a line of code.")]
	public static void Register()
	{
		ProviderParamTypes.Register(SqlParamTypes.Instance);

		// Microsoft.Data.SqlClient 8 or later, which this package references: its ExecuteScalarAsync reads the response to its end, as a reader does,
		// and a SqlParameter keeps the object it is given as Value and replaces it, never writes into it, when an output or a return value comes back
		// (read in the source of SqlParameter, SqlCommand and SqlBuffer at 8.0.0: SetSqlBuffer drops the old value; no Unsafe or MemoryMarshal write; and run against SQL Server).
		// SqlParameter throws for an sbyte, a ushort and a uint, as a Value and as a DbType: SQL Server has no such types.
		ProviderCommands.Register(typeof(SqlCommand), CommandSwitches.ScalarThroughReader | CommandSwitches.SharesBoxes | CommandSwitches.WidensNumbers);
	}
}
