extern alias mssql;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The library's own SQL Server commands are decided without a lookup, as the
// base commands are: the exact type test is in each assembly.
[ExcludeFromCodeCoverage]
public static class CaptureLibraryCommandTests
{
	public sealed record Row(int Id);

	// A query capture checks the command's type at the call, so nothing is
	// opened or run.
	[Fact]
	public static void TheSqlCommands_NeedNoLookup_ForACapture()
	{
#pragma warning disable CS0618 // System.Data.SqlClient is obsolete; it is one of the two packages under test
		using var legacy = new System.Data.SqlClient.SqlConnection();
		_ = new ExpressiveSqlCommand(legacy, CommandType.StoredProcedure, "p")
			.Map<Row>()
			.CaptureOutput(out DbCapture<int> _, "total");
		using var connection = new Microsoft.Data.SqlClient.SqlConnection();
		_ = new mssql::Open.Database.Extensions.ExpressiveSqlCommand(
				connection,
				CommandType.StoredProcedure,
				"p")
			.Map<Row>()
			.CaptureOutput(out DbCapture<int> _, "total");

		Assert.Equal(
			0,
			ReaderReplacement.LookupCount(typeof(ExpressiveSqlCommand)));
#pragma warning restore CS0618
		Assert.Equal(
			0,
			ReaderReplacement.LookupCount(
				typeof(mssql::Open.Database.Extensions.ExpressiveSqlCommand)));
	}
}
