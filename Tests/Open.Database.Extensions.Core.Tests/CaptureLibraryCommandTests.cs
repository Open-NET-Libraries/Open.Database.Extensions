extern alias mssql;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The library's own SQL Server command is decided without a lookup, as the
// base commands are: the exact type test is in its assembly.
[ExcludeFromCodeCoverage]
public static class CaptureLibraryCommandTests
{
	public sealed record Row(int Id);

	// A query capture checks the command's type at the call, so nothing is
	// opened or run.
	[Fact]
	public static void TheSqlCommand_NeedsNoLookup_ForACapture()
	{
		using var connection = new Microsoft.Data.SqlClient.SqlConnection();
		_ = new mssql::Open.Database.Extensions.ExpressiveSqlCommand(
				connection,
				CommandType.StoredProcedure,
				"p")
			.Map<Row>()
			.CaptureOutput(out DbCapture<int> _, "total");

		Assert.Equal(
			0,
			ReaderReplacement.LookupCount(
				typeof(mssql::Open.Database.Extensions.ExpressiveSqlCommand)));
	}
}
