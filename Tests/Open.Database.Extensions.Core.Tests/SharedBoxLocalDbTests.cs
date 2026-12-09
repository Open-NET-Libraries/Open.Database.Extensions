using Microsoft.Data.SqlClient;

#nullable enable

namespace Open.Database.Extensions.Tests;

// SqlClient never writes into the box it is given as a parameter's value: a shared box stays what it was after
// a call with Output and InputOutput parameters, for every shared value. This project references the MSSqlClient
// package, so SqlCommand is registered and these calls are given the shared boxes themselves.
// Skipped without LocalDB (see LocalDbFixture).
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class SharedBoxLocalDbTests
{
	static CancellationToken Token
		=> TestContext.Current.CancellationToken;

	[Fact]
	public static async Task EverySharedBox_IsUnchanged_AfterOutputAndInputOutputCalls()
	{
		LocalDbFixture.SkipUnlessAvailable();
		Assert.True(ProviderCommands.Has(typeof(SqlCommand), CommandSwitches.SharesBoxes));
		using LocalDbFixture.Scratch procedure = LocalDbFixture.CreateProcedureWithBody(
			"@flag bit output, @n int output, @sawFlag bit output, @sawN int output",
			"set nocount on; set @sawFlag = @flag; set @sawN = @n;"
			+ " set @flag = case when @flag = 1 then 0 else 1 end; set @n = isnull(@n, 0) + 1000;",
			"ode_box");
		await using SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);
		DbNonQuery write = DbNonQuery.Procedure("dbo." + procedure.Name);

		// Every shared int, with both bools: the input comes back as an InputOutput value, and the saw values as Output ones.
		for (int n = -1; n <= 255; n++)
		{
			foreach (bool flag in new[] { true, false })
			{
				await write
					.Using(connection)
					.AddParam("flag", flag)
					.AddParam("n", n)
					.CaptureOutput(out DbCapture<bool> flagBack, "flag")
					.CaptureOutput(out DbCapture<int> nBack, "n")
					.CaptureOutput(out DbCapture<bool> sawFlag, "sawFlag")
					.CaptureOutput(out DbCapture<int> sawN, "sawN")
					.ExecuteNonQueryAsync(Token);

				Assert.Equal(flag, await sawFlag);
				Assert.Equal(n, await sawN);
				Assert.Equal(!flag, await flagBack);
				Assert.Equal(n + 1000, await nBack);
			}
		}

		// After all of it, every box still holds its own value.
		Assert.Equal(true, SharedBoxes.Of(true));
		Assert.Equal(false, SharedBoxes.Of(false));
		for (int n = -1; n <= 255; n++)
			Assert.Equal(n, SharedBoxes.Of(n));
	}
}
