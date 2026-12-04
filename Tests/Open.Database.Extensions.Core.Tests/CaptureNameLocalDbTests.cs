using Microsoft.Data.SqlClient;

#nullable enable

namespace Open.Database.Extensions.Tests;

// The name of a capture against SQL Server: the tiers of AddParam's names,
// what happens when the variable is named after an input parameter (SQL
// Server's own refusal, by number: it is localised), and the source named in
// the messages. Skipped without LocalDB (see LocalDbFixture).
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class CaptureNameLocalDbTests
{
	static CancellationToken Token => TestContext.Current.CancellationToken;

	public sealed record IdOnly(int Id);

	public sealed record PostId(int Value);

	public sealed record Row(int Id);

	static LocalDbFixture.Scratch Procedure(string parameters, string body)
		=> LocalDbFixture.CreateProcedureWithBody(
			parameters,
			"set nocount on; " + body,
			"ode_nm");

	static async Task<SqlConnection> OpenAsync()
	{
		SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);
		return connection;
	}

	// ---- the tiers ----

	[Fact]
	public static async Task AVariableNamedInCamelCase_FindsTheSnakeCaseParameter()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total_count int output",
			"set @total_count = 12;");
		await using SqlConnection connection = await OpenAsync();

		await connection.StoredProcedure("dbo." + procedure.Name)
			.CaptureOutput(out DbCapture<int> totalCount)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(12, await totalCount);
	}

	[Fact]
	public static async Task AnExactName_WinsOverATierMatch()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total_count int = null output, @totalcount int = null output",
			"set @total_count = 1; set @totalcount = 2;");
		await using SqlConnection connection = await OpenAsync();

		await connection.StoredProcedure("dbo." + procedure.Name)
			.CaptureOutput(out DbCapture<int> total_count)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(1, await total_count);
	}

	[Fact]
	public static async Task AFieldPrefix_IsTriedAfterTheNameAsWritten()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total int output",
			"set @total = 31;");
		await using SqlConnection connection = await OpenAsync();
#pragma warning disable IDE0018, IDE0059 // An existing local is the case under test.
		DbCapture<int> m_total;
#pragma warning restore IDE0018, IDE0059

		await connection.StoredProcedure("dbo." + procedure.Name)
			.CaptureOutput(out m_total)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(31, await m_total);
	}

	[Fact]
	public static async Task TwoCapturesThatResolveToOneParameter_FailTheRunWithACaptureFix()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total_count int output",
			"set @total_count = 12;");
		await using SqlConnection connection = await OpenAsync();

		DbCapture<int> total_count = default;
		DbCapture<int> totalCount = default;
		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await connection.StoredProcedure("dbo." + procedure.Name)
				.CaptureOutput(out total_count)
				.CaptureOutput(out totalCount)
				.ExecuteNonQueryAsync(Token));

		Assert.Contains("both resolve to the output parameter", ex.Message);
		Assert.Contains("two captures would read one value", ex.Message);
		Assert.Contains("CaptureOutput(out DbCapture<int> x, \"name\")", ex.Message);
		Assert.DoesNotContain("[Column", ex.Message);
	}

	[Fact]
	public static async Task AModelCapturedWithAName_SaysTheNameWasNotUsed_AndGivesBothFixes()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@post_id int output",
			"set @post_id = 4;");
		await using SqlConnection connection = await OpenAsync();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await connection.StoredProcedure("dbo." + procedure.Name)
				.CaptureOutput(out DbCapture<PostId> id, "post_id")
				.ExecuteNonQueryAsync(Token));

		Assert.Contains("The name 'post_id' was not used", ex.Message);
		Assert.Contains("a model is read by its members", ex.Message);
		Assert.Contains("CaptureOutput(out DbCapture<int> x, \"post_id\")", ex.Message);
		Assert.Contains("[Column(\"name\")]", ex.Message);
	}

	// ---- a variable named after an input parameter ----

	[Fact]
	public static async Task AModelMember_NamedAfterAnInput_BecomesInputOutput_AndIsRefusedBeforeTheRun()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@id int, @p_id int output",
			"set @p_id = @id + 1;");
		await using SqlConnection connection = await OpenAsync();
		const int id = 5;

		// The procedure's metadata reports @id as mode IN: refused before the run.
		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await connection.StoredProcedure("dbo." + procedure.Name)
				.AddParam(id)
				.ExecuteOutputAsync<IdOnly>(Token));

		Assert.Contains("IdOnly.Id reads '@id'", ex.Message);
		Assert.Contains("an input parameter (mode IN)", ex.Message);
	}

	[Fact]
	public static async Task ACapture_NamedAfterAnInput_IsSentAsOutput_AndIsRefusedBeforeTheRun()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@id int, @p_id int output",
			"set @p_id = @id + 1;");
		await using SqlConnection connection = await OpenAsync();
		DbCapture<int> capture;

		// The procedure's metadata reports @id as mode IN: refused before the run.
		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await connection.StoredProcedure("dbo." + procedure.Name)
				.CaptureOutput(out DbCapture<int> id)
				.ExecuteNonQueryAsync(Token));

		Assert.Contains("CaptureOutput(out DbCapture<Int32> id) reads '@id'", ex.Message);
		Assert.Contains("an input parameter (mode IN)", ex.Message);
		capture = default;
		Assert.Equal(default, capture);
	}

	[Fact]
	public static async Task OnATextCommand_AModelMemberAndACapture_TakeTheEarlierTier_AndSqlServerFails137()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = await OpenAsync();

		var member = await Assert.ThrowsAsync<SqlException>(
			async () => await connection
				.Command("select @p_id = @id + 1")
				.AddParam("id", 5)
				.ExecuteOutputAsync<IdOnly>(Token));
		var capture = await Assert.ThrowsAsync<SqlException>(
			async () => await connection
				.Command("select @p_id = @id + 1")
				.AddParam("id", 5)
				.CaptureOutput(out DbCapture<int> id)
				.ExecuteNonQueryAsync(Token));
		var without = await Assert.ThrowsAsync<SqlException>(
			async () => await connection
				.Command("select @p_id = @id + 1")
				.ExecuteOutputAsync<IdOnly>(Token));

		Assert.Equal(137, member.Number);
		Assert.Equal(137, capture.Number);
		Assert.Equal(137, without.Number);
	}

	[Fact]
	public static async Task TheControls_NamedAndPlain_GiveTheirValues()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = await OpenAsync();

		int named = await connection
			.Command("select @p_id = @id + 1")
			.AddParam("id", 5)
			.ExecuteOutputAsync<int>("p_id", Token);
		IdOnly model = await connection
			.Command("select @p_id = 7")
			.ExecuteOutputAsync<IdOnly>(Token);

		Assert.Equal(6, named);
		Assert.Equal(7, model.Id);
	}

	// ---- where the message says the name came from ----

	[Fact]
	public static async Task ACaptureThatMatchesNoMarker_SaysTheCommandText_NotProcedure()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = await OpenAsync();

		var onCommand = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await connection
				.Command("select @a = 1")
				.CaptureOutput(out DbCapture<int> nothing)
				.ExecuteNonQueryAsync(Token));
		var onDefinition = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await DbQuery.Text("select @a = 1")
				.Map<Row>()
				.Using(connection)
				.CaptureOutput(out DbCapture<int> nothing)
				.ToListAsync(Token));

		Assert.Contains(OutputBinding.TextCommandName, onCommand.Message);
		Assert.Contains("of " + OutputBinding.TextCommandName, onCommand.Message);
		Assert.Contains(OutputBinding.TextCommandName, onDefinition.Message);
		Assert.Contains("of " + OutputBinding.TextCommandName, onDefinition.Message);
	}

	[Fact]
	public static async Task ACaptureThatMatchesNoParameter_NamesTheProcedure_AndTheNameLastFix()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@a int output",
			"set @a = 1;");
		await using SqlConnection connection = await OpenAsync();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await connection.StoredProcedure("dbo." + procedure.Name)
				.CaptureOutput(out DbCapture<int> nothing)
				.ExecuteNonQueryAsync(Token));

		Assert.Contains("dbo." + procedure.Name, ex.Message);
		Assert.Contains("CaptureOutput(out DbCapture<T> x, name)", ex.Message);
	}
}
