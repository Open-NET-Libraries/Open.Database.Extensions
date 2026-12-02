using Microsoft.Data.SqlClient;
using System.ComponentModel.DataAnnotations.Schema;

#nullable enable

namespace Open.Database.Extensions.Tests;

// Output<T>() on a DbNonQuery definition: what is checked when it is declared
// (no server), and what a call reads against SQL Server (skipped without
// LocalDB), the same as the command's ExecuteOutputAsync reads.
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class OutputDefinitionTests
{
	static CancellationToken Token => TestContext.Current.CancellationToken;

	public sealed record Created(int PostId, int TotalCount);

	public sealed record Totals(
		[property: Column(TypeName = "decimal(10,2)")] decimal Total);

	public sealed record WithReturn(int ReturnValue, int PostId);

	public sealed record NoMembers;


	public readonly record struct IdOnly(int Id);

	static LocalDbFixture.Scratch Procedure(string parameters, string body)
		=> LocalDbFixture.CreateProcedureWithBody(
			parameters,
			"set nocount on; " + body,
			"ode_def");

	static async Task<SqlConnection> OpenAsync()
	{
		SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);
		return connection;
	}

	static DbNonQuery Proc(LocalDbFixture.Scratch procedure)
		=> DbNonQuery.Procedure("dbo." + procedure.Name);

	// ---- declaration: no server ----

	// Two definitions of one procedure that read different outputs are two
	// calls; the same outputs declared twice are one, with one hash code.
	[Fact]
	public static void TheOutputs_ArePartOfTheEquality()
	{
		var connection = new SqlConnection("Server=nowhere");
		OutputDbNonQuery<int> a = DbNonQuery.Procedure("dbo.P").Output<int>("a");
		OutputDbNonQuery<int> sameAsA = DbNonQuery.Procedure("dbo.P").Output<int>("a");
		OutputDbNonQuery<int> b = DbNonQuery.Procedure("dbo.P").Output<int>("b");
		OutputDbNonQuery<decimal> scale2 = DbNonQuery.Procedure("dbo.P").Output<decimal>("a", 10, 2);
		OutputDbNonQuery<decimal> scale4 = DbNonQuery.Procedure("dbo.P").Output<decimal>("a", 10, 4);
		OutputDbNonQuery<Created> model = DbNonQuery.Procedure("dbo.P").Output<Created>();
		OutputDbNonQuery<Created> sameModel = DbNonQuery.Procedure("dbo.P").Output<Created>();

		Assert.Equal(a.Using(connection), sameAsA.Using(connection));
		Assert.Equal(a.Using(connection).GetHashCode(), sameAsA.Using(connection).GetHashCode());
		Assert.NotEqual(a.Using(connection), b.Using(connection));
		Assert.NotEqual(scale2.Using(connection), scale4.Using(connection));
		Assert.Equal(model.Using(connection), sameModel.Using(connection));
	}

	[Fact]
	public static void AModel_IsCheckedWhenDeclared_NamingTheDefinitionAndTheModel()
	{
		var ex = Assert.Throws<InvalidOperationException>(
			() => DbNonQuery.Procedure("dbo.AddPost").Output<NoMembers>());

		Assert.Contains("Output<NoMembers>()", ex.Message);
		Assert.Contains("the procedure dbo.AddPost", ex.Message);
		Assert.Contains("no member to read an output parameter", ex.Message);
		Assert.NotNull(ex.InnerException);
	}

	[Fact]
	public static void ASingleValue_ForTheModelForm_SaysToUseTheNamedForm()
	{
		var ex = Assert.Throws<InvalidOperationException>(
			() => DbNonQuery.Procedure("dbo.AddPost").Output<int>());

		Assert.Contains("Output<Int32>(name)", ex.Message);
		Assert.DoesNotContain("ExecuteOutputAsync", ex.Message);
	}

	[Fact]
	public static void AModel_ForTheNamedForm_PointsToTheModelForm()
	{
		var ex = Assert.Throws<InvalidOperationException>(
			() => DbNonQuery.Procedure("dbo.AddPost").Output<Created>("id"));

		Assert.Contains("Output<Created>(\"id\")", ex.Message);
		Assert.Contains("dbo.AddPost", ex.Message);
		Assert.Contains("Output<Created>()", ex.Message);
	}

	[Fact]
	public static void ADecimal_WithoutAShape_NamesBothForms()
	{
		var ex = Assert.Throws<InvalidOperationException>(
			() => DbNonQuery.Procedure("dbo.Total").Output<decimal>("total"));

		Assert.Contains("Output<decimal>(\"total\", 19, 4)", ex.Message);
		Assert.Contains("OutputDecimal(\"total\", 19, 4)", ex.Message);
	}

	[Fact]
	public static void AShape_OnANonDecimal_SaysOnlyDecimalTakesOne()
	{
		var ex = Assert.Throws<InvalidOperationException>(
			() => DbNonQuery.Procedure("dbo.Total").Output<int>("total", 19, 4));

		Assert.Contains("Only a decimal output takes a precision and scale", ex.Message);
		Assert.Contains("Output<Int32>(\"total\")", ex.Message);
	}

	[Theory]
	[InlineData(0, 0)]
	[InlineData(39, 2)]
	[InlineData(5, 6)]
	public static void ABadShape_IsRefusedForBothDecimalForms(
		byte precision,
		byte scale)
	{
		DbNonQuery definition = DbNonQuery.Procedure("dbo.Total");

		Assert.Throws<ArgumentOutOfRangeException>(
			() => definition.Output<decimal>("total", precision, scale));
		Assert.Throws<ArgumentOutOfRangeException>(
			() => definition.OutputDecimal("total", precision, scale));
	}

	[Theory]
	[InlineData(null)]
	[InlineData("")]
	[InlineData("  ")]
	[InlineData("@")]
	public static void ANameThatIsNotOne_IsRefusedWithTheFix(string? name)
	{
		Exception ex = Assert.ThrowsAny<ArgumentException>(
			() => DbNonQuery.Procedure("dbo.AddPost").Output<int>(name!));

		Assert.Contains("Output<int>(\"total\")", ex.Message);
	}

	[Fact]
	public static void TheReturnCode_OnATextDefinition_IsRefusedWhenDeclared()
	{
		var ex = Assert.Throws<InvalidOperationException>(
			() => DbNonQuery.Text("select 1").Output<WithReturn>());

		Assert.Contains("WithReturn.ReturnValue", ex.Message);
		Assert.Contains("a text definition has no return code", ex.Message);
		Assert.Contains("DbNonQuery.Procedure(name)", ex.Message);
	}

	[Fact]
	public static void TheReturnCode_OnAProcedureDefinition_IsAccepted()
		=> Assert.NotNull(
			DbNonQuery.Procedure("dbo.AddPost").Output<WithReturn>());

#pragma warning disable CA2012 // The call throws before it returns a ValueTask.
	[Fact]
	public static void ExecuteReturnAsync_OnATextDefinition_ThrowsAtTheCallBeforeAnyConnection()
	{
		var connection = new SqlConnection("Server=nowhere");
		BoundCall<NonQueryKind> call = DbNonQuery.Text("select 1").Using(connection);

		var ex = Assert.Throws<InvalidOperationException>(
			() => call.ExecuteReturnAsync<int>(Token));

		Assert.Contains("a text definition has no return code", ex.Message);
		Assert.Contains("DbNonQuery.Procedure(name)", ex.Message);
		Assert.Equal(System.Data.ConnectionState.Closed, connection.State);
	}

	[Fact]
	public static void ExecuteReturnAsync_WithAModel_ThrowsAtTheCall()
	{
		var connection = new SqlConnection("Server=nowhere");
		BoundCall<NonQueryKind> call = DbNonQuery.Procedure("dbo.P").Using(connection);

		var ex = Assert.Throws<InvalidOperationException>(
			() => call.ExecuteReturnAsync<Created>(Token));

		Assert.Contains("The return code is one integer", ex.Message);
	}
#pragma warning restore CA2012

	[Fact]
	public static void ABadDefinitionInAStaticField_ArrivesAsTheInnerOfATypeInitializationException()
	{
		var wrapper = Assert.Throws<TypeInitializationException>(
			() => _ = BadHolder.Definition);

		var inner = Assert.IsType<InvalidOperationException>(wrapper.InnerException);
		Assert.Contains("Output<NoMembers>()", inner.Message);
		Assert.Contains("the procedure dbo.Broken", inner.Message);
	}

	static class BadHolder
	{
		public static readonly OutputDbNonQuery<NoMembers> Definition
			= DbNonQuery.Procedure("dbo.Broken").Output<NoMembers>();
	}

	[Fact]
	public static void ADefinition_IsImmutable_AndTheNonOutputDefinitionIsUnchanged()
	{
		DbNonQuery plain = DbNonQuery.Procedure("dbo.AddPost");
		_ = plain.Output<Created>();

		Assert.Equal(DbNonQuery.Procedure("dbo.AddPost"), plain);
	}

	// ---- a call against SQL Server ----

	[Fact]
	public static async Task ADefinitionAndACommand_GiveTheSameModel()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@post_id int output, @total_count int output",
			"set @post_id = 7; set @total_count = 42;");
		await using SqlConnection connection = await OpenAsync();

		Created fromDefinition = await Proc(procedure)
			.Output<Created>()
			.Using(connection)
			.ExecuteOutputAsync(Token);
		Created fromCommand = await connection
			.StoredProcedure("dbo." + procedure.Name)
			.ExecuteOutputAsync<Created>(Token);

		Assert.Equal(new Created(7, 42), fromDefinition);
		Assert.Equal(fromCommand, fromDefinition);
	}

	[Fact]
	public static async Task ANamedOutput_FindsTheParameterByTheTierRule_AndAnExactNameWins()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total_count int = null output, @TotalCount int = null output",
			"set @total_count = 1; set @TotalCount = 2;");
		await using SqlConnection connection = await OpenAsync();

		// Exact first: TotalCount is a parameter, so it is not the tier match.
		int exact = await Proc(procedure)
			.Output<int>("TotalCount")
			.Using(connection)
			.ExecuteOutputAsync(Token);
		// A lower tier: ignoring case and underscores finds total_count only
		// when no higher one matches.
		int tier = await Proc(procedure)
			.Output<int>("totalcount")
			.Using(connection)
			.ExecuteOutputAsync(Token);

		Assert.Equal(2, exact);
		// "totalcount" matches @TotalCount ignoring case (tier 2), ahead of
		// @total_count (tier 3).
		Assert.Equal(2, tier);
	}

	[Fact]
	public static async Task ANamedOutput_FindsAParameterAfterAPrefix()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@p_total_count int output",
			"set @p_total_count = 9;");
		await using SqlConnection connection = await OpenAsync();

		int value = await Proc(procedure)
			.Output<int>("totalCount")
			.Using(connection)
			.ExecuteOutputAsync(Token);

		Assert.Equal(9, value);
	}

	[Fact]
	public static async Task ANamedOutput_ThatMatchesTwoParametersAtOneTier_ThrowsWithTheFix()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total_count int = null output, @totalCount_ int = null output",
			"set @total_count = 1; set @totalCount_ = 2;");
		await using SqlConnection connection = await OpenAsync();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await Proc(procedure)
				.Output<int>("TOTAL__COUNT")
				.Using(connection)
				.ExecuteOutputAsync(Token));

		Assert.Contains("matches both", ex.Message);
		Assert.Contains("Pass the exact name of the parameter", ex.Message);
	}

	[Fact]
	public static async Task ANamedOutput_ThatMatchesNothing_NamesTheDefinitionForm()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@post_id int output",
			"set @post_id = 1;");
		await using SqlConnection connection = await OpenAsync();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await Proc(procedure)
				.Output<int>("missing")
				.Using(connection)
				.ExecuteOutputAsync(Token));

		Assert.Contains("is not a parameter of dbo." + procedure.Name, ex.Message);
		Assert.Contains("Output<T>(name)", ex.Message);
	}

	[Fact]
	public static async Task TheDecimalForms_GiveTheScale_AndNullByForm()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total decimal(19,4) = null output, @none decimal(19,4) = null output",
			"set @total = 12.3456; set @none = null;");
		await using SqlConnection connection = await OpenAsync();

		decimal total = await Proc(procedure)
			.Output<decimal>("total", 19, 4)
			.Using(connection)
			.ExecuteOutputAsync(Token);
		decimal? nullable = await Proc(procedure)
			.OutputDecimal("none", 19, 4)
			.Using(connection)
			.ExecuteOutputAsync(Token);
		decimal? asNullable = await Proc(procedure)
			.Output<decimal?>("none", 19, 4)
			.Using(connection)
			.ExecuteOutputAsync(Token);
		var refused = await Assert.ThrowsAsync<ValueMappingException>(
			async () => await Proc(procedure)
				.Output<decimal>("none", 19, 4)
				.Using(connection)
				.ExecuteOutputAsync(Token));

		Assert.Equal(12.3456m, total);
		Assert.Null(nullable);
		Assert.Null(asNullable);
		Assert.Contains("Output<decimal?>", refused.Message);
		Assert.Contains("OutputDecimal(", refused.Message);
	}

	[Fact]
	public static async Task AModelWithADecimalColumnType_ReadsItsScale()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total decimal(10,2) output",
			"set @total = 3.25;");
		await using SqlConnection connection = await OpenAsync();

		Totals totals = await Proc(procedure)
			.Output<Totals>()
			.Using(connection)
			.ExecuteOutputAsync(Token);

		Assert.Equal(3.25m, totals.Total);
	}

	[Fact]
	public static async Task TheReturnCode_OfABoundWrite_IsReadByExecuteReturnAsync()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@id int",
			"return @id + 100;");
		await using SqlConnection connection = await OpenAsync();
		DbNonQuery definition = Proc(procedure);

		int status = await definition
			.Using(connection)
			.AddParam("id", 5)
			.ExecuteReturnAsync<int>(Token);
		int rows = await definition
			.Using(connection)
			.AddParam("id", 5)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(105, status);
		Assert.Equal(-1, rows);
	}

	[Fact]
	public static async Task AModelWithTheReturnCode_ReadsOutputsAndTheCode()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@post_id int output",
			"set @post_id = 4; return 11;");
		await using SqlConnection connection = await OpenAsync();

		WithReturn result = await Proc(procedure)
			.Output<WithReturn>()
			.Using(connection)
			.ExecuteOutputAsync(Token);

		Assert.Equal(new WithReturn(11, 4), result);
	}

	[Fact]
	public static async Task AValueAddedUnderTheOutputsName_MakesItInputOutput()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@counter int output",
			"set @counter = @counter + 1;");
		await using SqlConnection connection = await OpenAsync();

		int next = await Proc(procedure)
			.Output<int>("counter")
			.Using(connection)
			.AddParam("counter", 41)
			.ExecuteOutputAsync(Token);

		Assert.Equal(42, next);
	}

	[Fact]
	public static async Task ATextDefinition_ReadsAMarkerDeclaredOutput()
	{
		LocalDbFixture.SkipUnlessAvailable();
		await using SqlConnection connection = await OpenAsync();

		int value = await DbNonQuery
			.Text("set @result = @seed * 2")
			.Output<int>("result")
			.Using(connection)
			.AddParam("seed", 21)
			.ExecuteOutputAsync(Token);

		Assert.Equal(42, value);
	}

	[Fact]
	public static async Task TypedParams_AndOutput_WorkInEitherOrder()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@id int, @doubled int output",
			"set @doubled = @id * 2;");
		await using SqlConnection connection = await OpenAsync();

		int first = await Proc(procedure)
			.Params<IdOnly>()
			.Output<int>("doubled")
			.Using(connection)
			.AddParams(new IdOnly(4))
			.ExecuteOutputAsync(Token);
		int second = await Proc(procedure)
			.Output<int>("doubled")
			.Params<IdOnly>()
			.Using(connection)
			.AddParams(new IdOnly(5))
			.ExecuteOutputAsync(Token);

		Assert.Equal(8, first);
		Assert.Equal(10, second);
	}

	[Fact]
	public static async Task ReturnValue_InTheNamedForm_NamesADeclaredParameter_NotTheReturnCode()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@ReturnValue int output",
			"set @ReturnValue = 3; return 9;");
		await using SqlConnection connection = await OpenAsync();

		int value = await Proc(procedure)
			.Output<int>("ReturnValue")
			.Using(connection)
			.ExecuteOutputAsync(Token);

		Assert.Equal(3, value);
	}

	[Fact]
	public static async Task AFailedOutputMatch_ForgetsTheNames_SoTheNextCallReadsThemAgain()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@a int = null output",
			"set @a = 1;");
		await using SqlConnection connection = await OpenAsync();
		OutputDbNonQuery<int> definition = Proc(procedure).Output<int>("b");

		await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await definition.Using(connection).ExecuteOutputAsync(Token));

		// The procedure now declares @b; a remembered set would still say @a.
		await using SqlCommand alter = connection.CreateCommand();
		alter.CommandText = "alter procedure dbo." + procedure.Name
			+ " @a int = null output, @b int output as set nocount on; set @a = 1; set @b = 2;";
		await alter.ExecuteNonQueryAsync(Token);

		Assert.Equal(2, await definition.Using(connection).ExecuteOutputAsync(Token));
	}
}
