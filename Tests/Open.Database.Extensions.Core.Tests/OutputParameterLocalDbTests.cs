using Microsoft.Data.SqlClient;
using System.ComponentModel.DataAnnotations.Schema;

#nullable enable

namespace Open.Database.Extensions.Tests;

// ExecuteOutputAsync<TOut>() and its named form against SQL Server: one test per fact the design rests on (sizes, decimal scale,
// datetime2, NULLs, the lost default, the return code, names known and forgotten, a text's markers, a later statement's error).
// Skipped without LocalDB (see LocalDbFixture).
[ExcludeFromCodeCoverage]
[Collection("LocalDB DDL")]
public static class OutputParameterLocalDbTests
{
	static CancellationToken Token => TestContext.Current.CancellationToken;

	public sealed record PostTexts(string Title, string Body, byte[] Thumbnail);

	public sealed record PostTitle(string Title);

	public sealed record OrderTotals(
		[property: Column(TypeName = "decimal(10,2)")] decimal Total,
		[property: Column(TypeName = "decimal(10,2)")] decimal Echo);

	public sealed record PostTimes(DateTime CreatedUtc, DateTime First);

	public sealed record PostCounts(int? A, int? B);

	public sealed record StrictCounts(int A, int? B);

	public sealed record PostViews(int? Views);

	public sealed record Touched(int Count, int ReturnValue);

	public sealed record ReturnOnly(int ReturnValue);

	public sealed record Declared([property: Column("return_value")] int Value);

	public sealed record NewPostId(int PostId);

	public sealed record Cursor(long Position);

	public sealed record Twice(int Total, [property: Column("total")] int Sum);

	public sealed record Missing(int Absent);

	public sealed record Elsewhere([property: Column("@sum")] int Total);

	public sealed record Counted(int PostCount);

	static LocalDbFixture.Scratch Procedure(string parameters, string body)
		=> LocalDbFixture.CreateProcedureWithBody(parameters, "set nocount on; " + body, "ode_out");

	static async Task<SqlConnection> OpenAsync()
	{
		SqlConnection connection = LocalDbFixture.Create();
		await connection.OpenAsync(Token);
		return connection;
	}

	// Size -1 returns each declared size whole (a size inferred from a value cuts silently, P4).
	[Fact]
	public static async Task StringsAndBinary_ComeBackWhole()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@title nvarchar(50) output, @body varchar(max) output, @thumbnail varbinary(8) output",
			"set @title = replicate(N'x', 60); set @body = replicate(convert(varchar(max), 'y'), 9000); set @thumbnail = 0x0102030405060708090A;");
		await using SqlConnection connection = await OpenAsync();

		PostTexts texts = await connection
			.StoredProcedure("dbo." + procedure.Name)
			.ExecuteOutputAsync<PostTexts>(Token);

		Assert.Equal(50, texts.Title.Length);
		Assert.Equal(9000, texts.Body.Length);
		Assert.Equal(8, texts.Thumbnail.Length);
	}

	[Fact]
	public static async Task AnInputOutputString_IsNotCutToTheValueSent()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@title nvarchar(50) output",
			"set @title = @title + replicate(N'z', 20);");
		await using SqlConnection connection = await OpenAsync();

		PostTitle title = await connection
			.StoredProcedure("dbo." + procedure.Name)
			.AddParam("title", "abc")
			.ExecuteOutputAsync<PostTitle>(Token);

		Assert.Equal(23, title.Title.Length);
	}

	// The declared precision and scale are sent (without them the value rounds to a whole number, P5), and the scale also rounds
	// a value sent in (P14b): 1.239 arrives as 1.24.
	[Fact]
	public static async Task ADecimal_TakesItsTypeName_OutputAndInputOutput()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@total decimal(10,2) output, @echo decimal(10,2) output",
			"set @total = 1234.56;");
		await using SqlConnection connection = await OpenAsync();

		OrderTotals totals = await connection
			.StoredProcedure("dbo." + procedure.Name)
			.AddParam("echo", 1.239m)
			.ExecuteOutputAsync<OrderTotals>(Token);

		Assert.Equal(1234.56m, totals.Total);
		Assert.Equal(1.24m, totals.Echo);
	}

	// DbType.DateTime would cut to three decimals and fail before 1753 (P14a): DateTime is sent as DateTime2.
	[Fact]
	public static async Task ADateTime_IsExact_InADatetime2_IncludingYearOne()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@created_utc datetime2(7) output, @first datetime2(7) output",
			"set @created_utc = '2026-12-01T12:34:56.1234567'; set @first = '0001-01-01T00:00:00.0000001';");
		await using SqlConnection connection = await OpenAsync();

		PostTimes times = await connection
			.StoredProcedure("dbo." + procedure.Name)
			.ExecuteOutputAsync<PostTimes>(Token);

		Assert.Equal(new DateTime(2026, 12, 1, 12, 34, 56).AddTicks(1234567), times.CreatedUtc);
		Assert.Equal(new DateTime(1, 1, 1).AddTicks(1), times.First);
	}

	[Fact]
	public static async Task Null_IsNullInANullableMember_AndAnErrorInANonNullableOne()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@a int output, @b int output", "set @a = null;");
		await using SqlConnection connection = await OpenAsync();

		Assert.Equal(new PostCounts(null, null), await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<PostCounts>(Token));
		await Assert.ThrowsAsync<ValueMappingException>(async () => await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<StrictCounts>(Token));
	}

	// An Output parameter sends NULL in, so the procedure's default is not used (P8): documented.
	[Fact]
	public static async Task AnOutput_LosesTheProceduresDefault()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@views int = 10 output", "set @views = @views + 1;");
		await using SqlConnection connection = await OpenAsync();

		Assert.Null((await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<PostViews>(Token)).Views);
	}

	[Fact]
	public static async Task AReturnValueMember_ReadsTheReturnCode()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@count int output", "set @count = 4; return 3;");
		await using SqlConnection connection = await OpenAsync();

		Assert.Equal(new Touched(4, 3), await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<Touched>(Token));
	}

	// When the names are known, a declared parameter that a ReturnValue member would also match throws: no silent hijack.
	[Fact]
	public static async Task ADeclaredReturnValue_AndAReturnValueMember_Throw_AndColumnReadsTheParameter()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@return_value int output", "set @return_value = 9; return 3;");
		await using SqlConnection connection = await OpenAsync();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<ReturnOnly>(Token));
		Assert.Contains("ReturnOnly.ReturnValue reads the return code, but dbo.", ex.Message);
		Assert.Contains("[Column(\"@return_value\")]", ex.Message);
		Assert.Equal(9, (await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<Declared>(Token)).Value);
	}

	// A later statement's error: SqlClient reports it through the execute call itself (ExecuteNonQuery reads the whole response),
	// so the call throws the provider's error rather than the not-delivered one (which the fake-provider test covers).
	[Fact]
	public static async Task ALaterStatementsError_IsTheProvidersError()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@views int output", "set @views = 7; select convert(int, 'x');");
		await using SqlConnection connection = await OpenAsync();

		var ex = await Assert.ThrowsAsync<SqlException>(async () => await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<PostViews>(Token));
		Assert.Equal(245, ex.Number);
	}

	// An output member on an input parameter (mode IN) throws before the run (the procedure's mode is known), and the kept names are
	// forgotten: after the procedure is changed the next call reads them again and finds the renamed parameter. The provider's own
	// error (8162) for unknown metadata is in OutputMetadataLocalDbTests.
	[Fact]
	public static async Task AnOutputOnAnInputParameter_ThrowsBeforeTheRun_AndTheNamesAreForgotten()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@post_id int", "select 1;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure(name).ExecuteOutputAsync<NewPostId>(Token));
		Assert.Contains("NewPostId.PostId reads '@post_id' of dbo.", ex.Message);
		Assert.Contains("an input parameter (mode IN)", ex.Message);
		Assert.Contains("Declare the parameter OUTPUT in the procedure, or remove the member", ex.Message);

		LocalDbFixture.Execute($"alter procedure dbo.[{procedure.Name}] @p_post_id int output as set @p_post_id = 5");
		Assert.Equal(5, (await connection.StoredProcedure(name).ExecuteOutputAsync<NewPostId>(Token)).PostId);
	}

	// A text command's @name OUTPUT marker works (P14f).
	[Fact]
	public static async Task ATextCommand_ReadsAnOutputMarker()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@post_id int, @views int output", "set @views = @post_id + 1;");
		await using SqlConnection connection = await OpenAsync();
		const int postId = 5;

		PostViews views = await connection
			.Command($"exec dbo.[{procedure.Name}] @post_id, @views output")
			.AddParam(postId)
			.ExecuteOutputAsync<PostViews>(Token);

		Assert.Equal(6, views.Views);
	}

	[Fact]
	public static async Task AnInputOutput_ReadsBackTheValueTheProcedureSet()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@position bigint output", "set @position = @position + 10;");
		await using SqlConnection connection = await OpenAsync();
		const long position = 5;

		Assert.Equal(15, (await connection.StoredProcedure("dbo." + procedure.Name).AddParam("@position", 5L).ExecuteOutputAsync<Cursor>(Token)).Position);
		Assert.Equal(15, (await connection.StoredProcedure("dbo." + procedure.Name).AddParam(position).ExecuteOutputAsync<Cursor>(Token)).Position);
		Assert.Equal(15, await connection.StoredProcedure("dbo." + procedure.Name).AddParam("position", 5L).ExecuteOutputAsync<long>("position", Token));
	}

	[Fact]
	public static async Task WhenTheNamesAreKnown_NoMatchAndTwoMembersOnOneParameter_ThrowBeforeTheRun()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@total int output", "set @total = 1;");
		await using SqlConnection connection = await OpenAsync();

		var none = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<Missing>(Token));
		Assert.Contains("Missing.Absent has no matching parameter on dbo.", none.Message);
		Assert.Contains("it declares: @total", none.Message);
		Assert.Contains("Add a parameter named Absent", none.Message);

		var twice = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<Twice>(Token));
		Assert.Contains("Twice.Total and Twice.Sum both resolve to the output parameter '@total'", twice.Message);

		var column = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<Elsewhere>(Token));
		Assert.Contains("Elsewhere.Total names its parameter '@sum' with [Column], but dbo.", column.Message);
		Assert.Contains("Change the [Column] name to one it declares", column.Message);

		using LocalDbFixture.Scratch two = Procedure("@post_count int output, @postcount_ int output", "set @post_count = 1;");
		var ambiguous = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure("dbo." + two.Name).ExecuteOutputAsync<Counted>(Token));
		Assert.Contains("Counted.PostCount matches both", ambiguous.Message);
		Assert.Contains("Name its parameter exactly with [Column(\"name\")] on Counted.PostCount", ambiguous.Message);
	}

	// The named form finds its parameter the way AddParam does (the four tiers, exact first); "ReturnValue" names a declared parameter.
	[Fact]
	public static async Task TheNamedForm_MatchesThroughTheTiers()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@post_id int = null output, @ReturnValue int = null output",
			"set @post_id = 7; set @ReturnValue = 9; return 3;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		Assert.Equal(7, await connection.StoredProcedure(name).ExecuteOutputAsync<int>("@post_id", Token));
		Assert.Equal(7, await connection.StoredProcedure(name).ExecuteOutputAsync<int>("POST_ID", Token));
		Assert.Equal(9, await connection.StoredProcedure(name).ExecuteOutputAsync<int>("ReturnValue", Token));
		Assert.Equal(7, await connection.StoredProcedure(name).ExecuteOutputAsync<int>("PostId", Token));
		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure(name).ExecuteOutputAsync<int>("Posts", Token));
		Assert.Contains("The output parameter 'Posts' is not a parameter of dbo.", ex.Message);
		Assert.Contains("Pass one of those names to ExecuteOutputAsync<T>(name)", ex.Message);
	}

	[Fact]
	public static async Task TheNamedForm_FindsACamelCaseName_ByTheUnderscoreTier()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@total_count int output", "set @total_count = 12;");
		await using SqlConnection connection = await OpenAsync();

		Assert.Equal(12, await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<int>("totalCount", Token));
	}

	[Fact]
	public static async Task TheNamedForm_PrefersTheExactName_OverALowerTier()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@post_id int = null output, @postid int = null output", "set @post_id = 7; set @postid = 8;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		Assert.Equal(8, await connection.StoredProcedure(name).ExecuteOutputAsync<int>("postid", Token));
		Assert.Equal(8, await connection.StoredProcedure(name).ExecuteOutputAsync<int>("POSTID", Token));
		Assert.Equal(7, await connection.StoredProcedure(name).ExecuteOutputAsync<int>("post_id", Token));
	}

	[Fact]
	public static async Task TheNamedForm_ThrowsWhenTwoParametersFitEqually_AndSaysTheFix()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@post_id int output, @postid_ int output", "set @post_id = 7; set @postid_ = 8;");
		await using SqlConnection connection = await OpenAsync();

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<int>("PostId", Token));
		Assert.Contains("matches both", ex.Message);
		Assert.Contains("post_id", ex.Message);
		Assert.Contains("postid_", ex.Message);
		Assert.Contains("Pass the exact parameter name", ex.Message);
		Assert.DoesNotContain("[Column", ex.Message);
	}

	// ---- the owner's matrix: each type as a model member and as a named value; return only; failures ----------------

	public enum PostStatus
	{
		Draft,
		Published = 2,
	}

	public sealed record PostRow(
		int Id,
		string Title,
		[property: Column(TypeName = "decimal(10,2)")] decimal Total,
		DateTime CreatedUtc,
		Guid Key,
		byte[] Thumbnail,
		PostStatus Status,
		int? IdN,
		[property: Column(TypeName = "decimal(10,2)")] decimal? TotalN,
		DateTime? CreatedUtcN,
		Guid? KeyN,
		PostStatus? StatusN);

	public sealed record PostRowNullable(
		int? Id,
		string? Title,
		[property: Column(TypeName = "decimal(10,2)")] decimal? Total,
		DateTime? CreatedUtc,
		Guid? Key,
		byte[]? Thumbnail,
		PostStatus? Status);

	static readonly Guid PostKey = new("6f9619ff-8b86-d011-b42d-00c04fc964ff");

	static readonly DateTime Created = new DateTime(2026, 12, 1, 12, 34, 56).AddTicks(1234567);

	static readonly DateTime YearOne = new DateTime(1, 1, 1).AddTicks(1);

	// Every output has a default (= null), so the named form can read one and leave the rest; @nulls = 1 leaves them all NULL.
	static LocalDbFixture.Scratch EveryType()
		=> Procedure(
			"@nulls bit = 0, @id int = null output, @title nvarchar(100) = null output, @total decimal(10,2) = null output,"
			+ " @created_utc datetime2(7) = null output, @key uniqueidentifier = null output, @thumbnail varbinary(max) = null output,"
			+ " @status int = null output, @id_n int = null output, @total_n decimal(10,2) = null output,"
			+ " @created_utc_n datetime2(7) = null output, @key_n uniqueidentifier = null output, @status_n int = null output",
			"if @nulls = 1 return 0;"
			+ " set @id = 7; set @title = N'Hello'; set @total = 1234.56; set @created_utc = '2026-12-01T12:34:56.1234567';"
			+ " set @key = '6f9619ff-8b86-d011-b42d-00c04fc964ff'; set @thumbnail = 0x010203; set @status = 2;"
			+ " set @id_n = 8; set @total_n = 0.5; set @created_utc_n = '0001-01-01T00:00:00.0000001'; set @key_n = @key; set @status_n = 2;");

	// (1) Outputs only, into a model: int, string, decimal, DateTime, Guid, byte[], an enum, and the nullable form of each value type.
	[Fact]
	public static async Task EachType_AsAModelMember_IsRead()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = EveryType();
		await using SqlConnection connection = await OpenAsync();

		PostRow row = await connection
			.StoredProcedure("dbo." + procedure.Name)
			.ExecuteOutputAsync<PostRow>(Token);

		Assert.Equal((7, "Hello", 1234.56m, Created, PostKey), (row.Id, row.Title, row.Total, row.CreatedUtc, row.Key));
		Assert.Equal([1, 2, 3], row.Thumbnail);
		Assert.Equal(PostStatus.Published, row.Status);
		Assert.Equal((8, 0.5m, YearOne, PostKey, PostStatus.Published), (row.IdN, row.TotalN, row.CreatedUtcN, row.KeyN, row.StatusN));
	}

	// (1) Outputs only, one value by name: each type, and the nullable form of each value type.
	// ExecuteOutputAsync<decimal>(name) throws (see TheDecimalForm_ReadsADecimal_ByItsPrecisionAndScale).
	[Fact]
	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
	public static async Task EachType_AsANamedValue_IsRead_ADecimalByItsPrecisionAndScale()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = EveryType();
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		Assert.Equal(7, await connection.StoredProcedure(name).ExecuteOutputAsync<int>("id", Token));
		Assert.Equal("Hello", await connection.StoredProcedure(name).ExecuteOutputAsync<string>("title", Token));
		Assert.Equal(Created, await connection.StoredProcedure(name).ExecuteOutputAsync<DateTime>("created_utc", Token));
		Assert.Equal(PostKey, await connection.StoredProcedure(name).ExecuteOutputAsync<Guid>("key", Token));
		Assert.Equal([1, 2, 3], await connection.StoredProcedure(name).ExecuteOutputAsync<byte[]>("thumbnail", Token));
		Assert.Equal(PostStatus.Published, await connection.StoredProcedure(name).ExecuteOutputAsync<PostStatus>("status", Token));
		Assert.Equal(8, await connection.StoredProcedure(name).ExecuteOutputAsync<int?>("id_n", Token));
		Assert.Equal(YearOne, await connection.StoredProcedure(name).ExecuteOutputAsync<DateTime?>("created_utc_n", Token));
		Assert.Equal(PostKey, await connection.StoredProcedure(name).ExecuteOutputAsync<Guid?>("key_n", Token));
		Assert.Equal(PostStatus.Published, await connection.StoredProcedure(name).ExecuteOutputAsync<PostStatus?>("status_n", Token));
		Assert.Equal(1234.56m, await connection.StoredProcedure(name).ExecuteOutputAsync<decimal>("total", 10, 2, Token));
		Assert.Equal(0.5m, await connection.StoredProcedure(name).ExecuteOutputDecimalAsync("total_n", 10, 2, Token));

		var ex = Assert.Throws<InvalidOperationException>(() => { _ = connection.StoredProcedure(name).ExecuteOutputAsync<decimal>("total", Token).AsTask(); });
		Assert.Contains("The output parameter 'total' is read as Decimal", ex.Message);
		Assert.Contains("A decimal output needs its precision and scale, or the server rounds it to a whole number. Use ExecuteOutputAsync<decimal>(\"total\", 19, 4) or ExecuteOutputDecimalAsync(\"total\", 19, 4)", ex.Message);
		Assert.Throws<InvalidOperationException>(() => { _ = connection.StoredProcedure(name).ExecuteOutputAsync<decimal?>("total_n", Token).AsTask(); });
	}

	// (5) NULL outputs: each nullable member and named value is null; each non-nullable value type throws ValueMappingException.
	[Fact]
	public static async Task NullOutputs_AreNullWhereNullable_AndAnErrorWhereNot()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = EveryType();
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		PostRowNullable row = await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<PostRowNullable>(Token);
		Assert.Equal(new PostRowNullable(null, null, null, null, null, null, null), row);
		await Assert.ThrowsAsync<ValueMappingException>(async () => await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<PostRow>(Token));

		Assert.Null(await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<int?>("id", Token));
		Assert.Null(await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<string?>("title", Token));
		Assert.Null(await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<DateTime?>("created_utc", Token));
		Assert.Null(await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<Guid?>("key", Token));
		Assert.Null(await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<byte[]?>("thumbnail", Token));
		Assert.Null(await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<PostStatus?>("status", Token));

		await Assert.ThrowsAsync<ValueMappingException>(async () => await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<int>("id", Token));
		await Assert.ThrowsAsync<ValueMappingException>(async () => await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<DateTime>("created_utc", Token));
		await Assert.ThrowsAsync<ValueMappingException>(async () => await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<Guid>("key", Token));
		await Assert.ThrowsAsync<ValueMappingException>(async () => await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<PostStatus>("status", Token));
	}

	// (2) Return only: ExecuteReturnAsync<T> as int, int?, long and an int-based enum, and a model whose one member is ReturnValue.
	[Fact]
	public static async Task ReturnOnly_ReadsTheReturnCode_AsEachType_AndIntoAModel()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@count int = null output", "return 2;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		Assert.Equal(2, await connection.StoredProcedure(name).ExecuteReturnAsync<int>(Token));
		Assert.Equal(2, await connection.StoredProcedure(name).ExecuteReturnAsync<int?>(Token));
		Assert.Equal(2L, await connection.StoredProcedure(name).ExecuteReturnAsync<long>(Token));
		Assert.Equal(PostStatus.Published, await connection.StoredProcedure(name).ExecuteReturnAsync<PostStatus>(Token));
		Assert.Equal(new ReturnOnly(2), await connection.StoredProcedure(name).ExecuteOutputAsync<ReturnOnly>(Token));
	}

	// (5) Not delivered, on a real server: with FireInfoMessageEventOnUserErrors SqlClient does not throw a later statement's error,
	// the batch ends before the outputs are sent, and the call throws instead of reading NULL.
	[Fact]
	public static async Task ALaterStatementsError_ThatTheProviderDoesNotThrow_IsNotDelivered()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@views int output", "set @views = 7; select convert(int, 'x');");
		await using SqlConnection connection = await OpenAsync();
		connection.FireInfoMessageEventOnUserErrors = true;

		var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await connection.StoredProcedure("dbo." + procedure.Name).ExecuteOutputAsync<PostViews>(Token));
		Assert.Contains("PostViews.Views has no value after dbo.", ex.Message);
		Assert.Contains("the output parameter '@views' was not delivered", ex.Message);
	}

	// (5) A conversion failure in .NET: the caller typed the value as a string, the procedure returns text, the member is int.
	[Fact]
	public static async Task AConversionFailure_InDotNet_IsAValueMappingException()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@views nvarchar(10) output", "set @views = N'abc';");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		await Assert.ThrowsAsync<ValueMappingException>(async () => await connection.StoredProcedure(name).AddParam("views", "x", DbType.String).ExecuteOutputAsync<PostViews>(Token));
		await Assert.ThrowsAsync<ValueMappingException>(async () => await connection.StoredProcedure(name).AddParam("views", "x", DbType.String).ExecuteOutputAsync<int>("views", Token));
	}

	// (5) A conversion failure on the server (8114): a string sent to an int parameter.
	[Fact]
	public static async Task AConversionFailure_OnTheServer_IsTheProvidersError()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@views int output", "set @views = @views + 1;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		var ex = await Assert.ThrowsAsync<SqlException>(async () => await connection.StoredProcedure(name).AddParam("views", "abc", DbType.String).ExecuteOutputAsync<PostViews>(Token));
		Assert.Equal(8114, ex.Number);
		ex = await Assert.ThrowsAsync<SqlException>(async () => await connection.StoredProcedure(name).AddParam("views", "abc", DbType.String).ExecuteOutputAsync<int>("views", Token));
		Assert.Equal(8114, ex.Number);
	}

	// (5) Canceled before: nothing runs. Canceled during: the server stops the procedure and the call is canceled.
	[Fact]
	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
	public static async Task Cancel_BeforeAndDuring()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@views int = null output", "waitfor delay '00:00:05'; set @views = 1;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		using var before = new CancellationTokenSource();
		before.Cancel();
		Assert.Throws<OperationCanceledException>(() => { _ = connection.StoredProcedure(name).ExecuteOutputAsync<PostViews>(before.Token).AsTask(); });
		Assert.Throws<OperationCanceledException>(() => { _ = connection.StoredProcedure(name).ExecuteOutputAsync<int?>("views", before.Token).AsTask(); });

		using var during = CancellationTokenSource.CreateLinkedTokenSource(Token);
		during.CancelAfter(300);
		var watch = System.Diagnostics.Stopwatch.StartNew();
		Exception? ex = await Record.ExceptionAsync(async () => await connection.StoredProcedure(name).ExecuteOutputAsync<PostViews>(during.Token));
		Assert.True(watch.Elapsed < TimeSpan.FromSeconds(4), $"Not canceled: {watch.Elapsed}.");

		// SqlClient reports a command canceled while it runs with its own error ("A severe error occurred on the current command"), not an
		// OperationCanceledException; the call stops either way, and nothing is read.
		SqlException cut = Assert.IsType<SqlException>(ex);
		Assert.Equal(0, cut.Number);
		Assert.Contains("A severe error occurred on the current command", cut.Message);
	}

	// The decimal forms (owner Q9): ExecuteOutputAsync<T>(name, precision, scale) and ExecuteOutputDecimalAsync keep 4 places of a
	// decimal(19,4) (bound with int literals); NULL is null in decimal? and an error in decimal; an InputOutput takes a value in and reads
	// the changed one; a precision or scale out of range, a shape on another type, and a decimal without a shape throw before the run.
	[Fact]
	[SuppressMessage("Roslynator", "RCS1021:Use expression-bodied lambda", Justification = SuppressionReasons.DiscardLambda)]
	public static async Task TheDecimalForms_ReadADecimal_ByItsPrecisionAndScale()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@nulls bit = 0, @total decimal(19,4) = null output",
			"if @nulls = 0 set @total = isnull(@total * 2, 12.3456);");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		decimal total = await connection.StoredProcedure(name).ExecuteOutputAsync<decimal>("total", 19, 4, Token);
		Assert.Equal((12.3456m, 4), (total, total.Scale));
		decimal? same = await connection.StoredProcedure(name).ExecuteOutputDecimalAsync("total", 19, 4, Token);
		Assert.Equal((12.3456m, 4), (same!.Value, same.Value.Scale));

		Assert.Null(await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputDecimalAsync("total", 19, 4, Token));
		Assert.Null(await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<decimal?>("total", 19, 4, Token));
		var nullDecimal = await Assert.ThrowsAsync<ValueMappingException>(async () => await connection.StoredProcedure(name).AddParam("nulls", true).ExecuteOutputAsync<decimal>("total", 19, 4, Token));
		Assert.Contains("The decimal output parameter 'total' is NULL, which a decimal cannot hold", nullDecimal.Message);

		Assert.Equal(3.0000m, await connection.StoredProcedure(name).AddParam("total", 1.5m).ExecuteOutputAsync<decimal>("@total", 19, 4, Token));
		Assert.Equal(3.0000m, await connection.StoredProcedure(name).AddParam("total", 1.5m).ExecuteOutputDecimalAsync("@total", 19, 4, Token));

		var range = Assert.Throws<ArgumentOutOfRangeException>(() => { _ = connection.StoredProcedure(name).ExecuteOutputDecimalAsync("total", 4, 19, Token).AsTask(); });
		Assert.Contains("The scale of the decimal output parameter 'total' is 19, more than its precision of 4", range.Message);
		Assert.Throws<ArgumentOutOfRangeException>(() => { _ = connection.StoredProcedure(name).ExecuteOutputAsync<decimal>("total", 0, 0, Token).AsTask(); });
		var other = Assert.Throws<InvalidOperationException>(() => { _ = connection.StoredProcedure(name).ExecuteOutputAsync<int>("total", 19, 4, Token).AsTask(); });
		Assert.Contains("Only a decimal output takes a precision and scale; Int32 needs none", other.Message);
		Assert.Throws<InvalidOperationException>(() => { _ = connection.StoredProcedure(name).ExecuteOutputAsync<DateTime>("total", 19, 4, Token).AsTask(); });

		const string fix = "Use ExecuteOutputAsync<decimal>(\"total\", 19, 4) or ExecuteOutputDecimalAsync(\"total\", 19, 4) with the column's precision and scale.";
		Assert.Contains(fix, Assert.Throws<InvalidOperationException>(() => { _ = connection.StoredProcedure(name).ExecuteOutputAsync<decimal>("total", Token).AsTask(); }).Message);
		Assert.Contains(fix, Assert.Throws<InvalidOperationException>(() => { _ = connection.StoredProcedure(name).ExecuteOutputAsync<decimal?>("total", Token).AsTask(); }).Message);
	}

	public sealed record PostClock(TimeSpan Span, DateTimeOffset At, DateTime Stamp);

	// Time types with no shape set read back exactly, with all 7 fraction digits, as model members and as named values.
	[Fact]
	public static async Task TimeTypes_WithNoShapeSet_ReadBackExactly()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@span time(7) = null output, @at datetimeoffset(7) = null output, @stamp datetime2(7) = null output",
			"set @span = '12:34:56.1234567'; set @at = '2026-12-01T12:34:56.1234567+02:00'; set @stamp = '2026-12-01T12:34:56.1234567';");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;
		TimeSpan span = new TimeSpan(0, 12, 34, 56).Add(TimeSpan.FromTicks(1234567));
		var at = new DateTimeOffset(new DateTime(2026, 12, 1, 12, 34, 56).AddTicks(1234567), TimeSpan.FromHours(2));
		DateTime stamp = new DateTime(2026, 12, 1, 12, 34, 56).AddTicks(1234567);

		PostClock clock = await connection.StoredProcedure(name).ExecuteOutputAsync<PostClock>(Token);
		Assert.Equal(span, clock.Span);
		Assert.Equal((at, at.Offset), (clock.At, clock.At.Offset));
		Assert.Equal(stamp, clock.Stamp);

		Assert.Equal(span, await connection.StoredProcedure(name).ExecuteOutputAsync<TimeSpan>("span", Token));
		DateTimeOffset named = await connection.StoredProcedure(name).ExecuteOutputAsync<DateTimeOffset>("at", Token);
		Assert.Equal((at, at.Offset), (named, named.Offset));
		Assert.Equal(stamp, await connection.StoredProcedure(name).ExecuteOutputAsync<DateTime>("stamp", Token));
	}

	public sealed record PostMisc(long Views, bool Published, double Rating, string Code);

	// long, bool, double, and char(5) into a string (padded to 5), as model members and as named values.
	[Fact]
	public static async Task OtherTypes_ReadBackExactly_AndACharIsPadded()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@views bigint = null output, @published bit = null output, @rating float = null output, @code char(5) = null output",
			"set @views = 9007199254740993; set @published = 1; set @rating = 0.1; set @code = 'ab';");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		Assert.Equal(new PostMisc(9007199254740993L, true, 0.1, "ab   "), await connection.StoredProcedure(name).ExecuteOutputAsync<PostMisc>(Token));
		Assert.Equal(9007199254740993L, await connection.StoredProcedure(name).ExecuteOutputAsync<long>("views", Token));
		Assert.True(await connection.StoredProcedure(name).ExecuteOutputAsync<bool>("published", Token));
		Assert.Equal(0.1, await connection.StoredProcedure(name).ExecuteOutputAsync<double>("rating", Token));
		Assert.Equal("ab   ", await connection.StoredProcedure(name).ExecuteOutputAsync<string>("code", Token));
	}

	public sealed record PostGrade(char Grade);

	// A char member, and ExecuteOutputAsync<char>(name), over a char(1) output.
	[Fact]
	public static async Task ACharOutput_ReadsAsAChar_AsAModelMember_AndByName()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@grade char(1) = null output", "set @grade = 'B';");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		Assert.Equal(new PostGrade('B'), await connection.StoredProcedure(name).ExecuteOutputAsync<PostGrade>(Token));
		Assert.Equal('B', await connection.StoredProcedure(name).ExecuteOutputAsync<char>("grade", Token));
	}

	// A char is one character: from a char(3) holding XYZ a char member and ExecuteOutputAsync<char> read the first, X, with no error; a string reads all three.
	[Fact]
	public static async Task ACharOutput_FromAWiderColumn_IsTheFirstCharacter()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure("@grade char(3) = null output", "set @grade = 'XYZ';");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;

		Assert.Equal(new PostGrade('X'), await connection.StoredProcedure(name).ExecuteOutputAsync<PostGrade>(Token));
		Assert.Equal('X', await connection.StoredProcedure(name).ExecuteOutputAsync<char>("grade", Token));
		Assert.Equal("XYZ", await connection.StoredProcedure(name).ExecuteOutputAsync<string>("grade", Token));
	}

	public sealed record PostLegacyTimes(DateTime Minute);

	// Legacy smalldatetime into DateTime, which is sent as datetime2: exact.
	[Fact]
	public static async Task ALegacySmallDateTime_ReadsBackExactly()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@minute smalldatetime = null output",
			"set @minute = '2026-12-01T12:35:00';");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;
		var minute = new DateTime(2026, 12, 1, 12, 35, 0);

		Assert.Equal(minute, await connection.StoredProcedure(name).ExecuteOutputAsync<DateTime>("minute", Token));
		Assert.Equal(new PostLegacyTimes(minute), await connection.StoredProcedure(name).ExecuteOutputAsync<PostLegacyTimes>(Token));
	}

	// A documented limit, not a goal: outputs are sent as datetime2, so a legacy datetime that stores .997 reads back as .9966667,
	// where a row read of the same stored value gives .997 (docsite: expressive-commands.md). It is revisited if an opt-in is chosen.
	[Fact]
	public static async Task ALegacyDateTime_ReadsBackAsItsDateTime2Value_ADocumentedLimit()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@moment datetime = null output",
			"set @moment = '2026-12-01T12:34:56.997';");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;
		var second = new DateTime(2026, 12, 1, 12, 34, 56);

		Assert.Equal(second.AddTicks(9966667), await connection.StoredProcedure(name).ExecuteOutputAsync<DateTime>("moment", Token));
		DateTime row = await connection
			.Command("select cast('2026-12-01T12:34:56.997' as datetime)")
			.ExecuteScalarAsync<DateTime>(Token);
		Assert.Equal(second.AddMilliseconds(997), row);

		// The remedy: through SqlDateTime, the output is the row's value.
		DateTime output = await connection.StoredProcedure(name).ExecuteOutputAsync<DateTime>("moment", Token);
		Assert.Equal(row, new System.Data.SqlTypes.SqlDateTime(output).Value);
	}

	// What a datetime output reads can be sent back in: an input of type datetime rounds it to the same stored tick.
	[Fact]
	public static async Task ALegacyDateTimeOutput_FedBackAsAnInput_LandsOnTheSameStoredTick()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch read = Procedure(
			"@moment datetime = null output",
			"set @moment = '2026-12-01T12:34:56.997';");
		using LocalDbFixture.Scratch compare = Procedure(
			"@moment datetime, @same bit = null output",
			"set @same = case when @moment = '2026-12-01T12:34:56.997' then 1 else 0 end;");
		await using SqlConnection connection = await OpenAsync();

		DateTime output = await connection.StoredProcedure("dbo." + read.Name).ExecuteOutputAsync<DateTime>("moment", Token);
		bool same = await connection
			.StoredProcedure("dbo." + compare.Name)
			.AddParam("moment", output)
			.ExecuteOutputAsync<bool>("same", Token);

		Assert.True(same);
	}

	public sealed record PostDates(DateOnly Day, TimeOnly Clock3, TimeOnly Clock7, DateOnly? NoDay, TimeOnly? NoClock);

	// DateOnly from date, TimeOnly from time(3) and time(7) (seven fraction digits: TimeOnly holds ticks, so exact), NULL into the
	// nullable forms, each as a model member and as a named value.
	[Fact]
	public static async Task DateOnlyAndTimeOnly_ReadBackExactly()
	{
		LocalDbFixture.SkipUnlessAvailable();
		using LocalDbFixture.Scratch procedure = Procedure(
			"@day date = null output, @clock3 time(3) = null output, @clock7 time(7) = null output, @no_day date = null output, @no_clock time(7) = null output",
			"set @day = '2026-12-01'; set @clock3 = '12:34:56.789'; set @clock7 = '12:34:56.1234567'; set @no_day = null; set @no_clock = null;");
		await using SqlConnection connection = await OpenAsync();
		string name = "dbo." + procedure.Name;
		var day = new DateOnly(2026, 12, 1);
		TimeOnly clock3 = new TimeOnly(12, 34, 56).Add(TimeSpan.FromMilliseconds(789));
		TimeOnly clock7 = new TimeOnly(12, 34, 56).Add(TimeSpan.FromTicks(1234567));

		PostDates model = await connection.StoredProcedure(name).ExecuteOutputAsync<PostDates>(Token);
		Assert.Equal(new PostDates(day, clock3, clock7, null, null), model);
		Assert.Equal(1234567, model.Clock7.Ticks % TimeSpan.TicksPerSecond);

		Assert.Equal(day, await connection.StoredProcedure(name).ExecuteOutputAsync<DateOnly>("day", Token));
		Assert.Equal(clock3, await connection.StoredProcedure(name).ExecuteOutputAsync<TimeOnly>("clock3", Token));
		Assert.Equal(clock7, await connection.StoredProcedure(name).ExecuteOutputAsync<TimeOnly>("clock7", Token));
		Assert.Null(await connection.StoredProcedure(name).ExecuteOutputAsync<DateOnly?>("no_day", Token));
		Assert.Null(await connection.StoredProcedure(name).ExecuteOutputAsync<TimeOnly?>("no_clock", Token));
	}
}
