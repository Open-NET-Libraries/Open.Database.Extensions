#nullable enable

namespace Open.Database.Extensions.Tests;

// A return code read on a text command or a text definition: Core runs it and
// returns what the provider reports (here the value the fake sets on the
// return parameter), and does not check the command's type. A provider
// package that is certain can refuse it (the SQL Server package does).
// What stays refused: reading the return code twice, and a model for it.
[ExcludeFromCodeCoverage]
public static class ReturnOnTextTests
{
	static CancellationToken Token
		=> TestContext.Current.CancellationToken;

	public sealed record Row(int Id);

	public sealed record OnlyReturn(int ReturnValue);

	public sealed record Touched(int Count, int ReturnValue);

	static CaptureConnection Connection()
		=> new(("", 7));

	// ---- a text definition ----

	[Fact]
	public static async Task ExecuteReturnAsync_OnATextDefinition_RunsAndReturnsTheCode()
	{
		var c = Connection();

		int code = await DbNonQuery.Text("select 1")
			.Using(c)
			.ExecuteReturnAsync<int>(Token);

		Assert.Equal(7, code);
		Assert.Equal(1, c.Executed);
	}

	[Fact]
	public static void AReturnValueMember_OnATextDefinition_IsDeclared()
		=> Assert.NotNull(DbNonQuery.Text("select 1").Output<OnlyReturn>());

	[Fact]
	public static async Task AReturnValueMember_OnATextDefinition_ReadsTheCode()
	{
		var c = Connection();

		OnlyReturn model = await DbNonQuery.Text("select 1")
			.Output<OnlyReturn>()
			.Using(c)
			.ExecuteOutputAsync(Token);

		Assert.Equal(7, model.ReturnValue);
		Assert.Equal(1, c.Executed);
	}

	[Fact]
	public static async Task CaptureReturn_OnATextDefinition_FillsTheCapture()
	{
		var c = Connection();
		var write = DbNonQuery.Text("select 1")
			.Using(c)
			.CaptureReturn(out DbCapture<int> onWrite);
		var query = DbQuery.Text("select 1")
			.Map<Row>()
			.Using(c)
			.CaptureReturn(out DbCapture<int> onQuery);

		await write.ExecuteNonQueryAsync(Token);
		await query.ToListAsync(Token);

		Assert.Equal(7, await onWrite);
		Assert.Equal(7, await onQuery);
		Assert.Equal(2, c.Executed);
	}

	[Fact]
	public static async Task AModelWithAReturnValue_CapturedOnATextDefinition_FillsTheCapture()
	{
		var c = Connection();
		var write = DbNonQuery.Text("select 1")
			.Using(c)
			.CaptureOutput(out DbCapture<OnlyReturn> model);

		await write.ExecuteNonQueryAsync(Token);

		Assert.Equal(7, (await model).ReturnValue);
	}

	// ---- a text command ----

	[Fact]
	public static async Task AModelWithAReturnValue_OnATextCommand_ReadsTheCode()
	{
		var c = Connection();

		OnlyReturn model = await c.Command("select 1")
			.ExecuteOutputAsync<OnlyReturn>(Token);

		Assert.Equal(7, model.ReturnValue);
		Assert.Equal(1, c.Executed);
	}

	[Fact]
	public static async Task CaptureReturn_OnATextCommand_FillsTheCapture()
	{
		var c = Connection();
		var command = c.Command("select 1")
			.CaptureReturn(out DbCapture<int> code);

		await command.ExecuteNonQueryAsync(Token);

		Assert.Equal(7, await code);
		Assert.Equal(1, c.Executed);
	}

	[Fact]
	public static async Task CaptureReturn_OnAMappedQueryOfATextCommand_FillsTheCapture()
	{
		var c = Connection();
		MappedQuery<Row> query = c.Command("select 1")
			.Map<Row>()
			.CaptureReturn(out DbCapture<int> code);

		await query.ToListAsync(Token);

		Assert.Equal(7, await code);
		Assert.Equal(1, c.Executed);
	}

	[Fact]
	public static async Task AModelWithAReturnValue_CapturedOnATextCommand_FillsTheCapture()
	{
		var c = Connection();
		var command = c.Command("select 1")
			.CaptureOutput(out DbCapture<OnlyReturn> model);

		await command.ExecuteNonQueryAsync(Token);

		Assert.Equal(7, (await model).ReturnValue);
	}

	[Fact]
	public static async Task AnOutputAndAReturnValue_CapturedOnATextQuery_FillBoth()
	{
		var c = new CaptureConnection(("Count", 1), ("", 7));
		MappedQuery<Row> query = c.Command("select 1")
			.Map<Row>()
			.CaptureOutput(out DbCapture<Touched> touched);

		await query.ToListAsync(Token);

		Assert.Equal(new Touched(1, 7), await touched);
		Assert.Equal(1, c.Executed);
	}

	// ---- unchanged: these ran on text before ----

	[Fact]
	public static async Task ExecuteReturnAsync_OnATextCommand_ReturnsTheCode()
	{
		var c = Connection();

		Assert.Equal(7, await c.Command("select 1").ExecuteReturnAsync<int>(Token));
		Assert.Equal(7, await c.Command("select 1").ExecuteReturnAsync(Token));
		Assert.Equal(2, c.Executed);
	}

	[Fact]
	public static void ExecuteReturn_OnATextCommand_ReturnsTheCode()
	{
		var c = Connection();

		Assert.Equal(7, c.Command("select 1").ExecuteReturn<int>());
		Assert.Equal(7, c.Command("select 1").ExecuteReturn());
		Assert.Equal(2, c.Executed);
	}

	// ---- unchanged: still refused ----

	[Fact]
	public static async Task ACaptureOfTheReturnCode_BesideExecuteReturnAsync_IsRefused()
	{
		var c = Connection();
		var command = c.Command("select 1")
			.CaptureReturn(out DbCapture<int> code);

		await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await command.ExecuteReturnAsync<int>(Token));

		await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await code);
		Assert.Equal(0, c.Executed);
	}

	[Fact]
	public static async Task ACaptureOfTheReturnCode_BesideExecuteReturnAsync_OnADefinition_IsRefused()
	{
		var c = Connection();
		var call = DbNonQuery.Text("select 1")
			.Using(c)
			.CaptureReturn(out DbCapture<int> code);

		await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await call.ExecuteReturnAsync<int>(Token));

		await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await code);
		Assert.Equal(0, c.Executed);
	}

#pragma warning disable CA2012 // The call throws before it returns a ValueTask.
	[Fact]
	public static void AModelAsTheReturnCode_IsRefusedAtTheCall()
	{
		var c = Connection();

		Assert.Throws<InvalidOperationException>(
			() => c.Command("select 1").ExecuteReturnAsync<Row>(Token));
		Assert.Throws<InvalidOperationException>(
			() => DbNonQuery.Text("select 1")
				.Using(c)
				.ExecuteReturnAsync<Row>(Token));
		Assert.Equal(0, c.Executed);
	}
#pragma warning restore CA2012

	// A text marker that a ReturnValue member's name also matches is
	// ambiguous: the member reads one or the other.
	[Fact]
	public static async Task AReturnValueMember_BesideATextMarkerOfThatName_IsRefused()
	{
		var c = Connection();

		await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await c.Command("exec dbo.Touch @ReturnValue output")
				.ExecuteOutputAsync<OnlyReturn>(Token));
		Assert.Equal(0, c.Executed);
	}
}
