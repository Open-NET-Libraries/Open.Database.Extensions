namespace Open.Database.Extensions.Unions.Tests;

// OrThrow(noRow) and OrThrow(state, noRow): the caller's exception for no row, on a result and on the task of one (completed and suspended).
[ExcludeFromCodeCoverage]
public static class OrThrowNoRowTests
{
	static readonly InvalidOperationException Boom = new("x");

	const string NeverAssigned
		= "This DbResult was never assigned. Return a value, new None(), or an exception.";

	const string GaveNull
		= "The noRow function returned null. Return the exception to throw for no row.";

	static async Task<int> OrThrow(Mode mode, DbResult<int> input, Func<Exception> noRow)
		=> mode == Mode.Plain
			? input.OrThrow(noRow)
			: await Modes.Of(mode, input).OrThrow(noRow);

	static async Task<int> OrThrow(Mode mode, DbResult<int> input, string state, Func<string, Exception> noRow)
		=> mode == Mode.Plain
			? input.OrThrow(state, noRow)
			: await Modes.Of(mode, input).OrThrow(state, noRow);

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task AValue_IsReturned_AndTheFunctionDoesNotRun(Mode mode)
	{
		int calls = 0;

		Assert.Equal(1, await OrThrow(mode, new DbResult<int>(1), () => { calls++; return Boom; }));
		Assert.Equal(1, await OrThrow(mode, new DbResult<int>(1), "s", _ => { calls++; return Boom; }));
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task NoRow_ThrowsWhatTheFunctionReturns_WithTheState(Mode mode)
	{
		KeyNotFoundException missing = new("missing");
		string? seen = null;
		DbResult<int> none = new(new None());

		Assert.Same(missing, await Assert.ThrowsAsync<KeyNotFoundException>(
			() => OrThrow(mode, none, () => missing)));
		Assert.Same(missing, await Assert.ThrowsAsync<KeyNotFoundException>(
			() => OrThrow(mode, none, "key", s => { seen = s; return missing; })));
		Assert.Equal("key", seen);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task AFailure_AndNeverAssigned_AreThrownAsOrThrowThrowsThem(Mode mode)
	{
		int calls = 0;
		Func<Exception> noRow = Count;

		Exception Count()
		{
			calls++;
			return new KeyNotFoundException();
		}

		Assert.Same(Boom, await Assert.ThrowsAsync<InvalidOperationException>(
			() => OrThrow(mode, new DbResult<int>(Boom), noRow)));
		Assert.Equal(NeverAssigned, (await Assert.ThrowsAsync<InvalidOperationException>(
			() => OrThrow(mode, default, noRow))).Message);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task AFunctionThatReturnsNull_IsSaidSo(Mode mode)
	{
		DbResult<int> none = new(new None());

		Assert.Equal(GaveNull, (await Assert.ThrowsAsync<InvalidOperationException>(
			() => OrThrow(mode, none, () => null!))).Message);
		Assert.Equal(GaveNull, (await Assert.ThrowsAsync<InvalidOperationException>(
			() => OrThrow(mode, none, "s", _ => null!))).Message);
	}

	[Fact]
	public static void AMissingFunction_IsRefusedAtTheCall_OnBothReceivers()
	{
		DbResult<int> result = new(5);
		ValueTask<DbResult<int>> task = new(result);

		Assert.Equal("noRow", Assert.Throws<ArgumentNullException>(() => result.OrThrow((Func<Exception>)null!)).ParamName);
		Assert.Equal("noRow", Assert.Throws<ArgumentNullException>(() => result.OrThrow("s", (Func<string, Exception>)null!)).ParamName);
#pragma warning disable CA2012 // The call throws before it returns a ValueTask.
		Assert.Equal("noRow", Assert.Throws<ArgumentNullException>(() => task.OrThrow((Func<Exception>)null!)).ParamName);
		Assert.Equal("noRow", Assert.Throws<ArgumentNullException>(() => task.OrThrow("s", (Func<string, Exception>)null!)).ParamName);
#pragma warning restore CA2012
	}

	[Theory]
	[InlineData("static int M(DbResult<int> r) => r.OrThrow();")]
	[InlineData("static int M(DbResult<int> r) => r.OrThrow(() => new Exception());")]
	[InlineData("static int M(DbResult<int> r) => r.OrThrow(5, static id => new Exception(id.ToString()));")]
	[InlineData("static ValueTask<int> M(ValueTask<DbResult<int>> t) => t.OrThrow(() => new Exception()).Result > 0 ? t.OrThrow() : t.OrThrow(5, static id => new Exception());")]
	public static void EveryShape_Compiles(string method)
		=> Assert.Empty(ShapeCompileTests.Diagnose(method));
}
