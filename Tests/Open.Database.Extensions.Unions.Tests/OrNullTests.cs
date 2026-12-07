namespace Open.Database.Extensions.Unions.Tests;

// OrNull: a result of a value type as a nullable one, on a result and on the task of one (completed and suspended).
[ExcludeFromCodeCoverage]
public static class OrNullTests
{
	static readonly InvalidOperationException Boom = new("x");

	static async Task<int?> OrNull(Mode mode, DbResult<int> input)
		=> mode == Mode.Plain
			? input.OrNull()
			: await Modes.Of(mode, input).OrNull();

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task AValue_IsItself_AndNoRowIsNull(Mode mode)
	{
		Assert.Equal(5, await OrNull(mode, new DbResult<int>(5)));
		Assert.Equal(0, await OrNull(mode, new DbResult<int>(0)));
		Assert.Null(await OrNull(mode, new DbResult<int>(new None())));
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task AFailure_AndNeverAssigned_AreThrown(Mode mode)
	{
		Assert.Same(Boom, await Assert.ThrowsAsync<InvalidOperationException>(
			() => OrNull(mode, new DbResult<int>(Boom))));
		await Assert.ThrowsAsync<InvalidOperationException>(
			() => OrNull(mode, default));
	}

	[Theory]
	[InlineData("static int? M(DbResult<int> r) => r.OrNull();")]
	[InlineData("static ValueTask<DateTime?> M(ValueTask<DbResult<DateTime>> t) => t.OrNull();")]
	public static void OnAValueType_ItCompiles(string method)
		=> Assert.Empty(ShapeCompileTests.Diagnose(method));

	// A reference type and a type that is already nullable have OrDefault for this.
	[Theory]
	[InlineData("static object M(DbResult<string> r) => r.OrNull();")]
	[InlineData("static object M(DbResult<int?> r) => r.OrNull();")]
	public static void OnAnotherType_ItDoesNotCompile(string method)
		=> Assert.NotEmpty(ShapeCompileTests.Diagnose(method));
}
