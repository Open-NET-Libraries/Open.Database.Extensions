namespace Open.Database.Extensions.Unions.Tests;

// What IsFailure tells the compiler: after it is true, Error is not null.
[ExcludeFromCodeCoverage]
public static class ErrorNotNullTests
{
	[Theory]
	[InlineData("static string M(DbResult<int> r) { if (r.IsFailure) return r.Error.Message; return \"\"; }")]
	[InlineData("static string M(DbResult<string> r) => r.IsFailure ? r.Error.Message : \"\";")]
	public static void AfterIsFailure_ReadingError_HasNoWarning(string method)
		=> Assert.Empty(ShapeCompileTests.Diagnose(method));

	// The claim is for a failure only: with no test, or on the other side of it, reading Error still warns.
	[Theory]
	[InlineData("static string M(DbResult<int> r) => r.Error.Message;")]
	[InlineData("static string M(DbResult<int> r) { if (!r.IsFailure) return r.Error.Message; return \"\"; }")]
	public static void WithoutAFailure_ReadingError_StillWarns(string method)
		=> Assert.Equal("CS8602", Assert.Single(ShapeCompileTests.Diagnose(method)).Id);
}
