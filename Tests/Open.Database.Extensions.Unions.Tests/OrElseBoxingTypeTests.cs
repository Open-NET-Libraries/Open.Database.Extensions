namespace Open.Database.Extensions.Unions.Tests;

// Where the value type is one a result itself boxes to (object, dynamic, ValueType, IUnion), a result converts both ways
// and no OrElse overload is the better one: CS0121. It is a compile error, never another meaning, and the fix is to give the lambda a return type.
// Pinned so that it cannot change without being noticed.
[ExcludeFromCodeCoverage]
public static class OrElseBoxingTypeTests
{
	const string Usings = "using System.Runtime.CompilerServices;";

	[Theory]
	[InlineData("DbResult<object>", "5")]
	[InlineData("DbResult<object>", "new None()")]
	[InlineData("DbResult<object>", "new InvalidOperationException()")]
	[InlineData("DbResult<object>", "default!")]
	[InlineData("DbResult<object>", "throw new Exception()")]
	[InlineData("DbResult<object?>", "5")]
	[InlineData("DbResult<dynamic>", "5")]
	[InlineData("DbResult<ValueType>", "5")]
	[InlineData("DbResult<IUnion>", "new DbTry<int>(5)")]
	[InlineData("DbResult<IUnion>", "throw new Exception()")]
	public static void OrElse_OnATypeAResultBoxesTo_IsAmbiguous_CS0121(string receiver, string body)
	{
		var found = ShapeCompileTests.Diagnose($"static void M({receiver} r) {{ var s = r.OrElse(() => {body}); }}", usings: Usings);

		Assert.True(found is [{ Id: "CS0121" }], ShapeCompileTests.Show(found));
	}

	[Theory]
	[InlineData("5")]
	[InlineData("new None()")]
	public static void OrElse_OnTheTaskOfADbResultOfObject_IsAmbiguous_CS0121(string body)
	{
		var found = ShapeCompileTests.Diagnose($"static void M(ValueTask<DbResult<object>> t) {{ var s = t.OrElse(() => {body}); }}");

		Assert.True(found is [{ Id: "CS0121" }], ShapeCompileTests.Show(found));
	}

	[Fact]
	public static void OrElse_WithTheLambdaReturnTypeWritten_Binds()
	{
		DbResult<object> none = new(new None());

		DbResult<object> asResult = none.OrElse(DbResult<object> () => 5);
		var asTry = none.OrElse(object () => 5);

		Assert.Equal(5, Assert.IsType<int>(asResult.OrThrow()));
		Assert.Equal(typeof(DbTry<object>), asTry.GetType());
		Assert.Equal(5, Assert.IsType<int>(asTry.OrThrow()));
	}

	// The widening of a DbTry or a DbOption keeps the case where the value type is object: it is never boxed as the value.
	[Fact]
	public static void Widening_OfAResultOfObject_KeepsTheCase()
	{
		InvalidOperationException boom = new("boom");

		DbResult<object> failure = new DbTry<object>(boom);
		DbResult<object> none = new DbOption<object>(new None());

		Assert.Same(boom, failure.Error);
		Assert.True(none.IsNone);
	}
}
