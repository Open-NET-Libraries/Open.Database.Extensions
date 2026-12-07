namespace Open.Database.Extensions.Unions.Tests;

// What the Unions article says compiles or does not, compiled.
[ExcludeFromCodeCoverage]
public static class ArticleClaimTests
{
	// The ways the article gives where there is no operator.
	[Theory]
	[InlineData("static DbResult<string> M(DbResult<int> r, Func<int, DbResult<string>> author) => r.Then(post => author(post).Then(name => post + name));")]
	[InlineData("static DbResult<int> M(DbResult<int> r, Func<int, DbResult<string>> step) => r.Then(post => step(post).Then(_ => post));")]
	[InlineData("static ValueTask<DbResult<int>> M(Task<DbResult<int>> task) => new ValueTask<DbResult<int>>(task).Then(x => x + 1);")]
	[InlineData("static DbResult<List<int>> M(DbResult<List<int>> r) => r.Then(posts => System.Linq.Enumerable.ToList(System.Linq.Enumerable.OrderBy(posts, post => post)));")]
	public static void TheWayTheArticleGives_Compiles(string method)
		=> Assert.Empty(ShapeCompileTests.Diagnose(method));

	// A library that offers None through a using static, as LanguageExt's Prelude does, makes a None arm ambiguous; an alias for this None fixes it.
	// The stand-in has the same shape: a static member named None.
	const string OtherNone = "public static class Prelude { public static readonly object None = new(); } ";

	[Fact]
	public static void ANoneArm_BesideAUsingStaticNone_IsAmbiguous()
		=> Assert.Contains(
			ShapeCompileTests.Diagnose(
				OtherNone + "static int M(DbResult<int> r) => r switch { int n => n, None => 0, Exception => -1 };",
				usings: "using static Probe.Prelude;"),
			static d => d.Id == "CS0229");

	[Fact]
	public static void ANoneArm_WrittenWithAnAlias_Compiles()
		=> Assert.Empty(ShapeCompileTests.Diagnose(
			OtherNone + "static int M(DbResult<int> r) => r switch { int n => n, DbNone => 0, Exception => -1 };",
			usings: "using static Probe.Prelude;\nusing DbNone = Open.Database.Extensions.None;"));

	// Or takes a value or a function that makes one, so a bare null cannot choose: OrDefault is the way to ask for it.
	[Fact]
	public static void OrNull_Literal_OnAReferenceType_IsAmbiguous()
		=> Assert.Equal(
			"CS0121",
			Assert.Single(ShapeCompileTests.Diagnose("static string? M(DbResult<string> r) => r.Or(null);")).Id);

	// Select and Where are for a List<T> or T[] result only.
	[Theory]
	[InlineData("static object M(DbResult<int> r) => r.Select(x => x + 1);")]
	[InlineData("static object M(DbResult<string> r) => r.Select(x => x);")]
	[InlineData("static object M(DbResult<IReadOnlyList<int>> r) => r.Select(x => x + 1);")]
	[InlineData("static object M(DbResult<IReadOnlyList<int>> r) => r.Where(x => x > 0);")]
	public static void SelectAndWhere_OnAResultThatIsNotAListOrArray_DoNotCompile(string method)
		=> Assert.NotEmpty(ShapeCompileTests.Diagnose(method));

	// An async lambda around a method that returns a Task is awaited, on a plain result too: it is not async void.
	[Theory]
	[InlineData("OnFailure")]
	[InlineData("OnSuccess")]
	public static void AnAsyncLambdaAroundATaskMethod_OnAPlainResult_BindsTheValueTaskForm(string name)
		=> Assert.Empty(ShapeCompileTests.Diagnose(
			$"static Task LogAsync(object o) => Task.CompletedTask; static ValueTask<DbResult<int>> M(DbResult<int> r) => r.{name}(async x => await LogAsync(x));"));
}
