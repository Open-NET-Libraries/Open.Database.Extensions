using System.Runtime.CompilerServices;

namespace Open.Database.Extensions.Unions.Tests;

// B4: what a result says about itself in words, and what that does for a found NULL in a type that is not declared nullable.
// The text is for people and may change; these tests pin it for this release only.
[ExcludeFromCodeCoverage]
public static class ToStringTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	const string FoundNull = "a found NULL (a value that is null). Add a null arm, or declare the type nullable.";

#pragma warning disable RCS1194 // Implement exception constructors
	sealed class MyException : Exception;
#pragma warning restore RCS1194 // Implement exception constructors

	// ---- one test for each state ----

	[Fact]
	public static void AValue_SaysAValue_AndNeverReadsTheValue()
		=> Assert.Equal("DbResult<Post>: a value", new DbResult<Post>(new Post(1, 2, "secret title", true)).ToString());

	[Fact]
	public static void AFoundNull_SaysWhatToDo()
		=> Assert.Equal($"DbResult<String>: {FoundNull}", new DbResult<string>((string?)null!).ToString());

	[Fact]
	public static void NoRow_SaysNoRow()
		=> Assert.Equal("DbResult<Post>: no row", new DbResult<Post>(new None()).ToString());

	[Fact]
	public static void AFailure_NamesTheTypeOfTheException_AndNeverItsMessage()
		=> Assert.Equal("DbResult<Post>: a failure (MyException)", new DbResult<Post>(new MyException()).ToString());

	[Fact]
	public static void AFailure_NeverPrintsTheMessageOfItsException()
		=> Assert.DoesNotContain("password", new DbResult<Post>(new InvalidOperationException("password=hunter2")).ToString());

	[Fact]
	public static void NeverAssigned_SaysSo()
		=> Assert.Equal("DbResult<Post>: a failure (never assigned)", default(DbResult<Post>).ToString());

	[Fact]
	public static void AValueOfAType_WhoseToStringThrows_IsNeverRead()
		=> Assert.Equal("DbResult<Bomb>: a value", new DbResult<Bomb>(new Bomb()).ToString());

	sealed class Bomb
	{
		public override string ToString() => throw new InvalidOperationException("read the value");
	}

	// ---- the type name, as C# reads it: no backtick ----

	public readonly union Pair(int, string);

	[Fact]
	public static void TheTypeName_IsWrittenAsCSharpReadsIt_WithNoBacktick()
	{
		Assert.Equal("DbResult<List<Post>>: a value", new DbResult<List<Post>>([]).ToString());
		Assert.Equal("DbResult<Dictionary<String, Int32>>: a value", new DbResult<Dictionary<string, int>>([]).ToString());
		Assert.Equal("DbResult<Post[]>: a value", new DbResult<Post[]>([]).ToString());
		Assert.Equal("DbResult<Int32[,]>: a value", new DbResult<int[,]>(new int[1, 1]).ToString());
		Assert.Equal("DbResult<ValueTuple<Int32, String>>: a value", new DbResult<(int, string)>((1, "a")).ToString());
		Assert.Equal("DbResult<Nullable<Int32>>: a value", new DbResult<int?>(1).ToString());
		Assert.Equal("DbResult<List<Dictionary<String, Post[]>>>: a value", new DbResult<List<Dictionary<string, Post[]>>>([]).ToString());
		Assert.Equal("DbResult<Pair>: a value", new DbResult<Pair>(new Pair(1)).ToString());
		Assert.Equal("DbResult<MyException>: no row", new DbResult<MyException>(new None()).ToString());

		foreach (string text in new[]
		{
			new DbResult<List<Post>>([]).ToString(),
			new DbResult<Dictionary<string, int>>([]).ToString(),
			new DbResult<Post[]>([]).ToString(),
			new DbResult<(int, string)>((1, "a")).ToString(),
			new DbResult<Pair>(new Pair(1)).ToString(),
		})
		{
			Assert.DoesNotContain('`', text);
		}
	}

	[Fact]
	public static void AConversionFromANullValue_IsAFoundNull_NotNoRow_AndNotAnException()
	{
		Post? missing = null;

		DbResult<Post> result = missing!;

		Assert.True(result.IsSuccess);
		Assert.False(result.IsNone);
		Assert.False(result.IsFailure);
		Assert.Contains("a found NULL", result.ToString());
	}

	// ---- the debugger shows the same text ----

	[Fact]
	public static void TheDebuggerDisplay_IsToString()
	{
		var attribute = (System.Diagnostics.DebuggerDisplayAttribute?)Attribute.GetCustomAttribute(typeof(DbResult<Post>), typeof(System.Diagnostics.DebuggerDisplayAttribute));

		Assert.NotNull(attribute);
		Assert.Equal("{ToString(),nq}", attribute.Value);
	}

	// ---- a found NULL in a type not declared nullable ----

	[Fact]
	public static async Task Scalar_OfStringReadingNull_IsAFoundNull_AndAThreeArmSwitchThrowsWithTheFix()
	{
		using BlogDatabase db = new();

		DbResult<string> result = await DbQuery.Text("select null")
			.Scalar<string>()
			.Using(db.Factory)
			.Try().ExecuteScalarAsync(Ct);

		AssertAFoundNull(result);
	}

	[Fact]
	public static async Task Map_OfStringReadingNull_IsAFoundNull_AndAThreeArmSwitchThrowsWithTheFix()
	{
		using BlogDatabase db = new();

		DbResult<string> result = await DbQuery.Text("select null")
			.Map<string>()
			.Using(db.Factory)
			.Try().SingleAsync(Ct);

		AssertAFoundNull(result);
	}

	static void AssertAFoundNull(DbResult<string> result)
	{
		Assert.True(result.IsSuccess);
		Assert.False(result.TryGetValue(out string? _));

		var thrown = Assert.Throws<SwitchExpressionException>(() => Switch3(result));
		Assert.Contains(FoundNull, thrown.Message);
		Assert.Contains("DbResult<String>", thrown.Message);

		// With a null arm, the same result runs it.
		Assert.Equal("null arm", result switch
		{
			string s => s,
			null => "null arm",
			None => "none",
			Exception => "failed",
		});
	}

	static string Switch3(DbResult<string> result)
		=> result switch
		{
			string s => s,
			None => "none",
			Exception => "failed",
		};

	// ---- the compiler's warning for the three-arm switch on a nullable type, and its clearing ----

	[Fact]
	public static void AThreeArmSwitch_OnANullableResult_WarnsCS8655_AndANullArmClearsIt()
	{
		var three = ShapeCompileTests.Diagnose("""
			static string M(DbResult<string?> r)
				=> r switch
				{
					string s => s,
					None => "none",
					Exception => "failed",
				};
			""");

		Assert.Contains(three, static d => d.Id == "CS8655");

		var four = ShapeCompileTests.Diagnose("""
			static string M(DbResult<string?> r)
				=> r switch
				{
					string s => s,
					null => "null",
					None => "none",
					Exception => "failed",
				};
			""");

		Assert.True(four.Length == 0, ShapeCompileTests.Show(four));
	}
}
