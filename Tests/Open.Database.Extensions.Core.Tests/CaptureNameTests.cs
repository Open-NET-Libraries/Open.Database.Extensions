#nullable enable

namespace Open.Database.Extensions.Tests;

// The name of a capture: what the compiler supplies from the variable, what
// the caller types last, and the one rule that reads both (CaptureNames).
// Over the provider that records its parameters (CaptureConnection).
[ExcludeFromCodeCoverage]
public static class CaptureNameTests
{
	static CancellationToken Token
		=> TestContext.Current.CancellationToken;

	public sealed record PostId(int Value);

	public sealed record OnlyTotal(int Total);

	sealed class Holder
	{
		public DbCapture<int> total;
		public DbCapture<int> Total;
	}

	static void Contains(Exception ex, params string[] phrases)
	{
		foreach (string phrase in phrases) Assert.Contains(phrase, ex.Message);
	}

	// ---- the rule, row by row ----

	[Theory]
	[InlineData("DbCapture<int> total", "total")]
	[InlineData("DbCapture<int?> total", "total")]
	[InlineData("var count", "count")]
	[InlineData("existing", "existing")]
	[InlineData("@class", "class")]
	[InlineData("this.total", "total")]
	[InlineData("this._total", "_total")]
	[InlineData("state.total", "total")]
	[InlineData("m_total", "m_total")]
	[InlineData("arr[0].Total", "Total")]
	[InlineData("c . F", "F")]
	[InlineData("DbCapture<int[]> values", "values")]
	[InlineData("DbCapture<(int, int)> pair", "pair")]
	[InlineData("global::Open.Database.Extensions.DbCapture<int> total", "total")]
	[InlineData("DbCapture<int>\n\t\t\ttotal", "total")]
	[InlineData("DbCapture<int>   spaced", "spaced")]
	[InlineData("total", "total")]
	public static void TheNameIsTheLastIdentifier_OrTheTypedValue(
		string text,
		string expected)
		=> Assert.Equal(expected, CaptureNames.From(text).Name);

	[Theory]
	[InlineData("_")]
	[InlineData("DbCapture<int> _")]
	[InlineData("arr[0]")]
	[InlineData("")]
	[InlineData("   ")]
	[InlineData("@")]
	[InlineData(":")]
	[InlineData(null)]
	public static void ANameThatCannotBeTaken_IsRefusedWithTheFix(string? text)
	{
		var ex = Assert.Throws<ArgumentException>(
			() => CaptureNames.From(text));

		Contains(ex, "CaptureOutput(out DbCapture<int> x, \"total\")");
	}

	[Theory]
	[InlineData("m_total", "m_total", "total")]
	[InlineData("s_total", "s_total", "total")]
	[InlineData("this.m_total", "m_total", "total")]
	public static void AFieldPrefix_IsAlsoTriedWithoutIt(
		string text,
		string first,
		string second)
		=> Assert.Equal(
			[first, second],
			CaptureNames.From(text).Candidates);

	[Theory]
	[InlineData("_total")]
	[InlineData("this._total")]
	public static void ALeadingUnderscore_IsLeftToTheMatchersUnderscoreTier(
		string text)
		=> Assert.True(CaptureNames.From(text).Candidates.IsDefault);

	[Theory]
	[InlineData("")]
	[InlineData(" ")]
	[InlineData("\t")]
	public static void AnEmptyTypedName_IsRefusedAsTypedText_NotAsTheCompilersFault(
		string text)
	{
		var ex = Assert.Throws<ArgumentException>(
			() => CaptureNames.From(text));

		Contains(
			ex,
			"The output parameter's name is empty",
			"CaptureOutput(out DbCapture<int> x, \"total\")");
		Assert.DoesNotContain("compiler", ex.Message);
	}

	[Fact]
	public static void NoChainNameIsATried_Candidate()
		=> Assert.True(CaptureNames.From("state.total").Candidates.IsDefault);

	[Fact]
	public static void OnlyTextsThatAreNotOnePlainName_GetACacheEntry()
	{
		// An expression text is worked out once (the same instance); a plain
		// name makes a new value each time and keeps nothing.
		Assert.Same(
			CaptureNames.From("DbCapture<int> total"),
			CaptureNames.From("DbCapture<int> total"));
		Assert.NotSame(
			CaptureNames.From("total"),
			CaptureNames.From("total"));
		string built = new(['t', 'o', 't', 'a', 'l']);
		Assert.Equal("total", CaptureNames.From(built).Name);
	}

	// ---- on a command: the overloads and what they read ----

	[Fact]
	public static async Task AVariableDeclaredInline_NamesTheParameter()
	{
		var c = new CaptureConnection(("total", 7));

		await c.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> total)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(7, await total);
		Assert.Equal(
			ParameterDirection.Output,
			c.Last!.Named("total").Direction);
	}

	[Fact]
	public static async Task AnExistingLocal_AndANullableType_NameTheParameter()
	{
		var c = new CaptureConnection(("existing", 1), ("maybe", DBNull.Value));
#pragma warning disable IDE0018, IDE0059 // An existing local is the case under test.
		DbCapture<int> existing;
#pragma warning restore IDE0018, IDE0059

		await c.StoredProcedure("p")
			.CaptureOutput(out existing)
			.CaptureOutput(out DbCapture<int?> maybe)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(1, await existing);
		Assert.Null(await maybe);
	}

	[Fact]
	public static async Task AVerbatimIdentifier_DropsItsAt()
	{
		var c = new CaptureConnection(("class", 3));

		await c.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> @class)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(3, await @class);
	}

	[Fact]
	public static async Task AField_ANestedMember_AndAnElementsMember_NameTheParameter()
	{
		var holder = new Holder();
		var holders = new[] { new Holder() };
		var c = new CaptureConnection(("total", 1));
		var c2 = new CaptureConnection(("Total", 2));

		await c.StoredProcedure("p")
			.CaptureOutput(out holder.total)
			.ExecuteNonQueryAsync(Token);
		await c2.StoredProcedure("p")
			.CaptureOutput(out holders[0].Total)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(1, await holder.total);
		Assert.Equal(2, await holders[0].Total);
	}

	[Fact]
	public static async Task ANameTypedLast_IsTheName()
	{
		var c = new CaptureConnection(("total", 9));

		await c.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> whatever, "total")
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(9, await whatever);
	}

	[Fact]
	[SuppressMessage("Roslynator", "RCS1205:Order named arguments according to the order of parameters")]
	public static async Task NamedArguments_AreAcceptedInAnyOrder()
	{
		var c = new CaptureConnection(("a", 1m), ("b", 2m));

		await c.StoredProcedure("p")
			.CaptureOutput(name: "a", output: out DbCapture<int> one)
			.CaptureOutput(scale: 2, precision: 10, value: out DbCapture<decimal> two, name: "b")
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(1, await one);
		Assert.Equal(2m, await two);
	}

	[Fact]
	public static async Task AStringT_IsAValue()
	{
		var c = new CaptureConnection(("title", "hello"));

		await c.StoredProcedure("p")
			.CaptureOutput(out DbCapture<string> title)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal("hello", await title);
	}

	[Fact]
	public static async Task TheDecimalForms_InferTheirName_AndTakeATypedOne()
	{
		var c = new CaptureConnection(("amount", 1.5m), ("fee", DBNull.Value), ("tax", 2m));

		await c.StoredProcedure("p")
			.CaptureOutput(out var amount, 10, 2)
			.CaptureOutputDecimal(out DbCapture<decimal?> fee, 10, 2)
			.CaptureOutput(out DbCapture<decimal> whatever, 10, 2, "tax")
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(1.5m, await amount);
		Assert.Null(await fee);
		Assert.Equal(2m, await whatever);
	}

	[Fact]
	public static void CaptureReturn_TakesNoName()
	{
		var c = new CaptureConnection(("", 3));

		Assert.NotNull(c.StoredProcedure("p")
			.CaptureReturn(out DbCapture<int> _));
	}

	// ---- refusals at the call ----

	[Fact]
	public static void ADiscard_AnElementAccess_AndANull_AreRefusedAtTheCall()
	{
		var c = new CaptureConnection(("x", 1));
		var holders = new[] { new DbCapture<int>() };

		Contains(
			Assert.Throws<ArgumentException>(
				() => c.StoredProcedure("p").CaptureOutput(out DbCapture<int> _)),
			"a discard (_)",
			"CaptureOutput(out DbCapture<int> x, \"total\")");
		Contains(
			Assert.Throws<ArgumentException>(
				() => c.StoredProcedure("p").CaptureOutput(out holders[0])),
			"element access (arr[0])");
		Contains(
			Assert.Throws<ArgumentException>(
				() => c.StoredProcedure("p").CaptureOutput(out DbCapture<int> v, null)),
			"The output parameter's name was not given",
			"CaptureOutput(out DbCapture<int> x, \"total\")");
	}

	[Theory]
	[InlineData("total$", "total$")]
	[InlineData("#rows", "#rows")]
	[InlineData(":total", "total")]
	[InlineData("@total", "total")]
	[InlineData("dbo.total", "total")]
	public static async Task ATypedName_IsAValue_OrItsLastIdentifier(
		string typed,
		string parameter)
	{
		var c = new CaptureConnection((parameter, 4));

		await c.StoredProcedure("p")
			.CaptureOutput(out DbCapture<int> x, typed)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(4, await x);
		Assert.NotNull(c.Last!.Named(parameter));
	}

	[Fact]
	public static async Task ATypedNameBuiltAtRunTime_InALoop_WorksEachTime()
	{
		for (int i = 0; i < 3; i++)
		{
			string name = "p" + i;
			var c = new CaptureConnection((name, i));

			await c.StoredProcedure("p")
				.CaptureOutput(out DbCapture<int> x, name)
				.ExecuteNonQueryAsync(Token);

			Assert.Equal(i, await x);
		}
	}

	[Fact]
	public static async Task AModel_NeverDerivesOrRefusesAName()
	{
		var c = new CaptureConnection(("Total", 5));

		await c.StoredProcedure("p")
			.CaptureOutput(out DbCapture<OnlyTotal> _)
			.ExecuteNonQueryAsync(Token);
		var holders = new[] { new DbCapture<OnlyTotal>() };
		var c2 = new CaptureConnection(("Total", 6));
		await c2.StoredProcedure("p")
			.CaptureOutput(out holders[0])
			.ExecuteNonQueryAsync(Token);
		var c3 = new CaptureConnection(("Total", 7));
		await c3.StoredProcedure("p")
			.CaptureOutput(out DbCapture<OnlyTotal> model, null)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(new OnlyTotal(7), await model);
	}

	[Fact]
	public static void TheDecimalFormWithoutAShape_NamesBothForms()
	{
		var c = new CaptureConnection(("a", 1m));

		Contains(
			Assert.Throws<InvalidOperationException>(
				() => c.StoredProcedure("p").CaptureOutput(out DbCapture<decimal> _, "a")),
			"A decimal output needs its precision and scale",
			"CaptureOutput(out DbCapture<decimal> x, 19, 4, \"a\")",
			"CaptureOutputDecimal(out DbCapture<decimal?> x, 19, 4, \"a\")");
	}

	[Fact]
	public static void EveryMessageThatNamesACaptureForm_NamesTheNameLastForm()
	{
		var c = new CaptureConnection(("a", 1));

		Contains(
			Assert.Throws<InvalidOperationException>(
				() => c.StoredProcedure("p").CaptureOutput(out DbCapture<int> _, "x")
					.CaptureOutput(out DbCapture<OnlyTotal> _)),
			"CaptureOutput(out DbCapture<Int32> x)");
		Contains(
			Assert.Throws<InvalidOperationException>(
				() => c.StoredProcedure("p").CaptureOutput(out DbCapture<int> _, "x")
					.CaptureOutput(out DbCapture<int> _, "@X")),
			"CaptureOutput(out DbCapture<Int32> x)",
			"Capture each parameter once");
	}

	[Fact]
	public static async Task AnOverloadWithAByteLiteral_NeverBindsTheName()
	{
		var c = new CaptureConnection(("a", 1m));

		// 10 and 2 are the precision and scale; the name comes from the variable.
		await c.StoredProcedure("p")
			.CaptureOutput(out DbCapture<decimal> a, 10, 2)
			.ExecuteNonQueryAsync(Token);

		Assert.Equal(1m, await a);
	}

	[Fact]
	public static void OnTheQueryViews_TheSameForms_Exist()
	{
		var c = new CaptureConnection(("total", 1));

		_ = c.StoredProcedure("p").Map<int>()
			.CaptureOutput(out DbCapture<int> _, "total");
		_ = c.StoredProcedure("p").Map<int>().Skip(1)
			.CaptureOutput(out DbCapture<int> _, "total");
		_ = c.StoredProcedure("p").Map<int>().Take(1)
			.CaptureOutput(out DbCapture<int> _, "total");
	}
}
