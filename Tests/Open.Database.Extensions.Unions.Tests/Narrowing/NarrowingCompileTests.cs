using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Open.Database.Extensions.Unions.Tests.Narrowing;

// Spec 10.2 and the compile case of 15: what the compiler says when an operator does not exist because its case does not.
// An absent operator is an error whose id is one of the four the docs list; an ambiguity (CS0121) is a spec failure, not an absence.
// Compiled in memory with ShapeCompileTests.Diagnose, against the built assembly.
[ExcludeFromCodeCoverage]
public static class NarrowingCompileTests
{
	// The ids the docs give for a removed operator (spec 11), and CS1501 for the one argument count an operator that exists in another form cannot take (OrThrow(none) beside OrThrow()), and CS1503 for a constructor or a TryGetValue that has no parameter of that type.
	static readonly HashSet<string> AbsentIds = ["CS1929", "CS0411", "CS1061", "CS1593", "CS1501", "CS1503"];

	static void AssertAbsent(string method)
	{
		Diagnostic[] found = ShapeCompileTests.Diagnose(method);
		Diagnostic[] errors = [.. found.Where(static d => d.Severity == DiagnosticSeverity.Error)];

		Assert.True(errors.Length > 0, "Expected a compile error, got: " + ShapeCompileTests.Show(found));
		Assert.DoesNotContain(errors, static d => d.Id == "CS0121");
		Assert.True(
			errors.Any(static d => AbsentIds.Contains(d.Id)),
			"Expected one of CS1929, CS0411, CS1061, CS1593, CS1501, CS1503; got: " + ShapeCompileTests.Show(errors));
	}

	static void AssertCompiles(string method)
	{
		Diagnostic[] found = ShapeCompileTests.Diagnose(method);
		Assert.True(found.Length == 0, ShapeCompileTests.Show(found));
	}

	// An operator call as an expression, on a result and on its task.
	static void AssertAbsentOn(string type, string expression)
	{
		AssertAbsent($"static void M({type} r) {{ _ = {expression}; }}");
		AssertAbsent($"static void M(ValueTask<{type}> r) {{ _ = {expression}; }}");
	}

	// ---- DbTry: no None, so no operator that acts on or removes None ----

	public static TheoryData<string> OnNoneForms => new(
		"r.OnNone(() => { })",
		"r.OnNone(\"s\", static s => { })",
		"r.OnNone(() => ValueTask.CompletedTask)",
		"r.OnNone(\"s\", static s => ValueTask.CompletedTask)");

	[Theory]
	[MemberData(nameof(OnNoneForms))]
	public static void OnNone_OnADbTry_DoesNotCompile(string expression)
		=> AssertAbsentOn("DbTry<int>", expression);

	public static TheoryData<string> DbTryNoNoneOperators => new(
		"r.OrElse(() => 5)",
		"r.OrElse(() => new None())",
		"r.OrElse(() => new DbTry<int>(5))",
		"r.OrElse(() => new DbResult<int>(5))",
		"r.Or(5)",
		"r.Or(() => 5)",
		"r.OrDefault()",
		"r.OrNull()",
		"r.OrThrow(() => new InvalidOperationException())",
		"r.OrThrow(\"s\", static s => new InvalidOperationException(s))",
		"r.Match(static x => x, static () => 0)",
		"r.Match(static x => x, static () => 0, static ex => -1)");

	[Theory]
	[MemberData(nameof(DbTryNoNoneOperators))]
	public static void TheOperatorsThatNeedNone_OnADbTry_DoNotCompile(string expression)
		=> AssertAbsentOn("DbTry<int>", expression);

	[Fact]
	public static void OrElseOfAValueTaskFunction_OnADbTryTask_DoesNotCompile()
		=> AssertAbsent("static void M(ValueTask<DbTry<int>> r) { _ = r.OrElse(() => new ValueTask<DbTry<int>>(new DbTry<int>(5))); }");

	[Fact]
	public static void IsNone_OnADbTry_DoesNotCompile()
	{
		AssertAbsent("static bool M(DbTry<int> r) => r.IsNone;");
		AssertAbsent("static bool M(DbTry<int> r) => r.TryGetValue(out None n);");
	}

	[Fact]
	public static void ANoneConstructor_OnADbTry_DoesNotCompile()
		=> AssertAbsent("static DbTry<int> M() => new DbTry<int>(new None());");

	[Fact]
	public static void MatchOfValueAndFailure_OnADbTry_Compiles()
		=> AssertCompiles("static int M(DbTry<int> r) => r.Match(static x => x, static ex => -1);");

	// ---- DbOption: no failure, so no operator that acts on or removes a failure ----

	public static TheoryData<string> OnFailureForms => new(
		"r.OnFailure(static ex => { })",
		"r.OnFailure(\"s\", static (s, ex) => { })",
		"r.OnFailure(static ex => ValueTask.CompletedTask)",
		"r.OnFailure(\"s\", static (s, ex) => ValueTask.CompletedTask)");

	[Theory]
	[MemberData(nameof(OnFailureForms))]
	public static void OnFailure_OnADbOption_DoesNotCompile(string expression)
		=> AssertAbsentOn("DbOption<int>", expression);

	public static TheoryData<string> DbOptionNoFailureOperators => new(
		"r.Catch(static ex => 1)",
		"r.Catch((Exception ex) => 1)",
		"r.Catch((InvalidOperationException ex) => 1)",
		"r.OrElse(static ex => 5)",
		"r.OrElse((Exception ex) => new DbTry<int>(ex))",
		"r.OrElse((Exception ex) => new DbResult<int>(ex))",
		"r.Match(static x => x, static () => 0, static ex => -1)",
		"r.Match(static x => x, static ex => -1)");

	[Theory]
	[MemberData(nameof(DbOptionNoFailureOperators))]
	public static void TheOperatorsThatNeedAFailure_OnADbOption_DoNotCompile(string expression)
		=> AssertAbsentOn("DbOption<int>", expression);

	[Fact]
	public static void IsFailureAndError_OnADbOption_DoNotCompile()
	{
		AssertAbsent("static bool M(DbOption<int> r) => r.IsFailure;");
		AssertAbsent("static Exception? M(DbOption<int> r) => r.Error;");
		AssertAbsent("static bool M(DbOption<int> r) => r.TryGetValue(out Exception? e);");
	}

	[Fact]
	public static void AnExceptionConstructor_OnADbOption_DoesNotCompile()
		=> AssertAbsent("static DbOption<int> M() => new DbOption<int>(new InvalidOperationException());");

	public static TheoryData<string> PerItemOperators => new(
		"r.Select(static x => x)",
		"r.Where(static x => true)",
		"r.SelectAsync(static x => new ValueTask<int>(1))",
		"r.WhereAsync(static x => new ValueTask<bool>(true))");

	[Theory]
	[MemberData(nameof(PerItemOperators))]
	public static void ThePerItemOperators_OnADbOptionOfAList_DoNotCompile(string expression)
		=> AssertAbsentOn("DbOption<List<int>>", expression);

	[Theory]
	[MemberData(nameof(PerItemOperators))]
	public static void ThePerItemOperators_OnADbOptionOfAnArray_DoNotCompile(string expression)
		=> AssertAbsentOn("DbOption<int[]>", expression);

	[Theory]
	[MemberData(nameof(PerItemOperators))]
	public static void ThePerItemOperators_OnADbTryOfAListAndAnArray_Compile(string expression)
	{
		AssertCompiles($"static void M(DbTry<List<int>> r) {{ _ = {expression}; }}");
		AssertCompiles($"static void M(DbTry<int[]> r) {{ _ = {expression}; }}");
		AssertCompiles($"static void M(ValueTask<DbTry<List<int>>> r) {{ _ = {expression}; }}");
		AssertCompiles($"static void M(ValueTask<DbTry<int[]>> r) {{ _ = {expression}; }}");
	}

	// ---- after a catch-all Catch the failure case is gone ----

	public static TheoryData<string> AfterTheCatchAll => new(
		".Catch(static ex => 2)",
		".Catch(static (InvalidOperationException ex) => 2)",
		".OnFailure(static ex => { })",
		".OnFailure(static ex => ValueTask.CompletedTask)");

	[Theory]
	[MemberData(nameof(AfterTheCatchAll))]
	public static void AfterACatchAll_OnADbResult_NoOperatorOfTheFailureCaseCompiles(string next)
	{
		// The catch-all of a DbResult gives a DbOption.
		AssertAbsent($"static void M(DbResult<int> r) {{ _ = r.Catch(static ex => 1){next}; }}");
		AssertAbsent($"static void M(ValueTask<DbResult<int>> r) {{ _ = r.Catch(static ex => 1){next}; }}");
	}

	[Theory]
	[MemberData(nameof(AfterTheCatchAll))]
	public static void AfterACatchAll_OnADbTry_NoOperatorOfTheFailureCaseCompiles(string next)
	{
		// The catch-all of a DbTry gives the plain value, which has no operators.
		AssertAbsent($"static void M(DbTry<int> r) {{ _ = r.Catch(static ex => 1){next}; }}");
		AssertAbsent($"static void M(ValueTask<DbTry<int>> r) {{ _ = r.Catch(static ex => 1){next}; }}");
	}

	[Fact]
	public static void AfterACatchAll_ASecondCatch_OfAnyKind_DoesNotCompile_OnBothReceivers()
	{
		AssertAbsent("static void M(DbResult<int> r) { _ = r.Catch(static ex => 1).Catch(static ex => 2); }");
		AssertAbsent("static void M(DbResult<int> r) { _ = r.Catch(static ex => 1).Catch((InvalidOperationException ex) => 2); }");
		AssertAbsent("static void M(DbTry<int> r) { _ = r.Catch(static ex => 1).Catch(static ex => 2); }");
		AssertAbsent("static void M(DbTry<int> r) { _ = r.Catch(static ex => 1).Catch((InvalidOperationException ex) => 2); }");
	}

	[Fact]
	public static void ATypedCatch_ThenACatchAll_Compiles_OnDbResultAndDbTry()
	{
		AssertCompiles("static DbOption<int> M(DbResult<int> r) => r.Catch((InvalidOperationException ex) => 1).Catch(static ex => 2);");
		AssertCompiles("static int M(DbTry<int> r) => r.Catch((InvalidOperationException ex) => 1).Catch(static ex => 2);");
	}

	// ---- switch arms ----

	[Fact]
	public static void ANoneArm_OnADbTry_IsCS8121()
	{
		Diagnostic[] found = ShapeCompileTests.Diagnose("""
			static string M(DbTry<int> r)
				=> r switch
				{
					int x => "v",
					None => "none",
					Exception e => e.Message,
				};
			""");

		Assert.Contains(found, static d => d.Id == "CS8121");
	}

	[Fact]
	public static void AnExceptionArm_OnADbOption_IsCS8121()
	{
		Diagnostic[] found = ShapeCompileTests.Diagnose("""
			static string M(DbOption<int> r)
				=> r switch
				{
					int x => "v",
					None => "none",
					Exception e => e.Message,
				};
			""");

		Assert.Contains(found, static d => d.Id == "CS8121");
	}

	[Fact]
	public static void ATwoArmSwitch_OnADbTry_IsComplete_WithNoWarning()
		=> AssertCompiles("""
			static string M(DbTry<int> r)
				=> r switch
				{
					int x => "v",
					Exception e => e.Message,
				};
			""");

	[Fact]
	public static void ATwoArmSwitch_OnADbOption_IsComplete_WithNoWarning()
		=> AssertCompiles("""
			static string M(DbOption<int> r)
				=> r switch
				{
					int x => "v",
					None => "none",
				};
			""");

	[Theory]
	[InlineData("DbTry<int>", "int x => \"v\",")]
	[InlineData("DbTry<int>", "Exception e => e.Message,")]
	[InlineData("DbOption<int>", "int x => \"v\",")]
	[InlineData("DbOption<int>", "None => \"none\",")]
	public static void ASwitchWithAnArmFewer_OnADbTryOrADbOption_WarnsCS8509(string type, string arm)
	{
		Diagnostic[] found = ShapeCompileTests.Diagnose($$"""
			static string M({{type}} r)
				=> r switch
				{
					{{arm}}
				};
			""");

		Assert.Contains(found, static d => d.Id == "CS8509");
		Assert.DoesNotContain(found, static d => d.Severity == DiagnosticSeverity.Error);
	}

	// ---- conversions ----

	[Theory]
	[InlineData("static void M() { DbTry<int> x = new None(); }")]
	[InlineData("static void M() { DbOption<int> x = new Exception(); }")]
	[InlineData("static void M(DbResult<int> dbResult) { DbTry<int> x = dbResult; }")]
	[InlineData("static void M(DbResult<int> dbResult) { DbOption<int> x = dbResult; }")]
	[InlineData("static void M(ValueTask<DbTry<int>> taskOfDbTry) { ValueTask<DbResult<int>> x = taskOfDbTry; }")]
	[InlineData("static void M(ValueTask<DbOption<int>> taskOfDbOption) { ValueTask<DbResult<int>> x = taskOfDbOption; }")]
	public static void ANarrowingOrCrossConversion_IsCS0029(string method)
	{
		Diagnostic[] found = ShapeCompileTests.Diagnose(method);

		Assert.Contains(found, static d => d.Id == "CS0029");
	}

	[Fact]
	public static void NoExplicitCastNarrows_ADbResultToADbTryOrADbOption()
	{
		Assert.Contains(
			ShapeCompileTests.Diagnose("static void M(DbResult<int> r) { DbTry<int> x = (DbTry<int>)r; }"),
			static d => d.Id == "CS0030");
		Assert.Contains(
			ShapeCompileTests.Diagnose("static void M(DbResult<int> r) { DbOption<int> x = (DbOption<int>)r; }"),
			static d => d.Id == "CS0030");
	}

	[Fact]
	public static void TheWidening_Compiles_AndBringsBackTheOperatorsOfTheWiderType()
	{
		AssertCompiles("static void M(DbTry<int> dbTry) { DbResult<int> x = dbTry; }");
		AssertCompiles("static void M(DbOption<int> dbOption) { DbResult<int> x = dbOption; }");
		AssertCompiles("static void M(DbTry<int> dbTry) { DbResult<int> x = dbTry; _ = x.OnNone(() => { }); }");
		AssertCompiles("static void M(DbOption<int> dbOption) { DbResult<int> x = dbOption; _ = x.OnFailure(static ex => { }); }");
		AssertCompiles("static DbResult<int> M(DbTry<int> dbTry) => dbTry;");
		AssertCompiles("static DbResult<int> M(DbOption<int> dbOption) => dbOption;");
	}

	[Fact]
	public static void TheWidening_IsNotAppliedToAnExtensionReceiver_SoARemovedOperatorStaysRemoved()
	{
		AssertAbsent("static void M(DbTry<int> r) { _ = r.OnNone(() => { }); }");
		AssertAbsent("static void M(ValueTask<DbTry<int>> r) { _ = r.OnNone(() => { }); }");
	}

	// ---- 15: switchable ----

	[Fact]
	public static void ASwitchStatement_OnADbTry_WithAConstantArmAndAGuardedExceptionArm_CompilesWithNoWarning() // spec §12 item 8
		=> AssertCompiles("""
			static void M(DbTry<int> result)
			{
				switch (result)
				{
					case -1:
						break;
					case TimeoutException ex when ex.Message == "slow":
						break;
				}

				result.OrThrow();
			}
			""");

	[Fact]
	public static void ASwitchExpression_OnADbTry_WithAConstantArmAndAGuardedExceptionArm_IsCompleteWithNoCS8509() // spec §12 item 8
		=> AssertCompiles("""
			static string M(DbTry<int> result)
				=> result switch
				{
					-1 => "missing",
					int i => i.ToString(),
					TimeoutException ex when ex.Message == "slow" => "slow",
					Exception ex => ex.Message,
				};
			""");

	[Fact]
	public static void APartialSwitchStatement_OnADbTry_CompilesWithoutAWarning()
		=> AssertCompiles("""
			static void M(DbTry<int> result)
			{
				switch (result)
				{
					case TimeoutException:
						break;
				}
			}
			""");

	[Fact]
	public static void APartialSwitchStatement_OnADbOption_CompilesWithoutAWarning()
		=> AssertCompiles("""
			static void M(DbOption<int> result)
			{
				switch (result)
				{
					case -1:
						break;
				}
			}
			""");
}
