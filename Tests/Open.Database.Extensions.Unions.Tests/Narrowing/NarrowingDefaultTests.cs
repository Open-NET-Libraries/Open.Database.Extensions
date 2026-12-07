#pragma warning disable IDE0039 // A lambda assigned to a typed local is the call form these tests use: it fixes the overload.
#pragma warning disable IDE0066 // A switch statement is a shape under test.
#pragma warning disable CA2012 // The calls here complete on the calling thread or throw before a ValueTask exists.

namespace Open.Database.Extensions.Unions.Tests.Narrowing;

// Spec 4: default(DbTry<T>) and default(DbOption<T>) are "never assigned", a defect in the caller's code and never None.
// First table: every member. Second table: what an operator does with a never-assigned receiver
// (a result type is passed on as the default of the type the operator returns, without running its delegate; a plain value is thrown as never assigned).
[ExcludeFromCodeCoverage]
public static class NarrowingDefaultTests
{
	static void AssertNeverAssignedTry<T>(DbTry<T> result)
	{
		Assert.True(result.IsFailure);
		Assert.False(result.IsSuccess);
		Assert.IsType<InvalidOperationException>(result.Error);
		Assert.Equal(Rx.DbTryNeverAssigned, result.Error.Message);
	}

	static void AssertNeverAssignedOption<T>(DbOption<T> result)
	{
		// A DbOption has no case to report it, so only what cannot throw is read.
		Assert.False(result.IsSuccess);
		Assert.False(result.IsNone);
		Assert.True(result == default);
	}

	static void AssertNeverAssignedResult<T>(DbResult<T> result)
	{
		Assert.True(result.IsFailure);
		Assert.IsType<InvalidOperationException>(result.Error);
		Assert.Equal(Rx.DbResultNeverAssigned, result.Error.Message);
	}

	static void AssertNeverAssignedThrown(InvalidOperationException ex, string message)
		=> Assert.Equal(message, ex.Message);

	// ---- first table: default(DbTry<T>), member by member ----

	[Fact]
	public static void DefaultDbTry_IsAFailure_NotASuccess()
	{
		DbTry<int> d = default;

		Assert.False(d.IsSuccess);
		Assert.True(d.IsFailure);
	}

	[Fact]
	public static void DefaultDbTry_Error_IsANewNeverAssignedException_OnEachRead()
	{
		DbTry<int> d = default;

		Exception first = d.Error!;
		Exception second = d.Error!;

		Assert.IsType<InvalidOperationException>(first);
		Assert.Equal(Rx.DbTryNeverAssigned, first.Message);
		Assert.IsType<InvalidOperationException>(second);
		Assert.NotSame(first, second);
	}

	[Fact]
	public static void DefaultDbTry_Value_IsThatException_AndHasValueIsTrue()
	{
		DbTry<int> d = default;

		Exception value = Assert.IsType<InvalidOperationException>(d.Value);
		Assert.Equal(Rx.DbTryNeverAssigned, value.Message);
		Assert.True(d.HasValue);
	}

	[Fact]
	public static void DefaultDbTry_TryGetValue_OfTheValueIsFalse_AndOfTheExceptionIsTrue_WithTheException()
	{
		DbTry<int> d = default;

		Assert.False(d.TryGetValue(out int value));
		Assert.Equal(0, value);
		Assert.True(d.TryGetValue(out Exception? error));
		Assert.IsType<InvalidOperationException>(error);
		Assert.Equal(Rx.DbTryNeverAssigned, error.Message);
	}

	[Fact]
	public static void DefaultDbTry_Switch_ReachesTheExceptionArm_InBothForms()
	{
		DbTry<int> d = default;

		string expression = d switch
		{
			int => "value",
			Exception e => e.Message,
		};
		string statement;
		switch (d)
		{
			case int:
				statement = "value";
				break;
			case Exception e:
				statement = e.Message;
				break;
			default:
				statement = "default";
				break;
		}

		Assert.Equal(Rx.DbTryNeverAssigned, expression);
		Assert.Equal(Rx.DbTryNeverAssigned, statement);
	}

	[Fact]
	public static void DefaultDbTry_ToString_SaysNeverAssigned()
		=> Assert.Equal("DbTry<Int32>: a failure (never assigned)", default(DbTry<int>).ToString());

	[Fact]
	public static void DefaultDbTry_EqualsAnotherDefault_AndNothingElse()
	{
		DbTry<int> a = default;
		DbTry<int> b = default;

		Assert.True(a == b);
		Assert.False(a != b);
		Assert.True(a.Equals(b));
		Assert.True(a.Equals((object)b));
		Assert.Equal(a.GetHashCode(), b.GetHashCode());
		Assert.False(a == new DbTry<int>(0));
		Assert.False(a == new DbTry<int>(new InvalidOperationException()));
	}

	[Fact]
	public static void DefaultDbTry_Widened_IsDefaultDbResult()
	{
		DbTry<int> d = default;
		DbResult<int> widened = d;

		Assert.True(widened == default(DbResult<int>));
		AssertNeverAssignedResult(widened);
	}

	// ---- first table: default(DbOption<T>), member by member ----

	[Fact]
	public static void DefaultDbOption_IsNeitherASuccessNorNone_AndReadingThemDoesNotThrow()
	{
		DbOption<int> d = default;

		Assert.False(d.IsSuccess);
		Assert.False(d.IsNone);
	}

	[Fact]
	public static void DefaultDbOption_Value_Throws_NeverAssigned()
	{
		DbOption<int> d = default;

		InvalidOperationException ex = Assert.Throws<InvalidOperationException>(() => d.Value);
		AssertNeverAssignedThrown(ex, Rx.DbOptionNeverAssigned);
	}

	[Fact]
	public static void DefaultDbOption_HasValue_Throws_NeverAssigned()
	{
		DbOption<int> d = default;

		InvalidOperationException ex = Assert.Throws<InvalidOperationException>(() => d.HasValue);
		AssertNeverAssignedThrown(ex, Rx.DbOptionNeverAssigned);
	}

	[Fact]
	public static void DefaultDbOption_TryGetValue_OfTheValue_Throws_NeverAssigned()
	{
		DbOption<int> d = default;

		InvalidOperationException ex = Assert.Throws<InvalidOperationException>(() => d.TryGetValue(out int _));
		AssertNeverAssignedThrown(ex, Rx.DbOptionNeverAssigned);
	}

	[Fact]
	public static void DefaultDbOption_TryGetValue_OfNone_Throws_NeverAssigned()
	{
		DbOption<int> d = default;

		InvalidOperationException ex = Assert.Throws<InvalidOperationException>(() => d.TryGetValue(out None _));
		AssertNeverAssignedThrown(ex, Rx.DbOptionNeverAssigned);
	}

	[Fact]
	public static void DefaultDbOption_SwitchExpression_Throws_NeverAssigned_NotASwitchExpressionException() // spec §12 item 4
	{
		DbOption<int> d = default;

		InvalidOperationException ex = Assert.Throws<InvalidOperationException>(() => d switch
		{
			int => 1,
			None => 2,
		});

		AssertNeverAssignedThrown(ex, Rx.DbOptionNeverAssigned);
	}

	[Fact]
	public static void DefaultDbOption_SwitchStatement_Throws_NeverAssigned() // spec §12 item 4
	{
		DbOption<int> d = default;

		InvalidOperationException ex = Assert.Throws<InvalidOperationException>(() =>
		{
			switch (d)
			{
				case int:
					break;
				case None:
					break;
			}
		});

		AssertNeverAssignedThrown(ex, Rx.DbOptionNeverAssigned);
	}

	[Fact]
	public static void DefaultDbOption_ToString_NeverThrows_AndSaysNeverAssigned()
		=> Assert.Equal("DbOption<Int32>: never assigned", default(DbOption<int>).ToString());

	[Fact]
	public static void DefaultDbOption_EqualsAnotherDefault_AndNothingElse_AndNeverThrows()
	{
		DbOption<int> a = default;
		DbOption<int> b = default;

		Assert.True(a == b);
		Assert.False(a != b);
		Assert.True(a.Equals(b));
		Assert.True(a.Equals((object)b));
		Assert.Equal(a.GetHashCode(), b.GetHashCode());
		Assert.False(a == new DbOption<int>(0));
		Assert.False(a == new DbOption<int>(new None()));
	}

	[Fact]
	public static void DefaultDbOption_Widened_IsDefaultDbResult_WhichCanBeRead()
	{
		DbOption<int> d = default;
		DbResult<int> widened = d;

		Assert.True(widened == default(DbResult<int>));
		AssertNeverAssignedResult(widened);
	}

	// ---- second table: a never-assigned DbTry through the operators ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbTry_Then_PassesAnUnassignedOn_AsTheDefaultOfTheTypeItReturns_WithoutRunningTheDelegate(Mode mode)
	{
		int calls = 0;
		Func<int, string> map = _ => { calls++; return "m"; };
		Func<int, DbTry<string>> nextTry = _ => { calls++; return new("n"); };
		Func<int, DbResult<string>> nextResult = _ => { calls++; return new("n"); };
		Func<int, DbOption<string>> nextOption = _ => { calls++; return new("n"); };
		DbTry<int> input = default;

		AssertNeverAssignedTry(await Rx.Run(mode, input, r => r.Then(map), t => t.Then(map)));
		AssertNeverAssignedTry(await Rx.Run(mode, input, r => r.Then(nextTry), t => t.Then(nextTry)));
		AssertNeverAssignedResult(await Rx.Run(mode, input, r => r.Then(nextResult), t => t.Then(nextResult)));
		AssertNeverAssignedResult(await Rx.Run(mode, input, r => r.Then(nextOption), t => t.Then(nextOption)));
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbTry_ThenWithAValueTaskFunction_PassesAnUnassignedOn_WithoutRunningTheDelegate(Mode mode)
	{
		int calls = 0;
		Func<int, ValueTask<string>> map = _ => { calls++; return new("m"); };
		Func<int, ValueTask<DbTry<string>>> nextTry = _ => { calls++; return new(new DbTry<string>("n")); };
		Func<int, ValueTask<DbResult<string>>> nextResult = _ => { calls++; return new(new DbResult<string>("n")); };
		DbTry<int> input = default;

		AssertNeverAssignedTry(await Rx.RunAsync(mode, input, r => r.Then(map), t => t.Then(map)));
		AssertNeverAssignedTry(await Rx.RunAsync(mode, input, r => r.Then(nextTry), t => t.Then(nextTry)));
		AssertNeverAssignedResult(await Rx.RunAsync(mode, input, r => r.Then(nextResult), t => t.Then(nextResult)));
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbTry_OnSuccess_AndOnlyIf_PassAnUnassignedOn(Mode mode)
	{
		int calls = 0;
		Action<int> action = _ => calls++;
		Func<int, bool> test = _ => { calls++; return true; };
		DbTry<int> input = default;

		AssertNeverAssignedTry(await Rx.Run(mode, input, r => r.OnSuccess(action), t => t.OnSuccess(action)));
		// OnlyIf can make None, so a DbTry gives a DbResult: the unassigned passes on as the default of that type.
		AssertNeverAssignedResult(await Rx.Run(mode, input, r => r.OnlyIf(test), t => t.OnlyIf(test)));
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbTry_OnFailure_RunsForAnUnassigned_WithTheNeverAssignedException(Mode mode)
	{
		Exception? seen = null;
		Action<Exception> action = ex => seen = ex;

		DbTry<int> result = await Rx.Run(mode, default(DbTry<int>), r => r.OnFailure(action), t => t.OnFailure(action));

		Assert.NotNull(seen);
		Assert.IsType<InvalidOperationException>(seen);
		Assert.Equal(Rx.DbTryNeverAssigned, seen.Message);
		AssertNeverAssignedTry(result);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbTry_OrElseOfAFailure_AndTypedCatch_DoNotRecoverAnUnassigned(Mode mode)
	{
		int calls = 0;
		Func<Exception, DbTry<int>> orElseTry = ex => { calls++; return new(5); };
		Func<Exception, DbResult<int>> orElseResult = ex => { calls++; return new(5); };
		Func<InvalidOperationException, int> typed = _ => { calls++; return 9; };
		DbTry<int> input = default;

		AssertNeverAssignedTry(await Rx.Run(mode, input, r => r.OrElse(orElseTry), t => t.OrElse(orElseTry)));
		AssertNeverAssignedResult(await Rx.Run(mode, input, r => r.OrElse(orElseResult), t => t.OrElse(orElseResult)));
		AssertNeverAssignedTry(await Rx.Run(mode, input, r => r.Catch(typed), t => t.Catch(typed)));
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbTry_CatchAll_ThrowsNeverAssigned_AndNeverReturnsDefaultOfT_WithoutRunningRecover(Mode mode)
	{
		int calls = 0;
		Func<Exception, int> recover = _ => { calls++; return 9; };

		InvalidOperationException ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await Rx.Run(mode, default(DbTry<int>), r => r.Catch(recover), t => t.Catch(recover)));

		AssertNeverAssignedThrown(ex, Rx.DbTryNeverAssigned);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbTry_OrThrow_ThrowsNeverAssigned(Mode mode)
	{
		InvalidOperationException ex = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await Rx.Run(mode, default(DbTry<int>), static r => r.OrThrow(), static t => t.OrThrow()));

		AssertNeverAssignedThrown(ex, Rx.DbTryNeverAssigned);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbTry_MatchOfValueAndFailure_HandsTheFailureHandlerTheNeverAssignedException_AsTheThreeHandlerMatchDoesOnADefaultResult(Mode mode)
	{
		string message = await Rx.Run(
			mode,
			default(DbTry<int>),
			static r => r.Match(static x => $"v{x}", static ex => ex.Message),
			static t => t.Match(static x => $"v{x}", static ex => ex.Message));
		string onResult = await Rx.Run(
			mode,
			default(DbResult<int>),
			static r => r.Match(static x => $"v{x}", static () => "none", static ex => ex.Message),
			static t => t.Match(static x => $"v{x}", static () => "none", static ex => ex.Message));

		Assert.Equal(Rx.DbTryNeverAssigned, message);
		Assert.Equal(Rx.DbResultNeverAssigned, onResult);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbTry_PerItemOperators_PassAnUnassignedOn_WithoutRunningTheDelegate(Mode mode)
	{
		int calls = 0;
		Func<int, int> select = x => { calls++; return x; };
		Func<int, bool> where = x => { calls++; return true; };
		DbTry<List<int>> list = default;
		DbTry<int[]> array = default;

		AssertNeverAssignedTry(await Rx.Run(mode, list, r => r.Select(select), t => t.Select(select)));
		AssertNeverAssignedTry(await Rx.Run(mode, list, r => r.Where(where), t => t.Where(where)));
		AssertNeverAssignedTry(await Rx.Run(mode, array, r => r.Select(select), t => t.Select(select)));
		AssertNeverAssignedTry(await Rx.Run(mode, array, r => r.Where(where), t => t.Where(where)));
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbTry_PerItemAsyncOperators_PassAnUnassignedOn_WithoutRunningTheDelegate(Mode mode)
	{
		int calls = 0;
		Func<int, ValueTask<int>> select = x => { calls++; return new(x); };
		Func<int, ValueTask<bool>> where = x => { calls++; return new(true); };
		DbTry<List<int>> list = default;
		DbTry<int[]> array = default;

		AssertNeverAssignedTry(await Rx.RunAsync(mode, list, r => r.SelectAsync(select), t => t.SelectAsync(select)));
		AssertNeverAssignedTry(await Rx.RunAsync(mode, list, r => r.WhereAsync(where), t => t.WhereAsync(where)));
		AssertNeverAssignedTry(await Rx.RunAsync(mode, array, r => r.SelectAsync(select), t => t.SelectAsync(select)));
		AssertNeverAssignedTry(await Rx.RunAsync(mode, array, r => r.WhereAsync(where), t => t.WhereAsync(where)));
		Assert.Equal(0, calls);
	}

	// ---- second table: a never-assigned DbOption through the operators ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbOption_Then_PassesAnUnassignedOn_AsTheDefaultOfTheTypeItReturns_WithoutRunningTheDelegate(Mode mode)
	{
		int calls = 0;
		Func<int, string> map = _ => { calls++; return "m"; };
		Func<int, DbOption<string>> nextOption = _ => { calls++; return new("n"); };
		Func<int, DbTry<string>> nextTry = _ => { calls++; return new("n"); };
		Func<int, DbResult<string>> nextResult = _ => { calls++; return new("n"); };
		DbOption<int> input = default;

		AssertNeverAssignedOption(await Rx.Run(mode, input, r => r.Then(map), t => t.Then(map)));
		AssertNeverAssignedOption(await Rx.Run(mode, input, r => r.Then(nextOption), t => t.Then(nextOption)));
		AssertNeverAssignedResult(await Rx.Run(mode, input, r => r.Then(nextTry), t => t.Then(nextTry)));
		AssertNeverAssignedResult(await Rx.Run(mode, input, r => r.Then(nextResult), t => t.Then(nextResult)));
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbOption_SideEffects_AndOnlyIf_PassAnUnassignedOn_WithoutRunningTheDelegate(Mode mode)
	{
		int calls = 0;
		Action<int> onSuccess = _ => calls++;
		Action onNone = () => calls++;
		Func<int, bool> test = _ => { calls++; return true; };
		DbOption<int> input = default;

		AssertNeverAssignedOption(await Rx.Run(mode, input, r => r.OnSuccess(onSuccess), t => t.OnSuccess(onSuccess)));
		AssertNeverAssignedOption(await Rx.Run(mode, input, r => r.OnNone(onNone), t => t.OnNone(onNone)));
		AssertNeverAssignedOption(await Rx.Run(mode, input, r => r.OnlyIf(test), t => t.OnlyIf(test)));
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbOption_OrElseReturningAResultType_PassesAnUnassignedOn_AsTheDefaultOfThatType_WithoutRunningTheDelegate(Mode mode)
	{
		int calls = 0;
		Func<DbOption<int>> option = () => { calls++; return new(5); };
		Func<DbTry<int>> tried = () => { calls++; return new(5); };
		Func<DbResult<int>> result = () => { calls++; return new(5); };
		DbOption<int> input = default;

		AssertNeverAssignedOption(await Rx.Run(mode, input, r => r.OrElse(option), t => t.OrElse(option)));
		AssertNeverAssignedTry(await Rx.Run(mode, input, r => r.OrElse(tried), t => t.OrElse(tried)));
		AssertNeverAssignedResult(await Rx.Run(mode, input, r => r.OrElse(result), t => t.OrElse(result)));
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.Tasks), MemberType = typeof(Modes))]
	public static async Task DbOption_OrElseWithAValueTaskFunction_PassesAnUnassignedOn_WithoutRunningTheDelegate(Mode mode)
	{
		int calls = 0;
		Func<ValueTask<DbOption<int>>> option = () => { calls++; return new(new DbOption<int>(5)); };
		Func<ValueTask<DbTry<int>>> tried = () => { calls++; return new(new DbTry<int>(5)); };
		Func<ValueTask<DbResult<int>>> result = () => { calls++; return new(new DbResult<int>(5)); };
		DbOption<int> input = default;

		AssertNeverAssignedOption(await Rx.Run(mode, input, static _ => throw new NotSupportedException(), t => t.OrElse(option)));
		AssertNeverAssignedTry(await Rx.Run(mode, input, static _ => throw new NotSupportedException(), t => t.OrElse(tried)));
		AssertNeverAssignedResult(await Rx.Run(mode, input, static _ => throw new NotSupportedException(), t => t.OrElse(result)));
		Assert.Equal(0, calls);
	}

	public static TheoryData<Mode, int> PlainValueOperators
	{
		get
		{
			TheoryData<Mode, int> data = [];
			foreach (Mode mode in new[] { Mode.Plain, Mode.Completed, Mode.Suspended })
			{
				for (int form = 0; form < 8; form++)
				{
					data.Add(mode, form);
				}
			}

			return data;
		}
	}

	[Theory]
	[MemberData(nameof(PlainValueOperators))]
	public static async Task DbOption_TheOperatorsThatGiveAPlainValue_ThrowNeverAssigned_WithoutRunningTheDelegate(Mode mode, int form)
	{
		int calls = 0;
		Func<int> factory = () => { calls++; return 9; };
		Func<Exception> none = () => { calls++; return new KeyNotFoundException(); };
		Func<string, Exception> noneWithState = _ => { calls++; return new KeyNotFoundException(); };
		Func<int, int> value = x => { calls++; return x; };
		Func<int> noneHandler = () => { calls++; return 0; };
		DbOption<int> input = default;

		Task run = form switch
		{
			0 => Rx.Run(mode, input, r => r.OrElse(factory), t => t.OrElse(factory)),
			1 => Rx.Run(mode, input, r => r.Or(9), t => t.Or(9)),
			2 => Rx.Run(mode, input, r => r.Or(factory), t => t.Or(factory)),
			3 => Rx.Run(mode, input, r => r.OrDefault(), t => t.OrDefault()),
			4 => Rx.Run(mode, input, r => r.OrNull(), t => t.OrNull()),
			5 => Rx.Run(mode, input, r => r.OrThrow(), t => t.OrThrow()),
			6 => Rx.Run(mode, input, r => r.OrThrow(none), t => t.OrThrow(none)),
			7 => Rx.Run(mode, input, r => r.Match(value, noneHandler), t => t.Match(value, noneHandler)),
			_ => throw new ArgumentOutOfRangeException(nameof(form)),
		};

		InvalidOperationException ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await run);
		AssertNeverAssignedThrown(ex, Rx.DbOptionNeverAssigned);
		Assert.Equal(0, calls);

		// The state form of OrThrow, with its own delegate.
		InvalidOperationException withState = await Assert.ThrowsAsync<InvalidOperationException>(
			async () => await Rx.Run(mode, input, r => r.OrThrow("s", noneWithState), t => t.OrThrow("s", noneWithState)));
		AssertNeverAssignedThrown(withState, Rx.DbOptionNeverAssigned);
		Assert.Equal(0, calls);
	}

	// A completed task must not make these throw at the call: the await does, as it does for the shipped operators that give the plain value.
	[Fact]
	public static void OnACompletedTask_NeverAssigned_IsCarriedByTheTask_ForEveryOperatorThatGivesThePlainValue()
	{
		ValueTask<DbOption<int>> option = new(default(DbOption<int>));
		ValueTask<DbTry<int>> tried = new(default(DbTry<int>));

		AssertCarried(option.OrElse(static () => 1));
		AssertCarried(option.Or(1));
		AssertCarried(option.Or(static () => 1));
		AssertCarried(option.OrDefault());
		AssertCarried(option.OrNull());
		AssertCarried(option.OrThrow());
		AssertCarried(option.OrThrow(static () => new TimeoutException()));
		AssertCarried(option.OrThrow("s", static _ => new TimeoutException()));
		AssertCarried(option.Match(static x => x, static () => 0));
		AssertCarried(tried.Catch(static _ => 1));
		AssertCarried(tried.OrThrow());
	}

	// Not async: an exception thrown at the call would fail the test before it got here.
	static void AssertCarried<T>(ValueTask<T> task)
	{
		Assert.True(task.IsFaulted);
		Assert.IsType<InvalidOperationException>(task.AsTask().Exception!.InnerException);
	}

	// ---- second table: the new overloads on DbResult ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbResult_OrElseThatRemovesNone_PassesAnUnassignedOn_AsTheDefaultDbTry_WithoutRunningTheDelegate(Mode mode)
	{
		int calls = 0;
		Func<int> factory = () => { calls++; return 5; };
		Func<DbTry<int>> tried = () => { calls++; return new(5); };
		DbResult<int> input = default;

		AssertNeverAssignedTry(await Rx.Run(mode, input, r => r.OrElse(factory), t => t.OrElse(factory)));
		AssertNeverAssignedTry(await Rx.Run(mode, input, r => r.OrElse(tried), t => t.OrElse(tried)));
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.Tasks), MemberType = typeof(Modes))]
	public static async Task DbResult_OrElseWithAValueTaskDbTryFunction_PassesAnUnassignedOn_AsTheDefaultDbTry(Mode mode)
	{
		int calls = 0;
		Func<ValueTask<DbTry<int>>> tried = () => { calls++; return new(new DbTry<int>(5)); };

		DbTry<int> result = await Rx.Run(mode, default(DbResult<int>), static _ => throw new NotSupportedException(), t => t.OrElse(tried));

		AssertNeverAssignedTry(result);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbResult_CatchAll_GivesTheDefaultDbOption_ForAnUnassigned_WithoutRunningRecover(Mode mode)
	{
		int calls = 0;
		Func<Exception, int> recover = _ => { calls++; return 9; };

		DbOption<int> result = await Rx.Run(mode, default(DbResult<int>), r => r.Catch(recover), t => t.Catch(recover));

		AssertNeverAssignedOption(result);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task DbResult_ThenJoiningATryOrAnOption_PassesAnUnassignedOn_AsAFailure(Mode mode)
	{
		int calls = 0;
		Func<int, DbTry<int>> nextTry = _ => { calls++; return new(5); };
		Func<int, DbOption<int>> nextOption = _ => { calls++; return new(5); };
		DbResult<int> input = default;

		AssertNeverAssignedResult(await Rx.Run(mode, input, r => r.Then(nextTry), t => t.Then(nextTry)));
		AssertNeverAssignedResult(await Rx.Run(mode, input, r => r.Then(nextOption), t => t.Then(nextOption)));
		Assert.Equal(0, calls);
	}
}
