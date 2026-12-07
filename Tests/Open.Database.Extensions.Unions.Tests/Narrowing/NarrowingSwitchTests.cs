#pragma warning disable IDE0066 // A switch statement is the shape under test.
#pragma warning disable IDE0010 // A partial switch statement is the shape under test.

namespace Open.Database.Extensions.Unions.Tests.Narrowing;

// Spec 15 item 2 ("keep it switchable"), at run time, on a DbTry<int>: a constant arm and a guarded exception arm, then OrThrow() for what is left.
// The compile side (zero warnings, no CS8509) is in NarrowingCompileTests; the allocation side is in NarrowingAllocationTests.
// The exception type is TimeoutException, which the project has; the docs sample shows SqlException ex when ex.Number == ....
[ExcludeFromCodeCoverage]
public static class NarrowingSwitchTests
{
	// A switch statement that takes only the arms it needs, then OrThrow() as a statement for whatever is left.
	static void Statement(DbTry<int> result, out string arm)
	{
		arm = "none";

		switch (result)
		{
			case -1:
				arm = "constant";
				break;
			case TimeoutException ex when ex.Message == "slow":
				arm = "guarded";
				break;
		}

		result.OrThrow();
	}

	static string Expression(DbTry<int> result)
		=> result switch
		{
			-1 => "constant",
			int => "value",
			TimeoutException ex when ex.Message == "slow" => "guarded",
			Exception => "failure",
		};

	[Fact]
	public static void Statement_TheConstantArmIsTakenForMinusOne_AndOrThrowPasses() // spec §12 item 8
	{
		Statement(new DbTry<int>(-1), out string arm);

		Assert.Equal("constant", arm);
	}

	[Fact]
	public static void Statement_AValueThatMatchesNoArm_PassesOrThrow() // spec §12 item 8
	{
		Statement(new DbTry<int>(5), out string arm);

		Assert.Equal("none", arm);
	}

	[Fact]
	public static void Statement_TheGuardedExceptionArmIsTaken_AndOrThrowThrowsTheException() // spec §12 item 8
	{
		TimeoutException slow = new("slow");
		string arm = "unset";

		TimeoutException thrown = Assert.Throws<TimeoutException>(() => Statement(new DbTry<int>(slow), out arm));

		Assert.Same(slow, thrown);
		Assert.Equal("guarded", arm);
	}

	[Fact]
	public static void Statement_AnExceptionWhoseGuardIsFalse_IsThrownByOrThrow() // spec §12 item 8
	{
		TimeoutException fast = new("fast");
		string arm = "unset";

		TimeoutException thrown = Assert.Throws<TimeoutException>(() => Statement(new DbTry<int>(fast), out arm));

		Assert.Same(fast, thrown);
		Assert.Equal("none", arm);
	}

	[Fact]
	public static void Statement_AnotherExceptionType_IsThrownByOrThrow() // spec §12 item 8
	{
		InvalidOperationException other = new("other");
		string arm = "unset";

		InvalidOperationException thrown = Assert.Throws<InvalidOperationException>(() => Statement(new DbTry<int>(other), out arm));

		Assert.Same(other, thrown);
		Assert.Equal("none", arm);
	}

	[Fact]
	public static void Statement_ADefaultDbTry_IsThrownByOrThrow_AsNeverAssigned() // spec §12 item 8
	{
		string arm = "unset";

		InvalidOperationException thrown = Assert.Throws<InvalidOperationException>(() => Statement(default, out arm));

		Assert.Equal(Rx.DbTryNeverAssigned, thrown.Message);
		Assert.Equal("none", arm);
	}

	[Fact]
	public static void Expression_PicksTheRightArm_ForMinusOne_AValue_AGuardedException_AnUnguardedOne_AnotherType_AndDefault() // spec §12 item 8
	{
		Assert.Equal("constant", Expression(new DbTry<int>(-1)));
		Assert.Equal("value", Expression(new DbTry<int>(5)));
		Assert.Equal("value", Expression(new DbTry<int>(0)));
		Assert.Equal("guarded", Expression(new DbTry<int>(new TimeoutException("slow"))));
		Assert.Equal("failure", Expression(new DbTry<int>(new TimeoutException("fast"))));
		Assert.Equal("failure", Expression(new DbTry<int>(new InvalidOperationException())));
		Assert.Equal("failure", Expression(default));
	}

	[Fact]
	public static void AGuardedArm_SeesTheExceptionItselfAndItsMessage()
	{
		TimeoutException slow = new("slow");
		Exception? seen = null;

		switch (new DbTry<int>(slow))
		{
			case TimeoutException ex when ex.Message == "slow":
				seen = ex;
				break;
		}

		Assert.Same(slow, seen);
	}

	[Fact]
	public static void APartialSwitchStatement_OnADbTry_RunsWithNoArmTaken_WhenNothingMatches()
	{
		bool taken = false;

		switch (new DbTry<int>(5))
		{
			case TimeoutException:
				taken = true;
				break;
		}

		Assert.False(taken);
	}

	[Fact]
	public static void AConstantArm_OnADbOption_IsTaken_AndNoneIsReachedByItsOwnArm()
	{
		static string Read(DbOption<int> r)
			=> r switch
			{
				-1 => "constant",
				int => "value",
				None => "none",
			};

		Assert.Equal("constant", Read(new DbOption<int>(-1)));
		Assert.Equal("value", Read(new DbOption<int>(5)));
		Assert.Equal("none", Read(new DbOption<int>(new None())));
		Assert.Throws<InvalidOperationException>(() => Read(default));
	}

	[Fact]
	public static void TheSameArms_WorkOnTheValueAfterAnOperator()
	{
		DbTry<int> chained = new DbTry<int>(4).Then(static x => x - 5);

		Assert.Equal("constant", Expression(chained));
	}
}
