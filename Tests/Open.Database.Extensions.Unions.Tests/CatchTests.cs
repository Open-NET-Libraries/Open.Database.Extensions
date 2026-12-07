namespace Open.Database.Extensions.Unions.Tests;

// Catch and Catch<TException>, on a result and on the task of one (completed and suspended).
[ExcludeFromCodeCoverage]
public static class CatchTests
{
	static readonly InvalidOperationException Boom = new("x");

	const string NeverAssigned
		= "This DbResult was never assigned. Return a value, new None(), or an exception.";

	// The catch-all Catch gives a DbOption; the tests that share assertions with the typed one read it widened.
	static async Task<DbResult<int>> Catch(Mode mode, DbResult<int> input, Func<Exception, int> recover)
		=> await Modes.Run(mode, input, r => r.Catch(recover), t => t.Catch(recover));

	static Task<DbResult<int>> CatchOf<TException>(Mode mode, DbResult<int> input, Func<TException, int> recover)
		where TException : Exception
		=> Modes.Run(
			mode,
			input,
			r => r.Catch(recover),
			t => t.Catch(recover));

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Catch_AFailure_BecomesTheValue_TheDelegateGetsTheException(Mode mode)
	{
		Exception? seen = null;

		DbResult<int> result = await Catch(mode, new DbResult<int>(Boom), ex =>
		{
			seen = ex;
			return 9;
		});

		Assert.Equal(9, result.OrThrow());
		Assert.Same(Boom, seen);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Catch_AValueAndNone_AreUntouched(Mode mode)
	{
		int calls = 0;

		DbResult<int> value = await Catch(mode, new DbResult<int>(1), _ => { calls++; return 9; });
		DbResult<int> none = await Catch(mode, new DbResult<int>(new None()), _ => { calls++; return 9; });

		Assert.Equal(1, value.OrThrow());
		Assert.True(none.IsNone);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Catch_ANeverAssignedResult_PassesThrough_AsTheSameFailure_WithoutRunningTheDelegate(Mode mode)
	{
		int calls = 0;

		DbResult<int> result = await Catch(mode, default, _ =>
		{
			calls++;
			return 9;
		});

		Assert.True(result.IsFailure);
		Assert.IsType<InvalidOperationException>(result.Error);
		Assert.Equal(NeverAssigned, result.Error.Message);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Catch_CatchesEveryFailure_AnOperationCanceledExceptionWithALiveTokenToo(Mode mode)
	{
		var timeout = new OperationCanceledException("timed out");

		DbResult<int> result = await Catch(mode, new DbResult<int>(timeout), static _ => 3);

		Assert.Equal(3, result.OrThrow());
	}

	// ---- Catch<TException> ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task CatchOfType_ACaughtType_BecomesTheValue(Mode mode)
	{
		InvalidOperationException? seen = null;

		DbResult<int> exact = await CatchOf<InvalidOperationException>(mode, new DbResult<int>(Boom), ex =>
		{
			seen = ex;
			return 4;
		});
		DbResult<int> byBase = await CatchOf<Exception>(mode, new DbResult<int>(Boom), static _ => 5);
		DbResult<int> bySubtype = await CatchOf<InvalidOperationException>(
			mode, new DbResult<int>(new ObjectDisposedException("x")), static _ => 6);

		Assert.Equal(4, exact.OrThrow());
		Assert.Same(Boom, seen);
		Assert.Equal(5, byBase.OrThrow());
		Assert.Equal(6, bySubtype.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task CatchOfType_AnotherType_PassesOn_TheSameFailure(Mode mode)
	{
		int calls = 0;

		DbResult<int> result = await CatchOf<ArgumentException>(mode, new DbResult<int>(Boom), _ => { calls++; return 4; });

		Assert.Same(Boom, result.Error);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task CatchOfType_AValueAndNone_AreUntouched(Mode mode)
	{
		int calls = 0;

		DbResult<int> value = await CatchOf<Exception>(mode, new DbResult<int>(1), _ => { calls++; return 9; });
		DbResult<int> none = await CatchOf<Exception>(mode, new DbResult<int>(new None()), _ => { calls++; return 9; });

		Assert.Equal(1, value.OrThrow());
		Assert.True(none.IsNone);
		Assert.Equal(0, calls);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task CatchOfType_ANeverAssignedResult_IsNeverCaught_WhateverTheType(Mode mode)
	{
		int calls = 0;

		DbResult<int> asInvalidOperation = await CatchOf<InvalidOperationException>(mode, default, _ => { calls++; return 7; });
		DbResult<int> asException = await CatchOf<Exception>(mode, default, _ => { calls++; return 7; });
		DbResult<int> asArgument = await CatchOf<ArgumentException>(mode, default, _ => { calls++; return 7; });

		Assert.Equal(0, calls);
		Assert.Equal(NeverAssigned, asInvalidOperation.Error?.Message);
		Assert.Equal(NeverAssigned, asException.Error?.Message);
		Assert.Equal(NeverAssigned, asArgument.Error?.Message);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task CatchOfType_OperationCanceledException_CatchesAProviderTimeout(Mode mode)
	{
		var timeout = new OperationCanceledException("timed out");

		DbResult<int> result = await CatchOf<OperationCanceledException>(mode, new DbResult<int>(timeout), static _ => 8);

		Assert.Equal(8, result.OrThrow());
	}

	[Fact]
	public static void CatchOfType_BindsWithoutTypeArguments_WhenTheLambdaTypesItsParameter()
	{
		DbResult<int> failed = new(new InvalidOperationException());

		DbResult<int> caught = failed.Catch(static (InvalidOperationException _) => 1);
		DbResult<int> missed = failed.Catch(static (ArgumentException _) => 1);

		Assert.Equal(1, caught.OrThrow());
		Assert.True(missed.IsFailure);
	}
}
