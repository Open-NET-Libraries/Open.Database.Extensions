#pragma warning disable CA2012 // The calls here either complete on the calling thread or throw before a ValueTask exists; none is awaited twice.

namespace Open.Database.Extensions.Unions.Tests;

// OnNone: a side effect for no row, on a result and on the task of one, with a plain function and with one that returns a ValueTask.
[ExcludeFromCodeCoverage]
public static class OnNoneTests
{
	static readonly InvalidOperationException Boom = new("x");
	static readonly DbResult<int> NoneResult = new(new None());

	// The four forms, each in the three modes. A form passes "s" as its state, and the action records what it got.
	public static TheoryData<Mode, int> Forms
	{
		get
		{
			TheoryData<Mode, int> data = [];
			foreach (Mode mode in new[] { Mode.Plain, Mode.Completed, Mode.Suspended })
			{
				for (int form = 0; form < 4; form++)
				{
					data.Add(mode, form);
				}
			}

			return data;
		}
	}

	static async Task<DbResult<int>> OnNone(Mode mode, int form, DbResult<int> input, Action<string?> effect)
	{
		void Plain() => effect(null);
		void WithState(string s) => effect(s);
		async ValueTask Asynchronous()
		{
			await Task.Yield();
			effect(null);
		}

		async ValueTask AsynchronousWithState(string s)
		{
			await Task.Yield();
			effect(s);
		}

		Action plain = Plain;
		Action<string> withState = WithState;
		Func<ValueTask> asynchronous = Asynchronous;
		Func<string, ValueTask> asynchronousWithState = AsynchronousWithState;

		if (mode == Mode.Plain)
		{
			return form switch
			{
				0 => input.OnNone(plain),
				1 => input.OnNone("s", withState),
				2 => await input.OnNone(asynchronous),
				_ => await input.OnNone("s", asynchronousWithState),
			};
		}

		ValueTask<DbResult<int>> task = Modes.Of(mode, input);

		return await (form switch
		{
			0 => task.OnNone(plain),
			1 => task.OnNone("s", withState),
			2 => task.OnNone(asynchronous),
			_ => task.OnNone("s", asynchronousWithState),
		});
	}

	[Theory]
	[MemberData(nameof(Forms))]
	public static async Task NoRow_RunsTheAction_AndPassesTheResultOn(Mode mode, int form)
	{
		List<string?> seen = [];

		DbResult<int> result = await OnNone(mode, form, NoneResult, seen.Add);

		Assert.True(result.IsNone);
		Assert.Equal(form % 2 == 0 ? null : "s", Assert.Single(seen));
	}

	[Theory]
	[MemberData(nameof(Forms))]
	public static async Task AValue_AFailure_AndNeverAssigned_DoNotRunIt(Mode mode, int form)
	{
		int calls = 0;

		DbResult<int> value = await OnNone(mode, form, new DbResult<int>(5), _ => calls++);
		DbResult<int> failure = await OnNone(mode, form, new DbResult<int>(Boom), _ => calls++);
		DbResult<int> unassigned = await OnNone(mode, form, default, _ => calls++);

		Assert.Equal(5, value.OrThrow());
		Assert.Same(Boom, failure.Error);
		Assert.Equal(default, unassigned);
		Assert.Equal(0, calls);
	}

	// No row made by OnlyIf is no row like any other, so OnNone sees it only when it comes after.
	[Fact]
	public static void TheNoRowThatOnlyIfMakes_RunsAnOnNoneThatFollowsIt()
	{
		int before = 0;
		int after = 0;

		new DbResult<int>(5)
			.OnNone(() => before++)
			.OnlyIf(static x => x > 10)
			.OnNone(() => after++);

		Assert.Equal((0, 1), (before, after));
	}

	[Theory]
	[MemberData(nameof(Forms))]
	public static async Task WhatTheActionThrows_BecomesTheFailure(Mode mode, int form)
	{
		NotSupportedException thrown = new("thrown");

		DbResult<int> result = await OnNone(mode, form, NoneResult, _ => throw thrown);

		Assert.Same(thrown, result.Error);
	}

	[Theory]
	[MemberData(nameof(Forms))]
	public static async Task ACancellationWithItsTokenCanceled_IsThrown(Mode mode, int form)
	{
		using CancellationTokenSource source = new();
		await source.CancelAsync();
		OperationCanceledException canceled = new(source.Token);

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			() => OnNone(mode, form, NoneResult, _ => throw canceled));
	}

	[Fact]
	public static void AMissingAction_IsRefusedAtTheCall_OnBothReceivers()
	{
		ValueTask<DbResult<int>> task = new(NoneResult);

		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => NoneResult.OnNone((Action)null!)).ParamName);
		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => NoneResult.OnNone("s", (Action<string>)null!)).ParamName);
		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => NoneResult.OnNone((Func<ValueTask>)null!)).ParamName);
		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => NoneResult.OnNone("s", (Func<string, ValueTask>)null!)).ParamName);
		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => task.OnNone((Action)null!)).ParamName);
		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => task.OnNone("s", (Action<string>)null!)).ParamName);
		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => task.OnNone((Func<ValueTask>)null!)).ParamName);
		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => task.OnNone("s", (Func<string, ValueTask>)null!)).ParamName);
	}

	// ---- which overload a call binds ----

	const string Members = "static Task LogAsync() => Task.CompletedTask; static ValueTask LogValueTask() => default; static void Log() { } ";

	// A plain result stays a result with a plain action, and becomes a task with an async one: never async void.
	[Theory]
	[InlineData("static DbResult<int> M(DbResult<int> r) => r.OnNone(() => { });")]
	[InlineData("static DbResult<int> M(DbResult<int> r) => r.OnNone(Log);")]
	[InlineData("static DbResult<int> M(DbResult<int> r) => r.OnNone(\"s\", static s => { });")]
	[InlineData("static ValueTask<DbResult<int>> M(DbResult<int> r) => r.OnNone(async () => await Task.Yield());")]
	[InlineData("static ValueTask<DbResult<int>> M(DbResult<int> r) => r.OnNone(async () => await LogAsync());")]
	[InlineData("static ValueTask<DbResult<int>> M(DbResult<int> r) => r.OnNone(LogValueTask);")]
	[InlineData("static ValueTask<DbResult<int>> M(DbResult<int> r) => r.OnNone(\"s\", static async s => await Task.Yield());")]
	[InlineData("static ValueTask<DbResult<int>> M(ValueTask<DbResult<int>> t) => t.OnNone(() => { }).OnNone(async () => await LogAsync()).OnNone(\"s\", static s => { }).OnNone(\"s\", static async s => await Task.Yield());")]
	// A lambda that only throws binds the ValueTask form on a plain result, as it does for OnSuccess and OnFailure.
	[InlineData("static ValueTask<DbResult<int>> M(DbResult<int> r) => r.OnNone(() => throw new InvalidOperationException());")]
	public static void EveryShape_BindsAsItReads(string method)
		=> Assert.Empty(ShapeCompileTests.Diagnose(Members + method));
}

[Collection("Allocation")]
[ExcludeFromCodeCoverage]
public static class OnNoneAllocationTests
{
	static readonly DbResult<int> NoneResult = new(new None());
	static readonly DbResult<int> Five = new(5);

	[Fact]
	public static void WithAStaticLambda_ItAllocatesNothing()
	{
		Alloc.AssertZero(() => Sink<DbResult<int>>.Value = NoneResult.OnNone(static () => { }));
		Alloc.AssertZero(() => Sink<DbResult<int>>.Value = NoneResult.OnNone(Sink<int>.Value, static s => { }));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = NoneResult.OnNone(static () => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = new ValueTask<DbResult<int>>(NoneResult).OnNone(static () => ValueTask.CompletedTask));
		Alloc.AssertZero(() => Sink<DbResult<int>>.Value = Five.OnNone(static () => { }));
	}
}
