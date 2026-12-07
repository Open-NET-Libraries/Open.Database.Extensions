#pragma warning disable CA2012 // The null-argument checks throw from inside a lambda before a ValueTask exists; nothing here is stored or awaited twice.
namespace Open.Database.Extensions.Unions.Tests;

// OnSuccess, OnFailure (each with and without a state) and Then, given a function that returns a ValueTask: the function is awaited before the chain continues,
// on a result and on the task of one, completed and suspended. What it throws, or what its task faults with, is the failure case, except a cancellation.
[ExcludeFromCodeCoverage]
public static class AsyncOperatorTests
{
	static readonly InvalidOperationException Boom = new("x");

	static readonly InvalidOperationException Second = new("second");

	const string NeverAssigned
		= "This DbResult was never assigned. Return a value, new None(), or an exception.";

	sealed class Log
	{
		public List<string> Lines { get; } = [];
	}

	static async ValueTask Yielded() => await Task.Yield();

	// ---- the four operators, in each mode ----

	static Task<DbResult<T>> OnSuccess<T>(Mode mode, DbResult<T> input, Func<T, ValueTask> action, bool completesAtOnce = true)
		=> Modes.RunAsync(mode, input, r => r.OnSuccess(action), t => t.OnSuccess(action), completesAtOnce);

	static Task<DbResult<T>> OnSuccess<T, TState>(Mode mode, DbResult<T> input, TState state, Func<TState, T, ValueTask> action, bool completesAtOnce = true)
		=> Modes.RunAsync(mode, input, r => r.OnSuccess(state, action), t => t.OnSuccess(state, action), completesAtOnce);

	static Task<DbResult<T>> OnFailure<T>(Mode mode, DbResult<T> input, Func<Exception, ValueTask> action, bool completesAtOnce = true)
		=> Modes.RunAsync(mode, input, r => r.OnFailure(action), t => t.OnFailure(action), completesAtOnce);

	static Task<DbResult<T>> OnFailure<T, TState>(Mode mode, DbResult<T> input, TState state, Func<TState, Exception, ValueTask> action, bool completesAtOnce = true)
		=> Modes.RunAsync(mode, input, r => r.OnFailure(state, action), t => t.OnFailure(state, action), completesAtOnce);

	static Task<DbResult<U>> Then<T, U>(Mode mode, DbResult<T> input, Func<T, ValueTask<U>> map, bool completesAtOnce = true)
		=> Modes.RunAsync(mode, input, r => r.Then(map), t => t.Then(map), completesAtOnce);

	static Task<DbResult<U>> Then<T, U>(Mode mode, DbResult<T> input, Func<T, ValueTask<DbResult<U>>> next, bool completesAtOnce = true)
		=> Modes.RunAsync(mode, input, r => r.Then(next), t => t.Then(next), completesAtOnce);

	// The three ways an action fails: it throws before it returns a task, its task is faulted, and it throws after it has yielded.
	public static TheoryData<Mode, int> Failing
	{
		get
		{
			TheoryData<Mode, int> data = new();

			foreach (Mode mode in new[] { Mode.Plain, Mode.Completed, Mode.Suspended })
			{
				for (int how = 0; how < 3; how++)
				{
					data.Add(mode, how);
				}
			}

			return data;
		}
	}

	static Func<T, ValueTask> Throwing<T>(int how)
		=> how switch
		{
			0 => _ => throw Boom,
			1 => _ => ValueTask.FromException(Boom),
			_ => async _ =>
			{
				await Task.Yield();
				throw Boom;
			},
		};

	static Func<T, ValueTask<U>> ThrowingMap<T, U>(int how)
		=> how switch
		{
			0 => _ => throw Boom,
			1 => _ => ValueTask.FromException<U>(Boom),
			_ => async _ =>
			{
				await Task.Yield();
				throw Boom;
			},
		};

	static Func<T, ValueTask<DbResult<U>>> ThrowingNext<T, U>(int how)
		=> how switch
		{
			0 => _ => throw Boom,
			1 => _ => ValueTask.FromException<DbResult<U>>(Boom),
			_ => async _ =>
			{
				await Task.Yield();
				throw Boom;
			},
		};

	// ---- OnSuccess ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccess_IsAwaited_BeforeTheChainContinues(Mode mode)
	{
		List<string> order = [];

		DbResult<int> result = await OnSuccess(mode, new DbResult<int>(5), async x =>
		{
			order.Add($"start {x}");
			await Task.Yield();
			order.Add("end");
		}, completesAtOnce: false);
		order.Add("after");

		Assert.Equal(["start 5", "end", "after"], order);
		Assert.Equal(5, result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccess_AFunctionThatCompletesAtOnce_CompletesAtOnce(Mode mode)
	{
		List<int> seen = [];

		DbResult<int> result = await OnSuccess(mode, new DbResult<int>(5), x =>
		{
			seen.Add(x);
			return ValueTask.CompletedTask;
		});

		Assert.Equal([5], seen);
		Assert.Equal(5, result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccess_AFoundNull_GivesTheFunctionNull(Mode mode)
	{
		string? seen = "unset";

		DbResult<string?> result = await OnSuccess<string?>(mode, new DbResult<string?>((string?)null), async text =>
		{
			await Task.Yield();
			seen = text;
		}, completesAtOnce: false);

		Assert.Null(seen);
		Assert.True(result.IsSuccess);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccess_DoesNotRun_OnNone_AFailure_OrAnUnassignedResult(Mode mode)
	{
		int calls = 0;
		ValueTask Count(int _)
		{
			calls++;
			return ValueTask.CompletedTask;
		}

		DbResult<int> none = await OnSuccess<int>(mode, new DbResult<int>(new None()), Count);
		DbResult<int> failure = await OnSuccess<int>(mode, new DbResult<int>(Boom), Count);
		DbResult<int> unassigned = await OnSuccess<int>(mode, default, Count);

		Assert.Equal(0, calls);
		Assert.True(none.IsNone);
		Assert.Same(Boom, failure.Error);
		Assert.Equal(NeverAssigned, unassigned.Error!.Message);
	}

	[Theory]
	[MemberData(nameof(Failing))]
	public static async Task OnSuccess_AFunctionThatFails_IsTheFailure(Mode mode, int how)
	{
		DbResult<int> result = await OnSuccess(mode, new DbResult<int>(5), Throwing<int>(how), completesAtOnce: how != 2);

		Assert.Same(Boom, result.Error);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccess_ADefaultValueTask_IsDoneAtOnce(Mode mode)
	{
		DbResult<int> result = await OnSuccess(mode, new DbResult<int>(5), static _ => default);

		Assert.Equal(5, result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccessWithState_GetsTheStateAndTheValue_AndIsAwaited(Mode mode)
	{
		Log log = new();

		DbResult<int> result = await OnSuccess(mode, new DbResult<int>(5), log, static async (log, x) =>
		{
			await Task.Yield();
			log.Lines.Add($"value {x}");
		}, completesAtOnce: false);

		Assert.Equal(["value 5"], log.Lines);
		Assert.Equal(5, result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnSuccessWithState_DoesNotRun_OnNone_AFailure_OrAnUnassignedResult(Mode mode)
	{
		Log log = new();
		static ValueTask Add(Log log, int _)
		{
			log.Lines.Add("ran");
			return ValueTask.CompletedTask;
		}

		await OnSuccess(mode, new DbResult<int>(new None()), log, Add);
		await OnSuccess(mode, new DbResult<int>(Boom), log, Add);
		await OnSuccess<int, Log>(mode, default, log, Add);

		Assert.Empty(log.Lines);
	}

	[Theory]
	[MemberData(nameof(Failing))]
	public static async Task OnSuccessWithState_AFunctionThatFails_IsTheFailure(Mode mode, int how)
	{
		Func<int, ValueTask> inner = Throwing<int>(how);

		DbResult<int> result = await OnSuccess(mode, new DbResult<int>(5), "state", (_, x) => inner(x), completesAtOnce: how != 2);

		Assert.Same(Boom, result.Error);
	}

	// ---- OnFailure ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailure_IsAwaited_AndTheFailureComesOutUnchanged(Mode mode)
	{
		List<string> order = [];

		DbResult<int> result = await OnFailure(mode, new DbResult<int>(Boom), async ex =>
		{
			order.Add($"start {ex.Message}");
			await Task.Yield();
			order.Add("end");
		}, completesAtOnce: false);
		order.Add("after");

		Assert.Equal(["start x", "end", "after"], order);
		Assert.Same(Boom, result.Error);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailure_RunsForAnUnassignedResult_WithTheNeverAssignedException(Mode mode)
	{
		string? seen = null;

		DbResult<int> result = await OnFailure<int>(mode, default, ex =>
		{
			seen = ex.Message;
			return ValueTask.CompletedTask;
		});

		Assert.Equal(NeverAssigned, seen);
		Assert.True(result.IsFailure);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailure_DoesNotRun_OnAValueOrNone(Mode mode)
	{
		int calls = 0;
		ValueTask Count(Exception _)
		{
			calls++;
			return ValueTask.CompletedTask;
		}

		DbResult<int> value = await OnFailure(mode, new DbResult<int>(5), Count);
		DbResult<int> none = await OnFailure<int>(mode, new DbResult<int>(new None()), Count);

		Assert.Equal(0, calls);
		Assert.Equal(5, value.OrThrow());
		Assert.True(none.IsNone);
	}

	[Theory]
	[MemberData(nameof(Failing))]
	public static async Task OnFailure_AFunctionThatFails_ReplacesTheFailure(Mode mode, int how)
	{
		Func<Exception, ValueTask> inner = Throwing<Exception>(how);

		DbResult<int> result = await OnFailure(mode, new DbResult<int>(Second), inner, completesAtOnce: how != 2);

		Assert.Same(Boom, result.Error);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailure_AChain_GivesALaterOneWhatAnEarlierOneThrew(Mode mode)
	{
		List<string> seen = [];

		DbResult<int> first = await OnFailure(mode, new DbResult<int>(Boom), ex =>
		{
			seen.Add(ex.Message);
			throw Second;
		});
		DbResult<int> second = await OnFailure(mode, first, ex =>
		{
			seen.Add(ex.Message);
			return ValueTask.CompletedTask;
		});

		Assert.Equal(["x", "second"], seen);
		Assert.Same(Second, second.Error);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task OnFailureWithState_GetsTheStateAndTheException_AndIsAwaited(Mode mode)
	{
		Log log = new();

		DbResult<int> result = await OnFailure(mode, new DbResult<int>(Boom), log, static async (log, ex) =>
		{
			await Task.Yield();
			log.Lines.Add(ex.Message);
		}, completesAtOnce: false);

		Assert.Equal(["x"], log.Lines);
		Assert.Same(Boom, result.Error);
	}

	[Theory]
	[MemberData(nameof(Failing))]
	public static async Task OnFailureWithState_AFunctionThatFails_ReplacesTheFailure(Mode mode, int how)
	{
		Func<Exception, ValueTask> inner = Throwing<Exception>(how);

		DbResult<int> result = await OnFailure(mode, new DbResult<int>(Second), "state", (_, ex) => inner(ex), completesAtOnce: how != 2);

		Assert.Same(Boom, result.Error);
	}

	// ---- Then, with a function that returns a ValueTask of a value ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Then_AValueTask_IsAwaited_AndGivesTheValue(Mode mode)
	{
		DbResult<string> result = await Then(mode, new DbResult<int>(5), async x =>
		{
			await Task.Yield();
			return $"n{x}";
		}, completesAtOnce: false);

		Assert.Equal("n5", result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Then_AValueTaskThatCompletesAtOnce_CompletesAtOnce(Mode mode)
	{
		DbResult<int> result = await Then(mode, new DbResult<int>(5), static x => new ValueTask<int>(x * 2));

		Assert.Equal(10, result.OrThrow());
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Then_AValueTask_DoesNotRun_OnNone_AFailure_OrAnUnassignedResult(Mode mode)
	{
		int calls = 0;
		ValueTask<int> Count(int x)
		{
			calls++;
			return new(x);
		}

		DbResult<int> none = await Then<int, int>(mode, new DbResult<int>(new None()), Count);
		DbResult<int> failure = await Then<int, int>(mode, new DbResult<int>(Boom), Count);
		DbResult<int> unassigned = await Then<int, int>(mode, default, Count);

		Assert.Equal(0, calls);
		Assert.True(none.IsNone);
		Assert.Same(Boom, failure.Error);
		Assert.Equal(NeverAssigned, unassigned.Error!.Message);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Then_AValueTask_AFoundNull_IsPassedOn_AndANullResultIsAFoundNull(Mode mode)
	{
		string? seen = "unset";

		DbResult<string?> result = await Then<string?, string?>(mode, new DbResult<string?>((string?)null), text =>
		{
			seen = text;
			return new ValueTask<string?>((string?)null);
		});

		Assert.Null(seen);
		Assert.True(result.IsSuccess);
		// A found NULL is a value that is null: TryGetValue(out string) does not give it.
		Assert.False(result.TryGetValue(out string? _));
	}

	[Theory]
	[MemberData(nameof(Failing))]
	public static async Task Then_AValueTask_AFunctionThatFails_IsTheFailure(Mode mode, int how)
	{
		DbResult<int> result = await Then(mode, new DbResult<int>(5), ThrowingMap<int, int>(how), completesAtOnce: how != 2);

		Assert.Same(Boom, result.Error);
	}

	// ---- Then, with a function that returns a ValueTask of a result ----

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Then_AValueTaskOfAResult_IsFlattened_InEveryCase(Mode mode)
	{
		DbResult<string> value = await Then(mode, new DbResult<int>(5), static async x =>
		{
			await Task.Yield();
			return new DbResult<string>($"n{x}");
		}, completesAtOnce: false);
		DbResult<string> none = await Then(mode, new DbResult<int>(5), static x => new ValueTask<DbResult<string>>(new DbResult<string>(new None())));
		DbResult<string> failure = await Then(mode, new DbResult<int>(5), static x => new ValueTask<DbResult<string>>(new DbResult<string>(Boom)));

		Assert.Equal("n5", value.OrThrow());
		Assert.True(none.IsNone);
		Assert.Same(Boom, failure.Error);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Then_AValueTaskOfAResult_DoesNotRun_OnNone_AFailure_OrAnUnassignedResult(Mode mode)
	{
		int calls = 0;
		ValueTask<DbResult<int>> Count(int x)
		{
			calls++;
			return new(new DbResult<int>(x));
		}

		DbResult<int> none = await Then(mode, new DbResult<int>(new None()), Count);
		DbResult<int> failure = await Then(mode, new DbResult<int>(Boom), Count);
		DbResult<int> unassigned = await Then(mode, default(DbResult<int>), Count);

		Assert.Equal(0, calls);
		Assert.True(none.IsNone);
		Assert.Same(Boom, failure.Error);
		Assert.Equal(NeverAssigned, unassigned.Error!.Message);
	}

	[Theory]
	[MemberData(nameof(Failing))]
	public static async Task Then_AValueTaskOfAResult_AFunctionThatFails_IsTheFailure(Mode mode, int how)
	{
		DbResult<int> result = await Then(mode, new DbResult<int>(5), ThrowingNext<int, int>(how), completesAtOnce: how != 2);

		Assert.Same(Boom, result.Error);
	}
	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task Then_AValueTaskOfAResult_AThrowBeforeTheTask_IsTheFailure(Mode mode)
	{
		DbResult<int> result = await Then<int, int>(mode, new DbResult<int>(5), static _ => throw Boom);

		Assert.Same(Boom, result.Error);
	}

	// ---- a cancellation is not a case ----

	static OperationCanceledException CanceledWithItsOwnToken()
	{
		using CancellationTokenSource source = new();
		source.Cancel();
		return new(source.Token);
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task ACancellationWithItsTokenCanceled_IsThrown_ByEveryAsyncOperator(Mode mode)
	{
		OperationCanceledException canceled = CanceledWithItsOwnToken();
		async ValueTask ThrowAction(int _)
		{
			await Task.Yield();
			throw canceled;
		}

		async ValueTask ThrowOnFailure(Exception _)
		{
			await Task.Yield();
			throw canceled;
		}

		async ValueTask<int> ThrowMap(int _)
		{
			await Task.Yield();
			throw canceled;
		}

		Func<int, ValueTask> action = ThrowAction;
		Func<Exception, ValueTask> onFailure = ThrowOnFailure;
		Func<int, ValueTask<int>> map = ThrowMap;

		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await OnSuccess(mode, new DbResult<int>(5), action, completesAtOnce: false));
		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await OnFailure(mode, new DbResult<int>(Boom), onFailure, completesAtOnce: false));
		await Assert.ThrowsAnyAsync<OperationCanceledException>(
			async () => await Then(mode, new DbResult<int>(5), map, completesAtOnce: false));
	}

	[Theory]
	[MemberData(nameof(Modes.All), MemberType = typeof(Modes))]
	public static async Task ACancellationWithNoTokenCanceled_IsTheFailure_ForEveryAsyncOperator(Mode mode)
	{
		OperationCanceledException uncanceled = new("no token");
		using CancellationTokenSource other = new();
		OperationCanceledException withAnotherToken = new(other.Token);

		DbResult<int> viaOnSuccess = await OnSuccess(mode, new DbResult<int>(5), _ => throw uncanceled);
		DbResult<int> viaOnFailure = await OnFailure(mode, new DbResult<int>(Boom), _ => throw withAnotherToken);
		DbResult<int> viaThen = await Then<int, int>(mode, new DbResult<int>(5), _ => throw withAnotherToken);

		Assert.Same(uncanceled, viaOnSuccess.Error);
		Assert.Same(withAnotherToken, viaOnFailure.Error);
		Assert.Same(withAnotherToken, viaThen.Error);
	}

	// ---- a missing function is refused at the call ----

	[Fact]
	public static void AMissingFunction_IsRefusedAtTheCall_OnBothReceivers()
	{
		DbResult<int> result = new(5);
		ValueTask<DbResult<int>> task = Modes.Later(result);

		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => result.OnSuccess((Func<int, ValueTask>)null!)).ParamName);
		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => result.OnSuccess("s", (Func<string, int, ValueTask>)null!)).ParamName);
		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => result.OnFailure((Func<Exception, ValueTask>)null!)).ParamName);
		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => result.OnFailure("s", (Func<string, Exception, ValueTask>)null!)).ParamName);
		Assert.Equal("map", Assert.Throws<ArgumentNullException>(() => result.Then((Func<int, ValueTask<string>>)null!)).ParamName);
		Assert.Equal("next", Assert.Throws<ArgumentNullException>(() => result.Then((Func<int, ValueTask<DbResult<string>>>)null!)).ParamName);

		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => task.OnSuccess((Func<int, ValueTask>)null!)).ParamName);
		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => task.OnSuccess("s", (Func<string, int, ValueTask>)null!)).ParamName);
		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => task.OnFailure((Func<Exception, ValueTask>)null!)).ParamName);
		Assert.Equal("action", Assert.Throws<ArgumentNullException>(() => task.OnFailure("s", (Func<string, Exception, ValueTask>)null!)).ParamName);
		Assert.Equal("map", Assert.Throws<ArgumentNullException>(() => task.Then((Func<int, ValueTask<string>>)null!)).ParamName);
	}
}
