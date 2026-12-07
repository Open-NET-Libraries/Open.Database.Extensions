#pragma warning disable CA2012 // The operators measured here complete on the calling thread; a ValueTask that is stored is not awaited twice.
#pragma warning disable IDE0066 // A switch statement is a shape under test.

using System.Runtime.CompilerServices;

namespace Open.Database.Extensions.Unions.Tests.Narrowing;

// Spec 10.3: what DbTry<T> and DbOption<T> allocate. Zero on every synchronous and completed-task path, measured after warm-up with static lambdas or cached delegates.
// Suspending paths are measured and reported, and asserted only to cost no more than the same operator on DbResult<T>.
// The generic helpers that go through the internal IResultShape interface are reached through the public operators that use them (every Then join cell, the case-removing OrElse forms);
// a boxed struct there would show as bytes here.
// Same collection and same measuring helper as AllocationTests, so nothing else competes while the compiler tiers the code up.
[Collection("Allocation")]
[ExcludeFromCodeCoverage]
public static class NarrowingAllocationTests
{
	static readonly DbTry<int> TryFive = new(5);
	static readonly DbTry<int> TryFiveAgain = new(5);
	static readonly DbTry<int> TryFailed = new(new InvalidOperationException("x"));
	static readonly DbOption<int> OptionFive = new(5);
	static readonly DbOption<int> OptionFiveAgain = new(5);
	static readonly DbOption<int> OptionNone = new(new None());
	static readonly DbResult<int> ResultFive = new(5);
	static readonly DbResult<int> ResultNone = new(new None());
	static readonly DbResult<int> ResultFailed = new(new InvalidOperationException("x"));

	// Delegates made once, so a measured call never allocates one. Typed, so each binds the overload its type names.
	static readonly Func<int, int> Map = static x => x + 1;
	static readonly Func<int, ValueTask<int>> MapAsync = static x => new(x + 1);
	static readonly Func<int, DbResult<int>> NextResult = static x => new(x + 1);
	static readonly Func<int, DbTry<int>> NextTry = static x => new(x + 1);
	static readonly Func<int, DbOption<int>> NextOption = static x => new(x + 1);
	static readonly Func<int, ValueTask<DbResult<int>>> NextResultAsync = static x => new(new DbResult<int>(x + 1));
	static readonly Func<int, ValueTask<DbTry<int>>> NextTryAsync = static x => new(new DbTry<int>(x + 1));
	static readonly Func<int, ValueTask<DbOption<int>>> NextOptionAsync = static x => new(new DbOption<int>(x + 1));
	static readonly Func<int, bool> Test = static x => x > 1;
	static readonly Func<int> Factory = static () => 2;
	static readonly Func<DbResult<int>> FactoryResult = static () => new(2);
	static readonly Func<DbTry<int>> FactoryTry = static () => new(2);
	static readonly Func<DbOption<int>> FactoryOption = static () => new(2);
	static readonly Func<ValueTask<DbResult<int>>> FactoryResultAsync = static () => new(new DbResult<int>(2));
	static readonly Func<ValueTask<DbTry<int>>> FactoryTryAsync = static () => new(new DbTry<int>(2));
	static readonly Func<ValueTask<DbOption<int>>> FactoryOptionAsync = static () => new(new DbOption<int>(2));
	static readonly Func<Exception, int> Recover = static _ => 3;
	static readonly Func<InvalidOperationException, int> RecoverTyped = static _ => 3;
	static readonly Func<Exception, DbTry<int>> FailureTry = static ex => new(ex);
	static readonly Func<Exception, DbResult<int>> FailureResult = static ex => new(ex);
	static readonly Func<Exception> NoneException = static () => new InvalidOperationException("none");

	static ValueTask<DbTry<int>> Done(DbTry<int> value) => new(value);

	static ValueTask<DbOption<int>> Done(DbOption<int> value) => new(value);

	static ValueTask<DbResult<int>> Done(DbResult<int> value) => new(value);

	static void Zero(Action body, [System.Runtime.CompilerServices.CallerArgumentExpression(nameof(body))] string? what = null)
		=> Alloc.AssertZero(body, what);

	// ---- reading: a complete switch, the widenings, the members ----

	[Fact]
	public static void ACompleteSwitch_OnADbTry_AllocatesNothing()
	{
		static int Read(DbTry<int> r)
			=> r switch
			{
				int x => x,
				Exception => -2,
			};

		Zero(() => Sink<int>.Value = Read(TryFive));
		Zero(() => Sink<int>.Value = Read(TryFailed));
	}

	[Fact]
	public static void ACompleteSwitch_OnADbOption_AllocatesNothing()
	{
		static int Read(DbOption<int> r)
			=> r switch
			{
				int x => x,
				None => -1,
			};

		Zero(() => Sink<int>.Value = Read(OptionFive));
		Zero(() => Sink<int>.Value = Read(OptionNone));
	}

	[Fact]
	public static void ASwitchStatement_OnADbTryAndADbOption_AllocatesNothing()
	{
		static int ReadTry(DbTry<int> r)
		{
			switch (r)
			{
				case int x:
					return x;
				case Exception:
					return -2;
				default:
					return -3;
			}
		}

		static int ReadOption(DbOption<int> r)
		{
			switch (r)
			{
				case int x:
					return x;
				case None:
					return -1;
				default:
					return -3;
			}
		}

		Zero(() => Sink<int>.Value = ReadTry(TryFive));
		Zero(() => Sink<int>.Value = ReadTry(TryFailed));
		Zero(() => Sink<int>.Value = ReadOption(OptionFive));
		Zero(() => Sink<int>.Value = ReadOption(OptionNone));
	}

	[Fact]
	public static void TheConstantArmAndTheGuardedExceptionArm_OnADbTry_AllocateNothing()
	{
		static int Switched(DbTry<int> r)
		{
			switch (r)
			{
				case -1:
					return -1;
				case TimeoutException ex when ex.Message == "slow":
					return -2;
			}

			return 0;
		}

		static int Expression(DbTry<int> r)
			=> r switch
			{
				-1 => -1,
				int i => i,
				TimeoutException ex when ex.Message == "slow" => -2,
				Exception => -3,
			};

		DbTry<int> minusOne = new(-1);
		DbTry<int> slow = new(new TimeoutException("slow"));
		DbTry<int> other = new(new TimeoutException("fast"));

		Zero(() => Sink<int>.Value = Switched(minusOne));
		Zero(() => Sink<int>.Value = Switched(slow));
		Zero(() => Sink<int>.Value = Switched(other));
		Zero(() => Sink<int>.Value = Switched(TryFive));
		Zero(() => Sink<int>.Value = Expression(minusOne));
		Zero(() => Sink<int>.Value = Expression(slow));
		Zero(() => Sink<int>.Value = Expression(other));
		Zero(() => Sink<int>.Value = Expression(TryFive));
	}

	[Fact]
	public static void TheWidenings_AllocateNothing()
	{
		Zero(() => Sink<DbResult<int>>.Value = TryFive);
		Zero(() => Sink<DbResult<int>>.Value = TryFailed);
		Zero(() => Sink<DbResult<int>>.Value = default(DbTry<int>));
		Zero(() => Sink<DbResult<int>>.Value = OptionFive);
		Zero(() => Sink<DbResult<int>>.Value = OptionNone);
		Zero(() => Sink<DbResult<int>>.Value = default(DbOption<int>));
		Zero(() => Sink<DbTry<int>>.Value = new DbTry<int>(3));
		Zero(() => Sink<DbOption<int>>.Value = new None());
	}

	[Fact]
	public static void TheMembers_OfBothNewTypes_AllocateNothing()
	{
		Zero(() => Sink<bool>.Value = TryFive.IsSuccess);
		Zero(() => Sink<bool>.Value = TryFailed.IsFailure);
		Zero(() => Sink<Exception>.Value = TryFailed.Error);
		Zero(() => Sink<int>.Value = TryFive.TryGetValue(out int v) ? v : 0);
		Zero(() => Sink<bool>.Value = TryFailed.TryGetValue(out Exception? e) && e is not null);
		Zero(() => Sink<bool>.Value = OptionFive.IsSuccess);
		Zero(() => Sink<bool>.Value = OptionNone.IsNone);
		Zero(() => Sink<int>.Value = OptionFive.TryGetValue(out int v) ? v : 0);
		Zero(() => Sink<bool>.Value = OptionNone.TryGetValue(out None _));
		Zero(() => Sink<bool>.Value = TryFive == TryFiveAgain && TryFive.Equals(TryFiveAgain) && TryFive != TryFailed);
		Zero(() => Sink<bool>.Value = OptionFive == OptionFiveAgain && OptionFive.Equals(OptionFiveAgain) && OptionFive != OptionNone);
		Zero(() => Sink<int>.Value = TryFive.GetHashCode() ^ OptionFive.GetHashCode());
	}

	// ---- DbTry: every operator, on a result and on a completed task ----

	[Fact]
	public static void EveryDbTryOperator_OnAResult_AllocatesNothing()
	{
		Zero(() => Sink<DbTry<int>>.Value = TryFive.Then(Map));
		Zero(() => Sink<DbTry<int>>.Value = TryFailed.Then(Map));
		Zero(() => Sink<DbTry<int>>.Value = TryFive.OnSuccess(Sink<int>.Value, static (_, x) => Sink<int>.Value = x));
		Zero(() => Sink<DbTry<int>>.Value = TryFive.OnSuccess(static x => Sink<int>.Value = x));
		Zero(() => Sink<DbTry<int>>.Value = TryFailed.OnFailure(Sink<int>.Value, static (s, _) => Sink<int>.Value = s));
		Zero(() => Sink<DbTry<int>>.Value = TryFailed.OnFailure(static ex => Sink<Exception>.Value = ex));
		Zero(() => Sink<DbResult<int>>.Value = TryFive.OnlyIf(Test));
		Zero(() => Sink<DbTry<int>>.Value = TryFailed.Catch(RecoverTyped));
		Zero(() => Sink<int>.Value = TryFailed.Catch(Recover));
		Zero(() => Sink<int>.Value = TryFive.Catch(Recover));
		Zero(() => Sink<DbTry<int>>.Value = TryFailed.OrElse(FailureTry));
		Zero(() => Sink<DbResult<int>>.Value = TryFailed.OrElse(FailureResult));
		Zero(() => Sink<int>.Value = TryFive.OrThrow());
		Zero(() => Sink<int>.Value = TryFive.Match(static x => x, static _ => -1));
		Zero(() => Sink<int>.Value = TryFailed.Match(static x => x, static _ => -1));
	}

	[Fact]
	public static void EveryDbTryOperator_OnACompletedTask_AllocatesNothing()
	{
		ValueTask<DbTry<int>> five = Done(TryFive);
		ValueTask<DbTry<int>> failed = Done(TryFailed);

		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = five.Then(Map));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = five.OnSuccess(Sink<int>.Value, static (_, x) => Sink<int>.Value = x));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = failed.OnFailure(Sink<int>.Value, static (s, _) => Sink<int>.Value = s));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = five.OnlyIf(Test));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = failed.Catch(RecoverTyped));
		Zero(() => Sink<ValueTask<int>>.Value = failed.Catch(Recover));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = failed.OrElse(FailureTry));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = failed.OrElse(FailureResult));
		Zero(() => Sink<ValueTask<int>>.Value = five.OrThrow());
		Zero(() => Sink<ValueTask<int>>.Value = five.Match(static x => x, static _ => -1));
	}

	// ---- DbOption: every operator, on a result and on a completed task ----

	[Fact]
	public static void EveryDbOptionOperator_OnAResult_AllocatesNothing()
	{
		Zero(() => Sink<DbOption<int>>.Value = OptionFive.Then(Map));
		Zero(() => Sink<DbOption<int>>.Value = OptionNone.Then(Map));
		Zero(() => Sink<DbOption<int>>.Value = OptionFive.OnSuccess(Sink<int>.Value, static (_, x) => Sink<int>.Value = x));
		Zero(() => Sink<DbOption<int>>.Value = OptionNone.OnNone(Sink<int>.Value, static (s) => Sink<int>.Value = s));
		Zero(() => Sink<DbOption<int>>.Value = OptionNone.OnNone(static () => Sink<int>.Value = 1));
		Zero(() => Sink<DbOption<int>>.Value = OptionFive.OnlyIf(Test));
		Zero(() => Sink<int>.Value = OptionNone.OrElse(Factory));
		Zero(() => Sink<DbOption<int>>.Value = OptionNone.OrElse(FactoryOption));
		Zero(() => Sink<DbTry<int>>.Value = OptionNone.OrElse(FactoryTry));
		Zero(() => Sink<DbResult<int>>.Value = OptionNone.OrElse(FactoryResult));
		Zero(() => Sink<int>.Value = OptionNone.OrDefault());
		Zero(() => Sink<int?>.Value = OptionNone.OrNull());
		Zero(() => Sink<int>.Value = OptionNone.Or(7));
		Zero(() => Sink<int>.Value = OptionNone.Or(Factory));
		Zero(() => Sink<int>.Value = OptionFive.OrThrow());
		Zero(() => Sink<int>.Value = OptionFive.OrThrow(NoneException));
		Zero(() => Sink<int>.Value = OptionFive.OrThrow(Sink<int>.Value, static _ => new InvalidOperationException("none")));
		Zero(() => Sink<int>.Value = OptionNone.Match(static x => x, static () => 0));
	}

	[Fact]
	public static void EveryDbOptionOperator_OnACompletedTask_AllocatesNothing()
	{
		ValueTask<DbOption<int>> five = Done(OptionFive);
		ValueTask<DbOption<int>> none = Done(OptionNone);

		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = five.Then(Map));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = five.OnSuccess(Sink<int>.Value, static (_, x) => Sink<int>.Value = x));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = none.OnNone(Sink<int>.Value, static (s) => Sink<int>.Value = s));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = five.OnlyIf(Test));
		Zero(() => Sink<ValueTask<int>>.Value = none.OrElse(Factory));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = none.OrElse(FactoryOption));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = none.OrElse(FactoryTry));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = none.OrElse(FactoryResult));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = none.OrElse(FactoryOptionAsync));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = none.OrElse(FactoryTryAsync));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = none.OrElse(FactoryResultAsync));
		Zero(() => Sink<ValueTask<int>>.Value = none.OrDefault());
		Zero(() => Sink<ValueTask<int?>>.Value = none.OrNull());
		Zero(() => Sink<ValueTask<int>>.Value = none.Or(7));
		Zero(() => Sink<ValueTask<int>>.Value = none.Or(Factory));
		Zero(() => Sink<ValueTask<int>>.Value = five.OrThrow());
		Zero(() => Sink<ValueTask<int>>.Value = five.OrThrow(NoneException));
		Zero(() => Sink<ValueTask<int>>.Value = none.Match(static x => x, static () => 0));
	}

	// ---- the new overloads on DbResult ----

	[Fact]
	public static void TheNewDbResultOperators_AllocateNothing_OnAResultAndOnACompletedTask()
	{
		ValueTask<DbResult<int>> none = Done(ResultNone);
		ValueTask<DbResult<int>> failed = Done(ResultFailed);
		ValueTask<DbResult<int>> five = Done(ResultFive);

		Zero(() => Sink<DbTry<int>>.Value = ResultNone.OrElse(Factory));
		Zero(() => Sink<DbTry<int>>.Value = ResultNone.OrElse(FactoryTry));
		Zero(() => Sink<DbResult<int>>.Value = ResultNone.OrElse(FactoryResult));
		Zero(() => Sink<DbOption<int>>.Value = ResultFailed.Catch(Recover));
		Zero(() => Sink<DbOption<int>>.Value = ResultFive.Catch(Recover));
		Zero(() => Sink<DbResult<int>>.Value = ResultFailed.Catch(RecoverTyped));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = none.OrElse(Factory));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = none.OrElse(FactoryTry));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = none.OrElse(FactoryTryAsync));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = none.OrElse(FactoryResultAsync));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = failed.Catch(Recover));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = five.Catch(Recover));
	}

	// ---- each Then join cell: the nine cells, on a result and on a completed task, value and not-a-value ----

	[Fact]
	public static void EveryThenJoinCell_OnAResult_AllocatesNothing()
	{
		// Receiver DbResult.
		Zero(() => Sink<DbResult<int>>.Value = ResultFive.Then(NextResult));
		Zero(() => Sink<DbResult<int>>.Value = ResultFive.Then(NextTry));
		Zero(() => Sink<DbResult<int>>.Value = ResultFive.Then(NextOption));
		Zero(() => Sink<DbResult<int>>.Value = ResultNone.Then(NextTry));
		Zero(() => Sink<DbResult<int>>.Value = ResultFailed.Then(NextOption));

		// Receiver DbTry.
		Zero(() => Sink<DbResult<int>>.Value = TryFive.Then(NextResult));
		Zero(() => Sink<DbTry<int>>.Value = TryFive.Then(NextTry));
		Zero(() => Sink<DbResult<int>>.Value = TryFive.Then(NextOption));
		Zero(() => Sink<DbResult<int>>.Value = TryFailed.Then(NextResult));
		Zero(() => Sink<DbTry<int>>.Value = TryFailed.Then(NextTry));
		Zero(() => Sink<DbResult<int>>.Value = TryFailed.Then(NextOption));

		// Receiver DbOption.
		Zero(() => Sink<DbResult<int>>.Value = OptionFive.Then(NextResult));
		Zero(() => Sink<DbResult<int>>.Value = OptionFive.Then(NextTry));
		Zero(() => Sink<DbOption<int>>.Value = OptionFive.Then(NextOption));
		Zero(() => Sink<DbResult<int>>.Value = OptionNone.Then(NextResult));
		Zero(() => Sink<DbResult<int>>.Value = OptionNone.Then(NextTry));
		Zero(() => Sink<DbOption<int>>.Value = OptionNone.Then(NextOption));
	}

	[Fact]
	public static void EveryThenJoinCell_OnACompletedTask_AllocatesNothing()
	{
		ValueTask<DbResult<int>> r = Done(ResultFive);
		ValueTask<DbTry<int>> e = Done(TryFive);
		ValueTask<DbOption<int>> n = Done(OptionFive);

		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = r.Then(NextResult));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = r.Then(NextTry));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = r.Then(NextOption));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = e.Then(NextResult));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = e.Then(NextTry));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = e.Then(NextOption));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = n.Then(NextResult));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = n.Then(NextTry));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = n.Then(NextOption));
	}

	[Fact]
	public static void EveryThenJoinCell_WithAFunctionThatCompletesAtOnce_AllocatesNothing()
	{
		ValueTask<DbTry<int>> e = Done(TryFive);
		ValueTask<DbOption<int>> n = Done(OptionFive);

		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = TryFive.Then(MapAsync));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = TryFive.Then(NextTryAsync));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = TryFive.Then(NextResultAsync));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = TryFive.Then(NextOptionAsync));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = OptionFive.Then(MapAsync));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = OptionFive.Then(NextOptionAsync));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = OptionFive.Then(NextTryAsync));
		Zero(() => Sink<ValueTask<DbResult<int>>>.Value = OptionFive.Then(NextResultAsync));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = e.Then(MapAsync));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = e.Then(NextTryAsync));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = n.Then(MapAsync));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = n.Then(NextOptionAsync));
	}

	[Fact]
	public static void TheSideEffectFunctionsThatCompleteAtOnce_AllocateNothing_OnTheNewTypes()
	{
		ValueTask<DbTry<int>> e = Done(TryFive);
		ValueTask<DbTry<int>> eFailed = Done(TryFailed);
		ValueTask<DbOption<int>> n = Done(OptionFive);
		ValueTask<DbOption<int>> nNone = Done(OptionNone);

		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = TryFive.OnSuccess(static _ => ValueTask.CompletedTask));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = TryFailed.OnFailure(static _ => ValueTask.CompletedTask));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = e.OnSuccess(Sink<int>.Value, static (_, _) => ValueTask.CompletedTask));
		Zero(() => Sink<ValueTask<DbTry<int>>>.Value = eFailed.OnFailure(Sink<int>.Value, static (_, _) => ValueTask.CompletedTask));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = OptionFive.OnSuccess(static _ => ValueTask.CompletedTask));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = OptionNone.OnNone(static () => ValueTask.CompletedTask));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = n.OnSuccess(Sink<int>.Value, static (_, _) => ValueTask.CompletedTask));
		Zero(() => Sink<ValueTask<DbOption<int>>>.Value = nNone.OnNone(Sink<int>.Value, static _ => ValueTask.CompletedTask));
	}

	// ---- terminals returning DbTry: exactly what the Core call costs, on the completed path ----

#if DEBUG
	const bool DebugBuild = true;
#else
	const bool DebugBuild = false;
#endif

	static (string Name, long Core, long Tried) Compare<TCore, TTried>(
		string name,
		Func<ValueTask<TCore>> core,
		Func<ValueTask<TTried>> tried)
	{
		const int calls = 2_000;
		long coreBytes = Alloc.Measure(() => Sink<TCore>.Value = core().GetAwaiter().GetResult(), calls);
		long triedBytes = Alloc.Measure(() => Sink<TTried>.Value = tried().GetAwaiter().GetResult(), calls);

		Alloc.Report($"ALLOC {name} per call ({calls} calls): core={coreBytes / (double)calls:0.##} try={triedBytes / (double)calls:0.##}");
		return (name, coreBytes, triedBytes);
	}

	[Fact]
	public static void TheDbTryRowsTerminals_OnTheSynchronousPath_AllocateExactlyWhatCoresCallAllocates()
	{
		Assert.SkipWhen(DebugBuild, "Release only.");

		MappedQuery<SynPost> three = Synthetic.Query.Using(Synthetic.Factory(3, suspends: false));
		TryQuery<SynPost> tryThree = three.Try();
		CancellationToken ct = CancellationToken.None;

		(string Name, long Core, long Tried)[] rows =
		[
			Compare("ToListAsync", () => three.ToListAsync(ct), () => tryThree.ToListAsync(ct)),
			Compare("ToArrayAsync", () => three.ToArrayAsync(ct), () => tryThree.ToArrayAsync(ct)),
			Compare("ToImmutableArrayAsync", () => three.ToImmutableArrayAsync(ct), () => tryThree.ToImmutableArrayAsync(ct)),
			Compare("ToHashSetAsync", () => three.ToHashSetAsync(ct), () => tryThree.ToHashSetAsync(ct)),
			Compare("ToHashSetAsync(comparer)", () => three.ToHashSetAsync(EqualityComparer<SynPost>.Default, ct), () => tryThree.ToHashSetAsync(EqualityComparer<SynPost>.Default, ct)),
			Compare("ToDictionaryAsync(key)", () => three.ToDictionaryAsync(static p => p.Id, ct), () => tryThree.ToDictionaryAsync(static p => p.Id, ct)),
			Compare("ToDictionaryAsync(key, comparer)", () => three.ToDictionaryAsync(static p => p.Id, EqualityComparer<int>.Default, ct), () => tryThree.ToDictionaryAsync(static p => p.Id, EqualityComparer<int>.Default, ct)),
			Compare("ToDictionaryAsync(key, value)", () => three.ToDictionaryAsync(static p => p.Id, static p => p.Title, ct), () => tryThree.ToDictionaryAsync(static p => p.Id, static p => p.Title, ct)),
			Compare("ToDictionaryAsync(key, value, comparer)", () => three.ToDictionaryAsync(static p => p.Id, static p => p.Title, EqualityComparer<int>.Default, ct), () => tryThree.ToDictionaryAsync(static p => p.Id, static p => p.Title, EqualityComparer<int>.Default, ct)),
			Compare("AnyAsync", () => three.AnyAsync(ct), () => tryThree.AnyAsync(ct)),
			Compare("CountAsync", () => three.CountAsync(ct), () => tryThree.CountAsync(ct)),
		];

		foreach ((string name, long core, long tried) in rows)
		{
			Assert.True(core == tried, $"{name}: core {core} B, try {tried} B over 2000 calls.");
		}
	}

	[Fact]
	public static void TheDbTryCallTerminals_OnTheSynchronousPath_AllocateExactlyWhatCoresCallAllocates()
	{
		Assert.SkipWhen(DebugBuild, "Release only.");

		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(new StubOptions { ReturnCode = 7, OutputValue = 9 });
		BoundCall<NonQueryKind> write = DbNonQuery.Text("delete from posts").Using(factory);
		BoundCall<OutputKind<int?>> output = DbNonQuery.Procedure("dbo.P").Output<int?>("total").Using(factory);
		CancellationToken ct = CancellationToken.None;

		(string Name, long Core, long Tried)[] rows =
		[
			Compare("ExecuteNonQueryAsync", () => write.ExecuteNonQueryAsync(ct), () => write.Try().ExecuteNonQueryAsync(ct)),
			Compare("ExecuteReturnAsync<int>", () => write.ExecuteReturnAsync<int>(ct), () => write.Try().ExecuteReturnAsync<int>(ct)),
			Compare("ExecuteOutputAsync", () => output.ExecuteOutputAsync(ct), () => output.Try().ExecuteOutputAsync(ct)),
		];

		foreach ((string name, long core, long tried) in rows)
		{
			Assert.True(core == tried, $"{name}: core {core} B, try {tried} B over 2000 calls.");
		}
	}

	// ---- suspending paths: measured, reported, and never more than the same operator on DbResult ----

	// The one continuation that is waiting. One thread measures, and a chain waits on one thing at a time.
	static Action? _waiting;

	/// <summary>An await that lasts until the measuring thread ends it, so a suspended call runs whole on that thread and allocates the same every time.</summary>
	readonly struct Hold : ICriticalNotifyCompletion
	{
		public Hold GetAwaiter() => this;

		public bool IsCompleted => false;

		public void GetResult()
		{
		}

		public void OnCompleted(Action continuation) => _waiting = continuation;

		public void UnsafeOnCompleted(Action continuation) => _waiting = continuation;
	}

	// Runs one call to its end. A call left unfinished with nothing waiting on this thread went elsewhere, and the figure would be wrong.
	static void Complete(Task pending)
	{
		while (!pending.IsCompleted)
		{
			Action next = _waiting ?? throw new InvalidOperationException("The call is not waiting on the measuring thread.");
			_waiting = null;
			next();
		}

		pending.GetAwaiter().GetResult();
	}

	static double PerCall(Func<Task> call)
	{
		const int calls = 3_000;

		// With no context, a continuation runs on the thread that resumes it.
		SynchronizationContext? context = SynchronizationContext.Current;
		SynchronizationContext.SetSynchronizationContext(null);

		try
		{
			Task first = call();
			Assert.False(first.IsCompleted, "The call was expected to suspend.");
			Complete(first);

			return Alloc.Measure(() => Complete(call()), calls) / (double)calls;
		}
		finally
		{
			SynchronizationContext.SetSynchronizationContext(context);
		}
	}

	static async ValueTask<T> Held<T>(T value)
	{
		await new Hold();
		return value;
	}

	static async ValueTask<int> Yielded(int x)
	{
		await new Hold();
		return x + 1;
	}

	static async ValueTask<DbResult<int>> YieldedResult(int x)
	{
		await new Hold();
		return new DbResult<int>(x + 1);
	}

	static async ValueTask<DbTry<int>> YieldedTry(int x)
	{
		await new Hold();
		return new DbTry<int>(x + 1);
	}

	static async ValueTask<DbOption<int>> YieldedOption(int x)
	{
		await new Hold();
		return new DbOption<int>(x + 1);
	}

	static async ValueTask<DbResult<int>> YieldedNoneResult()
	{
		await new Hold();
		return new DbResult<int>(2);
	}

	static async ValueTask<DbOption<int>> YieldedNoneOption()
	{
		await new Hold();
		return new DbOption<int>(2);
	}

	static void NoMoreThan(string what, double newType, double reference)
	{
		Alloc.Report($"ALLOC suspended {what}: new type {newType:0.#} B per call, DbResult {reference:0.#} B per call");
		Assert.True(newType <= reference, $"{what}: {newType:0.#} B per call on the new type, {reference:0.#} B on DbResult.");
	}

	// The comparisons below have no tolerance, so the measure has to see the smallest thing there is: one object.
	[Fact]
	public static void TheSuspendedMeasure_SeesOneSmallObject()
	{
		double without = PerCall(static async () => Sink<int>.Value = await Held(5).ConfigureAwait(false));
		double with = PerCall(static async () =>
		{
			Sink<object>.Value = new object();
			Sink<int>.Value = await Held(5).ConfigureAwait(false);
		});

		Assert.Equal(without + (3 * IntPtr.Size), with);
	}

	[Fact]
	public static void ASuspendingReceiverTask_OnTheNewTypes_CostsNoMoreThanOnDbResult()
	{
		double result = PerCall(static async () => Sink<DbResult<int>>.Value = await Held(ResultFive).Then(Map).ConfigureAwait(false));
		double tried = PerCall(static async () => Sink<DbTry<int>>.Value = await Held(TryFive).Then(Map).ConfigureAwait(false));
		double option = PerCall(static async () => Sink<DbOption<int>>.Value = await Held(OptionFive).Then(Map).ConfigureAwait(false));
		NoMoreThan("Then(map) on a suspended DbTry task", tried, result);
		NoMoreThan("Then(map) on a suspended DbOption task", option, result);

		double resultJoin = PerCall(static async () => Sink<DbResult<int>>.Value = await Held(ResultFive).Then(NextResult).ConfigureAwait(false));
		double tryJoin = PerCall(static async () => Sink<DbTry<int>>.Value = await Held(TryFive).Then(NextTry).ConfigureAwait(false));
		double optionJoin = PerCall(static async () => Sink<DbOption<int>>.Value = await Held(OptionFive).Then(NextOption).ConfigureAwait(false));
		NoMoreThan("Then(next) on a suspended DbTry task", tryJoin, resultJoin);
		NoMoreThan("Then(next) on a suspended DbOption task", optionJoin, resultJoin);

		double resultFailure = PerCall(static async () => Sink<DbResult<int>>.Value = await Held(ResultFailed).OnFailure(static _ => { }).ConfigureAwait(false));
		double tryFailure = PerCall(static async () => Sink<DbTry<int>>.Value = await Held(TryFailed).OnFailure(static _ => { }).ConfigureAwait(false));
		NoMoreThan("OnFailure on a suspended DbTry task", tryFailure, resultFailure);

		double resultNone = PerCall(static async () => Sink<DbResult<int>>.Value = await Held(ResultNone).OnNone(static () => { }).ConfigureAwait(false));
		double optionNone = PerCall(static async () => Sink<DbOption<int>>.Value = await Held(OptionNone).OnNone(static () => { }).ConfigureAwait(false));
		NoMoreThan("OnNone on a suspended DbOption task", optionNone, resultNone);

		double resultOrElse = PerCall(static async () => Sink<DbTry<int>>.Value = await Held(ResultNone).OrElse(Factory).ConfigureAwait(false));
		double optionOrElse = PerCall(static async () => Sink<int>.Value = await Held(OptionNone).OrElse(Factory).ConfigureAwait(false));
		Alloc.Report($"ALLOC suspended OrElse(Func<T>): DbResult task {resultOrElse:0.#} B, DbOption task {optionOrElse:0.#} B per call");

		// The DbResult operator with the same shape as OrElse(Func<T>) on a DbOption (the plain value, nothing settled first) is Or(factory).
		double resultOr = PerCall(static async () => Sink<int>.Value = await Held(ResultNone).Or(Factory).ConfigureAwait(false));
		NoMoreThan("OrElse(Func<T>) on a suspended DbOption task, against Or(factory)", optionOrElse, resultOr);

		double resultCatch = PerCall(static async () => Sink<DbOption<int>>.Value = await Held(ResultFailed).Catch(Recover).ConfigureAwait(false));
		double tryCatch = PerCall(static async () => Sink<int>.Value = await Held(TryFailed).Catch(Recover).ConfigureAwait(false));
		// The DbResult one gives a DbOption<int> and the DbTry one an int, and the task holds what it gives: the difference in size is taken out,
		// so that one more object on the DbTry side cannot hide inside it.
		int resultIsBigger = Unsafe.SizeOf<DbOption<int>>() - sizeof(int);
		NoMoreThan("catch-all Catch on a suspended DbTry task", tryCatch + resultIsBigger, resultCatch);
	}

	[Fact]
	public static void ASuspendingValueTaskFunction_OnTheNewTypes_CostsNoMoreThanOnDbResult()
	{
		double result = PerCall(static async () => Sink<DbResult<int>>.Value = await ResultFive.Then(static x => Yielded(x)).ConfigureAwait(false));
		double tried = PerCall(static async () => Sink<DbTry<int>>.Value = await TryFive.Then(static x => Yielded(x)).ConfigureAwait(false));
		double option = PerCall(static async () => Sink<DbOption<int>>.Value = await OptionFive.Then(static x => Yielded(x)).ConfigureAwait(false));
		NoMoreThan("Then(ValueTask<U>) on a DbTry", tried, result);
		NoMoreThan("Then(ValueTask<U>) on a DbOption", option, result);

		double resultJoin = PerCall(static async () => Sink<DbResult<int>>.Value = await ResultFive.Then(static x => YieldedResult(x)).ConfigureAwait(false));
		double tryJoin = PerCall(static async () => Sink<DbTry<int>>.Value = await TryFive.Then(static x => YieldedTry(x)).ConfigureAwait(false));
		double optionJoin = PerCall(static async () => Sink<DbOption<int>>.Value = await OptionFive.Then(static x => YieldedOption(x)).ConfigureAwait(false));
		NoMoreThan("Then(ValueTask<DbTry<U>>) on a DbTry", tryJoin, resultJoin);
		NoMoreThan("Then(ValueTask<DbOption<U>>) on a DbOption", optionJoin, resultJoin);

		double resultSuccess = PerCall(static async () => Sink<DbResult<int>>.Value = await ResultFive.OnSuccess(static async _ => await new Hold()).ConfigureAwait(false));
		double trySuccess = PerCall(static async () => Sink<DbTry<int>>.Value = await TryFive.OnSuccess(static async _ => await new Hold()).ConfigureAwait(false));
		double optionSuccess = PerCall(static async () => Sink<DbOption<int>>.Value = await OptionFive.OnSuccess(static async _ => await new Hold()).ConfigureAwait(false));
		NoMoreThan("OnSuccess(async) on a DbTry", trySuccess, resultSuccess);
		NoMoreThan("OnSuccess(async) on a DbOption", optionSuccess, resultSuccess);

		double resultOrElse = PerCall(static async () => Sink<DbResult<int>>.Value = await Held(ResultNone).OrElse(static () => YieldedNoneResult()).ConfigureAwait(false));
		double optionOrElse = PerCall(static async () => Sink<DbOption<int>>.Value = await Held(OptionNone).OrElse(static () => YieldedNoneOption()).ConfigureAwait(false));
		NoMoreThan("OrElse(ValueTask<DbOption<T>>) on a suspended DbOption task", optionOrElse, resultOrElse);
	}
}
