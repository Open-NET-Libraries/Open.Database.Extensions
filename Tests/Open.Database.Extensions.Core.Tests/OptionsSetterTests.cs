using static Open.Database.Extensions.QueryOptions;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The parameters of the typed definitions below.
internal readonly record struct AuthorParams(int Author);

// Options(x) sets the four switches as one value: it is the same query as the
// calls that set them one by one, it replaces what was set before (also what a
// command chose before Map), it keeps skip and take, and it refuses a value
// that has a bit which is no switch.
[ExcludeFromCodeCoverage]
public static class OptionsSetterTests
{
	// Every combination of the four switches: 0 to 15.
	public static TheoryData<int> Masks => [.. Enumerable.Range(0, 16)];

	static bool Has(QueryOptions options, QueryOptions flag)
		=> (options & flag) != 0;

	// ---- the same query as the calls, for every combination ----------------

	static MappedCommand<int> View()
		=> new FakeDbCommand(
			new FakeDbConnection(),
			() => new ChannelTestReader(3))
			.Map<int>();

	static MappedCommand<int> ByCalls(MappedCommand<int> view, QueryOptions o)
	{
		if (Has(o, SingleResult)) view = view.SingleResult();
		if (Has(o, AsyncReads)) view = view.AsyncReads();
		if (Has(o, CancelOnEarlyStop)) view = view.CancelOnEarlyStop();
		if (Has(o, SequentialAccess)) view = view.SequentialAccess();
		return view;
	}

	static MappedQuery<int> ByCalls(MappedQuery<int> query, QueryOptions o)
	{
		if (Has(o, SingleResult)) query = query.SingleResult();
		if (Has(o, AsyncReads)) query = query.AsyncReads();
		if (Has(o, CancelOnEarlyStop)) query = query.CancelOnEarlyStop();
		if (Has(o, SequentialAccess)) query = query.SequentialAccess();
		return query;
	}

	static MappedDbQuery<int> ByCalls(MappedDbQuery<int> d, QueryOptions o)
	{
		if (Has(o, SingleResult)) d = d.SingleResult();
		if (Has(o, AsyncReads)) d = d.AsyncReads();
		if (Has(o, CancelOnEarlyStop)) d = d.CancelOnEarlyStop();
		if (Has(o, SequentialAccess)) d = d.SequentialAccess();
		return d;
	}

	static MappedDbQuery<AuthorParams, int> ByCalls(
		MappedDbQuery<AuthorParams, int> d,
		QueryOptions o)
	{
		if (Has(o, SingleResult)) d = d.SingleResult();
		if (Has(o, AsyncReads)) d = d.AsyncReads();
		if (Has(o, CancelOnEarlyStop)) d = d.CancelOnEarlyStop();
		if (Has(o, SequentialAccess)) d = d.SequentialAccess();
		return d;
	}

	[Theory, MemberData(nameof(Masks))]
	public static void ACommandView_WithOptions_IsTheChainedCalls(int mask)
	{
		var options = (QueryOptions)mask;
		MappedCommand<int> plain = View();

		MappedCommand<int> set = plain.WithOptions(options);
		MappedCommand<int> chained = ByCalls(plain, options);

		Assert.Equal(chained, set);
		Assert.Equal(chained.GetHashCode(), set.GetHashCode());
	}

	[Theory, MemberData(nameof(Masks))]
	public static void AMappedQuery_WithOptions_IsTheChainedCalls(int mask)
	{
		var options = (QueryOptions)mask;
		DbQuery definition = DbQuery.Text("select 1");
		using FakeDbConnection connection = new();
		MappedQuery<int> plain = definition.Map<int>().Using(connection);

		MappedQuery<int> set = plain.WithOptions(options);
		MappedQuery<int> chained = ByCalls(plain, options);

		Assert.Equal(chained, set);
		Assert.Equal(chained.GetHashCode(), set.GetHashCode());
	}

	[Theory, MemberData(nameof(Masks))]
	public static void ASkippedOrTakenQuery_WithOptions_IsTheChainedCalls(
		int mask)
	{
		var options = (QueryOptions)mask;
		DbQuery definition = DbQuery.Text("select 1");
		using FakeDbConnection connection = new();
		MappedQuery<int> plain = definition.Map<int>().Using(connection);

		MappedQueryWithSkip<int> skipped = plain.Skip(2);
		MappedQueryWithSkip<int> skippedSet = skipped.WithOptions(options);
		MappedQueryWithSkip<int> skippedChained = ByCalls(skipped, options);
		MappedQueryWithTake<int> taken = plain.Take(3);
		MappedQueryWithTake<int> takenSet = taken.WithOptions(options);
		MappedQueryWithTake<int> takenChained = ByCalls(taken, options);

		Assert.Equal(skippedChained, skippedSet);
		Assert.Equal(skippedChained.GetHashCode(), skippedSet.GetHashCode());
		Assert.Equal(takenChained, takenSet);
		Assert.Equal(takenChained.GetHashCode(), takenSet.GetHashCode());
	}

	static MappedQueryWithSkip<int> ByCalls(
		MappedQueryWithSkip<int> query,
		QueryOptions o)
	{
		if (Has(o, SingleResult)) query = query.SingleResult();
		if (Has(o, AsyncReads)) query = query.AsyncReads();
		if (Has(o, CancelOnEarlyStop)) query = query.CancelOnEarlyStop();
		if (Has(o, SequentialAccess)) query = query.SequentialAccess();
		return query;
	}

	static MappedQueryWithTake<int> ByCalls(
		MappedQueryWithTake<int> query,
		QueryOptions o)
	{
		if (Has(o, SingleResult)) query = query.SingleResult();
		if (Has(o, AsyncReads)) query = query.AsyncReads();
		if (Has(o, CancelOnEarlyStop)) query = query.CancelOnEarlyStop();
		if (Has(o, SequentialAccess)) query = query.SequentialAccess();
		return query;
	}

	[Theory, MemberData(nameof(Masks))]
	public static void ADefinition_WithOptions_IsChained_AndReachesTheQuery(
		int mask)
	{
		var options = (QueryOptions)mask;
		DbQuery query = DbQuery.Text("select 1");
		using FakeDbConnection connection = new();

		MappedDbQuery<int> plain = query.Map<int>();
		MappedQuery<int> set = plain.WithOptions(options).Using(connection);
		MappedQuery<int> chained = ByCalls(plain, options).Using(connection);
		MappedQuery<int> byHand = ByCalls(plain.Using(connection), options);

		Assert.Equal(chained, set);
		Assert.Equal(chained.GetHashCode(), set.GetHashCode());
		Assert.Equal(byHand, set);
	}

	[Theory, MemberData(nameof(Masks))]
	public static void ATypedDefinition_WithOptions_IsTheChainedCalls(
		int mask)
	{
		var options = (QueryOptions)mask;
		using FakeDbConnection connection = new();
		AuthorParams values = new(7);

		MappedDbQuery<AuthorParams, int> plain = DbQuery.Text("select 1")
			.Params<AuthorParams>()
			.Map<int>();
		MappedQuery<int> set = plain
			.WithOptions(options)
			.Using(connection)
			.AddParams(values);
		MappedQuery<int> chained = ByCalls(plain, options)
			.Using(connection)
			.AddParams(values);
		MappedQuery<int> byHand = ByCalls(
			plain.Using(connection).AddParams(values),
			options);

		Assert.Equal(chained, set);
		Assert.Equal(chained.GetHashCode(), set.GetHashCode());
		Assert.Equal(byHand, set);
	}

	// ---- it sets: it does not add -----------------------------------------

	[Fact]
	public static void WithOptions_ReplacesTheSwitchesSetBefore()
	{
		MappedCommand<int> plain = View();
		MappedCommand<int> view = plain.SingleResult().AsyncReads();

		MappedCommand<int> only = view.WithOptions(SequentialAccess);

		Assert.Equal(plain.SequentialAccess(), only);
		Assert.NotEqual(view, only);
		Assert.Equal(plain, view.WithOptions(None));
	}

	// What a command chose before Map is replaced too.
	[Fact]
	public static void WithOptions_ReplacesWhatTheCommandChoseBeforeMap()
	{
		ExpressiveDbCommand command = new(
			new FakeDbConnection(),
			CommandType.Text,
			"select 1");

		MappedQuery<int> async = command.AsyncReads().Map<int>();
		MappedQuery<int> single = command.SingleResult().Map<int>();

		// The switch the command chose is off after Options, as any other is.
		Assert.NotEqual(async, async.WithOptions(None));
		Assert.NotEqual(single, single.WithOptions(None));
	}

	[Fact]
	public static void WithOptions_KeepsSkipAndTake()
	{
		DbQuery definition = DbQuery.Text("select 1");
		using FakeDbConnection connection = new();
		MappedQuery<int> plain = definition.Map<int>().Using(connection);

		MappedQueryWithTake<int> before = plain
			.Skip(2)
			.Take(3)
			.WithOptions(QueryOptions.SingleResult);
		MappedQueryWithTake<int> after = plain
			.WithOptions(QueryOptions.SingleResult)
			.Skip(2)
			.Take(3);
		MappedQueryWithTake<int> otherSkip = plain
			.Skip(1)
			.Take(3)
			.WithOptions(QueryOptions.SingleResult);

		Assert.Equal(after, before);
		Assert.NotEqual(otherSkip, before);
	}

	// ---- a value with a bit that is no switch -------------------------

	public static TheoryData<int> BadValues => [16, 17, 32, 128, 255];

	[Theory, MemberData(nameof(BadValues))]
	public static void ABitThatIsNoSwitch_IsRefused_WithTheValidValues(
		int value)
	{
		var options = (QueryOptions)value;
		DbQuery definition = DbQuery.Text("select 1");
		using FakeDbConnection connection = new();
		MappedQuery<int> query = definition.Map<int>().Using(connection);

		Action[] calls =
		[
			() => View().WithOptions(options),
			() => query.WithOptions(options),
			() => query.Skip(1).WithOptions(options),
			() => query.Take(1).WithOptions(options),
			() => definition.Map<int>().WithOptions(options),
			() => definition
				.Params<AuthorParams>()
				.Map<int>()
				.WithOptions(options),
		];

		foreach (Action call in calls)
		{
			ArgumentOutOfRangeException thrown
				= Assert.Throws<ArgumentOutOfRangeException>(call);

			Assert.Equal("options", thrown.ParamName);
			Assert.Equal(value, thrown.ActualValue);
			Assert.Contains("none of its switches", thrown.Message);
			Assert.Contains("AsyncReads (1)", thrown.Message);
			Assert.Contains("SingleResult (2)", thrown.Message);
			Assert.Contains("CancelOnEarlyStop (4)", thrown.Message);
			Assert.Contains("SequentialAccess (8)", thrown.Message);
			Assert.Contains("None (0)", thrown.Message);
		}
	}

	[Fact]
	public static void TheValueIsRefusedBeforeADefaultValueIsLookedAt()
	{
		MappedQuery<int> unbound = default;

		Assert.Throws<ArgumentOutOfRangeException>(
			() => unbound.WithOptions((QueryOptions)16));
		Assert.Throws<InvalidOperationException>(
			() => unbound.WithOptions(None));
	}
}
