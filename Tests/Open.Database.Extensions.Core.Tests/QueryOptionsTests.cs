using System.Buffers;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The four switches of a mapped query (SingleResult, AsyncReads,
// CancelOnEarlyStop, SequentialAccess) are one value; a copy with one changed
// is one query, whichever order they are set in, and a definition hands its
// switches and its pool to every query made from it.
[ExcludeFromCodeCoverage]
public static class QueryOptionsTests
{
	static MappedCommand<int> View()
		=> new FakeDbCommand(
			new FakeDbConnection(),
			() => new ChannelTestReader(3))
			.Map<int>();

	static readonly (
		string Name,
		Func<MappedCommand<int>, MappedCommand<int>> Set)[] Switches =
	[
		("SingleResult", static q => q.SingleResult()),
		("AsyncReads", static q => q.AsyncReads()),
		("CancelOnEarlyStop", static q => q.CancelOnEarlyStop()),
		("SequentialAccess", static q => q.SequentialAccess()),
	];

	[Fact]
	public static void EachSwitch_MakesAnotherQuery_ThatNoOtherSwitchStandsFor()
	{
		MappedCommand<int> plain = View();

		for (int i = 0; i < Switches.Length; i++)
		{
			MappedCommand<int> one = Switches[i].Set(plain);
			Assert.NotEqual(plain, one);
			Assert.Equal(one, Switches[i].Set(plain));
			Assert.Equal(
				one.GetHashCode(),
				Switches[i].Set(plain).GetHashCode());

			for (int j = 0; j < Switches.Length; j++)
			{
				if (i != j) Assert.NotEqual(one, Switches[j].Set(plain));
			}
		}
	}

	[Fact]
	public static void TheSwitches_InAnyOrder_AreTheSameQuery()
	{
		MappedCommand<int> plain = View();
		MappedCommand<int> forward = Switches
			.Aggregate(plain, static (q, s) => s.Set(q));
		MappedCommand<int> backward = Switches
			.Reverse()
			.Aggregate(plain, static (q, s) => s.Set(q));

		Assert.Equal(forward, backward);
		Assert.Equal(forward.GetHashCode(), backward.GetHashCode());
		Assert.NotEqual(plain, forward);
	}

	[Fact]
	public static void ASwitchSetTwice_IsTheSameAsOnce()
	{
		MappedCommand<int> plain = View();

		foreach ((string name, var set) in Switches)
			Assert.True(set(plain).Equals(set(set(plain))), name);
	}

	// The values are the bits the query's hash code has always mixed in, one
	// bit each.
	[Fact]
	public static void TheOptions_AreOneBitEach_AndCombineWithOr()
	{
		Assert.Equal(0, (int)Core.QueryOptions.None);
		Assert.Equal(1, (int)Core.QueryOptions.AsyncReads);
		Assert.Equal(2, (int)Core.QueryOptions.SingleResult);
		Assert.Equal(4, (int)Core.QueryOptions.CancelOnEarlyStop);
		Assert.Equal(8, (int)Core.QueryOptions.SequentialAccess);

		const Core.QueryOptions all
			= Core.QueryOptions.AsyncReads
			| Core.QueryOptions.SingleResult
			| Core.QueryOptions.CancelOnEarlyStop
			| Core.QueryOptions.SequentialAccess;
		Assert.Equal(15, (int)all);
		Assert.Equal(
			Core.QueryOptions.SingleResult,
			all & Core.QueryOptions.SingleResult);
	}

	// A definition holds the switches before there is a source, and every query
	// made from it has them.
	[Fact]
	public static void ADefinitionsSwitches_ReachTheQueryMadeFromIt()
	{
		DbQuery definition = DbQuery.Text("select 1");
		using FakeDbConnection connection = new();

		MappedQuery<int> fromDefinition = definition.Map<int>()
			.SingleResult().AsyncReads().CancelOnEarlyStop().SequentialAccess()
			.Using(connection);
		MappedQuery<int> afterwards = definition.Map<int>()
			.Using(connection)
			.SingleResult().AsyncReads().CancelOnEarlyStop().SequentialAccess();

		Assert.Equal(afterwards, fromDefinition);
		Assert.NotEqual(
			definition.Map<int>().Using(connection),
			fromDefinition);
	}

	[Fact]
	public static void ADefinitionsSwitches_AreEachOne_NotAllOrNone()
	{
		DbQuery definition = DbQuery.Text("select 1");
		using FakeDbConnection connection = new();

		var definitions = new (
			string Name,
			Func<MappedDbQuery<int>, MappedDbQuery<int>> Set,
			Func<MappedQuery<int>, MappedQuery<int>> Apply)[]
		{
			(
				"SingleResult",
				static d => d.SingleResult(),
				static q => q.SingleResult()),
			(
				"AsyncReads",
				static d => d.AsyncReads(),
				static q => q.AsyncReads()),
			(
				"CancelOnEarlyStop",
				static d => d.CancelOnEarlyStop(),
				static q => q.CancelOnEarlyStop()),
			(
				"SequentialAccess",
				static d => d.SequentialAccess(),
				static q => q.SequentialAccess()),
		};

		foreach ((string name, var set, var apply) in definitions)
		{
			MappedQuery<int> fromDefinition
				= set(definition.Map<int>()).Using(connection);
			MappedQuery<int> byHand
				= apply(definition.Map<int>().Using(connection));
			Assert.True(fromDefinition.Equals(byHand), name);
		}
	}

	[Fact]
	public static void ADefinitionsPool_ReachesTheQueryMadeFromIt()
	{
		DbQuery definition = DbQuery.Text("select 1");
		using FakeDbConnection connection = new();
		ArrayPool<int> pool = ArrayPool<int>.Create();

		MappedQuery<int> plain = definition.Map<int>().Using(connection);
		MappedQuery<int> pooled = definition.Map<int>()
			.UsePool(pool, clearOnReturn: true)
			.Using(connection);

		// The configuration is part of what a query is, and a pool of its own
		// is another one.
		Assert.NotEqual(plain, pooled);
	}
}
