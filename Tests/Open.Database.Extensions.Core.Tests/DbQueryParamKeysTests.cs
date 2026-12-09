using System.Collections.Concurrent;
using System.Data.Common;
using System.Runtime.CompilerServices;
using Microsoft.Data.Sqlite;

namespace Open.Database.Extensions.Tests;

#nullable enable

// Once a call of a definition has been bound, the definition keeps that call's keys, and a later call whose keys are the same,
// one by one, keeps only its values. What it pins: such a call sends, compares and hashes exactly as one that keeps its keys
// next to its values; a kept call branched by many threads at once gives each its own values, whether the branches add the
// remembered keys or others; the keys are set once and never changed, even when calls with other keys race the calls that
// keep values only; and once a call has added other keys, every new call keeps its keys from its first value.
[ExcludeFromCodeCoverage]
public static class DbQueryParamKeysTests
{
	sealed record Echo(int A, int B, int C);

	const string EchoSql = "select @a as A, @b as B, @c as C";

	// A connection that remembers the commands made on it, to read the parameters each one was sent with.
	sealed class Tracked() : SqliteConnection("Data Source=:memory:")
	{
		public List<DbCommand> Commands { get; } = [];

		protected override DbCommand CreateDbCommand()
		{
			DbCommand command = base.CreateDbCommand();
			Commands.Add(command);
			return command;
		}

		public string[] SentTo(int command)
			=> [.. Commands[command].Parameters.Cast<DbParameter>().Select(static p => p.ParameterName + "=" + p.Value)];
	}

	// Each run makes its own in-memory connection, so a call can be run by any number of threads at once.
	sealed class Factory : IDbConnectionFactory<SqliteConnection>
	{
		public SqliteConnection Create() => new("Data Source=:memory:");

		IDbConnection IDbConnectionFactory.Create() => Create();
	}

	static readonly Factory Source = new();

	const int Threads = 16;

	const int Rounds = 100;

	static Echo One(IExecuteReader call)
		=> Assert.Single(call.Map<Echo>().ToList());

	// Runs a call twice: the definition takes its keys from the second bind.
	static Echo Twice(IExecuteReader call)
	{
		Echo first = One(call);
		Assert.Equal(first, One(call));
		return first;
	}

	// A new definition whose keys are a, b and c, in that order, learned from two runs.
	static DbQuery Learned()
	{
		var q = DbQuery.Text(EchoSql);
		Assert.Equal(new Echo(1, 2, 3), Twice(q.Using(Source).AddParam("a", 1).AddParam("b", 2).AddParam("c", 3)));
		Assert.NotNull(q.ParamKeys);
		Assert.False(q.ParamKeysDiffer);
		return q;
	}

	[Fact]
	public static void TheSecondBoundCall_LendsItsKeys_AndALaterCallKeepsValuesOnly_AndSendsTheSame()
	{
		var q = DbQuery.Text(EchoSql);
		using var c = new Tracked();

		DbQueryCall cold = q.Using(c).AddParam("a", 1).AddParam("b", 2).AddParam("c", 3);
		Assert.False(cold.Params.HoldsValuesOnly);
		Assert.Null(q.ParamKeys);

		// The first bind only marks the definition: a definition made for one call allocates nothing more.
		Assert.Equal(new Echo(1, 2, 3), One(cold));
		Assert.Null(q.ParamKeys);
		Assert.True(q.BoundOnce);

		Assert.Equal(new Echo(1, 2, 3), One(cold));
		object[]? keys = q.ParamKeys;
		Assert.NotNull(keys);
		Assert.Equal(3, keys.Length);

		// With or without the prefix, a written name is the text's name: the same key.
		DbQueryCall warm = q.Using(c).AddParam("@a", 1).AddParam("b", 2).AddParam("@c", 3);
		Assert.True(warm.Params.HoldsValuesOnly);
		Assert.Equal(new Echo(1, 2, 3), One(warm));
		Assert.Equal(c.SentTo(0), c.SentTo(2));

		// Running again, and running the cold call again, changes nothing.
		Assert.Equal(new Echo(1, 2, 3), One(cold));
		Assert.Equal(new Echo(1, 2, 3), One(warm));
		Assert.Same(keys, q.ParamKeys);
		Assert.False(q.ParamKeysDiffer);

		// The same entries are one call, whichever way each keeps them.
		Assert.Equal(cold, warm);
		Assert.Equal(cold.GetHashCode(), warm.GetHashCode());
		Assert.NotEqual(cold, q.Using(c).AddParam("a", 1).AddParam("b", 2).AddParam("c", 4));
	}

	[Fact]
	public static void EqualityAndHash_AreTheSame_AcrossTheTwoWaysOfKeepingEntries()
	{
		using var c = new Tracked();
		DbQuery warm = Learned();
		var cold = DbQuery.Text(EchoSql);

		// Written names.
		DbQueryCall a = warm.Using(c).AddParam("a", 1).AddParam("b", 2);
		DbQueryCall b = cold.Using(c).AddParam("a", 1).AddParam("b", 2);
		Assert.True(a.Params.HoldsValuesOnly);
		Assert.False(b.Params.HoldsValuesOnly);
		Assert.Equal(a, b);
		Assert.Equal(b, a);
		Assert.Equal(a.GetHashCode(), b.GetHashCode());
		Assert.NotEqual(a, cold.Using(c).AddParam("a", 1).AddParam("b", 3));
		Assert.NotEqual(a, cold.Using(c).AddParam("a", 1));

		// Typed names: one past the definition's last remembered pair too, which is a new pair on each call.
		var typedSql = DbQuery.Text("select @a as A, @b as B, @c as C");
		for (int i = 0; i < DbQuery.MaxPairs; i++)
			_ = typedSql.PairFor("filler" + i, ParamSpec.Of(DbType.Int32));

		Assert.Equal(new Echo(1, 2, 3), Twice(typedSql.Using(Source).AddParam("a", 1, DbType.Int32).AddParam("b", 2).AddParam("c", 3)));
		DbQueryCall typedWarm = typedSql.Using(c).AddParam("a", 1, DbType.Int32).AddParam("b", 2);
		DbQueryCall typedCold = DbQuery.Text("select @a as A, @b as B, @c as C").Using(c).AddParam("a", 1, DbType.Int32).AddParam("b", 2);
		Assert.True(typedWarm.Params.HoldsValuesOnly);
		Assert.False(typedSql.ParamKeysDiffer);
		Assert.Equal(typedWarm, typedCold);
		Assert.Equal(typedWarm.GetHashCode(), typedCold.GetHashCode());
		Assert.NotEqual(typedWarm, typedCold.AddParam("c", 3));
		Assert.NotEqual(
			typedWarm,
			DbQuery.Text("select @a as A, @b as B, @c as C").Using(c).AddParam("a", 1, DbType.Int64).AddParam("b", 2));

		// Derived names, and the members of an object.
		const int p = 5;
		DbQuery derived = DbQuery.Text("select @p as A, @p as B, @p as C");
		Assert.Equal(new Echo(5, 5, 5), Twice(derived.Using(Source).AddParam(p)));
		DbQueryCall derivedWarm = derived.Using(c).AddParam(p);
		Assert.True(derivedWarm.Params.HoldsValuesOnly);
		Assert.True(derivedWarm.Params.NeedsNames);
		Assert.Equal(derivedWarm, DbQuery.Text("select @p as A, @p as B, @p as C").Using(c).AddParam(p));
		Assert.Equal(derivedWarm.GetHashCode(), DbQuery.Text("select @p as A, @p as B, @p as C").Using(c).AddParam(p).GetHashCode());

		DbQuery members = Learned();
		Assert.Equal(new Echo(1, 2, 3), One(members.Using(Source).AddParams(new { a = 1 }).AddParam("b", 2).AddParam("c", 3)));
	}

	[Fact]
	public static void MembersFirst_ThenWrittenNames_KeepValuesOnly_AndBindAsBefore()
	{
		var q = DbQuery.Text(EchoSql);
		using var c = new Tracked();

		DbQueryCall cold = q.Using(c).AddParams(new { a = 1 }).AddParam("b", 2).AddParam("c", 3);
		Assert.Equal(new Echo(1, 2, 3), Twice(cold));

		DbQueryCall warm = q.Using(c).AddParams(new { a = 1 }).AddParam("b", 2).AddParam("c", 3);
		Assert.True(warm.Params.HoldsValuesOnly);
		Assert.True(warm.Params.NeedsNames);
		Assert.Equal(new Echo(1, 2, 3), One(warm));
		Assert.Equal(c.SentTo(0), c.SentTo(2));
		Assert.Equal(cold, warm);
		Assert.Equal(cold.GetHashCode(), warm.GetHashCode());

		// A name of its own wins over a member of the same name, as before.
		Assert.Equal(new Echo(9, 2, 3), One(q.Using(c).AddParams(new { a = 1 }).AddParam("b", 2).AddParam("c", 3).AddParam("a", 9)));
	}

	// Every thread adds its own value to the same kept call that keeps values only, at the same moment: one writes the entry in
	// place and the rest copy. Each then runs what it made, and must read its own values back.
	[Fact]
	public static void ManyThreadsBranchingOneKeptCall_ThatKeepsValuesOnly_EachSeeOnlyTheirOwnValues()
	{
		DbQuery q = Learned();
		var failures = new ConcurrentQueue<string>();

		for (int round = 0; round < Rounds; round++)
		{
			DbQueryCall held = q.Using(Source).AddParam("a", 1);
			Assert.True(held.Params.HoldsValuesOnly);
			using var gate = new Barrier(Threads);
			var threads = new Thread[Threads];
			bool[] inPlace = new bool[Threads];
			for (int t = 0; t < Threads; t++)
			{
				int mine = t;
				threads[t] = new Thread(() =>
				{
					try
					{
						gate.SignalAndWait();
						DbQueryCall b = held.AddParam("b", mine);
						inPlace[mine] = b.Params.SharesEntriesWith(held.Params);
						gate.SignalAndWait();
						DbQueryCall full = b.AddParam("c", mine * 10);
						// The branch that got the slot goes on keeping values only; the others moved to pairs.
						if (full.Params.HoldsValuesOnly != inPlace[mine]) failures.Enqueue($"thread {mine}: values only {full.Params.HoldsValuesOnly}");
						Echo echo = One(full);
						if (echo != new Echo(1, mine, mine * 10))
							failures.Enqueue($"thread {mine}: {echo}");

						if (One(full) != echo) failures.Enqueue($"thread {mine}: second run differed");
					}
					catch (Exception ex)
					{
						failures.Enqueue($"thread {mine}: {ex.GetType().Name}: {ex.Message}");
					}
				});
				threads[t].Start();
			}

			foreach (Thread thread in threads) thread.Join();
			Assert.Empty(failures);
			Assert.Equal(1, inPlace.Count(static w => w));
		}

		Assert.False(q.ParamKeysDiffer);
	}

	// Branches of one kept call that keeps values only, at the same moment: some add the remembered keys, some spell them with the
	// prefix, some add them in another order, which moves that branch to keys next to values. No branch sees another's values.
	[Fact]
	public static void MixedKeySequences_OnOneKeptCall_EachSendOnlyTheirOwnValues()
	{
		var failures = new ConcurrentQueue<string>();

		for (int round = 0; round < Rounds; round++)
		{
			DbQuery q = Learned();
			object[] keys = q.ParamKeys!;
			DbQueryCall held = q.Using(Source).AddParam("a", 1);
			using var gate = new Barrier(Threads);
			var threads = new Thread[Threads];
			for (int t = 0; t < Threads; t++)
			{
				int mine = t;
				threads[t] = new Thread(() =>
				{
					try
					{
						gate.SignalAndWait();
						DbQueryCall full = (mine % 3) switch
						{
							0 => held.AddParam("b", mine).AddParam("c", mine * 10),
							1 => held.AddParam("@b", mine).AddParam("@c", mine * 10),
							_ => held.AddParam("c", mine * 10).AddParam("b", mine),
						};

						Echo echo = One(full);
						if (echo != new Echo(1, mine, mine * 10))
							failures.Enqueue($"thread {mine}: {echo}");

						// The kept call still sees its one value.
						if (held.Params.Count != 1) failures.Enqueue($"thread {mine}: the kept call changed");
					}
					catch (Exception ex)
					{
						failures.Enqueue($"thread {mine}: {ex.GetType().Name}: {ex.Message}");
					}
				});
				threads[t].Start();
			}

			foreach (Thread thread in threads) thread.Join();
			Assert.Empty(failures);

			// The other order was seen: new calls keep their keys from the first value, and the keys were never replaced.
			Assert.True(q.ParamKeysDiffer);
			Assert.Same(keys, q.ParamKeys);
			Assert.False(q.Using(Source).AddParam("a", 1).Params.HoldsValuesOnly);
			Assert.Equal(new Echo(1, 2, 3), One(q.Using(Source).AddParam("a", 1).AddParam("b", 2).AddParam("c", 3)));
		}
	}

	// New calls with the remembered keys and with others, made and run at the same moment on a definition that has learned its
	// keys: whichever way each starts, and whenever the definition learns that its calls differ, each sends its own values.
	[Fact]
	public static void TheSwitch_RacingNewCalls_LosesNothingAndCrossesNothing()
	{
		var failures = new ConcurrentQueue<string>();

		for (int round = 0; round < Rounds; round++)
		{
			DbQuery q = Learned();
			object[] keys = q.ParamKeys!;
			using var gate = new Barrier(Threads);
			var threads = new Thread[Threads];
			for (int t = 0; t < Threads; t++)
			{
				int mine = t;
				threads[t] = new Thread(() =>
				{
					try
					{
						gate.SignalAndWait();
						for (int i = 0; i < 4; i++)
						{
							int v = mine * 100 + i;
							// The other order starts with the remembered key, so it keeps values only and is copied at its second.
							DbQueryCall call = ((mine + i) % 2) == 0
								? q.Using(Source).AddParam("a", v).AddParam("b", v + 1).AddParam("c", v + 2)
								: q.Using(Source).AddParam("a", v).AddParam("c", v + 2).AddParam("b", v + 1);
							Echo echo = One(call);
							if (echo != new Echo(v, v + 1, v + 2))
								failures.Enqueue($"thread {mine}, call {i}: {echo}");
						}
					}
					catch (Exception ex)
					{
						failures.Enqueue($"thread {mine}: {ex.GetType().Name}: {ex.Message}");
					}
				});
				threads[t].Start();
			}

			foreach (Thread thread in threads) thread.Join();
			Assert.Empty(failures);
			Assert.True(q.ParamKeysDiffer);
			Assert.Same(keys, q.ParamKeys);
		}
	}

	// Two sets of keys bound at the same moment, when either can be taken: one set is kept, once, and every call sends its own values.
	[Fact]
	public static void BindsRacingToSetTheKeys_OneSetIsKept()
	{
		var failures = new ConcurrentQueue<string>();

		for (int round = 0; round < Rounds; round++)
		{
			var q = DbQuery.Text(EchoSql);
			NameSet.Entry a = q.TextNames!.Find("a")!, b = q.TextNames.Find("b")!, c = q.TextNames.Find("c")!;
			// The keys are taken from a second bind: this is the first, so every thread's bind can take them.
			Assert.Equal(new Echo(0, 0, 0), One(q.Using(Source).AddParam("a", 0).AddParam("b", 0).AddParam("c", 0)));
			Assert.Null(q.ParamKeys);
			using var gate = new Barrier(Threads);
			var threads = new Thread[Threads];
			for (int t = 0; t < Threads; t++)
			{
				int mine = t;
				threads[t] = new Thread(() =>
				{
					try
					{
						DbQueryCall call = mine % 2 == 0
							? q.Using(Source).AddParam("a", mine).AddParam("b", 1).AddParam("c", 2)
							: q.Using(Source).AddParam("c", 2).AddParam("b", 1).AddParam("a", mine);
						gate.SignalAndWait();
						Echo echo = One(call);
						if (echo != new Echo(mine, 1, 2)) failures.Enqueue($"thread {mine}: {echo}");
					}
					catch (Exception ex)
					{
						failures.Enqueue($"thread {mine}: {ex.GetType().Name}: {ex.Message}");
					}
				});
				threads[t].Start();
			}

			foreach (Thread thread in threads) thread.Join();
			Assert.Empty(failures);
			object[] keys = q.ParamKeys!;
			Assert.True(
				keys.SequenceEqual([a, b, c]) || keys.SequenceEqual([c, b, a]),
				"The keys are one of the two sets.");
			Assert.Equal(new Echo(7, 8, 9), One(q.Using(Source).AddParam("a", 7).AddParam("b", 8).AddParam("c", 9)));
			Assert.Equal(new Echo(7, 8, 9), One(q.Using(Source).AddParam("c", 9).AddParam("b", 8).AddParam("a", 7)));
			Assert.Same(keys, q.ParamKeys);
		}
	}

	// The keys are published while other threads have calls half built: a call started before keeps pairs to its end, one
	// started after keeps values only, and each sends its own values.
	[Fact]
	public static void PublishingTheKeys_RacingCallsStillBeingBuilt_LosesNothingAndCrossesNothing()
	{
		var failures = new ConcurrentQueue<string>();

		for (int round = 0; round < Rounds; round++)
		{
			var q = DbQuery.Text(EchoSql);
			Assert.Equal(new Echo(0, 0, 0), One(q.Using(Source).AddParam("a", 0).AddParam("b", 0).AddParam("c", 0)));
			Assert.Null(q.ParamKeys);
			using var gate = new Barrier(Threads);
			var threads = new Thread[Threads];
			for (int t = 0; t < Threads; t++)
			{
				int mine = t;
				threads[t] = new Thread(() =>
				{
					try
					{
						DbQueryCall half = q.Using(Source).AddParam("a", mine);
						gate.SignalAndWait();
						if (mine % 4 == 0)
						{
							// Binds, and so publishes the keys, while the others go on.
							Echo bound = One(q.Using(Source).AddParam("a", mine).AddParam("b", -1).AddParam("c", -2));
							if (bound != new Echo(mine, -1, -2)) failures.Enqueue($"thread {mine}: {bound}");
						}

						DbQueryCall full = half.AddParam("b", mine + 1).AddParam("c", mine + 2);
						DbQueryCall late = q.Using(Source).AddParam("a", mine * 10).AddParam("b", mine * 10 + 1);
						DbQueryCall lateFull = late.AddParam("c", mine * 10 + 2);
						Echo echo = One(full);
						if (echo != new Echo(mine, mine + 1, mine + 2)) failures.Enqueue($"thread {mine}: {echo}");
						Echo lateEcho = One(lateFull);
						if (lateEcho != new Echo(mine * 10, mine * 10 + 1, mine * 10 + 2))
							failures.Enqueue($"thread {mine}, late: {lateEcho}");

						if (full.Params.HoldsValuesOnly) failures.Enqueue($"thread {mine}: a call started before the keys changed its layout");
						// This thread's own bind came first, so the keys were there when the late call started.
						if (mine % 4 == 0 && !late.Params.HoldsValuesOnly) failures.Enqueue($"thread {mine}: a call started after the keys kept pairs");
					}
					catch (Exception ex)
					{
						failures.Enqueue($"thread {mine}: {ex.GetType().Name}: {ex.Message}");
					}
				});
				threads[t].Start();
			}

			foreach (Thread thread in threads) thread.Join();
			Assert.Empty(failures);
			Assert.NotNull(q.ParamKeys);
			Assert.False(q.ParamKeysDiffer);
			Assert.True(q.Using(Source).AddParam("a", 1).Params.HoldsValuesOnly);
		}
	}

	// A ParamList is part of every call: what it keeps beside its array must not make it, or a call, larger.
	[Fact]
	public static void TheParameterList_AndACall_KeepTheirSize()
	{
		Assert.SkipUnless(IntPtr.Size == 8, "The sizes are those of a 64-bit process.");
		Assert.Equal(16, Unsafe.SizeOf<ParamList>());
		Assert.Equal(32, Unsafe.SizeOf<DbQueryCall>());
	}

	// A call that is only built with another first key copies nothing and leaves the saving to the calls after it.
	[Fact]
	public static void ACallBuiltWithAnotherFirstKey_AndNeverRun_LeavesTheSaving()
	{
		DbQuery q = Learned();
		using var c = new Tracked();

		DbQueryCall other = q.Using(c).AddParam("c", 3).AddParam("b", 2).AddParam("a", 1);
		Assert.False(other.Params.HoldsValuesOnly);
		Assert.False(q.ParamKeysDiffer);
		_ = q.Using(c).AddParams(new { b = 2 }).AddParam("a", 1);
		Assert.False(q.ParamKeysDiffer);

		DbQueryCall same = q.Using(c).AddParam("a", 1).AddParam("b", 2).AddParam("c", 3);
		Assert.True(same.Params.HoldsValuesOnly);
		Assert.Equal(new Echo(1, 2, 3), One(same));

		// Run too, it is sent as given, and the saving stays.
		Assert.Equal(new Echo(1, 2, 3), One(other));
		Assert.False(q.ParamKeysDiffer);
		Assert.True(q.Using(c).AddParam("a", 1).Params.HoldsValuesOnly);
	}

	// A bind with more values than the definition's array of pairs has slots lends no keys: a later shorter call would keep
	// more values than a call that keeps pairs. A bind that fits lends them.
	[Fact]
	public static void ABindLongerThanTheArrayOfPairs_LendsNoKeys()
	{
		var q = DbQuery.Text("select @a as A, @a as B, @a as C");
		Assert.Equal(1, q.ParamCapacity);
		Assert.Equal(new Echo(1, 1, 1), Twice(q.Using(Source).AddParam("a", 1).AddParam("x", 2).AddParam("y", 3).AddParam("z", 4)));
		Assert.Null(q.ParamKeys);
		Assert.False(q.Using(Source).AddParam("a", 1).Params.HoldsValuesOnly);

		Assert.Equal(new Echo(1, 1, 1), Twice(q.Using(Source).AddParam("a", 1).AddParam("x", 2)));
		Assert.Equal(2, q.ParamKeys!.Length);
		Assert.True(q.Using(Source).AddParam("a", 1).Params.HoldsValuesOnly);
	}

	// A procedure declares no names: the bind raises the capacity first, so a call of more than four values still lends its keys.
	[Fact]
	public static void AProcedureOfElevenValues_LendsItsKeys()
	{
		var procedure = DbQuery.Procedure("Echo");
		using var c = new SqliteConnection("Data Source=:memory:");
		DbQueryCall call = procedure.Using(c).AddParam("p0", 0);
		for (int i = 1; i < 11; i++) call = call.AddParam("p" + i, i);

		for (int run = 0; run < 2; run++)
		{
			using DbCommand command = c.CreateCommand();
			BindState state = default;
			call.Params.BindAll(command, procedure, null, ref state);
			Assert.Equal(11, command.Parameters.Count);
		}

		Assert.Equal(11, procedure.ParamCapacity);
		Assert.Equal(11, procedure.ParamKeys!.Length);
		DbQueryCall again = procedure.Using(c).AddParam("p0", 0).AddParam("p1", 1);
		Assert.True(again.Params.HoldsValuesOnly);
	}

	// A call with fewer values than the keys keeps values only; one with more, or another key, moves to keys next to values
	// and sends what it was given; a collision is reported as before.
	[Fact]
	public static void ShorterLongerAndCollidingCalls_SendAndFailAsBefore()
	{
		DbQuery q = Learned();
		using var c = new Tracked();

		DbQueryCall two = q.Using(c).AddParam("a", 1).AddParam("b", 2);
		Assert.True(two.Params.HoldsValuesOnly);
		Assert.Throws<InvalidOperationException>(() => One(two));
		Assert.Equal(["@a=1", "@b=2"], c.SentTo(0));
		Assert.False(q.ParamKeysDiffer);

		DbQueryCall four = q.Using(c).AddParam("a", 1).AddParam("b", 2).AddParam("c", 3).AddParam("d", 4);
		Assert.False(four.Params.HoldsValuesOnly);
		Assert.True(q.ParamKeysDiffer);
		Assert.Equal(new Echo(1, 2, 3), One(four));
		Assert.Equal(["@a=1", "@b=2", "@c=3", "d=4"], c.SentTo(1));

		// A collision fails the same way whichever way the entries are kept.
		DbQuery fresh = Learned();
		DbQueryCall twice = fresh.Using(c).AddParam("a", 1).AddParam("b", 2).AddParam("c", 3);
		Assert.True(twice.Params.HoldsValuesOnly);
		Exception warm = Assert.ThrowsAny<Exception>(() => One(twice.AddParam("a", 4)));
		Exception cold = Assert.ThrowsAny<Exception>(() => One(DbQuery.Text(EchoSql).Using(c).AddParam("a", 1).AddParam("b", 2).AddParam("c", 3).AddParam("a", 4)));
		Assert.Equal(cold.GetType(), warm.GetType());
		Assert.Equal(cold.Message, warm.Message);
	}
}
