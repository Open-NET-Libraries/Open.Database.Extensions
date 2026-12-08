using System.Transactions;

#nullable enable

namespace Open.Database.Extensions.Tests;

// A value longer than a size the procedure gave: the procedure is read again, once, outside a caller's transaction,
// and the call throws only when the size just read is still too small.
[Collection(ParamTypeProcedureCollection.Name)]
[ExcludeFromCodeCoverage]
public static class ParamTypeProcedureRereadTests
{
	const string Long = "abcdefghij-abcdefghij"; // 21 characters

	static CancellationToken Token
		=> TestContext.Current.CancellationToken;

	static string Proc()
		=> ParameterNameHarness.NewProcedure();

	static FactServer Server(int size)
		=> new(FactRow.Of("@data", DbType.AnsiString, size), FactRow.Total);

	static void Widen(FactServer server, int size)
		=> server.Rows = [FactRow.Of("@data", DbType.AnsiString, size), FactRow.Total];

	// The size given with the type (nothing stated), or filled into a stated type.
	static Declare? Origin(bool stated)
		=> stated ? new("data", DbType.String) : null;

	public static TheoryData<FactPath, bool> Paths()
	{
		TheoryData<FactPath, bool> data = [];
		foreach (FactPath path in Enum.GetValues<FactPath>())
		{
			data.Add(path, false);
			data.Add(path, true);
		}

		return data;
	}

	// One short call, so the set is kept with a size of 10.
	static async Task<(FactConnection Connection, string Procedure)> Primed(FactServer server, FactPath path, bool stated)
	{
		FactConnection connection = server.Connect();
		string procedure = Proc();
		await FactCalls.Run(path, connection, procedure, new { data = "abc" }, Origin(stated));
		Assert.Equal(10, server.Sent("data").Size);
		Assert.Equal(1, server.Reads);
		return (connection, procedure);
	}

	[Theory]
	[MemberData(nameof(Paths))]
	public static async Task AWidenedProcedure_IsReadOnce_AndTheValueIsSent(FactPath path, bool stated)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server(10);
		(FactConnection connection, string procedure) = await Primed(server, path, stated);
		Widen(server, 30);

		await FactCalls.Run(path, connection, procedure, new { data = Long }, Origin(stated));

		Assert.Equal(30, server.Sent("data").Size);
		Assert.Equal(Long, server.Sent("data").Value);
		Assert.Equal(stated ? DbType.String : DbType.AnsiString, server.Sent("data").Type);
		Assert.Equal(2, server.Reads);
		Assert.Equal(path == FactPath.SyncRows ? 0 : 2, server.AsyncReads);

		// The new set is kept: no further read.
		await FactCalls.Run(path, connection, procedure, new { data = Long }, Origin(stated));
		Assert.Equal(30, server.Sent("data").Size);
		Assert.Equal(2, server.Reads);
	}

	[Theory]
	[MemberData(nameof(Paths))]
	public static async Task AnUnchangedProcedure_Throws_OneReadForEachLongValue_AndTheSetStays(FactPath path, bool stated)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server(10);
		(FactConnection connection, string procedure) = await Primed(server, path, stated);
		int runs = server.Runs.Count;

		for (int i = 1; i <= 3; i++)
		{
			var ex = await Assert.ThrowsAsync<ParamException>(
				() => FactCalls.Run(path, connection, procedure, new { data = Long }, Origin(stated)));

			Assert.Equal("@data", ex.ParameterName);
			Assert.Equal(10, ex.Size);
			Assert.Equal(21, ex.Length);
			Assert.Contains("the procedure declares it as AnsiString(10) (read from the database just now)", ex.Message);
			Assert.Contains("ParamType(\"data\", DbType.AnsiString, size)", ex.Message);
			Assert.DoesNotContain(Long, ex.Message);
			Assert.Equal(1 + i, server.Reads);
		}

		Assert.Equal(runs, server.Runs.Count);
		await FactCalls.Run(path, connection, procedure, new { data = "abc" }, Origin(stated));
		Assert.Equal(4, server.Reads);
	}

	public enum Reread
	{
		Throws,
		NoRows,
		DeclinesTheRow,
		NoLongerAnInput,
	}

	public static TheoryData<FactPath, bool, Reread> Unconfirmed()
	{
		TheoryData<FactPath, bool, Reread> data = [];
		foreach (FactPath path in Enum.GetValues<FactPath>())
		{
			foreach (Reread outcome in Enum.GetValues<Reread>())
			{
				data.Add(path, false, outcome);
				data.Add(path, true, outcome);
			}
		}

		return data;
	}

	[Theory]
	[MemberData(nameof(Unconfirmed))]
	public static async Task ASizeThatCannotBeConfirmed_SendsTheCallWithNothingFromTheProcedure(FactPath path, bool stated, Reread outcome)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server(10);
		(FactConnection connection, string procedure) = await Primed(server, path, stated);
		switch (outcome)
		{
			case Reread.Throws:
				server.OnRead = static (_, _) => throw new FactFailure();
				break;
			case Reread.NoRows:
				server.Rows = [];
				break;
			case Reread.DeclinesTheRow:
				server.Rows = [new("@data", "mystery"), FactRow.Total];
				break;
			default:
				server.Rows = [FactRow.Of("@data", DbType.AnsiString, 10) with { Mode = "INOUT" }, FactRow.Total];
				break;
		}

		await FactCalls.Run(path, connection, procedure, new { data = Long }, Origin(stated));

		Assert.Equal(stated ? DbType.String : null, server.Sent("data").Type);
		Assert.Equal(0, server.Sent("data").Size);
		Assert.Equal(Long, server.Sent("data").Value);
		Assert.Equal(2, server.Reads);

		// After a failed read, or one with no rows, the old set is still the one kept.
		if (outcome is Reread.Throws or Reread.NoRows)
		{
			server.OnRead = null;
			await FactCalls.Run(path, connection, procedure, new { data = "abc" }, Origin(stated));
			Assert.Equal(10, server.Sent("data").Size);
			Assert.Equal(2, server.Reads);
		}
	}

	// "Taking nothing from the procedure, for any parameter": the others lose their facts too.
	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.NonQuery)]
	public static async Task AFailedReread_TakesNothingForAnyParameter(FactPath path)
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 10), FactRow.Of("@other", DbType.AnsiString, 10));
		FactConnection connection = server.Connect();
		string procedure = Proc();
		await FactCalls.Run(path, connection, procedure, new { data = "abc", other = "def" });
		server.OnRead = static (_, _) => throw new FactFailure();

		await FactCalls.Run(path, connection, procedure, new { data = Long, other = "def" });

		Assert.Null(server.Sent("other").Type);
		Assert.Equal(0, server.Sent("other").Size);
	}

	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.AsyncRows)]
	[InlineData(FactPath.NonQuery)]
	[InlineData(FactPath.Output)]
	public static async Task AFailureThatClosedTheConnection_IsThrown_AndTheSetStays(FactPath path)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server(10);
		(FactConnection connection, string procedure) = await Primed(server, path, stated: false);
		var failure = new FactFailure();
		server.OnRead = (c, _) =>
		{
			c.Close();
			throw failure;
		};

		var ex = await Assert.ThrowsAsync<FactFailure>(() => FactCalls.Run(path, connection, procedure, new { data = Long }));

		Assert.Same(failure, ex);
		server.OnRead = null;
		connection.Open();
		await FactCalls.Run(path, connection, procedure, new { data = "abc" });
		Assert.Equal(2, server.Reads);
	}

	[Theory]
	[InlineData(FactPath.SyncRows, false)]
	[InlineData(FactPath.AsyncRows, false)]
	[InlineData(FactPath.NonQuery, false)]
	[InlineData(FactPath.Output, false)]
	[InlineData(FactPath.SyncRows, true)]
	[InlineData(FactPath.AsyncRows, true)]
	[InlineData(FactPath.NonQuery, true)]
	[InlineData(FactPath.Output, true)]
	public static async Task InACallersTransaction_NoReadIsMade_AndTheValueIsSent(FactPath path, bool ambient)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server(10);
		FactConnection connection = server.Connect();
		string procedure = Proc();
		using TransactionScope? scope = ambient ? new(TransactionScopeAsyncFlowOption.Enabled) : null;
		object source = ambient ? connection : connection.BeginTransaction();
		await FactCalls.Run(path, source, procedure, new { data = "abc" });
		int reads = server.Reads;

		await FactCalls.Run(path, source, procedure, new { data = Long });

		Assert.Equal(reads, server.Reads);
		Assert.Equal(Long, server.Sent("data").Value);
		Assert.Null(server.Sent("data").Type);
		Assert.Equal(0, server.Sent("data").Size);
	}

	[Theory]
	[InlineData(FactPath.AsyncRows, false)]
	[InlineData(FactPath.NonQuery, false)]
	[InlineData(FactPath.Output, false)]
	[InlineData(FactPath.AsyncRows, true)]
	[InlineData(FactPath.NonQuery, true)]
	[InlineData(FactPath.Output, true)]
	public static async Task ACancellationDuringTheReread_IsThrown_AndTheSetStays(FactPath path, bool otherException)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server(10);
		(FactConnection connection, string procedure) = await Primed(server, path, stated: false);
		int runs = server.Runs.Count;
		using var source = CancellationTokenSource.CreateLinkedTokenSource(Token);
		server.OnRead = (_, _) =>
		{
			source.Cancel();
			// Any exception while the call is cancelled is thrown, not swallowed.
			if (otherException) throw new FactFailure();
		};

		Exception ex = await Assert.ThrowsAnyAsync<Exception>(
			() => FactCalls.Run(path, connection, procedure, new { data = Long }, token: source.Token));

		if (otherException)
			Assert.IsType<FactFailure>(ex);
		else
			Assert.IsType<OperationCanceledException>(ex, exactMatch: false);

		Assert.Equal(runs, server.Runs.Count);
		server.OnRead = null;
		await FactCalls.Run(path, connection, procedure, new { data = "abc" });
		Assert.Equal(2, server.Reads);
	}

	[Fact]
	public static async Task ACancellationOfTheSynchronousReread_IsThrown()
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server(10);
		(FactConnection connection, string procedure) = await Primed(server, FactPath.SyncRows, stated: false);
		server.OnRead = static (_, _) => throw new OperationCanceledException();

		await Assert.ThrowsAsync<OperationCanceledException>(
			() => FactCalls.Run(FactPath.SyncRows, connection, procedure, new { data = Long }));

		Assert.Single(server.Runs);
	}

	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.NonQuery)]
	[InlineData(FactPath.Output)]
	public static async Task BindingAgain_SendsTheSameValues_AStreamIncluded(FactPath path)
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 10), FactRow.Of("@blob", DbType.Binary, -1), FactRow.Total);
		FactConnection connection = server.Connect();
		string procedure = Proc();
		await using var blob = new MemoryStream([1, 2, 3]);
		await FactCalls.Run(path, connection, procedure, new { data = "abc", blob });
		server.Rows = [FactRow.Of("@data", DbType.AnsiString, 30), FactRow.Of("@blob", DbType.Binary, -1), FactRow.Total];

		await FactCalls.Run(path, connection, procedure, new { data = Long, blob });

		Assert.Same(blob, server.Sent("blob").Value);
		Assert.Equal(0, blob.Position);
		Assert.Equal(Long, server.Sent("data").Value);
		Assert.Equal(path == FactPath.Output ? 3 : 2, server.LastRun.Length);
	}

	sealed class Changing(params string[] answers)
	{
		int _next;

		public string Data => answers[Math.Min(_next++, answers.Length - 1)];
	}

	[Fact]
	public static async Task AGetterThatAnswersDifferently_IsCheckedOnTheAnswerThatIsSent()
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server(10);
		(FactConnection connection, string procedure) = await Primed(server, FactPath.SyncRows, stated: false);

		await FactCalls.Run(FactPath.SyncRows, connection, procedure, new Changing(Long, "short"));
		Assert.Equal("short", server.Sent("data").Value);
		Assert.Equal(10, server.Sent("data").Size);

		var ex = await Assert.ThrowsAsync<ParamException>(
			() => FactCalls.Run(FactPath.SyncRows, connection, procedure, new Changing(Long, Long + "!")));
		Assert.Equal(22, ex.Length);
	}

	[Fact]
	public static async Task ConcurrentLongValues_ReadEachOnTheirOwn()
	{
		const int Calls = 4;
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server(10);
		(FactConnection _, string procedure) = await Primed(server, FactPath.SyncRows, stated: false);
		var factory = new FactFactory(server);
		await FactCalls.Run(FactPath.SyncRows, factory, procedure, new { data = "abc" });
		int before = server.Reads;

		// Every re-read waits for the others, so all of them are in flight at once.
		using var together = new Barrier(Calls);
		server.OnRead = (_, _) => Assert.True(together.SignalAndWait(TimeSpan.FromSeconds(30), Token));

		Task[] calls = [.. Enumerable
			.Range(0, Calls)
			.Select(_ => Task.Factory.StartNew(
				() => FactCalls.Run(FactPath.SyncRows, factory, procedure, new { data = Long }),
				Token, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap())];

		foreach (Task call in calls) await Assert.ThrowsAsync<ParamException>(() => call);

		Assert.Equal(before + Calls, server.Reads);
		server.OnRead = null;
		await FactCalls.Run(FactPath.SyncRows, factory, procedure, new { data = "abc" });
		Assert.Equal(before + Calls, server.Reads);
	}

	// The procedure may no longer declare a name the definition gives a type: the set just read is checked too.
	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.AsyncRows)]
	[InlineData(FactPath.NonQuery)]
	[InlineData(FactPath.Output)]
	public static async Task ADeclaredNameTheNewReadLacks_Throws(FactPath path)
	{
		using var provider = new ProviderScope(new FactProvider());
		var server = new FactServer(FactRow.Of("@data", DbType.AnsiString, 10), FactRow.Of("@optional", DbType.Int32), FactRow.Total);
		FactConnection connection = server.Connect();
		string procedure = Proc();
		var declare = new Declare("optional", DbType.Int32);
		await FactCalls.Run(path, connection, procedure, new { data = "abc" }, declare);
		Widen(server, 30);

		var ex = await Assert.ThrowsAsync<ParamException>(
			() => FactCalls.Run(path, connection, procedure, new { data = Long }, declare));

		Assert.Equal("optional", ex.ParameterName);
		Assert.Null(ex.Size);
		Assert.Single(server.Runs);
		Assert.Equal(2, server.Reads);
	}

	// Two calls read again at once. The one that read last is the one kept, so its own failure forgets it.
	[Fact]
	public static async Task TheSetOfTheNewestReread_IsTheOneKept()
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server(10);
		(FactConnection connection, string procedure) = await Primed(server, FactPath.SyncRows, stated: false);
		Widen(server, 30);
		var failure = new FactFailure();
		server.OnRead = (other, read) =>
		{
			if (read != 2) return;

			// The second call runs whole while the first one is still reading.
			FactCalls
				.Run(FactPath.SyncRows, other, procedure, new { data = Long })
				.GetAwaiter()
				.GetResult();
			server.Failure = failure;
		};

		await Assert.ThrowsAsync<FactFailure>(() => FactCalls.Run(FactPath.SyncRows, connection, procedure, new { data = Long }));
		Assert.Equal(3, server.Reads);

		server.Failure = null;
		server.OnRead = null;
		await FactCalls.Run(FactPath.SyncRows, connection, procedure, new { data = "abc" });
		Assert.Equal(4, server.Reads);
	}

	// ---- failures raised while the command is built forget nothing -------------

	// 6.2: a size stated by ParamType. No read to check it, and the set stays.
	[Theory]
	[InlineData(FactPath.SyncRows)]
	[InlineData(FactPath.AsyncRows)]
	[InlineData(FactPath.NonQuery)]
	[InlineData(FactPath.Output)]
	public static async Task ASizeStatedByParamType_Throws_WithoutAReadOrAForget(FactPath path)
	{
		using var provider = new ProviderScope(new FactProvider());
		FactServer server = Server(100);
		FactConnection connection = server.Connect();
		string procedure = Proc();
		var declare = new Declare("data", DbType.String, 5);
		await FactCalls.Run(path, connection, procedure, new { data = "abc" }, declare);

		for (int i = 0; i < 100; i++)
		{
			var ex = await Assert.ThrowsAsync<ParamException>(
				() => FactCalls.Run(path, connection, procedure, new { data = Long }, declare));
			Assert.Equal(5, ex.Size);
			Assert.Equal(21, ex.Length);
			Assert.Contains("declares the size 5", ex.Message);
		}

		Assert.Equal(1, server.Reads);
		Assert.Single(server.Runs);
	}

	// 6.7: a provider's type that the parameter cannot take.
	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static async Task ATypeTheParameterCannotTake_Throws_WithoutAForget(bool async)
	{
		var fake = new FactProvider();
		using var provider = new ProviderScope(fake);
		FactServer server = Server(100);
		FactConnection connection = server.Connect();
		DbQuery definition = DbQuery
			.Procedure(Proc())
			.ParamType("data", fake.Refused());

		for (int i = 0; i < 100; i++)
		{
			MappedQuery<int> call = definition
				.Using(connection)
				.AddParams(new { data = "abc" })
				.Map(static r => r.GetInt32(0));
			ParamException ex = async
				? await Assert.ThrowsAsync<ParamException>(async () => await call.FirstOrDefaultAsync(Token))
				: Assert.Throws<ParamException>(() => call.FirstOrDefault());
			Assert.Equal("@data", ex.ParameterName);
		}

		Assert.Equal(1, server.Reads);
		Assert.Empty(server.Runs);
	}
}
