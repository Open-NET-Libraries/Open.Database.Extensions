#pragma warning disable CA2012 // The terminals measured here complete on the calling thread; the one read that suspends is waited on as a task.

using System.Diagnostics;

namespace Open.Database.Extensions.Unions.Tests;

[CollectionDefinition("Allocation", DisableParallelization = true)]
public sealed class AllocationCollection;

/// <summary>Keeps a result alive, so the optimizing compiler cannot remove the work that made it.</summary>
public static class Sink<T>
{
	public static T? Value { get; set; }
}

/// <summary>Measures what a body allocates on the calling thread.</summary>
public static class Alloc
{
	/// <summary>Set in the child process that runs the same tests with tiered compilation held at Tier 0.</summary>
	public static readonly bool Tier0
		= Environment.GetEnvironmentVariable("ODX_ALLOC_TIER0") == "1";

	/// <summary>The bytes allocated by <paramref name="iterations"/> calls of <paramref name="body"/>, after a warm-up that lets the optimizing compiler take over.</summary>
	public static long Measure(Action body, int iterations = 10_000)
	{
		// A method is promoted to Tier 1 after 30 calls and a quiet 100 ms, so run, pause, run again.
		int rounds = Tier0 ? 1 : 3;
		for (int round = 0; round < rounds; round++)
		{
			for (int i = 0; i < 2_000; i++)
			{
				body();
			}

			if (!Tier0)
			{
				Thread.Sleep(150);
			}
		}

		long before = GC.GetAllocatedBytesForCurrentThread();
		for (int i = 0; i < iterations; i++)
		{
			body();
		}

		return GC.GetAllocatedBytesForCurrentThread() - before;
	}

	/// <summary>Reports a figure: to the diagnostic messages, and appended to the file named by <c>ODX_ALLOC_REPORT</c> when it is set.</summary>
	public static void Report(string line)
	{
		TestContext.Current.SendDiagnosticMessage(line);
		if (Environment.GetEnvironmentVariable("ODX_ALLOC_REPORT") is { Length: > 0 } path)
		{
			File.AppendAllText(path, line + Environment.NewLine);
		}
	}

	/// <summary>Asserts that <paramref name="body"/> allocates nothing.</summary>
	public static void AssertZero(Action body, [System.Runtime.CompilerServices.CallerArgumentExpression(nameof(body))] string? what = null)
	{
		const int iterations = 10_000;
		long bytes = Measure(body, iterations);

		Assert.True(bytes == 0, $"{what} allocated {bytes} B over {iterations} calls ({(double)bytes / iterations:0.##} B per call); expected 0.");
	}
}

// What a call allocates on the paths that must not allocate (A8 allocation rows, A11.8 shapes). Measured on the calling thread, after warm-up, over many calls.
// Run in a collection of its own, so nothing else competes for the processor while the compiler tiers the code up.
// The same class is run once more in a child process with tiering held at Tier 0 (Tier0ChildProcessTests), where nothing is optimized.
[Collection("Allocation")]
[ExcludeFromCodeCoverage]
public static class AllocationTests
{
	static readonly DbResult<int> Five = new(5);
	static readonly DbResult<int> NoRow = new(new None());
	static readonly DbResult<int> Failed = new(new InvalidOperationException("x"));

	// Only built from, never executed against: the SQLite factory never opens a connection here.
	static readonly BlogDatabase Db = new();

	static readonly PostCommands Posts = new(Db.Factory);

	// ---- .Try() ----

	[Fact]
	public static void Try_OnAQuery_AllocatesNothing()
	{
		MappedQuery<Post> byId = Posts.ById(1);
		MappedQueryWithSkip<Post> skip = Posts.All().Skip(1);
		MappedQueryWithTake<Post> take = Posts.All().Take(1);
		Sink<TryQuery<Post>>.Value = default;

		Alloc.AssertZero(() => Sink<TryQuery<Post>>.Value = byId.Try());
		Alloc.AssertZero(() => Sink<TryQuery<Post>>.Value = skip.Try());
		Alloc.AssertZero(() => Sink<TryQuery<Post>>.Value = take.Try());
	}

	[Fact]
	public static void Try_OnAScalarAndAWrite_AllocatesNothing()
	{
		BoundCall<ScalarKind<int?>> scalar = Posts.CommentCount(1);
		BoundCall<NonQueryKind> write = Posts.Delete(1);

		Alloc.AssertZero(() => Sink<TryScalar<int?>>.Value = scalar.Try());
		Alloc.AssertZero(() => Sink<TryNonQuery>.Value = write.Try());
	}

	[Fact]
	public static void TheTypeGuard_AtTry_AllocatesNothing()
	{
		// ResultType<T>.Check runs inside every Try() and every Then(): a static read-only check on the type, free once compiled.
		BoundCall<ScalarKind<int>> scalar = Posts.CommentCountAsInt(1);

		Alloc.AssertZero(() => Sink<TryScalar<int>>.Value = scalar.Try());
		Alloc.AssertZero(() => Sink<DbResult<string>>.Value = Five.Then(static x => "s"));
	}

	// ---- reading a result ----

	[Fact]
	public static void ASwitch_OnAResultOfInt_AllocatesNothing()
	{
		static int Read(DbResult<int> r)
			=> r switch
			{
				int x => x,
				None => -1,
				Exception => -2,
			};

		Alloc.AssertZero(() => Sink<int>.Value = Read(Five));
		Alloc.AssertZero(() => Sink<int>.Value = Read(NoRow));
		Alloc.AssertZero(() => Sink<int>.Value = Read(Failed));
	}

	[Fact]
	public static void ReadingADefaultResult_AllocatesItsFreshException_ByDesign()
	{
		// A default result is a failure whose exception is made fresh on each read, so a read of a default result is the one read that allocates.
		const int iterations = 10_000;
		long bytes = Alloc.Measure(static () => Sink<Exception>.Value = default(DbResult<int>).Error, iterations);

		Alloc.Report($"ALLOC read of a default result: {bytes / (double)iterations:0.##} B per call");
		Assert.True(bytes > 0);
	}

	[Fact]
	public static void TryGetValue_AllocatesNothing()
	{
		Alloc.AssertZero(() => Sink<int>.Value = Five.TryGetValue(out int v) ? v : 0);
		Alloc.AssertZero(() => Sink<bool>.Value = NoRow.TryGetValue(out None _));
		Alloc.AssertZero(() => Sink<bool>.Value = Failed.TryGetValue(out Exception? e) && e is not null);
	}

	[Fact]
	public static void ADirectValueRead_AllocatesTheBox_24Bytes()
	{
		// Value is object?: it boxes an int. Documented cost of the escape hatch; a switch or TryGetValue does not.
		const int iterations = 10_000;
		long bytes = Alloc.Measure(() => Sink<object>.Value = Five.Value, iterations);

		Assert.Equal(24L * iterations, bytes);
	}

	// ---- the shapes of A11.8 ----

	static int NullArm(DbResult<int?> r)
		=> r switch
		{
			int x => x,
			null => -1,
			None => -2,
			Exception => -3,
		};

	static int DiscardArm(DbResult<int> r)
		=> r switch
		{
			int x => x,
			_ => -1,
		};

	static int SubtypeBeforeException(DbResult<int> r)
		=> r switch
		{
			int x => x,
			None => -1,
			InvalidOperationException => -2,
			Exception => -3,
		};

#pragma warning disable IDE0066 // A switch statement is the shape under test.
	static int SwitchStatement(DbResult<int> r)
	{
		switch (r)
		{
			case int x:
				return x;
			case None:
				return -1;
			case Exception:
				return -2;
			default:
				return -3;
		}
	}

#pragma warning restore IDE0066

	static int IsPatterns(DbResult<int> r)
	{
		if (r is int x)
		{
			return x;
		}

		if (r is None)
		{
			return -1;
		}

		return r is Exception ? -2 : -3;
	}

	[Fact]
	public static void ANullArm_OnAResultOfNullableInt_AllocatesNothing()
	{
		DbResult<int?> value = new(5);
		DbResult<int?> found = new((int?)null);
		DbResult<int?> none = new(new None());
		DbResult<int?> failed = new(new InvalidOperationException());

		Alloc.AssertZero(() => Sink<int>.Value = NullArm(value));
		Alloc.AssertZero(() => Sink<int>.Value = NullArm(found));
		Alloc.AssertZero(() => Sink<int>.Value = NullArm(none));
		Alloc.AssertZero(() => Sink<int>.Value = NullArm(failed));
	}

	[Fact]
	public static void ADiscardArm_AllocatesNothing()
	{
		Alloc.AssertZero(() => Sink<int>.Value = DiscardArm(Five));
		Alloc.AssertZero(() => Sink<int>.Value = DiscardArm(NoRow));
		Alloc.AssertZero(() => Sink<int>.Value = DiscardArm(Failed));
	}

	[Fact]
	public static void AnExceptionSubtypeArm_BeforeException_AllocatesNothing()
	{
		Alloc.AssertZero(() => Sink<int>.Value = SubtypeBeforeException(Five));
		Alloc.AssertZero(() => Sink<int>.Value = SubtypeBeforeException(NoRow));
		Alloc.AssertZero(() => Sink<int>.Value = SubtypeBeforeException(Failed));
	}

	[Fact]
	public static void ASwitchStatement_AllocatesNothing()
	{
		Alloc.AssertZero(() => Sink<int>.Value = SwitchStatement(Five));
		Alloc.AssertZero(() => Sink<int>.Value = SwitchStatement(NoRow));
		Alloc.AssertZero(() => Sink<int>.Value = SwitchStatement(Failed));
	}

	[Fact]
	public static void IsPatterns_AllocateNothing()
	{
		Alloc.AssertZero(() => Sink<int>.Value = IsPatterns(Five));
		Alloc.AssertZero(() => Sink<int>.Value = IsPatterns(NoRow));
		Alloc.AssertZero(() => Sink<int>.Value = IsPatterns(Failed));
	}

	// ---- operators on a completed path, with a static lambda ----

	[Fact]
	public static void Then_OnAResult_WithAStaticLambda_AllocatesNothing()
	{
		Alloc.AssertZero(() => Sink<DbResult<int>>.Value = Five.Then(static x => x + 1));
		Alloc.AssertZero(() => Sink<DbResult<int>>.Value = Five.Then(static x => new DbResult<int>(x + 1)));
		Alloc.AssertZero(() => Sink<DbResult<int>>.Value = NoRow.Then(static x => x + 1));
		Alloc.AssertZero(() => Sink<DbResult<int>>.Value = Failed.Then(static x => x + 1));
	}

	[Fact]
	public static void OnlyIf_ThenDo_OnFailure_OrElse_OnAResult_WithAStaticLambda_AllocateNothing()
	{
		Alloc.AssertZero(() => Sink<DbResult<int>>.Value = Five.OnlyIf(static x => x > 1));
		Alloc.AssertZero(() => Sink<DbResult<int>>.Value = Five.ThenDo(Sink<int>.Value, static (s, x) => Sink<int>.Value = x));
		Alloc.AssertZero(() => Sink<DbResult<int>>.Value = Failed.OnFailure(Sink<int>.Value, static (s, ex) => Sink<int>.Value = s));
		Alloc.AssertZero(() => Sink<DbResult<int>>.Value = NoRow.OrElse(static () => 2));
		Alloc.AssertZero(() => Sink<DbResult<int>>.Value = Failed.Catch(static ex => 3));
	}

	[Fact]
	public static void TheOperators_OnACompletedTask_WithAStaticLambda_AllocateNothing()
	{
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = new ValueTask<DbResult<int>>(Five).Then(static x => x + 1));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = new ValueTask<DbResult<int>>(Five).OnlyIf(static x => x > 1));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = new ValueTask<DbResult<int>>(Five).ThenDo(Sink<int>.Value, static (s, x) => Sink<int>.Value = x));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = new ValueTask<DbResult<int>>(Failed).OnFailure(Sink<int>.Value, static (s, ex) => Sink<int>.Value = s));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = new ValueTask<DbResult<int>>(NoRow).OrElse(static () => 2));
		Alloc.AssertZero(() => Sink<ValueTask<DbResult<int>>>.Value = new ValueTask<DbResult<int>>(Failed).Catch(static ex => 3));
	}

	[Fact]
	public static void TheCollapses_OnAResult_AllocateNothing()
	{
		Alloc.AssertZero(() => Sink<int>.Value = Five.OrDefault());
		Alloc.AssertZero(() => Sink<int>.Value = NoRow.OrDefault());
		Alloc.AssertZero(() => Sink<int>.Value = NoRow.Or(7));
		Alloc.AssertZero(() => Sink<int>.Value = Five.OrThrow());
		Alloc.AssertZero(() => Sink<int>.Value = Five.Match(static x => x, static () => 0));
		Alloc.AssertZero(() => Sink<int>.Value = Five.Match(static x => x, static () => 0, static ex => -1));
		Alloc.AssertZero(() => Sink<int>.Value = Failed.Match(static x => x, static () => 0, static ex => -1));
	}

	// ---- terminals against Core's, on the synchronous path: exact ----

	// One terminal of the package and the call of Core that does the same work, each measured on the calling thread over calls that complete at once.
	static (string Name, long Core, long Tried) Compare<TCore, TTried>(
		string name,
		Func<ValueTask<TCore>> core,
		Func<ValueTask<TTried>> tried)
	{
		const int calls = 2_000;
		long coreBytes = Alloc.Measure(() => Sink<TCore>.Value = core().GetAwaiter().GetResult(), calls);
		long triedBytes = Alloc.Measure(() => Sink<TTried>.Value = tried().GetAwaiter().GetResult(), calls);

		Alloc.Report(
			$"ALLOC {name} per call ({calls} calls): core={coreBytes / (double)calls:0.##} try={triedBytes / (double)calls:0.##}");
		return (name, coreBytes, triedBytes);
	}

	static List<(string Name, long Core, long Tried)> TheRowsTerminals()
	{
		MappedQuery<SynPost> one = Synthetic.Query.Using(Synthetic.Factory(1, suspends: false));
		MappedQuery<SynPost> three = Synthetic.Query.Using(Synthetic.Factory(3, suspends: false));
		TryQuery<SynPost> tryOne = one.Try();
		TryQuery<SynPost> tryThree = three.Try();
		CancellationToken ct = CancellationToken.None;

		return
		[
			Compare("FirstAsync against FirstOrDefaultAsync", () => one.FirstOrDefaultAsync(ct), () => tryOne.FirstAsync(ct)),
			Compare("FirstAsync against FirstAsync", () => one.FirstAsync(ct), () => tryOne.FirstAsync(ct)),
			Compare("SingleAsync against SingleOrDefaultAsync", () => one.SingleOrDefaultAsync(ct), () => tryOne.SingleAsync(ct)),
			Compare("SingleAsync against SingleAsync", () => one.SingleAsync(ct), () => tryOne.SingleAsync(ct)),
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
	}

	static List<(string Name, long Core, long Tried)> TheCallTerminals()
	{
		IDbConnectionFactory<StubConnection> factory = StubConnection.Factory(new StubOptions { ReturnCode = 7, OutputValue = 9 });
		BoundCall<ScalarKind<int>> scalar = DbQuery.Text("select 1").Scalar<int>().Using(factory);
		BoundCall<NonQueryKind> write = DbNonQuery.Text("delete from posts").Using(factory);
		BoundCall<OutputKind<int?>> output = DbNonQuery.Procedure("dbo.P").Output<int?>("total").Using(factory);
		using StubConnection connection = new(new StubOptions());
		ExpressiveDbCommand command = new(connection, System.Data.CommandType.Text, "delete from posts");
		CancellationToken ct = CancellationToken.None;

		return
		[
			Compare("ExecuteScalarAsync", () => scalar.ExecuteScalarAsync(ct), () => scalar.Try().ExecuteScalarAsync(ct)),
			Compare("ExecuteNonQueryAsync", () => write.ExecuteNonQueryAsync(ct), () => write.Try().ExecuteNonQueryAsync(ct)),
			Compare("ExecuteReturnAsync<int>", () => write.ExecuteReturnAsync<int>(ct), () => write.Try().ExecuteReturnAsync<int>(ct)),
			Compare("ExecuteOutputAsync", () => output.ExecuteOutputAsync(ct), () => output.Try().ExecuteOutputAsync(ct)),
			Compare("TryCommand.ExecuteNonQueryAsync", () => command.ExecuteNonQueryAsync(ct), () => command.Try().ExecuteNonQueryAsync(ct)),
		];
	}

	// Exact equality with Core is a Release claim, as the byte counts of the Core tests: a Debug build allocates a class for each async state machine,
	// so the extra async layer of a terminal allocates there and nowhere else.
#if DEBUG
	const bool DebugBuild = true;
#else
	const bool DebugBuild = false;
#endif

	[Fact]
	public static void TheRowsTerminals_OnTheSynchronousPath_AllocateExactlyWhatCoresCallAllocates()
	{
		Assert.SkipWhen(DebugBuild, "Release only.");

		foreach ((string name, long core, long tried) in TheRowsTerminals())
		{
			Assert.True(core == tried, $"{name}: core {core} B, try {tried} B over 2000 calls.");
		}
	}

	[Fact]
	public static void TheCallTerminals_OnTheSynchronousPath_AllocateExactlyWhatCoresCallAllocates()
	{
		Assert.SkipWhen(DebugBuild, "Release only.");

		foreach ((string name, long core, long tried) in TheCallTerminals())
		{
			Assert.True(core == tried, $"{name}: core {core} B, try {tried} B over 2000 calls.");
		}
	}

	[Fact]
	public static void ASuspendedRead_ComparedWithCores_IsReported()
	{
		MappedQuery<SynPost> query = Synthetic.Rows(1, suspends: true, refillMicroseconds: 50);
		CancellationToken ct = CancellationToken.None;
		const int calls = 300;

		long core = Alloc.Measure(() => Sink<SynPost>.Value = query.FirstAsync(ct).AsTask().GetAwaiter().GetResult(), calls);
		long tried = Alloc.Measure(() => Sink<DbResult<SynPost>>.Value = query.Try().FirstAsync(ct).AsTask().GetAwaiter().GetResult(), calls);

		Alloc.Report(
			$"ALLOC suspended read per call, caller thread only ({calls} calls): core={core / (double)calls:0.##} try={tried / (double)calls:0.##} delta={(tried - core) / (double)calls:0.##}");
	}
}
