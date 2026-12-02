namespace Open.Database.Extensions.Tests;

#nullable enable

[ExcludeFromCodeCoverage]
public static class DataReaderExtensionsTests
{
	static readonly string[] IdName = ["Id", "Name"];

	[Fact]
	public static async Task AsAsyncEnumerable_All_YieldsRowArrays()
	{
		System.Data.Common.DbDataReader reader = FakeReader.CreateDb(IdName, [1, "a"], [2, "b"]);

		List<object[]> rows = [];
		await foreach (object[] row in reader.AsAsyncEnumerable(TestContext.Current.CancellationToken))
			rows.Add(row);

		Assert.Equal(2, rows.Count);
		Assert.Equal([1, "a"], rows[0]);
		Assert.Equal([2, "b"], rows[1]);
	}

	[Fact]
	public static void Select_TransformsEachRecord()
	{
		IDataReader reader = FakeReader.Create(["Id"], [1], [2], [3]);

		List<int> ids = [.. reader.Select(r => (int)r.GetValue(0))];

		Assert.Equal([1, 2, 3], ids);
	}

	[Fact]
	public static void ForEach_InvokesHandlerPerRow()
	{
		IDataReader reader = FakeReader.Create(["Id"], [1], [2], [4]);

		int sum = 0;
		reader.ForEach(r => sum += (int)r.GetValue(0), cancellationToken: TestContext.Current.CancellationToken);

		Assert.Equal(7, sum);
	}

	static object?[][] IdRows(int count)
	{
		var rows = new object?[count][];
		for (int i = 0; i < count; i++) rows[i] = [i];
		return rows;
	}

	[Theory]
	[InlineData(0)]
	[InlineData(1)]
	[InlineData(5)]
	[InlineData(2000)]
	public static async Task ToListAsync_ReadsEveryRow_InOrder_IntoAListOfExactlyThatLength(int count)
	{
		System.Data.Common.DbDataReader reader = FakeReader.CreateDb(["Id"], IdRows(count));

		List<int> list = await reader.ToListAsync(
			static r => new ValueTask<int>((int)r.GetValue(0)),
			TestContext.Current.CancellationToken);

		Assert.Equal(Enumerable.Range(0, count), list);
		Assert.Equal(count, list.Capacity);
	}

	static CancellationToken Ct => TestContext.Current.CancellationToken;

	static ValueTask<int> Id(IDataRecord r) => new((int)r.GetValue(0));

	[Theory]
	[InlineData(0)]
	[InlineData(1)]
	[InlineData(5)]
	[InlineData(2000)]
	public static async Task ToArrayAsync_ReadsEveryRow_InOrder_IntoAnArrayOfExactlyThatLength(int count)
	{
		System.Data.Common.DbDataReader reader = FakeReader.CreateDb(["Id"], IdRows(count));

		int[] array = await reader.ToArrayAsync(Id, Ct);

		Assert.Equal(Enumerable.Range(0, count), array);
	}

	[Theory]
	[InlineData(0)]
	[InlineData(1)]
	[InlineData(5)]
	[InlineData(2000)]
	public static async Task ToImmutableArrayAsync_ReadsEveryRow_InOrder_WrappingTheArray(int count)
	{
		System.Data.Common.DbDataReader reader = FakeReader.CreateDb(["Id"], IdRows(count));

		ImmutableArray<int> result = await reader.ToImmutableArrayAsync(Id, Ct);

		Assert.False(result.IsDefault);
		Assert.Equal(Enumerable.Range(0, count), result);
		// The array behind it is the one of the rows: exactly their number.
		Assert.Equal(count, System.Runtime.InteropServices.ImmutableCollectionsMarshal.AsArray(result)!.Length);
	}

	[Fact]
	public static async Task TheCollectingTerminals_RejectANullReaderOrTransform()
	{
		System.Data.Common.DbDataReader reader = FakeReader.CreateDb(["Id"], IdRows(1));
		System.Data.Common.DbDataReader? none = null;
		Func<IDataRecord, ValueTask<int>>? noTransform = null;

		// The calls are made as the arguments, outside any assert: one that threw at the call would fail the test.
		static async Task Rejected<TResult>(string parameter, ValueTask<TResult> call)
		{
			ArgumentNullException e = await Assert.ThrowsAsync<ArgumentNullException>(async () => await call);
			Assert.Equal(parameter, e.ParamName);
		}

		await Rejected("reader", none!.ToListAsync(Id, Ct));
		await Rejected("reader", none!.ToArrayAsync(Id, Ct));
		await Rejected("reader", none!.ToImmutableArrayAsync(Id, Ct));
		await Rejected("transform", reader.ToListAsync(noTransform!, Ct));
		await Rejected("transform", reader.ToArrayAsync(noTransform!, Ct));
		await Rejected("transform", reader.ToImmutableArrayAsync(noTransform!, Ct));
	}

	// One row type for each of the next tests, so that nothing else rents or parks its chain.
	sealed record ThrowRow(int Id);

	sealed record CancelRow(int Id);

	static object? ParkedChain<T>()
		=> typeof(Open.Database.Extensions.Core.ChunkChain<T>)
			.GetField("_spare", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static)!
			.GetValue(null);

	[Fact]
	public static async Task TheCollectingTerminals_ATransformThatThrows_FaultsTheTask_AndGivesTheChainBack()
	{
		static async ValueTask<ThrowRow> Throws(IDataRecord r)
		{
			await Task.Yield();
			int id = (int)r.GetValue(0);
			return id == 3 ? throw new InvalidOperationException("transform failed") : new ThrowRow(id);
		}

		Assert.Null(ParkedChain<ThrowRow>());

		for (int i = 0; i < 3; i++)
		{
			System.Data.Common.DbDataReader reader = FakeReader.CreateDb(["Id"], IdRows(10));
			Func<ValueTask> call = i switch
			{
				0 => async () => await reader.ToListAsync(Throws, Ct),
				1 => async () => await reader.ToArrayAsync(Throws, Ct),
				_ => async () => await reader.ToImmutableArrayAsync(Throws, Ct),
			};

			InvalidOperationException e = await Assert.ThrowsAsync<InvalidOperationException>(async () => await call());

			Assert.Equal("transform failed", e.Message);
			// Disposed on the way out: the chain is parked again.
			Assert.NotNull(ParkedChain<ThrowRow>());
		}

		// And the parked chain is the next call's: it still gives the right rows.
		System.Data.Common.DbDataReader again = FakeReader.CreateDb(["Id"], IdRows(3));
		ThrowRow[] rows = await again.ToArrayAsync(static r => new ValueTask<ThrowRow>(new ThrowRow((int)r.GetValue(0))), Ct);
		Assert.Equal([new ThrowRow(0), new ThrowRow(1), new ThrowRow(2)], rows);
	}

	[Fact]
	public static async Task TheCollectingTerminals_ACancel_StopsReading_AndGivesTheChainBack()
	{
		Assert.Null(ParkedChain<CancelRow>());

		for (int i = 0; i < 3; i++)
		{
			System.Data.Common.DbDataReader reader = FakeReader.CreateDb(["Id"], IdRows(10));
			// A provider's ReadAsync honors the token.
			reader.ReadAsync(Arg.Any<CancellationToken>()).Returns(ci
				=> ci.Arg<CancellationToken>().IsCancellationRequested
					? Task.FromCanceled<bool>(ci.Arg<CancellationToken>())
					: Task.FromResult(reader.Read()));

			using var source = CancellationTokenSource.CreateLinkedTokenSource(Ct);
			int transformed = 0;
			ValueTask<CancelRow> Transform(IDataRecord r)
			{
				if (++transformed == 3) source.Cancel();
				return new ValueTask<CancelRow>(new CancelRow((int)r.GetValue(0)));
			}

			CancellationToken token = source.Token;
			Func<ValueTask> call = i switch
			{
				0 => async () => await reader.ToListAsync(Transform, token),
				1 => async () => await reader.ToArrayAsync(Transform, token),
				_ => async () => await reader.ToImmutableArrayAsync(Transform, token),
			};

			await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await call());

			Assert.Equal(3, transformed);
			Assert.NotNull(ParkedChain<CancelRow>());
		}
	}

#if !DEBUG
	// The rows are collected in pooled chunks and copied once, so a call allocates the list and not the growth of one.
	[Fact]
	public static async Task ToListAsync_AllocatesLessThanAListThatGrows()
	{
		const int Count = 2000;
		object?[][] rows = IdRows(Count);
		string[] columns = ["Id"];

		async Task<long> Pooled()
		{
			System.Data.Common.DbDataReader reader = FakeReader.CreateDb(columns, rows);
			long before = GC.GetAllocatedBytesForCurrentThread();
			_ = await reader.ToListAsync(static r => new ValueTask<int>((int)r.GetValue(0)), TestContext.Current.CancellationToken);
			return GC.GetAllocatedBytesForCurrentThread() - before;
		}

		async Task<long> Growing()
		{
			System.Data.Common.DbDataReader reader = FakeReader.CreateDb(columns, rows);
			long before = GC.GetAllocatedBytesForCurrentThread();
			var list = new List<int>();
			while (await reader.ReadAsync(TestContext.Current.CancellationToken)) list.Add((int)reader.GetValue(0));
			return GC.GetAllocatedBytesForCurrentThread() - before;
		}

		// Warm up, then take the smallest of several runs of each.
		for (int i = 0; i < 20; i++)
		{
			await Pooled();
			await Growing();
		}

		long pooled = long.MaxValue, growing = long.MaxValue;
		for (int i = 0; i < 10; i++)
		{
			pooled = Math.Min(pooled, await Pooled());
			growing = Math.Min(growing, await Growing());
		}

		Assert.True(pooled < growing, $"pooled {pooled} B, growing list {growing} B.");
	}
#endif
}
