namespace Open.Database.Extensions.Tests;

#nullable enable

// A pooled state machine is handed to the next call once its result is taken. Many calls at once, each of which really suspends, must each still get
// its own result.
[ExcludeFromCodeCoverage]
public static class PoolingConcurrencyTests
{
	const int Workers = 16;
	const int CallsPerWorker = 10_000;

	public sealed record Row(int Id, int V);

	static readonly ScalarDbQuery<int> Sum = DbQuery.Text("SELECT @a + @b").Scalar<int>();

	static readonly MappedDbQuery<Row> Rows = DbQuery.Text("SELECT @a AS Id, @b AS V").Map<Row>();

	static readonly DbNonQuery Update = DbNonQuery.Text("UPDATE t SET v = @v WHERE id = @id");

	static CancellationToken Ct => TestContext.Current.CancellationToken;

	[Fact]
	public static async Task ManyCallsAtOnce_EachGetsItsOwnResult()
	{
		await Task.WhenAll(Enumerable
			.Range(0, Workers)
			.Select(worker => Task.Run(() => Work(worker), Ct)));

		static async Task Work(int worker)
		{
			await using SuspendingConnection connection = new();
			for (int i = 0; i < CallsPerWorker; i++)
			{
				int a = (worker * CallsPerWorker) + i;
				switch (i % 6)
				{
					case 0:
						Assert.Equal(a + 1, await Sum.Using(connection).AddParam("a", a).AddParam("b", 1).ExecuteScalarAsync(Ct));
						break;

					case 1:
						Assert.Equal(new Row(a, worker), await Rows.Using(connection).AddParam("a", a).AddParam("b", worker).FirstAsync(Ct));
						break;

					case 2:
						Assert.Equal(1, await Update.AddParam("v", a).AddParam("id", 1).Using(connection).ExecuteNonQueryAsync(Ct));
						break;

					case 3:
						Assert.Equal(new Row(a, worker), await Rows.Using(connection).AddParam("a", a).AddParam("b", worker).SingleAsync(Ct));
						break;

					case 4:
						Assert.Equal([new Row(a, worker)], await Rows.Using(connection).AddParam("a", a).AddParam("b", worker).ToArrayAsync(Ct));
						break;

					default:
						Assert.Equal(a + 2, await connection.Command("SELECT @a + @b").AddParam("a", a).AddParam("b", 2).ExecuteScalarAsync<int>(Ct));
						break;
				}
			}
		}
	}

	// What a caller does to wait on many calls: each ValueTask is turned into a Task once.
	[Fact]
	public static async Task EachCallTurnedIntoATaskOnce_AndAwaitedTogether_GivesEachItsOwnResult()
	{
		const int Count = 200;
		SuspendingConnection[] connections = [.. Enumerable.Range(0, Count).Select(_ => new SuspendingConnection())];
		int[] sums = await Task.WhenAll(connections.Select((connection, i)
			=> Sum.Using(connection).AddParam("a", i).AddParam("b", 1).ExecuteScalarAsync(Ct).AsTask()));
		Row[] rows = await Task.WhenAll(connections.Select((connection, i)
			=> Rows.Using(connection).AddParam("a", i).AddParam("b", 2).FirstAsync(Ct).AsTask()));

		Assert.Equal(Enumerable.Range(1, Count), sums);
		Assert.Equal(Enumerable.Range(0, Count).Select(i => new Row(i, 2)), rows);

		foreach (SuspendingConnection connection in connections) connection.Dispose();
	}
}
