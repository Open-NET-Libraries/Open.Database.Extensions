using System.Data.Common;
using System.Globalization;

namespace Open.Database.Extensions.Tests;

#nullable enable

// What a call that really suspends allocates, against hand-written ADO.NET on the same provider, which pays the same cost for suspending: the
// difference is what the library adds. Continuations resume on pool threads, so the count is the whole process's, and these tests run alone.
// Release only: a Debug build allocates every state machine.
[Collection("Heap measurements")]
[ExcludeFromCodeCoverage]
public static class PoolingAllocationTests
{
#if !DEBUG
	// What the library added on this provider before the state machines were pooled (measured on 11.0.1). Each figure must stay at least 200 bytes below its own.
	const long UnpooledScalar = 328;
	const long UnpooledRow = 1119;
	const long UnpooledNonQuery = 320;

	const int Warmup = 400;
	const int Calls = 2_000;
	const int Rounds = 3;

	public sealed record Row(int Id, int V);

	static readonly ScalarDbQuery<int> ScalarQuery = DbQuery.Text("SELECT @a + @b").Scalar<int>();

	static readonly MappedDbQuery<Row> RowQuery = DbQuery.Text("SELECT @a AS Id, @b AS V").Map<Row>();

	static readonly DbNonQuery Update = DbNonQuery.Text("UPDATE t SET v = @v WHERE id = @id");

	[Fact]
	public static async Task AScalarCallThatSuspends_AddsNoMoreThan64Bytes()
	{
		await using SuspendingConnection connection = new();

		long ado = await BytesPerCall(() => new ValueTask<int>(AdoScalar(connection)));
		long odx = await BytesPerCall(() => ScalarQuery.Using(connection).AddParam("a", 1).AddParam("b", 2).ExecuteScalarAsync());

		AssertAdded("scalar", ado, odx, 64, UnpooledScalar);
	}

	[Fact]
	public static async Task ASingleRowCallThatSuspends_AddsNoMoreThan256Bytes()
	{
		await using SuspendingConnection connection = new();

		long ado = await BytesPerCall(() => new ValueTask<Row>(AdoRow(connection)));
		long odx = await BytesPerCall(() => RowQuery.Using(connection).AddParam("a", 1).AddParam("b", 2).FirstAsync());

		AssertAdded("single row", ado, odx, 256, UnpooledRow);
	}

	[Fact]
	public static async Task ANonQueryCallThatSuspends_AddsNoMoreThan64Bytes()
	{
		await using SuspendingConnection connection = new();

		long ado = await BytesPerCall(() => new ValueTask<int>(AdoNonQuery(connection)));
		long odx = await BytesPerCall(() => Update.AddParam("v", 5).AddParam("id", 1).Using(connection).ExecuteNonQueryAsync());

		AssertAdded("non-query", ado, odx, 64, UnpooledNonQuery);
	}

	static void AssertAdded(string shape, long ado, long odx, long limit, long unpooled)
	{
		long added = odx - ado;
		string line = $"{shape}: ADO.NET {ado} B, ODX {odx} B, added {added} B (limit {limit}, unpooled {unpooled})";
		TestContext.Current.SendDiagnosticMessage(line);
		if (Environment.GetEnvironmentVariable("ODX_ALLOC_REPORT") is { Length: > 0 } path)
			File.AppendAllText(path, line + Environment.NewLine);

		Assert.True(added <= limit && added <= unpooled - 200, line);
	}

	// The lowest of the rounds: anything else the process allocates only ever adds to a round.
	static async Task<long> BytesPerCall<T>(Func<ValueTask<T>> call)
	{
		for (int i = 0; i < Warmup; i++) GC.KeepAlive(await call());

		long best = long.MaxValue;
		for (int round = 0; round < Rounds; round++)
		{
			GC.Collect();
			GC.WaitForPendingFinalizers();
			GC.Collect();

			long before = GC.GetTotalAllocatedBytes(true);
			for (int i = 0; i < Calls; i++) GC.KeepAlive(await call());

			best = Math.Min(best, (GC.GetTotalAllocatedBytes(true) - before) / Calls);
		}

		return best;
	}

	static async Task<int> AdoScalar(DbConnection connection)
	{
		await using DbCommand command = connection.CreateCommand();
		command.CommandText = "SELECT @a + @b";
		Add(command, "@a", 1);
		Add(command, "@b", 2);

		return Convert.ToInt32(await command.ExecuteScalarAsync().ConfigureAwait(false), CultureInfo.InvariantCulture);
	}

	static async Task<Row> AdoRow(DbConnection connection)
	{
		await using DbCommand command = connection.CreateCommand();
		command.CommandText = "SELECT @a AS Id, @b AS V";
		Add(command, "@a", 1);
		Add(command, "@b", 2);

		await using DbDataReader reader = await command.ExecuteReaderAsync(CommandBehavior.SingleRow).ConfigureAwait(false);
		_ = await reader.ReadAsync().ConfigureAwait(false);

		return new Row(reader.GetInt32(0), reader.GetInt32(1));
	}

	static async Task<int> AdoNonQuery(DbConnection connection)
	{
		await using DbCommand command = connection.CreateCommand();
		command.CommandText = "UPDATE t SET v = @v WHERE id = @id";
		Add(command, "@v", 5);
		Add(command, "@id", 1);

		return await command.ExecuteNonQueryAsync().ConfigureAwait(false);
	}

	static void Add(DbCommand command, string name, object value)
	{
		DbParameter parameter = command.CreateParameter();
		parameter.ParameterName = name;
		parameter.Value = value;
		_ = command.Parameters.Add(parameter);
	}
#endif
}
