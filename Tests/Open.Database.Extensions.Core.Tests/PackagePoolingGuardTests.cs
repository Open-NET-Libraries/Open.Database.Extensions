extern alias mssql;

namespace Open.Database.Extensions.Tests;

// The check of PoolingGuardTests on the packages published beside Core. Nothing is excluded: every async ValueTask method of these pools.
public static class PackagePoolingGuardTests
{
	[Fact]
	public static void EveryAsyncValueTaskMethodOfChannel_UsesThePoolingBuilder()
		=> PoolingGuardTests.AssertPools(
			typeof(ChannelDbExtensions).Assembly, [],
			[
				"ChannelPump.Run", "ChannelPump.OpenAsync",
				"ChunkSource.WriteAsync", "RowSource.WriteAsync", "RowSource.WaitAsync",
			]);

	[Fact]
	public static void EveryAsyncValueTaskMethodOfDataflow_UsesThePoolingBuilder()
		=> PoolingGuardTests.AssertPools(
			typeof(DataflowExtensions).Assembly, [],
			[
				"BlockPump.Run",
				"ChunkSource.WriteAsync", "RowSource.WriteAsync", "RowSource.SendAsync",
			]);

	[Fact]
	public static void EveryAsyncValueTaskMethodOfMSSqlClient_UsesThePoolingBuilder()
		=> PoolingGuardTests.AssertPools(
			typeof(mssql::Open.Database.Extensions.ExpressiveSqlCommand).Assembly, [],
			[
				"ExpressiveSqlCommand.GetProcedureParameterNamesAsync",
				"SqlCommandExtensions.ExecuteReaderCoreAsync",
				"SqlTransactionExtensions.ExecuteTransactionConditionalAsync",
				"SqlTransactionExtensions.ExecuteTransactionAsync",
			]);
}
