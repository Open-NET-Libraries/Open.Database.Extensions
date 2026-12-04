using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// What a repeat run costs when the names come from the shared tier. They run in the collection
// of the shared tier (see NameCacheSharedTierTests), where no other test touches it meanwhile.
[Collection(SharedNameTierCollection.Name)]
[ExcludeFromCodeCoverage]
public static class NameCacheSharedTierCostTests
{
	// A schema-qualified procedure of the library's own command type is found in the tier shared
	// by every connection to its server and database: a repeat run costs what the hand-written
	// names cost, as it does with the names kept by one connection.
	[Fact]
	public static void StoredProcedure_ASharedSet_DerivedCostsNoMoreThanExplicit()
	{
		var server = new NameServer(NameServer.Unique())
		{
			Names = ["@order_id", "@customer_id", "@start_date"],
		};
		string procedure = ParameterNameHarness.NewProcedure();
		const int orderId = 5, customerId = 7;
		var startDate = new DateTime(2026, 1, 2);

		// Each run has a connection of its own, so the names can only come from the shared set.
		ExpressiveDbCommand NewCommand()
			=> new(server.Connect(), CommandType.StoredProcedure, procedure);

		void Derived()
			=> NewCommand()
				.AddParam(orderId)
				.AddParam(customerId)
				.AddParam(startDate)
				.ExecuteNonQuery();

		void Explicit()
			=> NewCommand()
				.AddParam("@order_id", orderId)
				.AddParam("@customer_id", customerId)
				.AddParam("@start_date", startDate)
				.ExecuteNonQuery();

		long derived = DerivedNameCostTests.BytesPerCall(Derived);
		long explicitName = DerivedNameCostTests.BytesPerCall(Explicit);

		Assert.Equal(1, server.Reads);
		DerivedNameCostTests.AssertWithinBudget(
			"stored procedure, shared set, three plain locals",
			derived,
			explicitName);
	}

	// The lookup itself, apart from building a command: a shared set is found, and so is a set
	// a source keeps for an unqualified name (a miss in the shared entries first), without
	// allocating.
	[Fact]
	public static void FindingAKeptSet_SharedOrOfItsSource_AllocatesNothing()
	{
		object source = new();
		string server = NameServer.Unique();
		var qualified = new ProcedureKey(server, "db", "dbo.find", typeof(object));
		var unqualified = new ProcedureKey(server, "db", "find", typeof(object));
		NameSet shared = ProcedureParameterNames.RememberShared(source, qualified, ["@a"]);
		NameSet owned = ProcedureParameterNames.RememberShared(source, unqualified, ["@a"]);
		NameSet? found = null;

		try
		{
			Assert.Same(shared, ProcedureParameterNames.FindShared(new object(), qualified));
			Assert.Null(ProcedureParameterNames.FindShared(new object(), unqualified));
			Assert.Same(owned, ProcedureParameterNames.FindShared(source, unqualified));

			Assert.Equal(
				0,
				DerivedNameCostTests.BytesPerCall(
					() => found = ProcedureParameterNames.FindShared(source, qualified)));
			Assert.Equal(
				0,
				DerivedNameCostTests.BytesPerCall(
					() => found = ProcedureParameterNames.FindShared(source, unqualified)));
			GC.KeepAlive(found);
		}
		finally
		{
			ProcedureParameterNames.Forget(shared);
			ProcedureParameterNames.Forget(owned);
		}
	}
}
