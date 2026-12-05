namespace Open.Database.Extensions.Tests;

#nullable enable

// A transaction that has completed (committed or rolled back) reports no
// connection, as a provider's does. Every entry point that is given one
// refuses it the same way: InvalidOperationException (as CreateCommand and
// DbQuery.Using do), not ArgumentNullException named "connection".
[ExcludeFromCodeCoverage]
public static class CompletedTransactionTests
{
	static TrackedTransaction Completed(bool rollback)
	{
		var tally = new DbTally();
		TrackedConnection connection = tally.NewOpenConnection();
		var transaction = (TrackedTransaction)connection.BeginTransaction();
		if (rollback)
		{
			transaction.Rollback();
		}
		else
		{
			transaction.Commit();
		}

		Assert.Null(transaction.Connection);
		return transaction;
	}

	static readonly string[] Names =
	[
		"CreateCommand(IDbTransaction)",
		"CreateCommand(DbTransaction)",
		"DbQuery.Using(tx) run",
		"new ExpressiveCommand(tx)",
		"new ExpressiveDbCommand(tx)",
		"IDbTransaction.Command",
		"DbTransaction.Command",
		"IDbTransaction.StoredProcedure",
		"DbTransaction.StoredProcedure",
	];

	public static TheoryData<string, bool> EntryPoints()
	{
		TheoryData<string, bool> data = [];
		foreach (string name in Names)
		{
			data.Add(name, false);
			data.Add(name, true);
		}

		return data;
	}

	static void Enter(string name, TrackedTransaction tx)
	{
		IDbTransaction asInterface = tx;
		switch (name)
		{
			case "CreateCommand(IDbTransaction)":
				asInterface.CreateCommand(CommandType.Text, "select 1")
					.Dispose();
				break;
			case "CreateCommand(DbTransaction)":
				tx.CreateCommand(CommandType.Text, "select 1").Dispose();
				break;
			case "DbQuery.Using(tx) run":
				DbQuery.Text("select 1")
					.Using(tx)
					.ExecuteReader(static r => r.FieldCount);
				break;
			case "new ExpressiveCommand(tx)":
				_ = new ExpressiveCommand(
					asInterface, CommandType.Text, "select 1");
				break;
			case "new ExpressiveDbCommand(tx)":
				_ = new ExpressiveDbCommand(
					asInterface, CommandType.Text, "select 1");
				break;
			case "IDbTransaction.Command":
				_ = asInterface.Command("select 1");
				break;
			case "DbTransaction.Command":
				_ = tx.Command("select 1");
				break;
			case "IDbTransaction.StoredProcedure":
				_ = asInterface.StoredProcedure("dbo.p");
				break;
			case "DbTransaction.StoredProcedure":
				_ = tx.StoredProcedure("dbo.p");
				break;
			default:
				throw new ArgumentOutOfRangeException(nameof(name));
		}
	}

	[Theory]
	[MemberData(nameof(EntryPoints))]
	public static void ACompletedTransaction_IsRefusedWithInvalidOperation(
		string entryPoint,
		bool rollback)
	{
		TrackedTransaction tx = Completed(rollback);

		Exception? ex = Record.Exception(() => Enter(entryPoint, tx));

		Assert.IsType<InvalidOperationException>(ex);
	}
}
