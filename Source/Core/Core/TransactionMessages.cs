namespace Open.Database.Extensions;

/// <summary>
/// The messages of the checks on a transaction: one text for each fact,
/// used by every place that makes the check.
/// </summary>
internal static class TransactionMessages
{

	/// <summary>
	/// A transaction has no connection, for example because it completed.
	/// </summary>
	public const string NoConnection
		= "Transaction has no connection, for example after it completed. "
		+ "Create the command before the transaction commits or rolls back, "
		+ "from a transaction that was begun on a connection.";
}
