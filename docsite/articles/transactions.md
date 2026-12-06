# Transactions

Inside a transaction, a query or a write you declared runs on it with `Using(transaction)`, the same call as with a factory or a connection:

[!code-csharp[](../samples/Defined.cs#defined_transaction)]

Or, simply expressive, a command starts from the transaction: `transaction.Command(...)`, as in the two examples below.

`ExecuteTransactionConditionalAsync` begins a transaction, runs your action, and commits only if the action returns `true`, nothing throws and the cancellation token was not cancelled. Otherwise it rolls back. A connection that was closed is opened for the transaction and closed again afterwards; one that was open stays open.

[!code-csharp[](../samples/Transactions.cs#transaction)]

`ExecuteTransactionAsync` is the same without the condition: it commits unless the action throws. The token is checked once more after your action returns: a token cancelled by then throws `OperationCanceledException` and nothing commits. The commit itself is sent without the token, so cancelling while it runs does not interrupt it.

[!code-csharp[](../samples/Transactions.cs#transaction_async)]
