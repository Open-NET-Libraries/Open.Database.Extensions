# The foundation

Most of the library is a provider-agnostic set of extension methods on the standard ADO.NET types (`IDbConnection`, `DbConnection`, `IDbCommand`, `IDataReader`, `IDbTransaction`).

![The layers of the library.](../images/architecture.svg)

## Connection factories

A connection factory creates connections without the caller knowing a connection string:

- `IDbConnectionFactory` and `IDbConnectionFactory<TConnection>` are the abstractions, which fit dependency injection. The `Async` terminals need a `DbConnection`, so a service that awaits should depend on `IDbConnectionFactory<DbConnection>` (or a factory of a specific `DbConnection` type); commands from the non-generic `IDbConnectionFactory` have no `Async` twins. A `DbQuery` takes only factories and pools of `DbConnection`s (the compiler rejects another type); a source that supplies something else at run time fails the run with `InvalidOperationException`, after the connection it supplied is disposed (factory) or given back (pool).
- `DbConnectionFactory<TConnection>` wraps any `Func<TConnection>`.
- `SqlConnectionFactory` (in the `MSSqlClient` package) wraps a connection string for SQL Server.

[!code-csharp[](../samples/Db.cs#factory_definition)]

Helpers on a factory: `Using` creates a connection, runs your action, and disposes the connection (it does not open it). `Open` does the same after making sure the connection is open. `Command` and `StoredProcedure` start an [expressive command](expressive-commands.md).

## Who owns the connection

| You start from | The connection is... | When a terminal runs |
|---|---|---|
| A connection factory (`factory.Command(sql)`) | Created by the command | Created, opened if needed, then disposed |
| A connection (`connection.Command(sql)`) | Yours | Opened only if it was closed, then closed again only if the command opened it. Never disposed |
| `factory.Using(connection => ...)` | Created by `Using` | Disposed when your action returns. Not opened for you |

[!code-csharp[](../samples/ExpressiveCommands.cs#ownership)]

A command built from a single connection refuses concurrent terminals: a second call while one is running throws `InvalidOperationException`.

## Open late, close early

Several helpers exist to keep the time a connection is open short:

- `EnsureOpen()` and `EnsureOpenAsync()` open a closed (or broken) connection and return its prior state, so you can restore it.
- Rows are read with `Map<T>()` and a terminal ([Mapping rows to objects](mapping.md)); a buffered terminal such as `ToListAsync` releases the connection as soon as it returns.

## Connection scopes

`EnsureOpenScope()` and `EnsureOpenScopeAsync()` open a connection if it needs opening and return a `ConnectionScope<TConnection>`: the connection, the state it was found in, and what to do with it when the scope is disposed. One type covers every source of a connection, and what disposing does depends on where the connection came from:

- From a connection you hold: closes it if the scope opened it, leaves it open if it was already open, and never disposes it.
- From a connection factory: disposes it (`DisposeAsync` when the connection has one), as `factory.Open(...)` does.
- From a connection pool: gives it back with `IDbConnectionPool.Give`, as `pool.Open(...)` does. What giving back means (close it, keep it, dispose it) is the pool's.

When you already hold the connection, the scope is only there to be disposed. When the connection came from a factory or a pool, the scope is how you get it:

```csharp
await using var _ = await connection.EnsureOpenScopeAsync(cancellationToken);
// ... use the connection you already hold.

await using var scope = await factory.EnsureOpenScopeAsync(cancellationToken);
var open = scope.Connection;
```

The scope keeps the type of the connection (a `SqlConnection` stays a `SqlConnection`), and deconstructs into the connection and the state it was found in: `var (sql, was) = scope;`. A connection that was broken is closed and opened again, so a scope that closes it closes it again afterwards; the broken state is not restored.

Dispose the value you were given exactly once, and do not copy it: a second dispose of a copy disposes a factory's connection again, gives a pool's connection back again, or closes a connection that someone opened in between. Deconstruct a scope you hold, never the call itself: `var (c, s) = connection.EnsureOpenScope();` drops the scope, and the connection it opened stays open. A `default` scope holds nothing: disposing it does nothing, and reading `Connection` (or deconstructing it) throws `InvalidOperationException`.

## Transactions

Inside a transaction, a query or a write you declared runs on it with `Using(transaction)`, the same call as with a factory or a connection:

[!code-csharp[](../samples/Defined.cs#defined_transaction)]

Or, simply expressive, a command starts from the transaction: `transaction.Command(...)`, as in the two examples below.

`ExecuteTransactionConditionalAsync` begins a transaction, runs your action, and commits only if the action returns `true`, nothing throws and the cancellation token was not cancelled. Otherwise it rolls back. A connection that was closed is opened for the transaction and closed again afterwards; one that was open stays open.

[!code-csharp[](../samples/Transactions.cs#transaction)]

`ExecuteTransactionAsync` is the same without the condition: it commits unless the action throws. The token is checked once more after your action returns: a token cancelled by then throws `OperationCanceledException` and nothing commits. The commit itself is sent without the token, so cancelling while it runs does not interrupt it.

[!code-csharp[](../samples/Transactions.cs#transaction_async)]

## Reader and command helpers

The foundation also includes helpers you can use without the expressive syntax: `ForEach` and `ForEachAsync` over a reader, `Select` and `SelectAsync`, `AsAsyncEnumerable`, `ToDataTable` and friends on commands. Buffered reads copy the rows out of the reader first, so the connection can be released early. The helpers that run your code for each row (`ForEach`, `ForEachAsync`, `IterateWhile`, `Select`, `SelectAsync`) hold the reader, and the connection under it, open for as long as your code takes per row, added up over all the rows. In async code that time has no bound: every `await` in the loop body can yield, and until the loop resumes and ends a pooled connection is not returned to the pool and the server may keep its locks and the open result set. When the work does not have to happen while the connection is open, buffer with `ToListAsync` or `ToArrayAsync` after `Map<T>()`, or stream with `ToPooledStream`, which frees the connection while the consumer takes its time. For rows without a model use `AsObjectArrays()` or `AsDictionaryRows()` (see [Rows without a model](mapping.md#rows-without-a-model)); for typed rows `Map<T>()` is the better route (see [Performance](performance.md#where-it-is-not-faster)).

The reader helpers that take a token (`ForEach`, `ForEachAsync`, `IterateWhile`, `Select`, `SelectAsync`) check it at the top of the loop, before each read (the async forms hand it to `ReadAsync`, so the provider cancels the read itself). A cancel throws `OperationCanceledException` and the read is not made; the rows already handed out stay handed out. A cancel while the last row is handled throws at the next check. Once a read has returned no row the result is complete, and a cancel after that is not an error. To stop early, return `false` from the predicate or `break` out of the loop: do not cancel. `AsAsyncEnumerable` is the exception to the throwing rule: a cancelled token ends its enumeration quietly, and the rows already yielded stay yielded.

[!code-csharp[](../samples/ReaderCancellation.cs#reader_cancellation)]

See the [API reference](xref:Open.Database.Extensions) for the full list.
