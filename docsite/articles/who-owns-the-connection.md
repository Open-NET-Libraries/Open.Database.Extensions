# Who owns the connection

Who creates, opens, closes and disposes a connection; connection factories; keeping a connection open briefly; connection scopes.

| You start from | The connection is... | When a terminal runs |
|---|---|---|
| A connection factory (`factory.Command(sql)`) | Created by the command | Created, opened if needed, then disposed |
| A connection (`connection.Command(sql)`) | Yours | Opened only if it was closed, then closed again only if the command opened it. Never disposed |
| `factory.Using(connection => ...)` | Created by `Using` | Disposed when your action returns. Not opened for you |

[!code-csharp[](../samples/ExpressiveCommands.cs#ownership)]

A command built from a single connection refuses concurrent terminals: a second call while one is running throws `InvalidOperationException`.

The source is a connection factory, as above, or a connection you own:

[!code-csharp[](../samples/Defined.cs#defined_list_own)]

Or, simply expressive: for a one-off call there is nothing to declare. Build the command where you need it, from the factory or from a connection you own. Both end the same way, with `AddParam` and a terminal. Side by side, row against row ("nothing" marks a step the factory makes unnecessary):

<div class="side-by-side">
<div>

**From a connection factory**

[!code-csharp[](../samples/ConnectionPattern.cs#ode_list_call)]

</div>
<div>

**From a connection you own**

[!code-csharp[](../samples/ConnectionPattern.cs#ode_list_own)]

</div>
</div>

In every form the call opens the connection only if it is closed. The factory form disposes the connection when the terminal returns; in the connection form the command closes only what it opened and never disposes it.

## Connection factories

A connection factory creates connections without the caller knowing a connection string:

- `IDbConnectionFactory` and `IDbConnectionFactory<TConnection>` are the abstractions, which fit dependency injection. The `Async` terminals need a `DbConnection`, so a service that awaits should depend on `IDbConnectionFactory<DbConnection>` (or a factory of a specific `DbConnection` type); commands from the non-generic `IDbConnectionFactory` have no `Async` twins. A `DbQuery` takes only factories and pools of `DbConnection`s (the compiler rejects another type); a source that supplies something else at run time fails the run with `InvalidOperationException`, after the connection it supplied is disposed (factory) or given back (pool).
- `DbConnectionFactory<TConnection>` wraps any `Func<TConnection>`.
- `SqlConnectionFactory` (in the `MSSqlClient` package) wraps a connection string for SQL Server.

[!code-csharp[](../samples/Db.cs#factory_definition)]

Helpers on a factory: `Using` creates a connection, runs your action, and disposes the connection (it does not open it). `Open` does the same after making sure the connection is open. `Command` and `StoredProcedure` start an [expressive command](expressive-commands.md).

## Connection pools

An `IDbConnectionPool` or `IDbConnectionPool<TConnection>` lends connections: `Take` provides one and `Give` gets it back. You write the pool, or present a factory as one with `AsPool()`, which creates a connection for each `Take` and disposes it on `Give`. A [query you defined](expressive-commands.md#defining-a-query-once) takes a pool with `Using(pool)` and does the taking and giving back itself; that is the default. To work with the connection yourself:

[!code-csharp[](../samples/AdoHelpers.cs#pool_open)]

- `Open` and `OpenAsync` open the connection if it needs opening, and pass your action the state it was in before.
- `Using` and `UsingAsync` do not open it.
- All of them give the connection back when your action ends, also when it throws. They do not close it first: what `Give` does with an open connection is the pool's choice.

## Open late, close early

Several helpers exist to keep the time a connection is open short:

- `EnsureOpen()` and `EnsureOpenAsync()` open a closed (or broken) connection and return its prior state, so you can restore it.
- Rows are read with `Map<T>()` and a terminal ([Mapping rows to objects](mapping.md)); a buffered terminal such as `ToListAsync` releases the connection as soon as it returns.

## When opening fails

A failure to create or open a connection reaches you as it was thrown: the library does not wrap it. A connection it got from a factory is disposed first, and one from a pool is given back. It leaves the same call that a failure of the command would, so to tell them apart, open the connection yourself and pass it with `Using(connection)`, or catch around the call and tell them apart by the exception.

[!code-csharp[](../samples/OpenFailures.cs#open_failure)]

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

## Several calls on one connection

A call given a factory creates, opens and disposes a connection of its own. To run several calls on one connection, take a scope from the factory, give each call `scope.Connection`, and let the scope dispose it at the end:

[!code-csharp[](../samples/SeveralCalls.cs#several_calls)]

- An ad hoc command starts from the same connection: `scope.Connection.Command(sql)`.
- Await each call before starting the next: a connection is not for concurrent use.
- A scope is not a transaction. For one, see [Transactions](transactions.md).
