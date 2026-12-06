# Stop early

What happens when a terminal stops with rows left, and `CancelOnEarlyStop()`.

When the library opened the reader, stopping early (a `break`, or `First()` on the rows) closes it as plain ADO.NET does. SQL Server still sends the unread rows, so limit the rows in the SQL, or [opt in to a cancel](#stop-early). A reader you own is not closed.

SQL Server sends every row of a result, the ones you did not ask for included. `CancelOnEarlyStop()` cancels the command when a terminal stops with rows left, before the reader is closed, so the rest are discarded. It is off unless you call it. It goes on a mapped query or command, or on a mapped definition:

```csharp
static readonly MappedDbQuery<Post> NewestFirst
    = DbQuery.Procedure("GetPostsNewestFirst")
        .Map<Post>()
        .CancelOnEarlyStop();

public ValueTask<Post?> NewestAsync(CancellationToken cancellationToken)
    => NewestFirst.Using(factory)
        .FirstOrDefaultAsync(cancellationToken);
```

**Use it** when the query can return far more rows than the terminal needs and the SQL cannot limit them. On SQL Server LocalDB, `FirstOrDefaultAsync` over 3 million rows took 202 ms without it and 0.4 ms with it (with `SingleResult()` too, in either order). **Do not use it** for a `TOP 1` or key lookup: there is nothing to save. A one-row lookup there took about 80 µs with or without it, and allocated a few hundred bytes more with it. `SingleResult()` is not a substitute: alone it took the same 202 ms, because it does not avoid reading the unread rows. The single row it asks the provider for is a hint, not a limit on what the server sends.

Before you use it:

- **Later statements.** After a cancel, a later statement of the batch may or may not run, and its error is not reported either way. SQL Server does not run what it has not reached, but after a small result it may have run it already. SQLite runs it all the same. Do not use it on a batch whose later statements matter.
- **Refused, with `InvalidOperationException` before the command runs:** a command with a `Transaction`; an output, input-output or return-value parameter; an ambient `System.Transactions` transaction (`TransactionScope`); and a source with no command (your own `IExecuteReader`). Every terminal refuses these, the ones that read every row included. A stream throws it at its first pull, and `ToPooledBuffer` through the buffer.
- **Not detected:** a `BEGIN TRAN` inside the SQL, and `XACT_ABORT`. Do not use it with them.
- **Lost:** the reader's `RecordsAffected`.
- **Your command is canceled too** (`Map` on an `IDbCommand` or `DbCommand`). It can be run again afterwards.
- **Providers:** verified on SQL Server LocalDB, and with SQLite for usability only. If `Cancel` throws, the read goes on as without the opt-in. If `Cancel` returns and does nothing, the provider still handles the unread rows as it does without it, and the later result sets are still not read through.

A `reader.Map<T>()` and a `table.Map<T>()` do not have the method. After `Skip` or `Take` on them it is there, and the terminal then throws `InvalidOperationException`.

What each terminal does (the synchronous forms are the same):

| Terminal | Without the opt-in | With `CancelOnEarlyStop()` |
|---|---|---|
| `ToArrayAsync`, `ToListAsync`, `ToImmutableArrayAsync`, `ToHashSetAsync`, `ToDictionaryAsync` | reads every row, then the later result sets | the same; no cancel |
| `CountAsync` | counts every row, then reads the later result sets | the same; no cancel |
| `Stream`, `StreamBuffered`, `ToPooledStream`, `ToPooledBufferStream`, `ToPooledBuffer`, read to the end | reads every row, then the later result sets | the same; no cancel |
| `FirstAsync`, `FirstOrDefaultAsync`, `AnyAsync` | takes the first row, then reads the later result sets | reads one more row; if there is one, cancels |
| `SingleAsync`, `SingleOrDefaultAsync`, no row or one | reads to the end, then the later result sets | the same; no cancel |
| `SingleAsync`, `SingleOrDefaultAsync`, a second row | throws | cancels, then throws |
| any of the above with `Take(n)`, `CountAsync` included | stops at `n` rows, then reads the later result sets | at `n` rows reads one more; if there is one, cancels |
| any of the above with `Take(0)` | reads no row, then the later result sets | cancels without reading |
| a stream or buffer broken, disposed, stalled or canceled before its read ends | closes the reader | cancels, then closes the reader |
| a read that fails (the provider, the mapping, your loop's code in a stream) | closes the reader and throws | cancels, closes the reader and throws |
| a key or value selector, a comparer or a duplicate key in `ToDictionaryAsync` or `ToHashSetAsync` | throws after the rows are read | the same; no cancel |

A result that ends where the terminal stops was seen to its end: it is not canceled, and its later result sets are read through. After a cancel they are not.
