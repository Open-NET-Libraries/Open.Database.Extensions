# Reader and command helpers

Most of the library is a provider-agnostic set of extension methods on the standard ADO.NET types (`IDbConnection`, `DbConnection`, `IDbCommand`, `IDataReader`, `IDbTransaction`).

These include helpers you can use without the expressive syntax: `ForEach` and `ForEachAsync` over a reader, `Select` and `SelectAsync`, `AsAsyncEnumerable`, `ToDataTable` and friends on commands. Buffered reads copy the rows out of the reader first, so the connection can be released early. The helpers that run your code for each row (`ForEach`, `ForEachAsync`, `IterateWhile`, `Select`, `SelectAsync`) hold the reader, and the connection under it, open for as long as your code takes per row, added up over all the rows. In async code that time has no bound: every `await` in the loop body can yield, and until the loop resumes and ends a pooled connection is not returned to the pool and the server may keep its locks and the open result set. When the work does not have to happen while the connection is open, buffer with `ToListAsync` or `ToArrayAsync` after `Map<T>()`, or stream with `ToPooledStream`, which frees the connection while the consumer takes its time. For rows without a model use `AsObjectArrays()` or `AsDictionaryRows()` (see [Rows without a model](mapping.md#rows-without-a-model)); for typed rows `Map<T>()` is the better route (see [Performance](performance.md#where-it-is-not-faster)).

The reader helpers that take a token (`ForEach`, `ForEachAsync`, `IterateWhile`, `Select`, `SelectAsync`) check it at the top of the loop, before each read (the async forms hand it to `ReadAsync`, so the provider cancels the read itself). A cancel throws `OperationCanceledException` and the read is not made; the rows already handed out stay handed out. A cancel while the last row is handled throws at the next check. Once a read has returned no row the result is complete, and a cancel after that is not an error. To stop early, return `false` from the predicate or `break` out of the loop: do not cancel. `AsAsyncEnumerable` is the exception to the throwing rule: a cancelled token ends its enumeration quietly, and the rows already yielded stay yielded.

[!code-csharp[](../samples/ReaderCancellation.cs#reader_cancellation)]

## Many rows, one write

To write many rows with the same statement, make one command with `CreateTextCommand`, add each parameter once with `AddParameter`, then set `.Value` and execute for each row, inside one transaction. The caller commits:

[!code-csharp[](../samples/ManyRows.cs#many_rows)]

[!code-csharp[](../samples/ManyRows.cs#many_rows_use)]

- **A `null` is yours to convert.** `AddParam` on a query converts `null`; `AddParameter` and `.Value` do not: write `(object?)value ?? DBNull.Value`.
- **`AddParameter` gives a `DateTime` the type `DbType.DateTime`,** which SQL Server rounds. For a `datetime2` column, set the parameter's `DbType` to `DbType.DateTime2`.
- **With SQLite, write the parameter names with `@`,** as in the SQL (`@id`, not `id`). A bare name works, but allocated more on each row.

In one test with three parameters, this allocated about the same per row as hand-written ADO.NET with one reused command. A `DbNonQuery` kept in a static field and called once per row is also correct, and allocated about 700 B more per row on SQLite and 1.6 KB more on SQL Server. That is mostly the provider's cost of a new command for each row; about 48 B of it is ODX's own.

See the [API reference](xref:Open.Database.Extensions) for the full list.
