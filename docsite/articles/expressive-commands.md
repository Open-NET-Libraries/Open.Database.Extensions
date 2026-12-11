# Expressive commands

An expressive command is a small object you build with chained calls: pick the SQL (or stored procedure), add parameters, then call a terminal that runs it. The call an application runs again and again is best [declared once](#defining-a-query-once) and bound where it runs; a call you need once is built where you need it, as in [Building a command where you need it](#building-a-command-where-you-need-it). [Ways to run a query](ways-to-run-a-query.md) sets both beside the helpers on plain ADO.NET objects.

## Defining a query once

When the same query runs from several places, define it once, with no connection, and bind it where it runs. A `DbQuery` is immutable, so it is safe in a `static readonly` field and shared by every caller. `Using(source)` binds it to a connection, a transaction, a pool or a factory; each `AddParam` returns a new immutable call and leaves the one before it as it was, so a held call can branch.

```csharp
public class PostQueries(IDbConnectionFactory<DbConnection> db)
{
    static readonly DbQuery PostsByAuthor
        = DbQuery.Procedure("dbo.PostsByAuthor");

    // The names come from the variables, as AddParam(author) does on a command.
    public ValueTask<List<Post>> ByAuthorAsync(
        int authorId,
        DateTime day,
        CancellationToken cancellationToken)
        => PostsByAuthor.Using(db)
            .AddParam(authorId)
            .AddParam(day)
            .Map<Post>()
            .ToListAsync(cancellationToken);
}
```

A procedure's parameter names are read through the ADO.NET schema collection `ProcedureParameters` (`DbConnection.GetSchema`) the first time a call needs them, and kept (see [Parameter names are read once](parameters.md#parameter-names-are-read-once)).

To have the values checked at compile time, declare their type once. It is a `struct` that implements `IEquatable<TParams>` (a `readonly record struct` is the intended shape, and does) whose public properties and fields are the parameters, given in one call that the compiler checks:

```csharp
readonly record struct AuthorDayParams(int AuthorId, DateTime Day);

public class PostQueries(IDbConnectionFactory<DbConnection> db)
{
    static readonly DbQuery<AuthorDayParams> PostsByAuthorTyped
        = DbQuery.Procedure("dbo.PostsByAuthor").Params<AuthorDayParams>();

    public ValueTask<List<Post>> ByAuthorAsync(
        int authorId,
        DateTime day,
        CancellationToken cancellationToken)
        => PostsByAuthorTyped.Using(db)
            .AddParams(new(AuthorId: authorId, Day: day))
            .Map<Post>()
            .ToListAsync(cancellationToken);
}
```

### Map the definition too

`Map<T>()` also works on the definition, before any connection exists. The result, a `MappedDbQuery<T>`, is immutable like the `DbQuery` under it, so it too lives in a `static readonly` field, and it keeps the map. A plain `Map<T>()` of a model `T` uses the shared map of `T`, the same one a command's `Map<T>()` uses, so there is no `RowMap<T>` field to declare; a `RowMap<T>` you pass to `Map` is held by the definition. (`DbQuery<TParams>` has the same `Map`, giving a `MappedDbQuery<TParams, T>`.) A class that holds its queries as definitions, then the same class building each command on every call:

[!code-csharp[](../samples/MapFirst.cs#mapfirst_after)]

[!code-csharp[](../samples/MapFirst.cs#mapfirst_before)]

`Using(source)` takes the same four sources and returns the ordinary `MappedQuery<T>` view, with every terminal, `Skip` and `Take`. The parameters can come after `Using`, as above, or before it, and the command is the same either way. The values before the source are held without a connection, so the held call has no terminal: it cannot be read until `Using` gives it a source.

[!code-csharp[](../samples/MapFirst.cs#mapfirst_values_first)]

What the definition fixes is what never changes from one call to the next: the command text (and, on the `DbQuery` before `Map`, `SetTimeout`), the map, and `SingleResult()`, `CancelOnEarlyStop()`, `AsyncReads()`, `SequentialAccess()` and `UsePool(pool, clearOnReturn)`, each of which returns a new definition. A query made from the definition can still apply any of those five switches for one call. What each call chooses is the values and, on the view, `Skip` and `Take`:

[!code-csharp[](../samples/MapFirst.cs#mapfirst_paged)]

A parameter added after `Using` is added to a query that `Using` made from a definition. A query built the other way (`connection.Command(sql).Map<T>()`) takes its parameters on the command, before `Map`: the mapped view has no `AddParam`. A `default` value of one of these types throws `InvalidOperationException` when it is used.

Everything after `Using` is what a command does: `Map<T>()` is the same extension, every terminal and `SingleResult()` apply, the connection is opened late and closed again only if the call opened it, a factory's connection is disposed and a pool's is given back. `SetTimeout(seconds)` on a definition returns a new definition. Without it a `DbQuery` or `DbNonQuery` sets no timeout, so the provider's default applies: with `Microsoft.Data.SqlClient` that is 30 seconds, or the connection string's `Command Timeout`, so `SetTimeout(30)` adds nothing to a connection string that does not set one. A command [defaults to 60 seconds](#terminals) instead. A definition's timeout does not bound the lookup of a procedure's parameter names. A `DbQuery` takes the same sources as `Using` does for a command, but only the typed ones: a connection (`DbConnection`), a transaction, an `IDbConnectionPool<TConnection>` or an `IDbConnectionFactory<TConnection>`; a bare `Func<TConnection>` is not one (wrap it in `new DbConnectionFactory<TConnection>(func)`).

Names are resolved as a command resolves them (see [Name a parameter from its argument](parameters.md#name-a-parameter-from-its-argument)): `AddParam(authorId)` finds `@author_id`, and the typed form matches each member of the values type the same way and, when the names are known, does not send a member the query does not declare. A text definition finds its `@name` markers once, when it is made; a procedure's names are kept per server and database when its name has a schema, else per connection source (the factory, the pool or the connection, also for a transaction); see [Parameter names are read once](parameters.md#parameter-names-are-read-once).

### Writes and scalars

A `DbQuery` reads. For one value, `Scalar<T>()` on the definition gives a `ScalarDbQuery<T>`, run with `ExecuteScalarAsync`: the first column of the first row, converted as `Map<T>()` converts a column. A NULL, or no row, is `null` for a nullable or reference `T`, and throws `ValueMappingException` for a non-nullable value type.

A write is a `DbNonQuery`, made with `Text` or `Procedure` and run with `ExecuteNonQueryAsync`, which returns the number of rows affected as the provider reports it (it can be -1, for example for a procedure that sets `NOCOUNT ON`).

[!code-csharp[](../samples/WritesAndScalars.cs#writes_and_scalars)]

Both take the same sources as a query, and their values before or after `Using`; `Params<TParams>()` declares typed values. Set a timeout with `SetTimeout` on a `DbNonQuery`, or on the `DbQuery` before `Scalar<T>()`. A write that sets output parameters is a `DbNonQuery` too: `Output<TOut>()` declares what it reads and `ExecuteReturnAsync<T>()` reads a procedure's return code (see [Output parameters](output-parameters.md)). `Output<TOut>()` is on `DbNonQuery` (outputs without rows), `Scalar<T>()` on `DbQuery`; a query that reads rows takes its outputs with a capture on each call (see [Output parameters beside rows](output-parameters.md#output-parameters-beside-rows)).

## Building a command where you need it

Not every call is worth declaring. For a one-off, or a command built from what the caller supplies, build it where you need it: simply expressive, with nothing to declare. The factory form (`connectionFactory.Command(sql)` or `connectionFactory.StoredProcedure(name)`) and the connection form (`connection.Command(sql)` or `connection.StoredProcedure(name)`) look the same after the first call. In the samples `author` is a variable (`int author = 42;`). Side by side, row against row:

<div class="side-by-side">
<div>

**Factory form**

[!code-csharp[](../samples/ConnectionPattern.cs#ode_list_call)]

</div>
<div>

**Connection form**

[!code-csharp[](../samples/ConnectionPattern.cs#ode_list_own)]

</div>
</div>

In the factory form the command creates, opens and disposes a connection for every terminal. In the connection form the connection is yours: the command opens it only when it is closed, closes only what it opened, and never disposes it. See [who owns the connection](who-owns-the-connection.md).

A connection pool (`IDbConnectionPool`) is also a valid source, but it is there for a pooling scheme of your own: a pool a particular database needs, or one kept in memory and reused locally. Providers already pool their connections (Microsoft SQL Server included), so with those a factory is the right source and a pool of your own adds nothing.

A command is not safe to share across threads: one built from a single connection throws `InvalidOperationException` if two terminals run at once.

## Which command type you get

| You call it on | You get | Reader type |
|---|---|---|
| `IDbConnection`, `IDbTransaction`, `IDbConnectionFactory` | `ExpressiveCommand` | `IDataReader` |
| `DbConnection`, `DbTransaction`, `IDbConnectionFactory<TConnection>` | `ExpressiveDbCommand` | `DbDataReader` (async reads) |
| `SqlConnection` or a `SqlConnectionFactory` (MSSqlClient package) | `ExpressiveSqlCommand` | `SqlDataReader` |

Choose by what you need: only the last two rows have `ExecuteNonQueryAsync` and `ExecuteScalarAsync`, so a service that awaits starts from a `DbConnection` or an `IDbConnectionFactory<TConnection>` (for example `IDbConnectionFactory<DbConnection>`). Pass a `CommandType` as the second argument of `Command` if you need `TableDirect`.

## Parameters

See [Parameters](parameters.md) and [Output parameters](output-parameters.md).

## Terminals

| Terminal | Returns |
|---|---|
| `ExecuteNonQueryAsync(token)` | Rows affected |
| `ExecuteScalarAsync<T>(token)`, `ExecuteScalarAsync(value => ..., token)`, `ExecuteScalarAsync(token)` | The first column of the first row: [which form](#which-scalar-form) |
| `ExecuteReturnAsync<T>(token)` | The value of the return-value parameter: [see Return values and output parameters](output-parameters.md#return-values-and-output-parameters) |
| `ExecuteOutputAsync<TOut>(token)`, `ExecuteOutputAsync<T>(name, token)`, `ExecuteOutputAsync<T>(name, precision, scale, token)`, `ExecuteOutputDecimalAsync(name, precision, scale, token)` | Output parameters and the return code as a model, or one output parameter: [see Output parameters](output-parameters.md) |
| `ExecuteAsync(command => ...)` | Whatever your function returns, given the raw command with its text, parameters and timeout applied: use it for a call the other terminals do not wrap |
| `ExecuteReaderAsync(reader => ..., token)` | Whatever your function returns, given the live reader |
| `Map<T>()` then a terminal | Mapped objects, or one value per row such as `int` read from the first column: see [Mapping rows to objects](mapping.md) and [One value per row](mapping.md#one-value-per-row) |
| `Map<T>()` then `ToChannelReader()` or `AsSourceBlock()` | See [Channels and Dataflow](channels-and-dataflow.md) |

The blocking forms (the same names without `Async`) are in the `Open.Database.Extensions.Synchronous` namespace: add `using Open.Database.Extensions.Synchronous;` to call them. The `Async` terminals need no extra `using`.

`Map<T>()` reads one column as easily as a model; the token goes last:

[!code-csharp[](../samples/ExpressiveCommands.cs#single_value_async)]

The `Async` terminals honor the command's cancellation token (`UseCancellationToken(token)`); `ExecuteNonQueryAsync` and `ExecuteScalarAsync` are on `ExpressiveDbCommand` and `ExpressiveSqlCommand`. `SetTimeout(seconds)` sets the command timeout. The default is 60 seconds. On SQL Server the lookup of a stored procedure's parameter names uses the same timeout. A failed lookup throws the provider's own exception (a `SqlException` stays a `SqlException`, so a retry policy still sees it), with the procedure's name in `Exception.Data["Procedure"]`.

`UseCancellationToken(token)` sets a token for the command. A token passed to an async terminal such as `ToListAsync(token)` is combined with it, and either one cancels the call. The `Async` terminals of the command itself (`ExecuteNonQueryAsync`, `ExecuteScalarAsync`, `ExecuteReaderAsync`, `ExecuteReturnAsync`, `ExecuteOutputAsync`, `ExecuteOutputDecimalAsync`) take a `CancellationToken` too, and it is combined with this one. The token covers opening the connection, looking up stored-procedure parameter names, executing the command and reading the rows.

### Cancellation

Cancellation propagates: do not catch it in data code. The code that canceled handles it.

Core reports a provider's cancel as the provider raised it: with SqlClient, a cancel while the command runs is a `SqlException` ("Operation cancelled by user"). A token already canceled before the call throws `OperationCanceledException`. [`.Try()`](unions.md#cancellation) (the `Unions` package) throws `OperationCanceledException`, with the provider's error as `InnerException`.

### Sequential access, for very large values

The library reads with the default access mode, in which SqlClient reads a whole row into memory before your code reads it. `SequentialAccess()` asks for `CommandBehavior.SequentialAccess` instead: the provider streams the row, and each column can be read once, in ascending order. Use it for very large text or binary values, above all one value copied as a stream:

[!code-csharp[](../samples/ExpressiveCommands.cs#sequential_stream)]

- On a command, it applies to every reader the command opens: a reader callback, the `Map` terminals and `LoadTable`.
- It is also on every mapped view and definition: `command.Map<T>().SequentialAccess()`.
- A selector given to `Map` must read the columns in ascending order, or the provider throws. `Map<T>()`, `AsObjectArrays()` and `AsDictionaryRows()` read in column order, so they work with it.
- With [`AsyncReads()`](async-reads.md) and a very large value, add `SequentialAccess()`: without it, SqlClient read one 100 MB value [far more slowly](benchmarks/slow-links-and-large-values.md#one-100-mb-value) with `ReadAsync`.

### A large JSON column

To deserialize one JSON document that SQL Server returns as `nvarchar(max)`, you can read its characters into a pooled buffer and hand them to the serializer, so no string is made. This is a helper of your own over `ExecuteReaderAsync`; it needs the `MSSqlClient` package, and the library itself has no JSON dependency.

[!code-csharp[](../samples/LargeJson.cs#json_column)]

[!code-csharp[](../samples/LargeJson.cs#json_column_use)]

In one test on .NET 11 and SQL Server 2022, per call:

| Document | This helper | `ReadAsync` and a string |
|---|---:|---:|
| about 4,000 characters | about 17.5 KB | about 42 KB |
| about 8,000 characters | about 30 KB | about 97 KB |

The saving is smaller if you already read with `SequentialAccess()` or `Map<string>()`: with `Map<string>()`, about 47 KB at 8,000 characters.

- `GetChars` is synchronous: if the rest of the value has not arrived, it holds a thread while it waits, and it takes no cancellation token.
- The buffers go back to the pool as they are. For sensitive documents, pass `clearArray: true` to both `Return` calls.
- It reads one value in one row. `FOR JSON` on its own comes back split over several rows, and only the first would be read: wrap it in a scalar function, or assign it to a variable and select that.
- `NULL` or no row gives `default`. An empty string is not JSON: it throws `JsonException`.
- To stay asynchronous (SQL Server 2019 or later), select `CAST(CAST(doc COLLATE Latin1_General_100_BIN2_UTF8 AS varchar(max)) AS varbinary(max))`, and pass `GetStream(0)`, with `SequentialAccess`, to `JsonSerializer.DeserializeAsync`.

### Which scalar form

- **`ExecuteScalarAsync<T>()`** for the value as `T`; it converts the way `Map<T>()` does (a `bigint` read as `int`). No rows and a `NULL` are both `null` for a type that takes null (`int?`, `string`), and both throw `ValueMappingException` for a non-nullable value type, so ask for `int?` and give the default yourself: `(await command.ExecuteScalarAsync<int?>(token)) ?? -1`.
- **`ExecuteScalarAsync(value => ...)`** to convert in your own way. The function takes the provider's value as an `object?` (`Func<object?, T>`): `null` for a `NULL` or no rows, never `DBNull`.
- **`ExecuteScalarAsync()`** for the raw value: `DBNull.Value` for a `NULL`, `null` for no rows.
- **`Map<T>()` then `ToListAsync(token)`** (or `ToArrayAsync(token)`, ...) for many rows of one column: it converts like a property, as `ExecuteScalarAsync<T>()` does. See [One value per row](mapping.md#one-value-per-row).

`ExecuteScalarAsync<T>()` converts the value the provider returns the way `Map<T>()` converts a column. A value that is already a `T` is returned as it is. An integer converts to another integer type with a range check (a `bigint` read as `int`, an `int` read as `long`), and any other value is converted by the same code `Map<T>()` uses (a `numeric`, which is a `decimal`, read as `long`). A value that cannot be converted, or does not fit, throws `ValueMappingException` with the conversion's own error inside. A `NULL` or no row into a non-nullable value type throws `ValueMappingException`; ask for the nullable type, `int?` or `long?`, when a NULL or no row is expected.

Declared, a scalar is a `ScalarDbQuery<T>` and a write is a `DbNonQuery`. `Scalar<T>()` converts as `ExecuteScalarAsync<T>()` does: a `bigint` read as `int`, a value that does not fit throws `ValueMappingException`, and no rows and `NULL` are `null` for a type that takes null and throw for one that does not. The form that converts in your own way (`ExecuteScalarAsync(value => ...)`) is a command-level call, with no declared counterpart.

[!code-csharp[](../samples/Defined.cs#defined_scalars)]

Or, simply expressive, on a command:

[!code-csharp[](../samples/ExpressiveCommands.cs#scalar_read_as_int)]

[!code-csharp[](../samples/ExpressiveCommands.cs#scalar_and_nonquery)]

[!code-csharp[](../samples/ExpressiveCommands.cs#scalar_convert)]
