# Open.Database.Extensions.Core

[![Open.Database.Extensions.Core: You write the SQL. ODX writes the other twenty lines.](https://raw.githubusercontent.com/Open-NET-Libraries/Open.Database.Extensions/master/docsite/images/hero-core.svg)](https://open-net-libraries.github.io/Open.Database.Extensions/)

You write the SQL. Open.Database.Extensions (ODX) writes the ADO.NET around it: the connection, the parameters, the read loop, the mapping to your types and the disposal. It works with any ADO.NET provider and holds a connection open only while a query needs it.

Moving hand-written ADO.NET code over? [Moving from ADO.NET](https://open-net-libraries.github.io/Open.Database.Extensions/articles/moving-from-ado.html) shows one query both ways.

```sh
dotnet add package Open.Database.Extensions.Core
dotnet add package Microsoft.Data.Sqlite   # your provider; SQLite is used below
```

## Define a query once

```cs
using System.Data.Common;
using Open.Database.Extensions;

public record Post(int Id, string Title);

public class PostQueries(IDbConnectionFactory<DbConnection> connectionFactory)
{
    // Declared once: immutable, with no connection, safe in a static field.
    // Assumes a table posts(id, author, title).
    static readonly MappedDbQuery<Post> ByAuthor
        = DbQuery.Text("select id, title from posts where author = @author")
            .Map<Post>();

    // Opens a connection, reads every row, then disposes the connection.
    public ValueTask<Post[]> ByAuthorAsync(
        int author,
        CancellationToken cancellationToken)
        => ByAuthor.Using(connectionFactory)
            .AddParam(author) // name and type inferred from the variable
            .ToArrayAsync(cancellationToken);
}
```

Create the factory once per application, with your provider's connection type:

```cs
using Microsoft.Data.Sqlite;

// connectionString, for example "Data Source=blog.db"
var connectionFactory = new DbConnectionFactory<SqliteConnection>(
    () => new SqliteConnection(connectionString));
```

## Or build it where you need it

```cs
int author = 42;

Post[] posts = await connectionFactory
    .Command("select id, title from posts where author = @author")
    .AddParam(author) // name and type inferred from the variable
    .Map<Post>()
    .ToArrayAsync(cancellationToken);
```

Already have a connection or a transaction? Pass it to `Using(...)`, or start from it with `connection.Command("...")`. The call opens a connection only if it is closed, and closes only what it opened.

## Task index

A definition (`DbQuery`, `DbNonQuery`) holds no connection: each call gives it one with `.Using(...)`, from a factory, a pool, a connection or a transaction.

- [Rows of your type from one query](https://open-net-libraries.github.io/Open.Database.Extensions/articles/ways-to-run-a-query.html#4-map-the-definition-too): `DbQuery.Text(sql).Map<T>()` in a `static readonly` field, then `.Using(factory)`, `AddParam` for each value and `ToListAsync(ct)`.
- [Several calls on one connection](https://open-net-libraries.github.io/Open.Database.Extensions/articles/who-owns-the-connection.html#several-calls-on-one-connection): `await using var scope = await factory.EnsureOpenScopeAsync(ct)`, then `.Using(scope.Connection)` on each call.
- [A transaction](https://open-net-libraries.github.io/Open.Database.Extensions/articles/transactions.html): `connection.ExecuteTransactionAsync(async transaction => ..., ct)`; inside, `.Using(transaction)` or `transaction.Command(sql)`.
- [A `DbCommand` you already have](https://open-net-libraries.github.io/Open.Database.Extensions/articles/mapping.html#mapping-a-reader-or-a-command-you-already-have): `command.Map<T>().ToListAsync(ct)`.
- [SQL text built at run time](https://open-net-libraries.github.io/Open.Database.Extensions/articles/ways-to-run-a-query.html#sql-text-built-at-run-time): `factory.Command(sql)`, with `AddParam` for each value.
- [One value](https://open-net-libraries.github.io/Open.Database.Extensions/articles/expressive-commands.html#which-scalar-form): `DbQuery.Text(sql).Scalar<T>()`, then `ExecuteScalarAsync(ct)`.
- [A write](https://open-net-libraries.github.io/Open.Database.Extensions/articles/expressive-commands.html#writes-and-scalars): `DbNonQuery.Text(sql)`, then `ExecuteNonQueryAsync(ct)`.
- [A stored procedure](https://open-net-libraries.github.io/Open.Database.Extensions/articles/parameters.html): `DbQuery.Procedure("[dbo].[Name]")` for rows or a value, `DbNonQuery.Procedure(...)` for a write.
- [A result instead of an exception](https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html): `.Try()` before the terminal (`Unions` package, .NET 11).
- [One large value as a stream](https://open-net-libraries.github.io/Open.Database.Extensions/articles/expressive-commands.html#sequential-access-for-very-large-values): `factory.Command(sql).SequentialAccess().ExecuteReaderAsync(...)`, copying from `reader.GetStream(n)` (binary) or `reader.GetTextReader(n)` (text). To deserialize JSON from SQL Server: [A large JSON column](https://open-net-libraries.github.io/Open.Database.Extensions/articles/large-json.html).
- [Many rows, one write](https://open-net-libraries.github.io/Open.Database.Extensions/articles/reader-and-command-helpers.html#many-rows-one-write): `transaction.CreateTextCommand(sql)` and `AddParameter` once, then `.Value` and `ExecuteNonQueryAsync` for each row; the caller commits.

## What else it does

- **Writes and single values** run the same way: `DbNonQuery.Text("...")` with `ExecuteNonQueryAsync`, and `DbQuery.Text("...").Scalar<T>()`. See [Writes and scalars](https://open-net-libraries.github.io/Open.Database.Extensions/articles/expressive-commands.html#writes-and-scalars).
- **Stored procedures** with `DbQuery.Procedure("[dbo].[PostsByAuthor]")`: on SQL Server, `AddParam(titleContains)` finds `@title_contains`. A write that returns output parameters reads them, and the return code, into one model with `DbNonQuery.Procedure(...).Output<T>()`. See [Parameters](https://open-net-libraries.github.io/Open.Database.Extensions/articles/parameters.html) and [Output parameters](https://open-net-libraries.github.io/Open.Database.Extensions/articles/output-parameters.html).
- **Mapping by name**: snake_case columns to PascalCase members, records and constructors, `required` and `init`, clear NULL rules, and a `RowMap<T>` for columns named differently. See [Mapping rows to objects](https://open-net-libraries.github.io/Open.Database.Extensions/articles/mapping.html).
- **Row readers written at build time.** A plain `Map<T>()` gets its row reader from this package's source generator when you build; other cases use the runtime map. See [Generated readers](https://open-net-libraries.github.io/Open.Database.Extensions/articles/generated-readers.html).
- **Terminals**: `ToArrayAsync` and `ToListAsync` (buffered, the usual choice), `FirstOrDefaultAsync`, `SingleOrDefaultAsync`, and `ToPooledStream` to work on rows while the query is read. See [Terminals](https://open-net-libraries.github.io/Open.Database.Extensions/articles/mapping.html#terminals).

## Good to know

- **Give a stored procedure its schema** (`[dbo].[Name]`) and its parameter names are read once per server and database. Without one, keep one connection factory for the application (static or a singleton). See [Parameter names are read once](https://open-net-libraries.github.io/Open.Database.Extensions/articles/parameters.html#parameter-names-are-read-once).
- **`AddParams(source)` sends an object's public members** that the SQL or the procedure declares (every member, when the names are not known). Pass an object you trust, and add a value only the server should decide with `AddParam("name", value)`.
- **Trimming and native AOT:** the library is not marked trimmable and native AOT is not supported in 11.0. A trimmed app keeps a few types: see [Trimming and native AOT](https://open-net-libraries.github.io/Open.Database.Extensions/articles/mapping.html#trimming-and-native-aot).

## For coding agents

The library's own rules. The [task index](https://open-net-libraries.github.io/Open.Database.Extensions/index.html#task-index) says which call does which job.

- **Define once, in a `static readonly` field,** and map it there: `DbQuery.Text("...").Map<Post>()`, or `.Scalar<T>()` for one value. A definition built on each call is [built again each time](https://open-net-libraries.github.io/Open.Database.Extensions/articles/ways-to-run-a-query.html#declared-maps-and-local-definitions).
- **Await a `ValueTask` once.** In a method of your own where nothing happens after the call, return the `ValueTask`, with no `async` or `await`. A method that has to stay `async` keeps its own state each time the call waits, and [can pool it](https://open-net-libraries.github.io/Open.Database.Extensions/articles/memory-and-pooling.html#your-own-async-methods).
- **Let cancellation propagate.** Pass the token to the terminal (the call that runs the query, such as `ToListAsync`); code that runs a query does not catch the cancel. Core does not translate it: it is the provider's own exception or `OperationCanceledException`, so the code that canceled [checks its token](https://open-net-libraries.github.io/Open.Database.Extensions/articles/expressive-commands.html#cancellation), not the type of the exception.
- **For an expected database failure,** put `.Try()` from the [Unions package](https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html) (.NET 11) before the terminal and `switch` on the result: what the database or the mapping throws is a case of the result. A cancel is not: when the token you passed to the terminal is canceled, the call [throws `OperationCanceledException`](https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html#cancellation). For a retry, such as after a deadlock, write a loop around the call: the library has none.
- **Compose how a query runs, not its SQL.** The source, the parameters, `Skip`, `Take` and the terminal are calls; ODX does not rewrite your SQL, and `Skip` and `Take` apply as rows are read. Values go in as parameters, never into the text.
- **A connection or transaction you hold is supported:** pass it to `Using(...)`. ODX does not dispose it.
- **Call a stored procedure with `DbQuery.Procedure("[dbo].[Name]")`,** or `DbNonQuery.Procedure` for a write, not `Text("EXEC ...")`. With the MSSqlClient package on a `SqlConnection` (not a wrapper of one, such as a profiler's), a call that takes at least one name from its argument (`AddParam(title)`) or uses `AddParams` gets each input parameter's [declared type and size](https://open-net-libraries.github.io/Open.Database.Extensions/articles/parameters.html#the-procedures-declarations) from SQL Server, so state none there. In a transaction, a value longer than the declared size is left to the database.
- **Everywhere else, state a type or size yourself where it matters:** for command text, `Command(...)` and `StoredProcedure(...)`, a procedure call where you write every name (`AddParam("title", title)`), a wrapped connection, and any call without that package, no type or size is read from the database. State it once on a definition (`ParamType("title", DbType.AnsiString, 100)`), or on a command's call (`AddParam(name, value, type, size)`). A value longer than a size you state [throws `ParamException`](https://open-net-libraries.github.io/Open.Database.Extensions/articles/parameters.html#a-size-you-state-is-checked); to cut a value, cut it yourself.
- **Measure against hand-written ADO.NET** with the same provider version: [what a call allocates](https://open-net-libraries.github.io/Open.Database.Extensions/articles/memory-and-pooling.html#what-a-call-allocates) says what the library adds.

Every documentation page, one line each: [llms.txt](https://open-net-libraries.github.io/Open.Database.Extensions/llms.txt).

## The packages

| Package | What it adds | Targets |
|---|---|---|
| **Open.Database.Extensions.Core** (this package) | Expressive commands, `DbQuery` and `Map<T>()`, for any ADO.NET provider. Start here. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| [Open.Database.Extensions](https://www.nuget.org/packages/Open.Database.Extensions/) | Installs Core and nothing else: the same library under the shorter name. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| [Open.Database.Extensions.MSSqlClient](https://www.nuget.org/packages/Open.Database.Extensions.MSSqlClient/) | `SqlConnectionFactory` and SQL Server on `Microsoft.Data.SqlClient`. | net472, net10.0, net11.0 |
| [Open.Database.Extensions.Channel](https://www.nuget.org/packages/Open.Database.Extensions.Channel/) | Rows into `System.Threading.Channels`. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| [Open.Database.Extensions.Dataflow](https://www.nuget.org/packages/Open.Database.Extensions.Dataflow/) | Rows into TPL Dataflow blocks. | netstandard2.0, netstandard2.1, net10.0, net11.0 |

Each of the other packages brings Core with it. .NET 8 and .NET 9 use the netstandard2.1 build; MSSqlClient needs .NET 10 or later on modern .NET.

**Coming from v10?** Version 11 is a significant break, mainly in how typed results are mapped and returned. See the [migration guide](https://open-net-libraries.github.io/Open.Database.Extensions/articles/whats-new-11.html).

[Documentation](https://open-net-libraries.github.io/Open.Database.Extensions/) · [Getting started](https://open-net-libraries.github.io/Open.Database.Extensions/articles/getting-started.html) · [Coming from Dapper](https://open-net-libraries.github.io/Open.Database.Extensions/articles/coming-from-dapper.html) · [Performance](https://open-net-libraries.github.io/Open.Database.Extensions/articles/performance.html) · [API reference](https://open-net-libraries.github.io/Open.Database.Extensions/api/index.html) · [Source and issues](https://github.com/Open-NET-Libraries/Open.Database.Extensions) · MIT license
