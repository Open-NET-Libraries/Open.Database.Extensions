---
title: Open.Database.Extensions (ODX)
---

![Open.Database.Extensions: You write the SQL. ODX writes the other twenty lines.](images/hero-core.svg)

Extensions on the standard ADO.NET types that make everyday database work short to write and robust by default.

## Task index

A definition (`DbQuery`, `DbNonQuery`) holds no connection: each call gives it one with `.Using(...)`, from a factory, a pool, a connection or a transaction.

- [Rows of your type from one query](articles/ways-to-run-a-query.md#4-map-the-definition-too): `DbQuery.Text(sql).Map<T>()` in a `static readonly` field, then `.Using(factory)`, `AddParam` for each value and `ToListAsync(ct)`.
- [Several calls on one connection](articles/who-owns-the-connection.md#several-calls-on-one-connection): `await using var scope = await factory.EnsureOpenScopeAsync(ct)`, then `.Using(scope.Connection)` on each call.
- [A transaction](articles/transactions.md): `connection.ExecuteTransactionAsync(async transaction => ..., ct)`; inside, `.Using(transaction)` or `transaction.Command(sql)`.
- [A `DbCommand` you already have](articles/mapping.md#mapping-a-reader-or-a-command-you-already-have): `command.Map<T>().ToListAsync(ct)`.
- [SQL text built at run time](articles/ways-to-run-a-query.md#sql-text-built-at-run-time): `factory.Command(sql)`, with `AddParam` for each value.
- [One value](articles/expressive-commands.md#which-scalar-form): `DbQuery.Text(sql).Scalar<T>()`, then `ExecuteScalarAsync(ct)`.
- [A write](articles/expressive-commands.md#writes-and-scalars): `DbNonQuery.Text(sql)`, then `ExecuteNonQueryAsync(ct)`.
- [A stored procedure](articles/parameters.md): `DbQuery.Procedure("[dbo].[Name]")` for rows or a value, `DbNonQuery.Procedure(...)` for a write.
- [A result instead of an exception](articles/unions.md): `.Try()` before the terminal (`Unions` package, .NET 11).
- [One large value as a stream](articles/expressive-commands.md#sequential-access-for-very-large-values): `factory.Command(sql).SequentialAccess().ExecuteReaderAsync(...)`, copying from `reader.GetStream(n)` (binary) or `reader.GetTextReader(n)` (text). To deserialize JSON from SQL Server: [A large JSON column](articles/large-json.md).
- [Many rows, one write](articles/reader-and-command-helpers.md#many-rows-one-write): `transaction.CreateTextCommand(sql)` and `AddParameter` once, then `.Value` and `ExecuteNonQueryAsync` for each row; the caller commits.

## At a glance

![The features of ODX v11, one slide at a time.](images/feature-slideshow.svg)

[Presentation](presentation/index.html): a slide deck on why to use ODX, with speaker notes.

[!code-csharp[](samples/BeforeAfter.cs#ode_list_factory)]

Here `author` is an `int` variable: the parameter name `author` comes from the argument.

In an application the same query is declared once, with no connection, and bound where it runs:

[!code-csharp[](samples/Defined.cs#defined_list)]

## The idea

1. **Less code.** Easy to write and easy to read. See [How little code](articles/how-little-code.md).
2. **Best practices built in.** A connection is held open as briefly as possible. See [Open late, close early](articles/who-owns-the-connection.md#open-late-close-early).
3. **Performance.** See [Benchmarks](articles/performance.md) for what is measured and what is not.
4. **Define once, bind where it runs; parameters from arguments.** See [Defining a query once](articles/expressive-commands.md#defining-a-query-once) and [Name a parameter from its argument](articles/parameters.md#name-a-parameter-from-its-argument).

## How little code

The same four tasks written with ODX, Dapper, EF Core and plain ADO.NET are on [How little code](articles/how-little-code.md): every snippet is compiled and run, and this table counts the lines of each method, from the signature to the closing brace, without blank lines or comments.

| Task | ODX | Dapper | EF Core | plain ADO.NET |
|---|---:|---:|---:|---:|
| 1. Rows to a list | 7 | 9 | 6 | 22 |
| 2. Filter in SQL, project in C#, as an async stream | 10 | 14 | 8 | 22 |
| 3. The rows of one author in memory, then LINQ | 15 | 15 | 13 | 26 |
| 4. A stored procedure with two parameters | 11 | 14 | 12 | 29 |

ODX is not the smallest in every row: EF Core is shorter in the first three. The connection factory (ODX) and the context (EF Core) are set up once and are not counted: see the page for what each count includes. The ODX versions of the first two tasks:

[!code-csharp[](samples/HowLittleCode.cs#little_list_odx)]

[!code-csharp[](samples/HowLittleCode.cs#little_stream_odx)]

The stream method has no `async`, `await` or `using`: the stream opens the connection when it is first enumerated, and it can be enumerated once.

## Start here

| I want to... | Read |
|---|---|
| Install it and run a first query | [Getting started](articles/getting-started.md) |
| See how little code it takes, against Dapper, EF Core and ADO.NET | [How little code](articles/how-little-code.md) |
| See how it differs from Dapper | [Coming from Dapper](articles/coming-from-dapper.md) |
| Return rows from an ASP.NET Core controller with no service layer | [A controller with no service layer](articles/no-service-layer.md) |
| Stream rows into a channel or a dataflow block | [Channels and Dataflow](articles/channels-and-dataflow.md) |
| Get a result you `switch` on, with only the cases that can happen: the value, no row, the exception (.NET 11) | [Unions](articles/unions.md) |
| Know why an async call reads rows synchronously | [Why reads are synchronous](articles/async-reads.md) |
| Know who opens, closes and disposes a connection | [Who owns the connection](articles/who-owns-the-connection.md) |
| Look up a type or a method | [API reference](api/index.md) |

Nearly every code sample in this guide is compiled by the build (a few short snippets on Coming from earlier versions and Who owns the connection are text), and the ones that do not need SQL Server run against SQLite before the site is published.

*Coming from earlier versions? See [Coming from earlier versions](articles/whats-new-11.md).*
