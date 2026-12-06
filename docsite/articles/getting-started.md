# Getting started

## Install

Most applications need one package. The others add integrations.

| Package | Use it for | Targets |
|---|---|---|
| `Open.Database.Extensions.Core` | Everything in this guide except channels, dataflow and SQL Server helpers. Provider-agnostic. | `netstandard2.0`, `netstandard2.1`, `net10.0`, `net11.0` |
| `Open.Database.Extensions` | The same library as Core under the shorter name: it installs Core and nothing else. | same |
| `Open.Database.Extensions.Channel` | [Reading into channels](channels-and-dataflow.md) | same |
| `Open.Database.Extensions.Dataflow` | [Reading into dataflow blocks](channels-and-dataflow.md) | same |
| `Open.Database.Extensions.MSSqlClient` | `SqlConnectionFactory` and SQL Server specializations on `Microsoft.Data.SqlClient` | `net472`, `net10.0`, `net11.0` |

.NET 8 and .NET 9 applications use the `netstandard2.1` build; .NET Framework applications use `netstandard2.0` (or `net472` for the SQL Server package, which needs .NET 10 or later on modern .NET: a .NET 8 or .NET 9 application cannot use it). To use it, add the Core package, which the other packages build on:

```sh
dotnet add package Open.Database.Extensions.Core
```

`dotnet add package Open.Database.Extensions` is the same library under the shorter name: that package installs Core and nothing else.

Core does not reference any database provider. Bring your own: the examples in this guide use `Microsoft.Data.Sqlite` so that you can run them without a server:

```sh
dotnet add package Microsoft.Data.Sqlite
```

`connectionString` in the examples is your own, such as `"Data Source=blog.db"`. The runnable samples use a shared in-memory SQLite database that [`Db.cs`](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/Db.cs) creates.

## Your first query

A model is a class with public properties, as below. They can be read-only after construction: `init` properties work (C# 9), and so does `required` (C# 11), which here makes a query without an `id` column fail on its first row (a query that returns no rows does not fail). A positional record or a class with one public constructor works too: it is built through that constructor (see [Records and constructors](mapping.md#records-and-constructors)).

[!code-csharp[](../samples/Models.cs#post_model)]

Columns are matched to property and constructor parameter names exactly, else ignoring case, else ignoring case and underscores (`first_name` feeds `FirstName`); see [Mapping rows to objects](mapping.md).

A command needs a connection. A connection factory creates them, and you create it once per application:

[!code-csharp[](../samples/ConnectionPattern.cs#ode_setup_once)]

The way to write a query an application runs again and again is to declare it once. A query is immutable and holds no connection, so it lives in a `static readonly` field; where it runs you bind the source (`Using`), add the values (`AddParam`) and call a terminal (the call that runs the query, such as `ToListAsync()`). In the samples `author` is a variable (`int author = 42;`) and `AddParam(author)` names the parameter `author` after it; `AddParam("author", 42)` names it yourself:

[!code-csharp[](../samples/Defined.cs#defined_list)]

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

In every form the call opens the connection only if it is closed. The factory form disposes the connection when the terminal returns; in the connection form the command closes only what it opened and never disposes it. See [Who owns the connection](foundation.md#who-owns-the-connection).

## Before and after

The same query with plain ADO.NET and with the extensions, row against row: the connection, the command, the parameter, then the read loop and the mapping.

<div class="side-by-side">
<div>

**Plain ADO.NET**

[!code-csharp[](../samples/ConnectionPattern.cs#plain_list_aligned)]

</div>
<div>

**Open.Database.Extensions (factory)**

[!code-csharp[](../samples/ConnectionPattern.cs#ode_list_aligned)]

</div>
</div>

Lines you write, counted from `plain_list_aligned` and `ode_list_aligned` (`ConnectionPattern.cs`; not counting blank lines, `// nothing` comments or the `int author = 42;` that declares the value): plain ADO.NET 20, Open.Database.Extensions 5, plus three lines of one-time setup per application.
## With SQL Server

![Open.Database.Extensions.MSSqlClient: You write the SQL. ODX writes the other twenty lines.](../images/hero-mssqlclient.svg)

`Open.Database.Extensions.MSSqlClient` provides `SqlConnectionFactory`. Everything above works the same way, and stored procedures are one call away:

[!code-csharp[](../samples/SqlServer.cs#sql_server_factory)]

## Next steps

- [The foundation](foundation.md) explains the extensions underneath, and who owns a connection.
- [Expressive commands](expressive-commands.md) covers parameters and every terminal.
- [Mapping rows to objects](mapping.md) lists exactly what `Map<T>()` does and does not do.
- [How little code](how-little-code.md) writes four tasks with ODX, Dapper, EF Core and plain ADO.NET and counts the lines.
