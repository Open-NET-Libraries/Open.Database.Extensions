# Open.Database.Extensions (ODX)

[![The features of ODX v11, one slide at a time.](https://raw.githubusercontent.com/Open-NET-Libraries/Open.Database.Extensions/master/docsite/images/feature-slideshow.svg)](https://open-net-libraries.github.io/Open.Database.Extensions/presentation/index.html)

[![NuGet](https://img.shields.io/nuget/vpre/Open.Database.Extensions.Core.svg?style=flat)](https://www.nuget.org/packages/Open.Database.Extensions.Core/)
[![Docs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/actions/workflows/docs.yml/badge.svg)](https://github.com/Open-NET-Libraries/Open.Database.Extensions/actions/workflows/docs.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/LICENSE)

Open.Database.Extensions handles the ADO.NET code around your own SQL: the connection, the parameters, the read loop, the mapping and the disposal, done the way ADO.NET best practice says. It works with any ADO.NET provider and holds a connection open only while a query needs it.

**[Documentation](https://open-net-libraries.github.io/Open.Database.Extensions/)** · [Getting started](https://open-net-libraries.github.io/Open.Database.Extensions/articles/getting-started.html) · [Moving from ADO.NET](https://open-net-libraries.github.io/Open.Database.Extensions/articles/moving-from-ado.html) · [API reference](https://open-net-libraries.github.io/Open.Database.Extensions/api/index.html) · [Benchmarks](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/Benchmarks/RESULTS.md) · [Presentation](https://open-net-libraries.github.io/Open.Database.Extensions/presentation/)

## Before and after

```cs
public record Post(int Id, int Author, string Title, string? Body);
```

Fetch one author's posts, with plain ADO.NET:

```cs
int author = 42;
var posts = new List<Post>();

await using var connection = new SqliteConnection(connectionString);
await connection.OpenAsync(cancellationToken);

await using var command = connection.CreateCommand();
command.CommandText =
    "select id, author, title, body from posts "
    + "where author = @author order by id";
var parameter = command.CreateParameter();
parameter.ParameterName = "@author";
parameter.Value = author;
command.Parameters.Add(parameter);

await using var reader = await command.ExecuteReaderAsync(cancellationToken);
while (await reader.ReadAsync(cancellationToken))
{
    posts.Add(new Post(
        reader.GetInt32(0),
        reader.GetInt32(1),
        reader.GetString(2),
        reader.IsDBNull(3) ? null : reader.GetString(3)));
}
```

And with Open.Database.Extensions, the query declared once (immutable, with no connection, safe in a static field) and run where it is needed:

```cs
public class PostQueries(IDbConnectionFactory<DbConnection> connectionFactory)
{
    // Declared once: immutable, with no connection.
    static readonly MappedDbQuery<Post> ByAuthor
        = DbQuery.Text("select * from posts where author = @author order by id")
            .Map<Post>();

    public ValueTask<Post[]> ByAuthorAsync(
        int author,
        CancellationToken cancellationToken)
        => ByAuthor.Using(connectionFactory)
            .AddParam(author) // name and type inferred from the variable
            .ToArrayAsync(cancellationToken);
}
```

Or, simply expressive, with nothing to declare:

```cs
int author = 42;

Post[] posts = await connectionFactory
    .Command("select * from posts where author = @author order by id")
    .AddParam(author) // name and type inferred from the variable
    .Map<Post>()
    .ToArrayAsync(cancellationToken);
```

`AddParam(author)` names the parameter after the variable. `connectionFactory` is created once per application, for example `new DbConnectionFactory<SqliteConnection>(() => new SqliteConnection(connectionString))`. Or start from a connection you already have: the call opens it only if it is closed, and closes only what it opened.

## Install

```sh
dotnet add package Open.Database.Extensions.Core
dotnet add package Microsoft.Data.Sqlite
```

`dotnet add package Open.Database.Extensions` installs the same library (it installs Core and nothing else). `Microsoft.Data.Sqlite` is the provider the examples use; Core works with any ADO.NET provider. `connectionString` is yours (for example `Data Source=blog.db`), and the examples use a `posts` table (`id`, `author`, `title`, `body`, `views`).

| Package | What it is |
|---|---|
| `Open.Database.Extensions.Core` | Expressive commands, `DbQuery` and `Map<T>()`, for any ADO.NET provider. Provider-agnostic: start here. |
| `Open.Database.Extensions` | Installs Core and nothing else: the same library under the shorter name. |
| `Open.Database.Extensions.Channel` | Rows into `System.Threading.Channels`. |
| `Open.Database.Extensions.Dataflow` | Rows into TPL Dataflow blocks. |
| `Open.Database.Extensions.Unions` | A result you `switch` on: the value, or the exception, after `.Try()`; `First`, `Single` and `Scalar` can also give no row. Needs .NET 11. |
| `Open.Database.Extensions.MSSqlClient` | `SqlConnectionFactory` and SQL Server specializations on `Microsoft.Data.SqlClient`. |

Targets: `netstandard2.0`, `netstandard2.1`, `net10.0` and `net11.0` (`MSSqlClient`: `net472`, `net10.0` and `net11.0`).

## Performance

- **Against Dapper 2.1.89 on an in-memory reader (1,000 rows, 20 columns):** `Map<T>()` takes 0.38 of Dapper's time and 0.41 of its memory.
- **Where it is not faster:** Dapper.AOT and a hand-written selector are faster than `Map<T>()` on the in-memory reader.

The timing ratios are indicative. Sources, conditions and error margins: [Performance](https://open-net-libraries.github.io/Open.Database.Extensions/articles/performance.html).

## Where next

- [Reader and command helpers](https://open-net-libraries.github.io/Open.Database.Extensions/articles/reader-and-command-helpers.html): extension methods on the ADO.NET types you already use.
- [Transactions](https://open-net-libraries.github.io/Open.Database.Extensions/articles/transactions.html): transactions that roll back unless you commit.
- [Expressive commands](https://open-net-libraries.github.io/Open.Database.Extensions/articles/expressive-commands.html): commands from a factory or a connection, stored procedures, and the calls that run them.
- [Mapping rows to objects](https://open-net-libraries.github.io/Open.Database.Extensions/articles/mapping.html): records, constructors, and columns named differently.
- [Channels and Dataflow](https://open-net-libraries.github.io/Open.Database.Extensions/articles/channels-and-dataflow.html): rows into a `Channel<T>` or a dataflow block.
- [SQL Server](https://open-net-libraries.github.io/Open.Database.Extensions/articles/getting-started.html#with-sql-server): `SqlConnectionFactory` and stored procedures on `Microsoft.Data.SqlClient`.
- [Coming from Dapper](https://open-net-libraries.github.io/Open.Database.Extensions/articles/coming-from-dapper.html): the same jobs side by side.
- [How little code](https://open-net-libraries.github.io/Open.Database.Extensions/articles/how-little-code.html): four tasks in ODX, Dapper, EF Core and plain ADO.NET.
- [Trimming and native AOT](https://open-net-libraries.github.io/Open.Database.Extensions/articles/mapping.html#trimming-and-native-aot).

Upgrading from an earlier version? See [Coming from earlier versions](https://open-net-libraries.github.io/Open.Database.Extensions/articles/whats-new-11.html).

## Contributing and license

To contribute to the docs, see [where each kind of documentation lives](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/CONTRIBUTING-DOCS.md). Released under the [MIT license](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/LICENSE).
