# Open.Database.Extensions

[![Open.Database.Extensions: You write the SQL. ODX writes the other twenty lines.](https://raw.githubusercontent.com/Open-NET-Libraries/Open.Database.Extensions/master/docsite/images/hero-core.svg)](https://open-net-libraries.github.io/Open.Database.Extensions/)

You write the SQL. Open.Database.Extensions (ODX) writes the ADO.NET around it: the connection, the parameters, the read loop, the mapping to your types and the disposal. It works with any ADO.NET provider and holds a connection open only while a query needs it.

This is the package named `Open.Database.Extensions`, and installing it is a supported way to use the library: it brings [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/) and nothing else, so it is the same library as installing Core directly.

```sh
dotnet add package Open.Database.Extensions
dotnet add package Microsoft.Data.Sqlite   # your provider; SQLite is used below
```

## Which package do I install?

| You use | Install |
|---|---|
| Any ADO.NET provider | `Open.Database.Extensions` (this package) or [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/): the same library, plus the provider you already use. |
| SQL Server | [Open.Database.Extensions.MSSqlClient](https://www.nuget.org/packages/Open.Database.Extensions.MSSqlClient/): it brings Core and `Microsoft.Data.SqlClient`, and targets `net472`, `net10.0` and `net11.0`. |
| Rows into channels | Add [Open.Database.Extensions.Channel](https://www.nuget.org/packages/Open.Database.Extensions.Channel/). |
| Rows into TPL Dataflow | Add [Open.Database.Extensions.Dataflow](https://www.nuget.org/packages/Open.Database.Extensions.Dataflow/). |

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

## The packages

| Package | What it adds | Targets |
|---|---|---|
| [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/) | Expressive commands, `DbQuery` and `Map<T>()`, for any ADO.NET provider. Start here. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| **Open.Database.Extensions** (this package) | Installs Core and nothing else: the same library under the shorter name. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| [Open.Database.Extensions.MSSqlClient](https://www.nuget.org/packages/Open.Database.Extensions.MSSqlClient/) | `SqlConnectionFactory` and SQL Server on `Microsoft.Data.SqlClient`. | net472, net10.0, net11.0 |
| [Open.Database.Extensions.Channel](https://www.nuget.org/packages/Open.Database.Extensions.Channel/) | Rows into `System.Threading.Channels`. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| [Open.Database.Extensions.Dataflow](https://www.nuget.org/packages/Open.Database.Extensions.Dataflow/) | Rows into TPL Dataflow blocks. | netstandard2.0, netstandard2.1, net10.0, net11.0 |

Each of the other packages brings Core with it. .NET 8 and .NET 9 use the netstandard2.1 build; MSSqlClient needs .NET 10 or later on modern .NET.

[Documentation](https://open-net-libraries.github.io/Open.Database.Extensions/) · [Getting started](https://open-net-libraries.github.io/Open.Database.Extensions/articles/getting-started.html) · [Coming from Dapper](https://open-net-libraries.github.io/Open.Database.Extensions/articles/coming-from-dapper.html) · [Performance](https://open-net-libraries.github.io/Open.Database.Extensions/articles/performance.html) · [API reference](https://open-net-libraries.github.io/Open.Database.Extensions/api/index.html) · [Source and issues](https://github.com/Open-NET-Libraries/Open.Database.Extensions) · MIT license
