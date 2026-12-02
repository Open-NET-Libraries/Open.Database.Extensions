# Open.Database.Extensions.Core

[![Open.Database.Extensions.Core: You write the SQL. ODX writes the other twenty lines.](https://raw.githubusercontent.com/Open-NET-Libraries/Open.Database.Extensions/master/docsite/images/hero-core.svg)](https://open-net-libraries.github.io/Open.Database.Extensions/)

Core is the foundation of Open.Database.Extensions: ADO.NET extension methods with best-practice defaults, expressive commands that open, run and dispose their own connection, and `Map<T>()` to turn rows into objects. It has no database dependency of its own. **Use it for any ADO.NET database;** most applications need only this package.

```sh
dotnet add package Open.Database.Extensions.Core --prerelease
dotnet add package Microsoft.Data.Sqlite   # your provider; SQLite is used below
```

```cs
using Microsoft.Data.Sqlite;
using Open.Database.Extensions;

public record Post(int Id, string Title);

// connectionString is yours, for example "Data Source=blog.db"; the query assumes a posts table (id, author, title, ...).
// Create the factory once per application. Use your provider's connection type.
var connectionFactory = new DbConnectionFactory<SqliteConnection>(() => new SqliteConnection(connectionString));
```

A query an application runs again and again is declared once, in your data-access class, and bound where it runs:

```cs
using System.Data.Common;

public class PostQueries(IDbConnectionFactory<DbConnection> connectionFactory)
{
    // Declared once: immutable, with no connection.
    static readonly MappedDbQuery<Post> ByAuthor
        = DbQuery.Text("select * from posts where author = @author order by id")
            .Map<Post>();

    // The call opens a connection when the terminal runs and disposes it afterwards.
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
    .ToArrayAsync();
```

`AddParam(author)` names the parameter `author` after the variable; `AddParam("author", 42)` names it yourself. Already have a connection? Start from it instead: `connection.Command("...")`. You own the connection; the command opens it only if it is closed and closes only what it opened.

## Generated row readers

This package carries a source generator. With C# 12 or later and the .NET 9.0.300 SDK or Visual Studio 17.14, or newer, a plain `Map<T>()` on a command, a reader or a `DbQuery` gets its row reader written at build time, with nothing to add. A generated reader reads each member with the provider's getter for its type, without the runtime map's conversions, and a model that declares every column's ordinal is read by position, unchecked. To switch it off, set `<OdxGenerateMaps>false</OdxGenerateMaps>` in the project. See [Generated readers](https://open-net-libraries.github.io/Open.Database.Extensions/articles/mapping.html#generated-readers).

## Where to go next

- [Getting started](https://open-net-libraries.github.io/Open.Database.Extensions/articles/getting-started.html)
- [Expressive commands](https://open-net-libraries.github.io/Open.Database.Extensions/articles/expressive-commands.html): parameters, stored procedures, timeouts, terminals
- [Mapping rows to objects](https://open-net-libraries.github.io/Open.Database.Extensions/articles/mapping.html): the matching rules, `RowMap<T>`, NULL handling
- [Coming from Dapper](https://open-net-libraries.github.io/Open.Database.Extensions/articles/coming-from-dapper.html): the same jobs side by side
- [Performance](https://open-net-libraries.github.io/Open.Database.Extensions/articles/performance.html)

## Trimming and native AOT

Open.Database.Extensions is not marked trimmable, and native AOT is not supported in 11.0. `Map<T>()` and `AddParams(...)` read your types and the provider's data reader type by reflection, and build row readers as expression trees. Under native AOT, .NET interprets these expression trees instead of compiling them, so every row the runtime map reads is slower.

If you publish with `PublishTrimmed=true`, keep what ODX reads: the public constructors, properties and fields of every type you pass to `Map<T>()` and of every object you pass to `AddParams`, and the public methods of the provider's data reader type. A model type that is not kept fails at the first query with `'Post' cannot be mapped: it has no public constructor.` A reader type that is not kept fails with `Value cannot be null. (Parameter 'method')`.

This keeps all three. Call `TrimRoots.Keep()` once at startup. `Post` and `Args` stand for your own model type and your own `AddParams` object type:

```cs
using System.Diagnostics.CodeAnalysis;
using Microsoft.Data.Sqlite;
using static System.Diagnostics.CodeAnalysis.DynamicallyAccessedMemberTypes;

static class TrimRoots
{
    [DynamicDependency(
        PublicConstructors | PublicProperties | PublicFields,
        typeof(Post))]
    [DynamicDependency(
        PublicConstructors | PublicProperties | PublicFields,
        typeof(Args))]
    [DynamicDependency(PublicMethods, typeof(SqliteDataReader))]
    public static void Keep() { }
}
```

It was measured with a trimmed, self-contained publish on .NET 10 (win-x64) and `Microsoft.Data.Sqlite` 10.0.14, whose reader type is `SqliteDataReader`. Other providers and .NET 11 were not run.

With these roots the trimmer reports a few IL2111 warnings; they are expected and the publish works.

## The packages

| Package | What it adds | Targets |
|---|---|---|
| **Open.Database.Extensions.Core** (this package) | The foundation, expressive commands and `Map<T>()`. Provider-agnostic: start here. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| [Open.Database.Extensions.MSSqlClient](https://www.nuget.org/packages/Open.Database.Extensions.MSSqlClient/) | `SqlConnectionFactory` and stored procedures on `Microsoft.Data.SqlClient`. | net472, net10.0, net11.0 |
| [Open.Database.Extensions.Channel](https://www.nuget.org/packages/Open.Database.Extensions.Channel/) | Rows into `System.Threading.Channels`. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| [Open.Database.Extensions.Dataflow](https://www.nuget.org/packages/Open.Database.Extensions.Dataflow/) | Rows into TPL Dataflow blocks. | netstandard2.0, netstandard2.1, net10.0, net11.0 |

Every other package depends on Core, so installing one brings Core with it.

[Documentation](https://open-net-libraries.github.io/Open.Database.Extensions/) · [API reference](https://open-net-libraries.github.io/Open.Database.Extensions/api/index.html) · [Source and issues](https://github.com/Open-NET-Libraries/Open.Database.Extensions) · MIT license
