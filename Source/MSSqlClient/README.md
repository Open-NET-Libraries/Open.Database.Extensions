# Open.Database.Extensions.MSSqlClient

[![Open.Database.Extensions.MSSqlClient: You write the SQL. ODX writes the other twenty lines.](https://raw.githubusercontent.com/Open-NET-Libraries/Open.Database.Extensions/master/docsite/images/hero-mssqlclient.svg)](https://open-net-libraries.github.io/Open.Database.Extensions/)

SQL Server for Open.Database.Extensions: `SqlConnectionFactory`, stored procedures whose parameters are named from your arguments, and output parameters read into a model, on `Microsoft.Data.SqlClient`. It brings [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/) and the provider with it, so it is the only package to install.

```sh
dotnet add package Open.Database.Extensions.MSSqlClient
```

```cs
using Open.Database.Extensions;

public record Post(int Id, string Title);

public class PostQueries(SqlConnectionFactory connectionFactory)
{
    // Declared once. The procedure declares @author and @title_contains.
    static readonly MappedDbQuery<Post> Search
        = DbQuery.Procedure("[dbo].[SearchPosts]")
            .Map<Post>();

    public ValueTask<Post[]> SearchAsync(
        int author,
        string titleContains,
        CancellationToken cancellationToken)
        => Search.Using(connectionFactory)
            .AddParam(author) // name and type inferred from the variable
            .AddParam(titleContains) // finds @title_contains
            .ToArrayAsync(cancellationToken);
}
```

Create the factory once per application, for example `new SqlConnectionFactory(@"Server=(localdb)\MSSQLLocalDB;Database=Blog;Integrated Security=true")`.

Or build the call where you need it, and send a whole object:

```cs
var search = new { Author = 42, TitleContains = "ode" };

Post[] posts = await connectionFactory
    .StoredProcedure("[dbo].[SearchPosts]")
    .AddParams(search) // the members the procedure declares
    .Map<Post>()
    .ToArrayAsync(cancellationToken);
```

`AddParam(value)` matches the argument's name to the procedure's real parameters, ignoring case, underscores and a common prefix such as `p_`. A name that matches nothing throws and lists what the procedure declares. See [Name a parameter from its argument](https://open-net-libraries.github.io/Open.Database.Extensions/articles/expressive-commands.html#name-a-parameter-from-its-argument).

## Output parameters and return codes

```cs
// ReturnValue reads the RETURN code; every other member is an output parameter.
public record AddPostResult(int Id, DateTime CreatedUtc, int ReturnValue);

public class PostCommands(SqlConnectionFactory connectionFactory)
{
    // Declared once. The model is checked here, not on the first call.
    static readonly OutputDbNonQuery<AddPostResult> AddPost
        = DbNonQuery.Procedure("[dbo].[AddPost]")
            .Output<AddPostResult>();

    public ValueTask<AddPostResult> AddAsync(
        string title,
        CancellationToken cancellationToken)
        => AddPost.Using(connectionFactory)
            .AddParam(title) // name and type inferred from the variable
            .ExecuteOutputAsync(cancellationToken);
}
```

To read rows and outputs from one call, capture them with `CaptureOutput(out DbCapture<int> total)`, and await `total` after the terminal. See [Output parameters](https://open-net-libraries.github.io/Open.Database.Extensions/articles/expressive-commands.html#output-parameters).

## Good to know

- **Give a procedure its schema** (`[dbo].[SearchPosts]`): its parameter names are then read once per server and database. A name without one is kept per connection factory, so keep one factory for the application.
- **`AddParams(source)` sends every member the procedure declares.** Pass an object you trust, and add a value only the server should decide with `AddParam("name", value)`.

## The packages

| Package | What it adds | Targets |
|---|---|---|
| [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/) | Expressive commands, `DbQuery` and `Map<T>()`, for any ADO.NET provider. Start here. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| [Open.Database.Extensions](https://www.nuget.org/packages/Open.Database.Extensions/) | Installs Core and nothing else: the same library under the shorter name. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| **Open.Database.Extensions.MSSqlClient** (this package) | `SqlConnectionFactory` and SQL Server on `Microsoft.Data.SqlClient`. | net472, net10.0, net11.0 |
| [Open.Database.Extensions.Channel](https://www.nuget.org/packages/Open.Database.Extensions.Channel/) | Rows into `System.Threading.Channels`. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| [Open.Database.Extensions.Dataflow](https://www.nuget.org/packages/Open.Database.Extensions.Dataflow/) | Rows into TPL Dataflow blocks. | netstandard2.0, netstandard2.1, net10.0, net11.0 |

Each of the other packages brings Core with it. .NET 8 and .NET 9 use the netstandard2.1 build; MSSqlClient needs .NET 10 or later on modern .NET.

[Documentation](https://open-net-libraries.github.io/Open.Database.Extensions/) · [API reference](https://open-net-libraries.github.io/Open.Database.Extensions/api/index.html) · [Source and issues](https://github.com/Open-NET-Libraries/Open.Database.Extensions) · MIT license
