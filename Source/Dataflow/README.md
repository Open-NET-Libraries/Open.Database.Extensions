# Open.Database.Extensions.Dataflow

[![Open.Database.Extensions.Dataflow: You write the SQL. ODX writes the other twenty lines.](https://raw.githubusercontent.com/Open-NET-Libraries/Open.Database.Extensions/master/docsite/images/hero-dataflow.svg)](https://open-net-libraries.github.io/Open.Database.Extensions/)

Rows from a mapped query into a TPL Dataflow pipeline you build. `ToTargetBlock` sends the rows to a block you own, so its scheduler and priorities stay yours; `AsSourceBlock` makes a block for you. The connection is closed when the read ends. This package depends only on [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/) and `System.Threading.Tasks.Dataflow`.

```sh
dotnet add package Open.Database.Extensions.Dataflow --prerelease
```

```cs
using System.Data.Common;
using System.Threading.Tasks.Dataflow;
using Open.Database.Extensions;

public record Post(int Id, string Title);

// connectionFactory is a DbConnectionFactory<TConnection>, created once per application (see the Core package page, which also names the provider to install).
public class PostPipeline(IDbConnectionFactory<DbConnection> connectionFactory)
{
    // Declared once: immutable, with no connection.
    static readonly MappedDbQuery<Post> Latest
        = DbQuery.Text("select * from posts order by id").Map<Post>();

    // complete: true completes the block after the last row, or faults it with the exception that ended the pass, a cancel included.
    public ValueTask<long> SendLatestAsync(ITargetBlock<Post> block)
        => Latest.Using(connectionFactory)
            .ToTargetBlock(block, complete: true);
}
```

Then, where you need the rows:

```cs
var block = new BufferBlock<Post>();
long count = await new PostPipeline(connectionFactory).SendLatestAsync(block);

// The block completes once every row has been received.
var received = new List<Post>();
while (await block.OutputAvailableAsync())
    received.Add(await block.ReceiveAsync());
```

Or, simply expressive, with nothing to declare:

```cs
long count = await connectionFactory
    .Command("select * from posts order by id")
    .Map<Post>()
    .ToTargetBlock(block, complete: true);
```

Each row is sent with `SendAsync`, so a bounded block that is full makes the pass wait. See [Channels and Dataflow](https://open-net-libraries.github.io/Open.Database.Extensions/articles/channels-and-dataflow.html).

## The packages

| Package | What it adds | Targets |
|---|---|---|
| [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/) | The foundation, expressive commands and `Map<T>()`. Provider-agnostic: start here. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| [Open.Database.Extensions.MSSqlClient](https://www.nuget.org/packages/Open.Database.Extensions.MSSqlClient/) | `SqlConnectionFactory` and stored procedures on `Microsoft.Data.SqlClient`. | net472, net10.0, net11.0 |
| [Open.Database.Extensions.Channel](https://www.nuget.org/packages/Open.Database.Extensions.Channel/) | Rows into `System.Threading.Channels`. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| **Open.Database.Extensions.Dataflow** (this package) | Rows into TPL Dataflow blocks. | netstandard2.0, netstandard2.1, net10.0, net11.0 |

[Documentation](https://open-net-libraries.github.io/Open.Database.Extensions/) · [API reference](https://open-net-libraries.github.io/Open.Database.Extensions/api/index.html) · [Source and issues](https://github.com/Open-NET-Libraries/Open.Database.Extensions) · MIT license
