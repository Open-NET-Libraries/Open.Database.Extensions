# Open.Database.Extensions.Dataflow

[![Open.Database.Extensions.Dataflow: You write the SQL. ODX writes the other twenty lines.](https://raw.githubusercontent.com/Open-NET-Libraries/Open.Database.Extensions/master/docsite/images/hero-dataflow.svg)](https://open-net-libraries.github.io/Open.Database.Extensions/)

Send a query's rows into a TPL Dataflow pipeline you build. The blocks, their schedulers and their priorities stay yours; the query is read at the provider's pace, and the connection is closed when the read ends.

```sh
dotnet add package Open.Database.Extensions.Dataflow
```

```cs
using System.Data.Common;
using System.Threading.Tasks.Dataflow;
using Open.Database.Extensions;

public record Post(int Id, string Title);

public class PostPipeline(IDbConnectionFactory<DbConnection> connectionFactory)
{
    // Declared once: immutable, with no connection.
    static readonly MappedDbQuery<Post> Latest
        = DbQuery.Text("select id, title from posts order by id")
            .Map<Post>();

    // complete: true completes the block after the last row,
    // or faults it with the exception that ended the read.
    public ValueTask<long> SendLatestAsync(
        ITargetBlock<Post> block,
        CancellationToken cancellationToken)
        => Latest.Using(connectionFactory)
            .ToTargetBlock(block, complete: true, cancellationToken);
}
```

Then, with a pipeline of your own:

```cs
var format = new TransformBlock<Post, string>(
    static post => $"#{post.Id} {post.Title}",
    new ExecutionDataflowBlockOptions { BoundedCapacity = 100 });

var sink = new ActionBlock<string>(static text => Console.WriteLine(text));
format.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

// The count is the rows the block accepted.
long sent = await postPipeline.SendLatestAsync(format, cancellationToken);
```

Or build the call where you need it:

```cs
long sent = await connectionFactory
    .Command("select id, title from posts order by id")
    .Map<Post>()
    .ToTargetBlock(format, complete: true, cancellationToken);
```

## Which one

- `ToTargetBlock(block)` sends the rows to a block you own and leaves it open, so several queries can send to it; the returned count is the rows the block accepted.
- `AsSourceBlock()` makes the block for you (an unbounded `BufferBlock<T>`, or one from the `DataflowBlockOptions` you pass) and starts reading at the call.
- `ToTargetBlockHoldingConnection(..., stallTimeout)` pulls the rows one at a time, so a full block limits memory. It holds the connection until the last row is read, so a slow block keeps it open: use it only when memory matters more. `stallTimeout` is required.

**Good to know:** each row is sent with `SendAsync`, so a full bounded block makes the pass wait and no row is dropped; the rows wait in memory meanwhile. A block that declines a row for good (completed or faulted) stops the pass without an exception: check the returned count. A block faulted by `complete: true` drops the rows it holds that were not received yet. See [Channels and Dataflow](https://open-net-libraries.github.io/Open.Database.Extensions/articles/channels-and-dataflow.html#dataflow).

Brings [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/) with it; install your ADO.NET provider beside it.

## The packages

| Package | What it adds | Targets |
|---|---|---|
| [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/) | Expressive commands, `DbQuery` and `Map<T>()`, for any ADO.NET provider. Start here. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| [Open.Database.Extensions](https://www.nuget.org/packages/Open.Database.Extensions/) | Installs Core and nothing else: the same library under the shorter name. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| [Open.Database.Extensions.MSSqlClient](https://www.nuget.org/packages/Open.Database.Extensions.MSSqlClient/) | `SqlConnectionFactory` and SQL Server on `Microsoft.Data.SqlClient`. | net472, net10.0, net11.0 |
| [Open.Database.Extensions.Channel](https://www.nuget.org/packages/Open.Database.Extensions.Channel/) | Rows into `System.Threading.Channels`. | netstandard2.0, netstandard2.1, net10.0, net11.0 |
| **Open.Database.Extensions.Dataflow** (this package) | Rows into TPL Dataflow blocks. | netstandard2.0, netstandard2.1, net10.0, net11.0 |

Each of the other packages brings Core with it. .NET 8 and .NET 9 use the netstandard2.1 build; MSSqlClient needs .NET 10 or later on modern .NET.

[Documentation](https://open-net-libraries.github.io/Open.Database.Extensions/) · [API reference](https://open-net-libraries.github.io/Open.Database.Extensions/api/index.html) · [Source and issues](https://github.com/Open-NET-Libraries/Open.Database.Extensions) · MIT license
