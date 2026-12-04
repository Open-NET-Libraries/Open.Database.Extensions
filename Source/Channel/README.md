# Open.Database.Extensions.Channel

[![Open.Database.Extensions.Channel: You write the SQL. ODX writes the other twenty lines.](https://raw.githubusercontent.com/Open-NET-Libraries/Open.Database.Extensions/master/docsite/images/hero-channel.svg)](https://open-net-libraries.github.io/Open.Database.Extensions/)

Read a query's rows into a `System.Threading.Channels` channel that any consumer or pipeline can read. The query fills the channel in the background while your consumer works, and the connection is closed when the last row is read, however slowly the consumer reads.

```sh
dotnet add package Open.Database.Extensions.Channel --prerelease
dotnet add package Open.ChannelExtensions   # optional: Transform, Batch, Join and ReadAll for the rows
```

```cs
using System.Data.Common;
using System.Threading.Channels;
using Open.Database.Extensions;

public record Post(int Id, string Title);

public class PostStreams(IDbConnectionFactory<DbConnection> connectionFactory)
{
    // Declared once: immutable, with no connection.
    static readonly MappedDbQuery<Post> Latest
        = DbQuery.Text("select id, title from posts order by id")
            .Map<Post>();

    // Returns at once: the rows are read in the background,
    // and the channel completes after the last one.
    public ChannelReader<Post> LatestPosts(CancellationToken cancellationToken)
        => Latest.Using(connectionFactory)
            .ToChannelReader(cancellationToken);
}
```

Then, where you need the rows:

```cs
ChannelReader<Post> reader = postStreams.LatestPosts(cancellationToken);

await foreach (Post post in reader.ReadAllAsync(cancellationToken))
{
    // Use the post.
}
```

Or build the call where you need it:

```cs
ChannelReader<Post> reader = connectionFactory
    .Command("select id, title from posts order by id")
    .Map<Post>()
    .ToChannelReader(cancellationToken);
```

## Which one

- `ToChannelReader()` and `ToChannel()` make an unbounded channel and complete it after the last row, or with the exception that ended the read.
- `ToChannel(channel)` writes into a channel you own and leaves it open, so several queries can write to it; the returned count is the rows written, and `complete: true` completes it.
- `ToChannelHoldingConnection(..., stallTimeout)` pulls the rows one at a time, so a full channel limits memory. It holds the connection until the last row is read, so a slow consumer keeps it open: use it only when memory matters more. `stallTimeout` is required; see [Capping memory](https://open-net-libraries.github.io/Open.Database.Extensions/articles/channels-and-dataflow.html#capping-memory).

**Good to know:** the rows the consumer has not read yet wait in memory. For one consumer and a few rows, `ToListAsync` is simpler and costs less. See [Channels and Dataflow](https://open-net-libraries.github.io/Open.Database.Extensions/articles/channels-and-dataflow.html).

Brings [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/) with it; install your ADO.NET provider beside it.

[Documentation](https://open-net-libraries.github.io/Open.Database.Extensions/) · [API reference](https://open-net-libraries.github.io/Open.Database.Extensions/api/index.html) · [Source and issues](https://github.com/Open-NET-Libraries/Open.Database.Extensions) · MIT license
