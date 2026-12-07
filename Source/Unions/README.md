# Open.Database.Extensions.Unions

[![Open.Database.Extensions.Unions: You write the SQL. ODX writes the other twenty lines.](https://raw.githubusercontent.com/Open-NET-Libraries/Open.Database.Extensions/master/docsite/images/hero-unions.svg)](https://open-net-libraries.github.io/Open.Database.Extensions/)

A call made after `.Try()` returns a `DbResult<T>` instead of a value: the value, `None` (the call found no row), or the exception that was thrown. It is a C# union, so a `switch` has one arm for each case and the compiler says when one is missing. It needs .NET 11, and a call without `.Try()` behaves as before.

```sh
dotnet add package Open.Database.Extensions.Unions
```

One arm for each case:

```cs
IResult answer = await posts.ById(id)
    .Try().SingleAsync(ct) switch
    {
        Post post => Results.Ok(post),
        None => Results.NotFound(),
        Exception => Results.Problem(),
    };
```

The `Exception =>` arm binds nothing: write `Exception ex =>` to use the exception.

`posts.ById(id)` is a mapped query bound to a connection factory, as in [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/). A chain across queries stays one result, and `OrDefault()` ends it:

```cs
string? byline = await posts.ById(id)
    .Try().SingleAsync(ct)
    .Then(post => authors.ById(post.AuthorId)
        .Try().SingleAsync(ct)
        .Then(author => $"{post.Title}, by {author.Name}"))
    .OrDefault(); // no row: null; a failure is thrown here
```

The same endpoint as a minimal API, with `OnFailure` logging the exception where you say and passing the result on:

```cs
app.MapGet("/posts/{id:int}", async Task<Results<Ok<Post>, NotFound, ProblemHttpResult>> (
    int id, PostCommands posts, ILogger<PostCommands> log, CancellationToken ct)
    => await posts.ById(id)
        .Try().SingleAsync(ct)
        .OnFailure(log, Log.PostNotRead) switch
        {
            Post post => TypedResults.Ok(post),
            None => TypedResults.NotFound(),
            Exception => TypedResults.Problem("Could not read the post.", statusCode: 500),
        });
```

`Log.PostNotRead` is a static method that takes the logger and the exception. Passing it with `log` captures nothing. Write it with `[LoggerMessage]` or by hand:

```cs
static partial class Log
{
    [LoggerMessage(Level = LogLevel.Error, Message = "The post could not be read.")]
    public static partial void PostNotRead(ILogger log, Exception ex);

    public static void PostNotDeleted(ILogger log, Exception ex)
        => log.LogError(ex, "The post could not be deleted.");
}
```

After `.Try()`, what the database or the mapping throws becomes a case; a mistake in the call and cancellation still throw. A null argument and a call Core refuses throw at the call, and a call whose own token is canceled throws `OperationCanceledException`: cancellation is never a case of the result.

Brings [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/) with it, at the exact version this package was built with; install your ADO.NET provider beside it. The article covers the terminals, the operators (`Then`, `OnlyIf`, `OrElse`, `Catch` and more), found NULL against no row, a union of your own as the result, and the type rule.

[Documentation: Unions](https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html) · [API reference](https://open-net-libraries.github.io/Open.Database.Extensions/api/index.html) · [Source and issues](https://github.com/Open-NET-Libraries/Open.Database.Extensions) · MIT license
