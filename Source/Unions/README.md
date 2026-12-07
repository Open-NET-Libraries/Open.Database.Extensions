# Open.Database.Extensions.Unions

**Preview.** This package is a preview (`11.0.1-preview.1`) and needs .NET 11.

A call made after `.Try()` returns a `DbResult<T>` instead of a value: the value, `None` (the call found no row), or the exception that was thrown. It is a C# union, so a `switch` has one arm for each case and the compiler says when one is missing. A call without `.Try()` behaves as before.

```sh
dotnet add package Open.Database.Extensions.Unions --prerelease
```

```cs
app.MapGet("/posts/{id:int}",
    async Task<Results<Ok<Post>, NotFound, ProblemHttpResult>> (int id, PostCommands posts, ILogger<PostCommands> log, CancellationToken ct)
        => await posts.ById(id)
            .Try().SingleAsync(ct)
            .OnFailure(log, static (log, ex) => log.LogError(ex, "The post could not be read.")) switch
            {
                Post post => TypedResults.Ok(post),
                None => TypedResults.NotFound(),
                Exception => TypedResults.Problem("The post could not be read. Try again.", statusCode: 500),
            });
```

`posts.ById(id)` is a mapped query bound to a connection factory, as in [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/). `OnFailure` logs the exception where you say and passes the result on.

Two rules:

- **What returns a `DbResult` does not throw; what returns a plain value can.** `OrDefault`, `Or`, `OrThrow` and the two-handler `Match` return a plain value, and throw a failure again with its original stack. A null argument is thrown at the call.
- **Cancellation always throws.** A call whose own token is canceled throws `OperationCanceledException`; it is never a case of the result.

Brings [Open.Database.Extensions.Core](https://www.nuget.org/packages/Open.Database.Extensions.Core/) with it, at the exact version this package was built with; install your ADO.NET provider beside it. The article covers the terminals, the operators (`Then`, `OnlyIf`, `OrElse`, `Catch` and more), found NULL against no row, and the type rule.

[Documentation: Unions](https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html) · [API reference](https://open-net-libraries.github.io/Open.Database.Extensions/api/index.html) · [Source and issues](https://github.com/Open-NET-Libraries/Open.Database.Extensions) · MIT license
