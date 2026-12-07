# Unions

A call that ends in a terminal after `.Try()` returns a `DbResult<T>` instead of a value: the value, `None` (the call found no row), or the `Exception` that was thrown. It is a C# union of exactly three cases, so a `switch` with an arm for each is complete and the compiler says when one is missing.

> [!NOTE]
> `Open.Database.Extensions.Unions` needs .NET 11. It adds nothing to the other packages: a call without `.Try()` behaves as before.

```sh
dotnet add package Open.Database.Extensions.Unions
```

The package brings Core with it, at the exact version it was built with, because it reads Core internals that are not a stable contract. Its namespace is `Open.Database.Extensions`: adding the package is all it takes.

One arm for each case, and nothing is thrown for a post that is not there or a read that failed:

[!code-csharp[](../samples/UnionsEndpoints.cs#unions_post_switch)]

A chain across queries stays one result. `Then` runs on the value, and `OrDefault()` ends the chain:

[!code-csharp[](../samples/UnionsPipelines.cs#unions_byline_try)]

## The shape

Today, a post that is not there is a `null`, and a failure is a `catch`:

[!code-csharp[](../samples/UnionsEndpoints.cs#unions_post_today)]

After `.Try()` the three outcomes are three arms, and the compiler asks for each one. `OnFailure` logs the failure where you say and passes the result on:

[!code-csharp[](../samples/UnionsEndpoints.cs#unions_post_try)]

| Case | `switch` arm | Members |
|---|---|---|
| The value | `Post post` | `IsSuccess`, `TryGetValue(out Post? post)` |
| No row | `None` | `IsNone`, `TryGetValue(out None none)` |
| An exception was thrown | `Exception` or a subtype of it | `IsFailure`, `Error`, `TryGetValue(out Exception? error)` |

The shape is fixed: a fourth case would break every exhaustive `switch`. Write the type in `TryGetValue(out Post? post)`: `out var` does not bind to the three overloads. `Value` and `HasValue` exist for the compiler's union support: `Value` is typed `object` and boxes a value type, so use a `switch`, `Match` or `TryGetValue`.

A `default(DbResult<T>)` is a failure ("never assigned"), never `None`. It counts as a failure everywhere: `IsFailure` is `true`, `Error` gives a new exception each time it is read, and `Catch` does not recover it.

After `.Try()`, what the database or the mapping throws becomes a case; a mistake in the call and cancellation still throw. A null argument, a call Core refuses and the [type rule](#the-type-rule) throw at the call, and [cancellation](#cancellation) always throws.

## Terminals

`.Try()` goes on a mapped query (`Map<T>()`, with or without `Skip` and `Take`), a mapped command or table, a bound scalar, non-query or output call, and an expressive command. The terminal that follows takes the same cancellation token as before, and gives a result:

| Terminal | Value | `None` | Failure |
|---|---|---|---|
| `FirstAsync`, `SingleAsync` | the row | no row | anything thrown; more than one row for `SingleAsync` |
| `ToListAsync`, `ToArrayAsync`, `ToImmutableArrayAsync`, `ToHashSetAsync`, `ToDictionaryAsync` | the collection, possibly empty | never | anything thrown |
| `AnyAsync`, `CountAsync` | `bool`, `int` | never | anything thrown |
| `ExecuteScalarAsync` | the value; a NULL into a nullable `T` is the value case holding `null` | no row | anything thrown; a NULL into a non-nullable `T` |
| `ExecuteNonQueryAsync`, `ExecuteReturnAsync<T>`, `ExecuteOutputAsync` | rows affected, the return code, the outputs | never | anything thrown (a call Core refuses throws at the call) |

A `switch` still has a `None` arm where `None` cannot happen. Throw an `UnreachableException` in it, or end with `Match` or `OrThrow`, which have no such arm.

## Operators

Operators run on a `DbResult<T>` and on the `ValueTask<DbResult<T>>` a terminal returns, so a chain awaits once, at the end. Await a result task once: a second `await` is an error (analyzer CA2012 flags it), and what it does is not defined: it can throw `InvalidOperationException`, or it can appear to work. Those that keep the shape return a `DbResult`:

| Operator | Runs on | Gives |
|---|---|---|
| `Then(map)` | the value | `map(value)`; `None` and a failure pass on |
| `Then(next)` | the value | the `DbResult` that `next` returns, or the one a query inside it returns: never nested |
| `OnlyIf(test)` | the value | the value, or `None` when the test is `false` |
| `ThenDo(action)` | the value (a found NULL gives `null`) | the same result |
| `OnFailure(action)` | a failure | the same result |
| `OrElse(next)` | `None` only | what `next` returns: a second query, a value or `None` |
| `Catch(recover)`, `Catch((DbException ex) => ...)` | a failure, or one of that exception type | a value |
| `Select(map)`, `Where(test)` | each item of a `List<T>` or `T[]` | the same kind of collection |

A delegate that throws becomes the failure case. `ThenDo` and `OnFailure` have an overload that passes a state, so a logging call is a static lambda and allocates nothing; a lambda that captures its logger allocates at every call.

`Then` covers a transform and a result-returning step, by what the delegate returns. Do not write its type arguments: `Then<int, DbResult<int>>(...)` would ask for a result inside a result, which is refused. A conditional that returns two cases of a union needs a lambda return type or a cast.

The operators that return a plain value end a chain:

| Operator | `None` | Failure |
|---|---|---|
| `OrDefault()` | `default(T)`: `0` for an `int` | thrown |
| `Or(value)`, `Or(factory)` | the fallback | thrown |
| `OrThrow()` | throws `InvalidOperationException` | thrown |
| `Match(value, none)` | the `none` handler | thrown |
| `Match(value, none, failure)` | the `none` handler | the `failure` handler; nothing is thrown |

A failure is thrown again with its original stack. `Or(null)` does not compile for a reference type (error CS0121): use `OrDefault()`.

`OrElse` runs a second query only when the first found nothing, and passes a failure on without running it:

[!code-csharp[](../samples/UnionsPipelines.cs#unions_slug_try)]

### The laws

`Then` follows the laws a reader of other libraries expects. Right identity (a `Then` whose delegate returns its value changes nothing), associativity (two steps in a row give what one combined step gives) and the transform laws hold in every tested case. Left identity (`Then(f)` on a value gives what `f` gives) holds for a delegate that returns; a delegate that throws becomes a failure where a direct call would throw. Two things are outside the laws: the result types the package refuses, and an `OnFailure` chained after an `OnFailure` whose action threw (see [Failures and logging](#failures-and-logging)).

### Coming from another library

| In other libraries | Here |
|---|---|
| `Map`, `Bind` | `Then` |
| `Tap` | `ThenDo` |
| `Ensure` | `OnlyIf`, which gives no row, not an error; for an error, return the exception from `Then` |
| Recover | `Catch` for a failure, `OrElse` for no row |
| `GetValueOrDefault`, `GetValueOrThrow` | `OrDefault`, `OrThrow` |
| A factory for a result | None is needed: `DbResult<Post> result = post;` |

## Asynchronous delegates

A plain `DbResult<T>` with a delegate that returns a `ValueTask` gives a result task: await it.

In a synchronous `ThenDo` or `OnFailure`, a lambda that returns a `Task` without awaiting it is not awaited. Nothing waits for it, and an exception in it shows only as an unobserved-task event.

`Match` has no asynchronous form. Do the asynchronous work before it, or switch and await the arm.

The guards see a task only where it is the delegate's own return type. A task inside another type, a user's union included, is not detected and is not awaited.

## A found NULL against no row

A scalar whose column allows NULL has three answers that a plain call collapses into one `null`: a value, a NULL, and no row.

[!code-csharp[](../samples/UnionsLists.cs#unions_comments_today)]

After `.Try()` they are three different results. A found NULL is the value case holding `null`, and `None` is no row:

[!code-csharp[](../samples/UnionsLists.cs#unions_comments_try)]

For a nullable `T`, test `IsSuccess`: `TryGetValue(out T)` is `false` for a found NULL, while `Error` is `null` as well. A `switch` reaches the NULL in its `null` arm, and leaving that arm out is warning CS8655. `OrDefault()` on an `int` result gives `0` for no row.

A reference-type column that can be NULL: declare `T` nullable, or add a `null` arm. Declared non-nullable and switched with three arms, a found NULL reaches no arm, and the `switch` throws `SwitchExpressionException`. To build such a result by hand, cast the `null`: `new DbResult<string?>((string?)null)`. A bare `null` is ambiguous.

## Cancellation

The terminal throws when its own token (the one passed to it) is canceled. A token canceled before the call throws at the call, before anything runs. A token canceled while the call runs throws when the call fails. A cancellation that arrives after the read has finished is not seen: the call returns what it found. The token's cancellation is never a case, so a `switch` has three arms and no fourth for cancellation.

- When the call is canceled while it runs, what is thrown is the `OperationCanceledException` the call raised. Any other exception raised at the same moment (a provider's own cancel error) is wrapped in an `OperationCanceledException` that keeps it as the inner exception, so a `catch (DbException)` around the call does not see it.
- An `OperationCanceledException` while the token is not canceled (a provider timeout, for example) is an ordinary failure, and `Catch` catches it.
- A timeout made with a token is a cancellation and throws; a provider's command timeout is a failure.
- An operator turns what its delegate throws into the failure case, except an `OperationCanceledException` whose own token is canceled: that one is thrown again. So a terminal run inside `Then` or `OrElse` throws its cancellation through the whole chain. The rule goes by the exception's own token, so any canceled `OperationCanceledException` passes through, not only a terminal's.
- An operator throws the cancellation at the call when its task has already completed successfully; otherwise (a task still running, or one that completed with a failure) the returned task carries it. Either way the `await` throws it.
- When the terminal's token is canceled, nothing reaches `OnFailure`, not even a failure of the same call: a failure other than the cancellation itself is the cancellation's `InnerException`. Code that treats every `OperationCanceledException` as a plain cancel discards it.

## Failures and logging

What a delegate throws becomes the failure of the result, in every operator. In `OnFailure` the exception it throws replaces the failure being handled, and each `OnFailure` runs for the failure that reaches it, so a later one receives what an earlier one threw. An action that can throw and must not hide the original failure handles its own exceptions.

A failure that coincides with a cancellation of the terminal's token is thrown as the cancellation, so nothing reaches `OnFailure` (see [Cancellation](#cancellation)).

A `switch` that only answers 500 in its `Exception` arm hides the exception. Keep it with one of three:

- **Log it, then switch.** `OnFailure(log, static (log, ex) => ...)`, as in the example above, logs where you say and passes the result on. The package never sees `ILogger`: the lambda is yours. A delegate that throws takes the place of the failure, so keep it to the log call.
- **Log in the arm.** `Exception ex => ...` has the exception in hand.
- **Let it through.** `OrThrow()` and the two-handler `Match` throw the failure again, for the application's exception handler to answer.

`Catch` that returns a fallback without logging hides a bug in an earlier delegate as well as a database failure. Log before it:

[!code-csharp[](../samples/UnionsLists.cs#unions_titles_try)]

An `Exception` arm can have arms for subtypes before it, most specific first. A conflict is expected and is not an error to log; the unexpected failure is:

[!code-csharp[](../samples/UnionsEndpoints.cs#unions_add_try)]

The conflict arm matches SQLite's constraint code. `DbException.SqlState` is `null` there; a provider that sets it (PostgreSQL, for example) can match on it instead.

### Returning a result by mistake

A `DbResult` is not data: writing or reading one as JSON throws `NotSupportedException` ("Switch on it, or collapse it (OrDefault, Or, OrThrow, Match), before returning it."). An endpoint that returns one by mistake answers 500, never a truncated 200. On Kestrel the samples measure a 500 in both environments, with the exception logged as an error: in Development the body is the developer exception page, and in Production it is empty.

## Your own union as the result

A result can hold a union of your own, such as `public readonly union PostState(Published, Draft);`. Read it with `Map<T>(selector)`, which makes the selector's two cases one `PostState` per row. Switch on the result with the flat form `PostState and Published post`, one arm for each case, and the `switch` is complete with no warning:

[!code-csharp[](../samples/UnionsOwnUnion.cs#unions_own_union)]

Three shapes do not compile, and the fix is one line each:

- `Published post` as a direct arm on the result is error CS8121: use `PostState and Published post`, or nest a second `switch` inside the `PostState` arm.
- A conditional with two cases in `Then` (`post.IsPublished ? new Published(...) : new Draft(...)`) is error CS0411: give the lambda a return type, `Then(PostState (post) => ...)`, or cast one case.
- `OrElse(() => new Draft(0))` is error CS0029: cast the case, `OrElse(() => (PostState)new Draft(0))`. `Catch` takes a case without a cast.

A task inside a union is not detected and is not awaited, as for any other type.

## The type rule

`T` must not be `object`, `None` or an exception type: a result could not tell those from its other cases. `.Try()` and `Then` throw `NotSupportedException` for them, with the fix in the message. Because the check sits at `.Try()`, a `MappedQuery<object>` is refused even when only `ToListAsync` follows. A result made by hand (`new DbResult<object>(...)`) is not checked.

## What it costs

A read that completes without waiting costs exactly what Core's call costs. The allocation tests (a synthetic and a stub provider, not SQL Server) measure the same bytes for every terminal as for the Core call that does the same work (for `FirstAsync` and `SingleAsync`, both Core's `...OrDefaultAsync` and its `FirstAsync` or `SingleAsync`). A read that suspends costs more than Core's call. The package's own allocation test reports that case and asserts nothing about it, so no figure is quoted here. Timing was not measured.

`.Try()`, a `switch` on the result, and the operators with static lambdas allocate nothing. A lambda that captures allocates its closure at every call, on the success path too (80 B measured for a capturing `Then`). Reading the `Value` member directly boxes a value type: use a `switch`.

## What is possible

Each scenario is a compiled sample, written today and with `.Try()`, and checked by the samples' run:

| Scenario | Sample | Gain |
|---|---|---|
| One post or 404, minimal API | [UnionsEndpoints.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsEndpoints.cs) | The 404, a failure arm the compiler checks, and `OnFailure` keeps the log out of the arm |
| The same in an MVC action | [UnionsMvc.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsMvc.cs) | The same |
| A background job | [UnionsJobs.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsJobs.cs) | `OnFailure`, `ThenDo` and `Catch` |
| A pipeline across queries, a second query on `None` | [UnionsPipelines.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsPipelines.cs) | The strongest case; `OrElse` is longer than `??=` and keeps the three-case shape |
| List processing, a scalar that can be NULL or have no row | [UnionsLists.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsLists.cs) | Per-item operators; more lines for the scalar, and the only form that tells NULL from no row |
| A write, a conflict | [UnionsEndpoints.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsEndpoints.cs) | `OnlyIf` for the 404; arms for subtypes |
| An output parameter (SQL Server) | [UnionsOutput.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsOutput.cs) | Little: there is no "not found" to tell apart, so a plain `try` is as clear. Compiled, not run |
| A result that holds your own union | [UnionsOwnUnion.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsOwnUnion.cs) | One flat `switch` over the union's cases beside `None` and `Exception`. Compiled, not run |

Without `.Try()`, returning `posts.ById(id).SingleOrDefaultAsync(ct)` from an endpoint is the shortest of all, and answers 200 with a `null` body where a 404 belongs.

## Not in this version

- Streams, pooled buffers and pooled streams, synchronous terminals, and the untyped `ExecuteScalarAsync()` have no `.Try()` form. `.Try()` is not on `ExpressiveSqlCommand` of the SQL Server package; a declared query covers it.
- `Select` and `Where` per item exist for `List<T>` and `T[]` only; use `Then` on the others.
- No web helpers: an endpoint or an action writes the plain `switch` above. A separate web library may come later; it is not part of this package.
- No analyzer yet for a discarded result or for the type rule.
