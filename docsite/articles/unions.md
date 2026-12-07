# Unions

A call that ends in a terminal after `.Try()` returns a `DbResult<T>` instead of a value: the value, `None` (the call found no row), or the `Exception` that was thrown. It is a C# union of exactly three cases, so a `switch` with an arm for each is complete and the compiler says when one is missing.

> [!NOTE]
> `Open.Database.Extensions.Unions` needs .NET 11. It adds nothing to the other packages: a call without `.Try()` behaves as before.

```sh
dotnet add package Open.Database.Extensions.Unions
```

The package brings Core with it, at the exact version it was built with, because it reads Core internals that are not a stable contract. Its namespace is `Open.Database.Extensions`: adding the package is all it takes.

<div style="overflow-x: auto; margin: 1rem 0;"><img src="../images/unions-flow.svg" alt="A call after .Try() gives a value, None or an Exception. Then, OnSuccess and OnlyIf act on a value, and Select on a list value; OnNone and OrElse act on None; Catch and OnFailure act on an Exception, and so does OrElse when its function takes it. A switch, or OrDefault, Or, OrThrow or Match, ends the chain." style="display: block; width: 100%; min-width: 600px; height: auto;"></div>

One arm for each case, and nothing is thrown for no row or for a read that failed:

[!code-csharp[](../samples/UnionsEndpoints.cs#unions_post_switch)]

A chain across queries stays one result. `Then` runs on the value, and `OrDefault()` ends the chain:

[!code-csharp[](../samples/UnionsPipelines.cs#unions_byline_try)]

## The shape

Today, no row is a `null`, and a failure is a `catch`:

[!code-csharp[](../samples/UnionsEndpoints.cs#unions_post_today)]

After `.Try()` the three outcomes are three arms, and the compiler asks for each one. `OnFailure` logs the failure where you say and passes the result on:

[!code-csharp[](../samples/UnionsEndpoints.cs#unions_post_try)]

`Log.PostNotRead` is a static method that takes the logger and the exception, and passing it with `log` captures nothing. Each is written once, with `[LoggerMessage]` or by hand. These are the ones the samples call:

[!code-csharp[](../samples/UnionsLog.cs#unions_log)]

| Case | `switch` arm | Members |
|---|---|---|
| The value | `Post post` | `IsSuccess`, `TryGetValue(out Post? post)` |
| No row | `None` | `IsNone`, `TryGetValue(out None none)` |
| An exception was thrown | `Exception` or a subtype of it | `IsFailure`, `Error`, `TryGetValue(out Exception? error)` |

The `Exception =>` arm binds nothing: write `Exception ex =>` to use the exception.

Exactly one of `IsSuccess`, `IsNone` and `IsFailure` is `true`. No row is neither a success nor a failure, so `!IsSuccess` does not mean `IsFailure`.

LanguageExt has a `None` of its own: with `using static LanguageExt.Prelude;` in the file, a `None` arm is error CS0229. Add `using DbNone = Open.Database.Extensions.None;` and write the arm `DbNone =>`.

The shape is fixed: a fourth case would break every exhaustive `switch`. Write the type in `TryGetValue(out Post? post)`: `out var` does not bind to the three overloads. `Value` and `HasValue` exist for the compiler's union support: `Value` is typed `object` and boxes a value type, so use a `switch`, `Match` or `TryGetValue`. After a test of `IsFailure`, the compiler knows that `Error` is not `null`.

Two results are equal when `==`, `!=` or `Equals` say so: the state is the same, the value is equal by its own `Equals`, and a failure is the same exception object. Comparing does not box a value type.

A `default(DbResult<T>)` is a failure ("never assigned"), never `None`. Two of them are equal, because a never-assigned result is compared by state. It counts as a failure everywhere: `IsFailure` is `true`, `Error` gives a new exception each time it is read, and neither `Catch` nor `OrElse(ex => ...)` recovers it. In a `switch` it reaches the `Exception` arm. `OnFailure` still runs for it, `OnNone` and `OrElse` leave it as it is, and `OrDefault`, `OrNull`, `Or` and `OrThrow` throw.

After `.Try()`, what the database or the mapping throws becomes a case; a mistake in the call and cancellation still throw. A null argument, a call Core refuses and the [type rule](#the-type-rule) throw at the call, and [cancellation](#cancellation) always throws.

## Terminals

`.Try()` goes on a mapped query (`Map<T>()`, with or without `Skip` and `Take`), a bound scalar, non-query or output call. The terminal that follows takes the same cancellation token, and gives a result:

| Terminal | Value | `None` | Failure |
|---|---|---|---|
| `FirstAsync`, `SingleAsync` | the row | no row | anything thrown; more than one row for `SingleAsync` |
| `ToListAsync`, `ToArrayAsync`, `ToImmutableArrayAsync`, `ToHashSetAsync`, `ToDictionaryAsync` | the collection, possibly empty | never | anything thrown |
| `AnyAsync`, `CountAsync` | `bool`, `int` | never | anything thrown |
| `ExecuteScalarAsync` | the value; a found NULL of a nullable `T` is the value case holding `null` | no row | anything thrown; a found NULL for a non-nullable `T` |
| `ExecuteNonQueryAsync`, `ExecuteReturnAsync<T>`, `ExecuteOutputAsync` | rows affected, the return code, the outputs | never | anything thrown (a call Core refuses throws at the call) |

A `switch` still has a `None` arm where `None` cannot happen. Throw an `UnreachableException` in it, or end with `Match` or `OrThrow`, which have no such arm.

## Operators

Operators run on a `DbResult<T>` and on the `ValueTask<DbResult<T>>` a terminal returns, so a chain awaits once, at the end. Await a result task once: a second `await` is an error (analyzer CA2012 flags it), and what it does is not defined: it can throw `InvalidOperationException`, or it can appear to work. To use the result twice, await it into a `DbResult<T>` and use that. Those that keep the shape return a `DbResult`:

| Operator | Runs on | Gives |
|---|---|---|
| `Then(map)` | the value | `map(value)`; `None` and a failure pass on |
| `Then(next)` | the value | the `DbResult` that `next` returns, or the one a query inside it returns: never nested |
| `OnlyIf(test)` | the value | the value, or `None` when the test is `false` |
| `OnSuccess(action)` | the value (a found NULL gives `null`) | the same result |
| `OnNone(action)` | `None` | the same result |
| `OnFailure(action)` | a failure | the same result |
| `OrElse(next)` | `None` only | what `next` returns: a second query, a value or `None` |
| `OrElse(ex => ...)` | a failure | what the function returns: a value, `None`, the same exception or another one |
| `Catch(recover)`, `Catch((DbException ex) => ...)` | a failure, or one of that exception type | a value |
| `Select(map)`, `Where(test)` | each item of a `List<T>` or `T[]`, in one pass, as LINQ does | a new list or array |
| `SelectAsync(map)`, `WhereAsync(test)` | each item of a `List<T>` or `T[]`, one at a time, in order; the function returns a `ValueTask` | a result task holding the new list or array |

The names tell them apart: `OnSuccess`, `OnNone` and `OnFailure` look and pass the result on; `OrElse` and `Catch` put another result or value in the place of a case; `OrDefault`, `OrNull`, `Or` and `OrThrow` end the chain. The function says which case `OrElse` acts on: `() => ...` no row, `ex => ...` a failure. `OnNone` runs for any `None` that reaches it, one that `OnlyIf` made too, so its place in the chain matters.

A delegate that throws becomes the failure case. `OnSuccess`, `OnNone`, `OnFailure` and `OrThrow(none)` have an overload that passes a state, so a logging call is a static method or a static lambda and allocates nothing; a lambda that captures its logger allocates at every call.

One side effect for each case, written in the order of the cases (any order compiles):

[!code-csharp[](../samples/UnionsPipelines.cs#unions_side_effects)]

`Select` and `Where` are for a list or array result only. They take what the function returns as it is, as LINQ does: with an `async` lambda, `Select` gives a list of tasks; use `SelectAsync`. Unlike LINQ they are not deferred: they run at once and give a finished list (or array) inside the result, with `None` and a failure passing through, and a function that throws makes the result a failure. `SelectAsync` awaits each item in turn: `Try().ToListAsync(ct).SelectAsync(async post => await LabelAsync(post, ct))` gives a `DbResult<List<string>>` once every item is done. The first item that throws makes the result that failure, and the items after it do not run; an `OperationCanceledException` whose own token is canceled is thrown again, as in every operator (see [Cancellation](#cancellation)). `SelectAsync` and `WhereAsync` take no token: capture it in the lambda. They are on a result and give the finished list; Core's `SelectAsync` on a reader is lazy. Query syntax (`from post in result select ...`) is not supported on a result. On a result that is not a list, `Select` does not apply, and the compiler's message may not say so plainly; use `Then`.

`Then` covers a transform and a result-returning step, by what the delegate returns. Do not write its type arguments: `Then<int, DbResult<int>>(...)` would ask for a result inside a result, which is refused. A conditional that returns two cases of a union needs a lambda return type or a cast.

The operators that return a plain value end a chain:

| Operator | `None` | Failure |
|---|---|---|
| `OrDefault()` | `default(T)`: `0` for an `int` | thrown |
| `OrNull()`, for a value type | `null` | thrown |
| `Or(value)`, `Or(factory)` | the fallback | thrown |
| `OrThrow()` | throws `InvalidOperationException` | thrown |
| `OrThrow(none)`, `OrThrow(state, none)` | throws the exception your function returns; `InvalidOperationException` if it returns `null` | thrown |
| `Match(value, none)` | the `none` handler | thrown |
| `Match(value, none, failure)` | the `none` handler | the `failure` handler; nothing is thrown |

`Match` infers its result type from the handlers. Where the handlers return different types, as `TypedResults.Ok` and `TypedResults.NotFound` do, use a `switch`: it takes its type from what it is assigned or returned to.

A failure is thrown again with its original stack, whatever its type. For no row, `OrThrow()` throws an `InvalidOperationException` that says the query returned no row and names `OrDefault`, `Or` and `Match`. On a value type, `OrDefault()` gives `default` for no row (`0` for an `int`), and `OrNull()` gives `null`. `Or(null)` does not compile for a reference type (error CS0121): use `OrDefault()`.

`OrElse` runs a second query only when the first gave no row, and passes a failure on without running it:

[!code-csharp[](../samples/UnionsPipelines.cs#unions_slug_try)]

`OrElse` with a function that takes the exception acts on a failure instead, here to replace one:

[!code-csharp[](../samples/UnionsPipelines.cs#unions_failure_orelse)]

For an exception of your own on no row:

[!code-csharp[](../samples/UnionsPipelines.cs#unions_orthrow_norow)]

### The laws

`Then` follows the laws a reader of other libraries expects. Right identity (a `Then` whose delegate returns its value changes nothing), associativity (two steps in a row give what one combined step gives) and the transform laws hold in every tested case. Left identity (`Then(f)` on a value gives what `f` gives) holds for a delegate that returns; a delegate that throws becomes a failure where a direct call would throw. Three things are outside the laws: the result types the package refuses, an `OnFailure` chained after an `OnFailure` whose action threw (see [Failures and logging](#failures-and-logging)), and a result task being single-use, so each side of a law awaits its own task.

### Coming from another library

| In other libraries | Here |
|---|---|
| `Map`, `Bind` | `Then`. (Here `Map<T>()` is Core's step that maps a row's columns to a type, before `.Try()`; it does not transform a result.) |
| `Tap` | `OnSuccess` |
| `Ensure` | `OnlyIf`, which gives no row, not an error; for an error, return the exception from `Then` |
| Recover | `Catch` for a value in place of a failure, `OrElse` for no row |
| `MapError`, `Compensate` | `OrElse(ex => ...)` |
| `GetValueOrDefault`, `GetValueOrThrow` | `OrDefault`, `OrThrow` |
| A factory for a result | None is needed: `DbResult<Post> result = post;` |

## Asynchronous delegates

`Then`, `OnSuccess`, `OnNone` and `OnFailure` take a plain function or one that returns a `ValueTask`, under the same name; an `async` lambda is awaited. Per item, `SelectAsync` and `WhereAsync` take a `ValueTask` function and await each item in order, one at a time. On the task of a result, `OrElse` also takes a function that returns a task, to run a second query. Nothing else takes one: `OnlyIf`, `Catch`, `Or(factory)`, `OrElse(ex => ...)`, the function of `OrThrow` and `OrElse` on a plain result take plain functions. To call a method that returns a `Task`, call it inside an `async` lambda and await it.

A name ends in `Async` only where the plain name does a different job: the terminals, and `SelectAsync` and `WhereAsync` beside LINQ's `Select` and `Where`. An operator on the result itself (`Then`, `OnSuccess`, `OnNone`, `OnFailure`) never ends in `Async`: it awaits a `ValueTask` function under its own name.

On a plain `DbResult<T>`, a `OnSuccess`, `OnNone`, `OnFailure` or `Then` with an `async` function returns a `ValueTask` that you must await; a plain function returns a result. Not awaited, the step runs unobserved and its failure is lost.

The package refuses a task where a result's value belongs: both refusals throw `NotSupportedException` at the call, with the fix in the message.

- `Then` refuses a delegate that returns a task, such as `x => LoadAsync(x)`: write `async x => await LoadAsync(x)`, which it awaits, or return a `ValueTask`. For a step that returns nothing, use `OnSuccess`.
- `Match` refuses a handler that returns a task, because it would not await the handler and an exception inside it would be lost. There is no asynchronous `Match`. Await the query first, or `switch` and await the arm.

The guards see a task only where it is the delegate's own return type. A task typed `object`, or inside another type (a user's union included), is not detected and is not awaited. A list of tasks is a value; a single task where a value belongs is a missing `await`. So per-item `Select` is not guarded, while `Then` and `Match` refuse a task as their own result. In a synchronous `OnSuccess`, `OnNone` or `OnFailure`, a function that returns a `Task` without `async`, such as `OnSuccess(post => Task.Delay(1))`, drops the task: nothing waits for it, and an exception in it shows only as an unobserved-task event.

## A found NULL against no row

A scalar whose column allows NULL has three answers that a plain call collapses into one `null`: a value, a found NULL, and no row.

[!code-csharp[](../samples/UnionsLists.cs#unions_comments_today)]

After `.Try()` they are three different results. A found NULL is the value case holding `null`, and `None` is no row:

[!code-csharp[](../samples/UnionsLists.cs#unions_comments_try)]

For a nullable `T`, test `IsSuccess`: `TryGetValue(out T)` is `false` for a found NULL, while `Error` is `null` as well. A `switch` reaches a found NULL in its `null` arm, and leaving that arm out is warning CS8655. `OrDefault()` on an `int` result gives `0` for no row.

A reference-type column that can be NULL: declare `T` nullable, or add a `null` arm.

[!code-csharp[](../samples/UnionsLists.cs#unions_slug_try)]

Declared non-nullable and switched with three arms, a found NULL reaches no arm, and the `switch` throws `SwitchExpressionException`; its message says `a found NULL (a value that is null). Add a null arm, or declare the type nullable.` To build such a result by hand, cast the `null`: `new DbResult<string?>((string?)null)`. A bare `null` is ambiguous. `DbResult<Post> result = post;` with a `post` that is `null` gives a found NULL, not no row and not an exception.

## Cancellation

The terminal throws when its own token (the one passed to it) is canceled. A token canceled before the call throws at the call, before anything runs. A token canceled while the call runs throws when the call fails. A cancellation that arrives after the read has finished is not seen: the call returns what it found. The token's cancellation is never a case, so a `switch` has three arms and no fourth for cancellation.

- When the call is canceled while it runs, what is thrown is the `OperationCanceledException` the call raised. Any other exception raised at the same moment (a provider's own cancel error) is wrapped in an `OperationCanceledException` that keeps it as the inner exception, so a `catch (DbException)` around the call does not see it.
- An `OperationCanceledException` while the token is not canceled (a provider timeout, for example) is an ordinary failure, and `Catch` catches it.
- A timeout made with a token is a cancellation and throws; a provider's command timeout is a failure.
- An operator turns what its delegate throws into the failure case, except an `OperationCanceledException` whose own token is canceled: that one is thrown again. So a terminal run inside `Then` or `OrElse` throws its cancellation through the whole chain. The rule goes by the exception's own token, so any canceled `OperationCanceledException` passes through, not only a terminal's.
- An operator throws the cancellation at the call when its task has already completed successfully; otherwise (a task still running, or one that completed with a failure) the returned task carries it. Either way the `await` throws it.
- When the terminal's token is canceled, nothing reaches `OnFailure`, not even a failure of the same call: a failure other than the cancellation itself is the cancellation's `InnerException`. Code that treats every `OperationCanceledException` as a plain cancel discards it.

## Failures and logging

What a delegate throws becomes the failure of the result, in every operator. In `OnFailure` the exception it throws replaces the failure being handled, and each `OnFailure` runs for the failure that reaches it, so a later one receives what an earlier one threw. An action that can throw and must not hide the original failure handles its own exceptions. To replace a failure on purpose, use `OrElse(ex => ...)` and return the new exception.

A failure that coincides with a cancellation of the terminal's token is thrown as the cancellation, so nothing reaches `OnFailure` (see [Cancellation](#cancellation)).

A `switch` that only answers 500 in its `Exception` arm hides the exception. Keep it with one of three:

- **Log it, then switch.** `OnFailure(log, Log.PostNotRead)`, as in the example above, logs where you say and passes the result on. The package never sees `ILogger`: the method is yours. A delegate that throws takes the place of the failure, so keep it to the log call.
- **Log in the arm.** `Exception ex => ...` has the exception in hand.
- **Let it through.** `OrThrow()` and the two-handler `Match` throw the failure again, for the application's exception handler to answer.

A fallback that is not logged hides a bug in an earlier delegate as well as a database failure. Log before it, whether the fallback is a `switch` arm, as here, or a `Catch`:

[!code-csharp[](../samples/UnionsLists.cs#unions_titles_try)]

A `Catch` whose lambda types its parameter catches that exception type and no other. The result stays a result:

[!code-csharp[](../samples/UnionsJobs.cs#unions_catch_typed)]

An `Exception` arm can have arms for subtypes before it, most specific first. A conflict is expected and is not an error to log; the unexpected failure is:

[!code-csharp[](../samples/UnionsEndpoints.cs#unions_add_try)]

The conflict arm matches SQLite's constraint code. `DbException.SqlState` is `null` there; a provider that sets it (PostgreSQL, for example) can match on it instead.

### Returning a result by mistake

A `DbResult` is not data: writing or reading one as JSON throws `NotSupportedException` ("Switch on it, or collapse it (OrDefault, Or, OrThrow, Match), before returning it."). An endpoint that returns one by mistake answers 500, never a truncated 200. On Kestrel the samples measure a 500 in both environments, with the exception logged as an error: in Development the body is the developer exception page, and in Production it is empty. Only `System.Text.Json` is refused: another serializer is not stopped.

## Your own union as the result

A result can hold a union of your own, such as `public readonly union PostState(Published, Draft);`. Read it with `Map<T>(selector)`, which makes the selector's two cases one `PostState` per row. Switch on the result with the flat form `PostState and Published post`, one arm for each case, and the `switch` is complete with no warning:

[!code-csharp[](../samples/UnionsOwnUnion.cs#unions_own_union)]

Three shapes do not compile, and the fix is one line each:

- `Published post` as a direct arm on the result is error CS8121: use `PostState and Published post`, or nest a second `switch` inside the `PostState` arm.
- A conditional with two cases in `Then` (`post.IsPublished ? new Published(...) : new Draft(...)`) is error CS0411: give the lambda a return type, `Then(PostState (post) => ...)`, or cast one case.
- `OrElse(() => new Draft(0))` is error CS0029: cast the case, `OrElse(() => (PostState)new Draft(0))`. `Catch` takes a case without a cast. The guards see a task only where it is the delegate's own return type: a task inside your union is not detected and is not awaited.


## The type rule

`T` must not be `object`, `None`, an exception type, a task or a `DbResult`: a result could not tell those from its other cases, and a task held in a result is a missing `await`. `.Try()` and `Then` throw `NotSupportedException` for them, with the fix in the message. Because the check sits at `.Try()`, a `MappedQuery<object>` is refused even when only `ToListAsync` follows. A result made by hand (`new DbResult<object>(...)`) is not checked.

## What it costs

A read that completes without waiting costs exactly what Core's call costs. The allocation tests (a synthetic and a stub provider, not SQL Server) measure the same bytes for every terminal as for the Core call that does the same work (for `FirstAsync` and `SingleAsync`, both Core's `...OrDefaultAsync` and its `FirstAsync` or `SingleAsync`). A read that suspends costs more than Core's call. The package's own allocation test reports that case and asserts nothing about it, so no figure is quoted here. Timing was not measured.

`.Try()`, a `switch` on the result, and the operators with static lambdas or static methods allocate nothing. A lambda that captures allocates its closure at every call, on the success path too. The asynchronous `Then`, `OnSuccess`, `OnNone` and `OnFailure` with a static lambda allocate nothing when the function completes at once, and `SelectAsync` and `WhereAsync` then cost the bytes of `Select` and `Where`. Reading the `Value` member directly boxes a value type: use a `switch`.

## What is possible

Each scenario is a compiled sample, written today and with `.Try()`, and checked by the samples' run:

| Scenario | Sample | Gain |
|---|---|---|
| One post or 404, minimal API | [UnionsEndpoints.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsEndpoints.cs) | The 404, a failure arm the compiler checks, and `OnFailure` keeps the log out of the arm |
| The same in an MVC action | [UnionsMvc.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsMvc.cs) | The same |
| A background job | [UnionsJobs.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsJobs.cs) | `OnFailure`, `OnSuccess` and `Catch` |
| A pipeline across queries, a second query on `None` | [UnionsPipelines.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsPipelines.cs) | The strongest case; `OrElse` is longer than `??=` and keeps the three-case shape |
| List processing, a scalar that can be NULL or have no row | [UnionsLists.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsLists.cs) | Per-item operators; more lines for the scalar, and the only form that tells NULL from no row |
| A write, a conflict | [UnionsEndpoints.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsEndpoints.cs) | `OnlyIf` for the 404; arms for subtypes |
| An output parameter (SQL Server) | [UnionsOutput.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsOutput.cs) | Little: there is no no-row case to tell apart, so a plain `try` is as clear. Compiled, not run |
| A result that holds your own union | [UnionsOwnUnion.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsOwnUnion.cs) | One flat `switch` over the union's cases beside `None` and `Exception`. Compiled, not run |

Without `.Try()`, returning `posts.ById(id).SingleOrDefaultAsync(ct)` from an endpoint is the shortest of all, and answers 200 with a `null` body where a 404 belongs.

## Not in this version

- Streams, pooled buffers and pooled streams, synchronous terminals, and the untyped `ExecuteScalarAsync()` have no `.Try()` form. A command made inline has none either: a declared `DbNonQuery` is the write that takes `.Try()`.
- No `MatchAsync`, and no `Task` forms of the operators: a `ValueTask` function is the asynchronous form. For a `Task<DbResult<T>>`, await it, or wrap it: `new ValueTask<DbResult<T>>(task)`.
- No operator on a result ends in `Async` except `SelectAsync` and `WhereAsync`, and none takes a `CancellationToken`: capture the token in the lambda.
- No operator that combines results or turns a list of results into a result of a list (sequence, traverse, `WhenAll`). Per item of a list result, use `SelectAsync`; for separate results, chain with `Then` or loop and `switch` on each.
- No operator that carries an earlier value forward. Nest the later step: `Then(post => Author(post).Then(author => new Byline(post, author)))`.
- No conditional forms (`TapIf`, `MapIf`, `BindIf`, `Check`): put the condition inside the function. To run a step and keep the value it was given: `Then(post => Step(post).Then(_ => post))`.
- `Select`, `Where`, `SelectAsync` and `WhereAsync` are the only per-item operators. For another collection or another LINQ operator, use LINQ inside `Then`: `Then(posts => posts.OrderBy(post => post.Title).ToList())`. Nothing runs items in parallel.
- No `Switch` that takes actions: a `switch` statement does that.
- No single fallback for both no row and a failure. Write the two steps, `Catch(...)` then `Or(...)`, or one `None or Exception` arm, so that a hidden failure shows in the code.
- No operator that runs for every case. Await the result and act on it; code that must also run on cancellation needs `try` and `finally`.
- No `FirstOrDefaultAsync` or `SingleOrDefaultAsync` after `.Try()`: `FirstAsync` and `SingleAsync` give `None` for no row, and `OrDefault()` turns that into `default`.
- A failure is one `Exception`: no list of errors and no error type of your own. For outcomes of your own, make the value [your own union](#your-own-union-as-the-result).
- No conversion to `IObservable<T>`. For rows in an observable pipeline, use the [Dataflow package](channels-and-dataflow.md#dataflow): `AsSourceBlock()` on a mapped query, without `.Try()`, gives a source block, and TPL Dataflow's `AsObservable()` makes that block an observable.
- No `Try(() => ...)` for code of your own, and no conversion to or from another library's option type. Inside a chain, what a function throws already becomes the failure.
- No `Deconstruct`, no operators besides `==` and `!=`, and no conversion from a result to its value or to `bool`: use a `switch`, `TryGetValue`, `OrThrow()` or `IsSuccess`.
- No retry, time-out policy or transaction helper: a policy goes around the call, and committing or rolling back is the caller's.
- No web helpers: an endpoint or an action writes the plain `switch` above. A separate web library may come later; it is not part of this package.
- No analyzer yet for a discarded result or for the type rule.
