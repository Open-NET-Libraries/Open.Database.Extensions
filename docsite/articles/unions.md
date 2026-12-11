# Unions

A call that ends in a terminal after `.Try()` returns a result instead of a value, and the result has only the cases that call can have: the value, `None` (the call found no row) where there can be no row, and the `Exception` that was thrown. Each result type is a C# union, so a `switch` with an arm for each of its cases is complete and the compiler says when one is missing. An operator that removes a case returns the smaller type, and when one case is left the chain gives the plain value.

> [!NOTE]
> `Open.Database.Extensions.Unions` needs .NET 11. It adds nothing to the other packages: a call without `.Try()` behaves as before.

```sh
dotnet add package Open.Database.Extensions.Unions
```

The package brings Core with it, at the version it was built with or a later one: it reads Core internals, and CI fails a Core change that removes or changes a member a published Unions package uses. Its namespace is `Open.Database.Extensions`: adding the package is all it takes.

<div style="overflow-x: auto; margin: 1rem 0;"><img src="../images/unions-flow.svg" alt="A terminal after .Try() gives a DbResult (a value, None or an Exception) for First, Single and Scalar, or a DbTry (a value or an Exception) for lists, Any, Count, non-query, return and output. OrElse with a function that gives a value removes None, so a DbResult becomes a DbTry. A catch-all Catch removes the failure: a DbResult becomes a DbOption (a value or None) and a DbTry becomes the plain value. Or, OrDefault, OrNull, OrThrow and Match give the plain value. OnSuccess, OnNone and OnFailure keep every case." style="display: block; width: 100%; min-width: 600px; height: auto;"></div>

One arm for each case, and nothing is thrown for no row or for a read that failed:

[!code-csharp[](../samples/UnionsEndpoints.cs#unions_post_switch)]

A chain across queries stays one result. `Then` runs on the value, and `OrDefault()` ends the chain:

[!code-csharp[](../samples/UnionsPipelines.cs#unions_byline_try)]

## The shape

Today, no row is a `null`, and a failure is a `catch`:

[!code-csharp[](../samples/UnionsEndpoints.cs#unions_post_today)]

After `.Try()` a read that can find no row has three outcomes, three arms, and the compiler asks for each one. `OnFailure` logs the failure where you say and passes the result on:

[!code-csharp[](../samples/UnionsEndpoints.cs#unions_post_try)]

`Log.PostNotRead` is a static method that takes the logger and the exception, and passing it with `log` captures nothing. Each is written once, with `[LoggerMessage]` or by hand. These are the ones the samples call:

[!code-csharp[](../samples/UnionsLog.cs#unions_log)]

Three result types hold the cases that can happen. Which one a call returns depends on what the call can do:

| Type | Cases | Returned by |
|---|---|---|
| `DbResult<T>` | the value, `None`, `Exception` | `FirstAsync`, `SingleAsync`, `ExecuteScalarAsync` |
| `DbTry<T>` | the value, `Exception` | every other terminal |
| `DbOption<T>` | the value, `None` | `Catch` on a `DbResult<T>`; `OnlyIf` on a `DbOption<T>`; `OrElse` and `Then` where their function says so |
| `T` | the value | what a chain gives when one case is left |

`DbTry<T>` is what `.Try()` gave: a value or the exception that was thrown. It sits beside the stage types `TryQuery<T>` and `TryScalar<T>` without a clash: those are what you call a terminal on, and `DbTry<T>` is what the terminal gave. `DbOption<T>` is a value or `None`, as `Option` is in Rust, F# and LanguageExt; the other case is "the value", never "Some".

All three are C# unions, so a `switch` with an arm for each case of that type is complete, and an arm for a case the type does not have is error CS8121. A `DbTry<T>` has no `None` arm to write:

| Case | `switch` arm | Members |
|---|---|---|
| The value | `Post post` | `IsSuccess`, `TryGetValue(out Post? post)` |
| No row (`DbResult`, `DbOption`) | `None` | `IsNone`, `TryGetValue(out None none)` |
| An exception was thrown (`DbResult`, `DbTry`) | `Exception` or a subtype of it | `IsFailure`, `Error`, `TryGetValue(out Exception? error)` |

The `Exception =>` arm binds nothing: write `Exception ex =>` to use the exception.

On a `DbResult<T>`, exactly one of `IsSuccess`, `IsNone` and `IsFailure` is `true`. No row is neither a success nor a failure, so `!IsSuccess` does not mean `IsFailure`.

LanguageExt has a `None` of its own: with `using static LanguageExt.Prelude;` in the file, a `None` arm is error CS0229. Add `using DbNone = Open.Database.Extensions.None;` and write the arm `DbNone =>`. The same goes for the `None` arm of a `DbOption<T>`.

The shape of each type is fixed: a fourth case would break every exhaustive `switch`. Write the type in `TryGetValue(out Post? post)`: `out var` does not bind to the overloads. `Value` and `HasValue` exist for the compiler's union support: `Value` is typed `object` and boxes a value type, so use a `switch`, `Match` or `TryGetValue`. After a test of `IsFailure`, the compiler knows that `Error` is not `null`.

Two results of the same type are equal when `==`, `!=` or `Equals` say so: the state is the same, the value is equal by its own `Equals`, and a failure is the same exception object. Comparing does not box a value type. A `DbTry<T>` is never equal to a `DbResult<T>` by `Equals(object)`; `==` between them converts the smaller one to a `DbResult<T>` first and compares those.

### Widening

Widening happens only where you write the wider type. It brings back all three cases and their operators.

```csharp
DbResult<List<Post>> result = await posts.Drafts()
    .Try().ToListAsync(ct);
```

`DbTry<T>` and `DbOption<T>` convert implicitly to `DbResult<T>`; nothing converts the other way, and there is no cast. A call chain never widens by itself: an operator on a `DbTry<T>` is looked up on `DbTry<T>`, so `OnNone` on one stays an error. Widening also decides which overload a lambda binds: a lambda that returns `new None()` on a `DbTry<T>` binds the form that returns a `DbResult<T>`.

### Never assigned

A `default` result is "never assigned": a defect in the caller's code, never `None`.

- `default(DbResult<T>)` and `default(DbTry<T>)` are failures. `IsFailure` is `true`, `Error` gives a new `InvalidOperationException` each time it is read, and neither `Catch` nor `OrElse(ex => ...)` recovers it. In a `switch` they reach the `Exception` arm. Two of them are equal.
- `default(DbOption<T>)` has no case that can say "never assigned", so reading it throws `InvalidOperationException`: `Value`, `HasValue`, `TryGetValue` and a `switch` all throw. `ToString()`, `Equals`, `==` and `GetHashCode` never throw. Widened to a `DbResult<T>`, the same value is a failure that can be read.
- An operator that returns a result type passes "never assigned" on without running its function. An operator that returns a plain value throws `InvalidOperationException` without running its function. `OnFailure` runs for it, with the never-assigned exception.
- A catch-all `Catch` on a `DbTry<T>` throws for it and never gives `default(T)`.

After `.Try()`, what the database or the mapping throws becomes a case; a mistake in the call and cancellation still throw. A null argument, a call Core refuses and the [type rule](#the-type-rule) throw at the call, and [cancellation](#cancellation) always throws.

## Terminals

`.Try()` goes on a mapped query (`Map<T>()`, with or without `Skip` and `Take`), a bound scalar, non-query or output call. The terminal that follows takes the same cancellation token, and gives the cases it can have:

| Terminal | Returns | Value | `None` | Failure |
|---|---|---|---|---|
| `FirstAsync`, `SingleAsync` | `DbResult<T>` | the row | no row | anything thrown; more than one row for `SingleAsync` |
| `ExecuteScalarAsync` | `DbResult<T>` | the value; a found NULL of a nullable `T` is the value case holding `null` | no row | anything thrown; a found NULL for a non-nullable `T` |
| `ToListAsync`, `ToArrayAsync`, `ToImmutableArrayAsync`, `ToHashSetAsync`, `ToDictionaryAsync` | `DbTry<List<T>>`, `DbTry<T[]>` and so on | the collection, possibly empty | no such case | anything thrown |
| `AnyAsync`, `CountAsync` | `DbTry<bool>`, `DbTry<int>` | the answer | no such case | anything thrown |
| `ExecuteNonQueryAsync`, `ExecuteReturnAsync<T>`, `ExecuteOutputAsync` | `DbTry<int>`, `DbTry<T>`, `DbTry<TOut>` | rows affected, the return code, the outputs | no such case | anything thrown (a call Core refuses throws at the call) |

A `switch` statement takes only the arms you need, constants and guards included, and `OrThrow()` after it throws what is left:

[!code-csharp[](../samples/UnionsJobs.cs#unions_switch_arms)]

A return code is a `DbTry<int>` too, so the arms are the values the procedure returns and the exception:

[!code-csharp[](../samples/UnionsOutput.cs#unions_delete_return)]

## The cases that are left

An operator exists only while the case it acts on does. An operator that removes a case returns the smaller type, and when one case is left it returns the plain value, so the chain ends. Calling an operator the type does not have is a compile error, not a dead branch.

What removes a case:

- `Catch(recover)` removes the failure. On a `DbResult<T>` it gives a `DbOption<T>`; on a `DbTry<T>` it gives the plain `T`. A second `Catch` after it does not compile, and neither does `OnFailure`: put `OnFailure` and `OnSuccess` before the `Catch`.
- `OrElse(() => ...)` removes `None`. On a `DbResult<T>`, a function that returns a value or a `DbTry<T>` gives a `DbTry<T>`, and one that returns a `DbResult<T>` gives a `DbResult<T>`. On a `DbOption<T>`, a function that returns a value gives the plain `T`.
- `Or`, `OrDefault`, `OrNull`, `OrThrow` and `Match` end the chain with a plain value.
- `OnlyIf` can make `None`, so on a `DbTry<T>` it gives a `DbResult<T>` (the type widens). On a `DbOption<T>` it stays one.
- `OrElse(ex => value)` keeps the failure case: the function can return another exception. For a value in place of every failure, use `Catch`, which removes the case.

Operators run on each result type and on the `ValueTask` of it that a terminal returns, so a chain awaits once, at the end. Await a result task once: a second `await` is an error (analyzer CA2012 flags it), and what it does is not defined: it can throw `InvalidOperationException`, or it can appear to work. To use the result twice, await it into a result and use that.

## Operators

In the order of the cases: `OnSuccess`, `OnNone`, `OnFailure`. A dash means the operator does not exist on that type.

| Operator | Runs on | `DbResult<T>` gives | `DbTry<T>` gives | `DbOption<T>` gives |
|---|---|---|---|---|
| `Then(map)` | the value | `DbResult<U>` | `DbTry<U>` | `DbOption<U>` |
| `Then(next)` | the value | see the join table | see the join table | see the join table |
| `OnSuccess(action)` | the value (a found NULL gives `null`) | the same result | the same result | the same result |
| `OnNone(action)` | `None` | the same result | - | the same result |
| `OnFailure(action)` | a failure | the same result | the same result | - |
| `OnlyIf(test)` | the value | `DbResult<T>`: the value, or `None` when the test is `false` | `DbResult<T>` | `DbOption<T>` |
| `OrElse(() => ...)` | `None` only | `DbResult<T>` if the function returns one, else `DbTry<T>` | - | `T`, `DbOption<T>`, `DbTry<T>` or `DbResult<T>`, by what the function returns |
| `OrElse(ex => ...)` | a failure | `DbResult<T>` | `DbTry<T>`, or `DbResult<T>` if the function returns one | - |
| `Catch(recover)` | a failure | `DbOption<T>` | `T` | - |
| `Catch((DbException ex) => ...)` | a failure of that type | `DbResult<T>` | `DbTry<T>` | - |
| `Select(map)`, `Where(test)` | each item of a `List<T>` or `T[]`, in one pass, as LINQ does | `DbResult` of the new list or array | `DbTry` of it | - |
| `SelectAsync(map)`, `WhereAsync(test)` | each item, one at a time, in order; the function returns a `ValueTask` | a result task holding the new list or array | the same, as a `DbTry` | - |

`Then(next)` gives the wider of the receiver and what `next` returns:

| Receiver \ `next` returns | `DbResult<U>` | `DbTry<U>` | `DbOption<U>` |
|---|---|---|---|
| `DbResult<T>` | `DbResult<U>` | `DbResult<U>` | `DbResult<U>` |
| `DbTry<T>` | `DbResult<U>` | `DbTry<U>` | `DbResult<U>` |
| `DbOption<T>` | `DbResult<U>` | `DbResult<U>` | `DbOption<U>` |

The names tell them apart: `OnSuccess`, `OnNone` and `OnFailure` look and pass the result on; `OrElse` and `Catch` put another result or value in the place of a case; `OrDefault`, `OrNull`, `Or` and `OrThrow` end the chain. The function says which case `OrElse` acts on: `() => ...` no row, `ex => ...` a failure. `OnNone` runs for any `None` that reaches it, one that `OnlyIf` made too, so its place in the chain matters. `OnSuccess`, `OnNone`, `OnFailure` and `OrThrow(none)` have an overload that passes a state, so a logging call is a static method or a static lambda and allocates nothing.

One side effect for each case, written in the order of the cases (any order compiles):

[!code-csharp[](../samples/UnionsPipelines.cs#unions_side_effects)]

`Select` and `Where` are for a list or array result only. They take what the function returns as it is, as LINQ does: with an `async` lambda, `Select` gives a list of tasks; use `SelectAsync`. Unlike LINQ they are not deferred: they run at once and give a finished list (or array) inside the result, with a failure (and `None` on a `DbResult`) passing through. `SelectAsync` awaits each item in turn: `Try().ToListAsync(ct).SelectAsync(async post => await LabelAsync(post, ct))` gives a `DbTry<List<string>>` once every item is done. The first item that throws makes the result that failure, and the items after it do not run; an `OperationCanceledException` whose own token is canceled is thrown again, as in every operator (see [Cancellation](#cancellation)). `SelectAsync` and `WhereAsync` take no token: capture it in the lambda. They are on a result and give the finished list; Core's `SelectAsync` on a reader is lazy. Query syntax (`from post in result select ...`) is not supported on a result. On a result that is not a list, `Select` does not apply, and the compiler's message may not say so plainly; use `Then`. On a `DbOption<T>` they do not exist: use `Then`.

`Then` covers a transform and a step that returns a result, by what the delegate returns. Do not write its type arguments: `Then<int, DbResult<int>>(...)` would ask for a result inside a result, which is refused. A conditional that returns two cases of a union needs a lambda return type or a cast.

The operators that return a plain value end a chain:

| Operator | `DbResult<T>` | `DbTry<T>` | `DbOption<T>` |
|---|---|---|---|
| `OrDefault()`, `OrNull()` (a value type) | `None` gives `default` or `null`; a failure is thrown | - | `default` or `null` for `None` |
| `Or(value)`, `Or(factory)` | `None` gives the fallback; a failure is thrown | - | `None` gives the fallback |
| `OrThrow()` | `None` throws `InvalidOperationException`; a failure is thrown | a failure is thrown | `None` throws `InvalidOperationException` |
| `OrThrow(none)`, `OrThrow(state, none)` | `None` throws what your function returns (`InvalidOperationException` if it returns `null`); a failure is thrown | - | the same for `None` |
| `Match(value, none)` | the `none` handler; a failure is thrown | - | the `none` handler |
| `Match(value, none, failure)` | the `none` handler, or the `failure` handler | - | - |
| `Match(value, failure)` | - | the `failure` handler or the `value` handler | - |

`Match` infers its result type from the handlers. Where the handlers return different types, as `TypedResults.Ok` and `TypedResults.NotFound` do, use a `switch`: it takes its type from what it is assigned or returned to.

A failure is thrown again with its original stack, whatever its type. For no row, `OrThrow()` throws an `InvalidOperationException` that says the query returned no row and names `OrDefault`, `Or` and `Match`. On a value type, `OrDefault()` gives `default` for no row (`0` for an `int`), and `OrNull()` gives `null`. `Or(null)` does not compile for a reference type (error CS0121): use `OrDefault()`.

`OrElse` runs a second query only when the first gave no row, and passes a failure on without running it:

[!code-csharp[](../samples/UnionsPipelines.cs#unions_slug_try)]

`OrElse` with a function that takes the exception acts on a failure instead, here to replace one:

[!code-csharp[](../samples/UnionsPipelines.cs#unions_failure_orelse)]

For an exception of your own on no row:

[!code-csharp[](../samples/UnionsPipelines.cs#unions_orthrow_norow)]

### When a delegate throws

The return type of the overload decides. If the overload returns a `DbResult<...>` or a `DbTry<...>`, what the delegate throws becomes the failure case. If it returns a `DbOption<...>` or a plain value, the exception leaves the chain, like a `throw` inside a `catch` block: a failure case has nowhere to go.

| Overload returns | A throwing delegate |
|---|---|
| `DbResult<...>`, `DbTry<...>`: every operator on a `DbResult<T>` or a `DbTry<T>`, except catch-all `Catch` and `Match`; `Then(next)` or `OrElse` on a `DbOption<T>` where the function returns a `DbTry` or a `DbResult` | becomes the failure |
| `DbOption<...>`: catch-all `Catch` on a `DbResult<T>`; `Then`, `OnSuccess`, `OnNone`, `OnlyIf` and `OrElse(Func<DbOption<T>>)` on a `DbOption<T>` | leaves the chain |
| a plain value: catch-all `Catch` on a `DbTry<T>`, `Match`, `Or(factory)`, `OrThrow(none)`, `OrElse(Func<T>)` on a `DbOption<T>` | leaves the chain |

So on a `DbOption<T>` whether a throw is captured depends on what the step returns: changing a step from returning a `DbOption<U>` to returning a `DbResult<U>` turns a thrown exception into a failure case with no other change at the call site. With a `ValueTask` function or a task receiver, the exception leaves the same way. On the task of a result it is never thrown at the call, whether or not that task had already completed: the returned task carries it, and the `await` throws it. `OnFailure` whose action throws replaces the failure with what it threw, on a `DbResult<T>` and a `DbTry<T>`. An `OperationCanceledException` whose own token is canceled is never a case on any type. Return an exception rather than throwing it: a throw costs far more than a returned exception.

### The laws

`Then` follows the laws a reader of other libraries expects, on each type. Right identity (a `Then` whose delegate returns its value changes nothing), associativity (two steps in a row give what one combined step gives) and the transform laws hold in every tested case. Left identity (`Then(f)` on a value gives what `f` gives) holds for a delegate that returns; a delegate that throws becomes a failure where a direct call would throw (where the step returns a type that has a failure case). Three things are outside the laws: the result types the package refuses, an `OnFailure` chained after an `OnFailure` whose action threw (see [Failures and logging](#failures-and-logging)), and a result task being single-use, so each side of a law awaits its own task.

### When the compiler refuses an operator

An operator that a type does not have is not found, and the message depends on the call. The fix is the same: use the operator that the type has, or write the wider type.

| Message | When | Fix |
|---|---|---|
| CS0411, CS1929, CS1593, CS1061 | an operator or member the type does not have (`OnNone` on a `DbTry<T>`, `OnFailure` or `Error` on a `DbOption<T>`, a second `Catch`), or a delegate that fits none of its forms | remove it, or match a form the type has; for a chain after `Catch`, move `OnFailure` before it |
| CS8121 | a `None` arm on a `DbTry<T>`, or an `Exception` arm on a `DbOption<T>` | delete the arm: the case cannot happen |
| CS0029 | `DbTry<T> x = new None();`, `DbOption<T> x = dbResult;`: nothing converts to a smaller type. A `ValueTask` of a smaller type does not convert to a `ValueTask` of a `DbResult<T>` either | handle the case, or declare the type the call gives |
| CS0121 | a call that two forms fit equally, such as `OrElse(() => ...)` where `T` is `object`, `dynamic`, `ValueType` or `IUnion` | give the lambda a return type |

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

`Then`, `OnSuccess`, `OnNone` and `OnFailure` take a plain function or one that returns a `ValueTask`; an `async` lambda is awaited. Per item, `SelectAsync` and `WhereAsync` take a `ValueTask` function and await each item in order, one at a time. On the task of a result, `OrElse` also takes a function that returns a `ValueTask` of a result, to run a second query. Nothing else takes one: `OnlyIf`, `Catch`, `Or(factory)`, `OrElse(ex => ...)`, the function of `OrThrow` and `OrElse` on a plain result take plain functions. To call a method that returns a `Task`, call it inside an `async` lambda and await it.

A name ends in `Async` only where the plain name does a different job: the terminals, and `SelectAsync` and `WhereAsync` beside LINQ's `Select` and `Where`. An operator on the result itself (`Then`, `OnSuccess`, `OnNone`, `OnFailure`) never ends in `Async`: it awaits a `ValueTask` function under its own name.

On a plain `DbResult<T>`, an `OnSuccess`, `OnNone`, `OnFailure` or `Then` with an `async` function returns a `ValueTask` that you must await; a plain function returns a result. Not awaited, the step runs unobserved and its failure is lost.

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

The terminal throws when its own token (the one passed to it) is canceled. A token canceled before the call throws at the call, before anything runs. A token canceled while the call runs throws when the call fails. A cancellation that arrives after the read has finished is not seen: the call returns what it found. The token's cancellation is never a case, so a `switch` has no arm for cancellation.

- When the call is canceled while it runs, what is thrown is the `OperationCanceledException` the call raised. Any other exception raised at the same moment (a provider's own cancel error) is wrapped in an `OperationCanceledException` that keeps it as the inner exception, so a `catch (DbException)` around the call does not see it.
- An `OperationCanceledException` while the token is not canceled (a provider timeout, for example) is an ordinary failure, and `Catch` catches it.
- A timeout made with a token is a cancellation and throws; a provider's command timeout is a failure.
- An operator turns what its delegate throws into the failure case, except an `OperationCanceledException` whose own token is canceled: that one is thrown again. So a terminal run inside `Then` or `OrElse` throws its cancellation through the whole chain. The rule goes by the exception's own token, so any canceled `OperationCanceledException` passes through, not only a terminal's.
- On the task of a result that had already completed successfully, where the cancellation comes out depends on what the operator gives. One that gives a `DbResult<T>` or a `DbTry<T>` throws at the call what your function threw before it returned. One that gives a `DbOption<T>` or the plain value puts it in the returned task. On a task still running, or one that completed with a failure, the returned task carries it. Either way the `await` throws it.
- When the terminal's token is canceled, nothing reaches `OnFailure`, not even a failure of the same call: a failure other than the cancellation itself is the cancellation's `InnerException`. Code that treats every `OperationCanceledException` as a plain cancel discards it.
- When the terminal's token is canceled while the call runs, a provider exception raised by that cancellation (a `SqlException`, for example) is not a failure case and is not thrown as itself: the call throws an `OperationCanceledException` that carries it as `InnerException`. A `catch (SqlException)` or a `SqlException` arm does not see it: it is a cancellation, and [cancellation propagates](expressive-commands.md#cancellation) to the code that canceled.

## Failures and logging

What a delegate throws becomes the failure of the result in every operator whose result has a failure case (see [When a delegate throws](#when-a-delegate-throws)). In `OnFailure` the exception it throws replaces the failure being handled, and each `OnFailure` runs for the failure that reaches it, so a later one receives what an earlier one threw. An action that can throw and must not hide the original failure handles its own exceptions. To replace a failure on purpose, use `OrElse(ex => ...)` and return the new exception.

A failure that coincides with a cancellation of the terminal's token is thrown as the cancellation, so nothing reaches `OnFailure` (see [Cancellation](#cancellation)).

A `switch` that only answers 500 in its `Exception` arm hides the exception. Keep it with one of three:

- **Log it, then switch.** `OnFailure(log, Log.PostNotRead)`, as in the example above, logs where you say and passes the result on. The package never sees `ILogger`: the method is yours. A delegate that throws takes the place of the failure, so keep it to the log call.
- **Log in the arm.** `Exception ex => ...` has the exception in hand.
- **Let it through.** `OrThrow()` and the two-handler `Match` throw the failure again, for the application's exception handler to answer.

A fallback that is not logged hides a bug in an earlier delegate as well as a database failure. Log before it, whether the fallback is a `switch` arm, as here, or a `Catch`:

[!code-csharp[](../samples/UnionsLists.cs#unions_titles_try)]

A `Catch` whose lambda types its parameter catches that exception type and no other. The result stays a `DbTry<T>`, with its failure case. A `Catch` whose lambda does not type its parameter catches every failure, and removes the case: a `DbTry<T>` becomes the plain `T`, and a `DbResult<T>` becomes a `DbOption<T>`.

[!code-csharp[](../samples/UnionsJobs.cs#unions_catch_typed)]

An `Exception` arm can have arms for subtypes before it, most specific first. A conflict is expected and is not an error to log; the unexpected failure is:

[!code-csharp[](../samples/UnionsEndpoints.cs#unions_add_try)]

The conflict arm matches SQLite's constraint code. `DbException.SqlState` is `null` there; a provider that sets it (PostgreSQL, for example) can match on it instead.

### Returning a result by mistake

A `DbResult`, `DbTry` or `DbOption` is not data: writing or reading one as JSON throws `NotSupportedException` ("Switch on it, or collapse it, before returning it.", naming the operators that collapse that type: `Catch`, `OrThrow` and `Match` for a `DbTry`; `OrDefault`, `Or`, `OrThrow` and `Match` for a `DbOption`; and those for a `DbResult`). An endpoint that returns one by mistake answers 500, never a truncated 200. On Kestrel the samples measure a 500 in both environments, with the exception logged as an error: in Development the body is the developer exception page, and in Production it is empty. Only `System.Text.Json` is refused: another serializer is not stopped.

## Your own union as the result

A result can hold a union of your own, such as `public readonly union PostState(Published, Draft);`. Read it with `Map<T>(selector)`, which makes the selector's two cases one `PostState` per row. Switch on the result with the flat form `PostState and Published post`, one arm for each case, and the `switch` is complete with no warning:

[!code-csharp[](../samples/UnionsOwnUnion.cs#unions_own_union)]

Three shapes do not compile, and the fix is one line each:

- `Published post` as a direct arm on the result is error CS8121: use `PostState and Published post`, or nest a second `switch` inside the `PostState` arm.
- A conditional with two cases in `Then` (`post.IsPublished ? new Published(...) : new Draft(...)`) is error CS0411: give the lambda a return type, `Then(PostState (post) => ...)`, or cast one case.
- `OrElse(ex => new Draft(0))` is error CS0029: cast the case, `OrElse(ex => (PostState)new Draft(0))`. `Catch` and `OrElse(() => ...)` take a case without a cast. The guards see a task only where it is the delegate's own return type: a task inside your union is not detected and is not awaited.


## The type rule

`T` must not be `object`, `None`, an exception type, a task, a `DbResult`, a `DbTry` or a `DbOption`: a result could not tell those from its other cases, and a task held in a result is a missing `await`. `.Try()` and `Then` throw `NotSupportedException` for them, with the fix in the message. Because the check sits at `.Try()`, a `MappedQuery<object>` is refused even when only `ToListAsync` follows. A result made by hand (`new DbResult<object>(...)`) is not checked.

## What it costs

A read that completes without waiting costs exactly what Core's call costs. The allocation tests (a synthetic and a stub provider, not SQL Server) measure the same bytes for every terminal as for the Core call that does the same work (for `FirstAsync` and `SingleAsync`, both Core's `...OrDefaultAsync` and its `FirstAsync` or `SingleAsync`). A read that suspends costs more than Core's call, on `DbTry<T>` as on `DbResult<T>`. The package's own allocation test reports that case and asserts nothing about it, so no figure is quoted here. Timing was not measured.

`.Try()`, a `switch` on any of the three result types, widening, and the operators with static lambdas or static methods allocate nothing on the synchronous and completed-task paths, measured. A path that really suspends is reported by the package's tests and no figure is quoted here. A lambda that captures allocates its closure at every call, on the success path too. The asynchronous `Then`, `OnSuccess`, `OnNone` and `OnFailure` with a static lambda allocate nothing when the function completes at once, and `SelectAsync` and `WhereAsync` then cost the bytes of `Select` and `Where`. Reading the `Value` member directly boxes a value type: use a `switch`.

## What is possible

Each scenario is a compiled sample, written today and with `.Try()`, and checked by the samples' run:

| Scenario | Sample | Gain |
|---|---|---|
| One post or 404, minimal API | [UnionsEndpoints.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsEndpoints.cs) | The 404, a failure arm the compiler checks, and `OnFailure` keeps the log out of the arm |
| The same in an MVC action | [UnionsMvc.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsMvc.cs) | The same |
| A background job | [UnionsJobs.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsJobs.cs) | `OnSuccess`, `OnFailure`, `Catch`, and a `switch` statement with constant and guarded arms |
| A pipeline across queries, a second query on `None` | [UnionsPipelines.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsPipelines.cs) | The strongest case; `OrElse` is longer than `??=` and keeps the shape of the result |
| List processing, a scalar that can be NULL or have no row | [UnionsLists.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsLists.cs) | Per-item operators, `Catch` to a plain list; more lines for the scalar, and the only form that tells NULL from no row |
| A write, a conflict | [UnionsEndpoints.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsEndpoints.cs) | `OnlyIf` for the 404; arms for subtypes, on a `DbTry` with no `None` arm to write |
| An output parameter (SQL Server) | [UnionsOutput.cs](https://github.com/Open-NET-Libraries/Open.Database.Extensions/blob/master/docsite/samples/UnionsOutput.cs) | Little: the call always gives a value or a failure, so a plain `try` is as clear. Compiled, not run |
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
- No single fallback for both no row and a failure. Write the two steps, `Catch(...)` then `Or(...)`, or one `None or Exception` arm, so that a hidden failure shows in the code. `Catch` on a `DbResult<T>` gives a `DbOption<T>`, which `Or` ends.
- No operator that runs for every case. Await the result and act on it; code that must also run on cancellation needs `try` and `finally`.
- No `FirstOrDefaultAsync` or `SingleOrDefaultAsync` after `.Try()`: `FirstAsync` and `SingleAsync` give `None` for no row, and `OrDefault()` turns that into `default`.
- A failure is one `Exception`: no list of errors and no error type of your own. For outcomes of your own, make the value [your own union](#your-own-union-as-the-result).
- No conversion to `IObservable<T>`. For rows in an observable pipeline, use the [Dataflow package](channels-and-dataflow.md#dataflow): `AsSourceBlock()` on a mapped query, without `.Try()`, gives a source block, and TPL Dataflow's `AsObservable()` makes that block an observable.
- No `Try(() => ...)` for code of your own, and no conversion to or from another library's option type. Inside a chain, what a function throws already becomes the failure.
- No `Deconstruct`, no operators besides `==` and `!=`, and no conversion from a result to its value or to `bool`: use a `switch`, `TryGetValue`, `OrThrow()` or `IsSuccess`.
- No retry, time-out policy or transaction helper: a policy goes around the call, and committing or rolling back is the caller's.
- No web helpers: an endpoint or an action writes the plain `switch` above. A separate web library may come later; it is not part of this package.
- No analyzer yet for a discarded result or for the type rule.
