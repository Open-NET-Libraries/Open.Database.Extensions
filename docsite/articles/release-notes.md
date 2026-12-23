# Release notes

Version 11 is `11.2.0`. For moving a 10.x codebase, read [Coming from earlier versions](whats-new-11.md) first; this page lists each release.

## Version 11.2.0

`AddParam` on a command now sends a `byte` or a `short` as itself, and `AddParameter` a `byte`, a `float` or a `char`. An `sbyte`, a `ushort` or a `uint` can be sent to SQL Server in every way of adding a parameter. Adding up to three parameters to SQL text built at run time allocates less. What some calls send changes once you recompile: read the next section first.

Every package is `11.2.0`: `Core`, `MSSqlClient`, `Channel`, `Dataflow`, `Unions` and the umbrella package `Open.Database.Extensions`. The changes are in `Core` and `MSSqlClient`; the others have none of their own beyond asking for Core 11.2.0 or later. The 11.1.2 versions of `MSSqlClient`, `Channel`, `Dataflow` and `Unions` also work beside Core 11.2.0, but [the unsigned numbers](#sbyte-ushort-and-uint-on-sql-server) need `MSSqlClient` 11.2.0.

The umbrella package was last published at `11.0.1`, so with it you also get the changes to Core of [11.1.0](#version-1110), [11.1.1](#version-1111) and [11.1.2](#version-1112).

Publish Core 11.2.0 first. None of the other five restores until that Core is on nuget.org, and none of them depends on another, so they can follow in any order.

### What is sent differently after recompiling

An assembly that is not recompiled keeps sending what it did.

1. **`AddParam(name, value)` on a command sends a `byte` as a `byte` and a `short` as a `short`.** Both were sent as an `int`. On SQL Server they arrive as `tinyint` and `smallint`. `AddParamIf` does the same. The definitions (`DbQuery`, `DbNonQuery`), `AddParam(value)` without a name, and a `byte?` or `short?` already did this.
   - **Check SQL that calculates with two such parameters.** SQL Server works in the type of the operands, so `@a - @b` with two `tinyint` values fails with an arithmetic overflow when the result is below 0 or above 255; two `smallint` values fail outside the `short` range. As `int` they did not.
   - To send an `int` as before, cast it: `AddParam("x", (int)value)`.
2. **`AddParameter(name, value)` on an `IDbCommand` sends a `char` as a character, a `byte` as a `byte` and a `float` as a `float`.** The `char` was sent as its number (`'x'` as 120), the `byte` as a `short` and the `float` as a `double`. `AddParam` already sent the character and the `float`.
   - On SQL Server the `byte` arrives as `tinyint` and the `float` as `real`. The note on calculating with two `tinyint` values applies here too.
   - A calculation with a `real` is done in single precision, unless the other value is a `float(53)`. Comparing one with a `real` or a `float(53)` column gives the same result as before.
   - To send what was sent before, cast it: `AddParameter("@a", (int)c)`, `(short)b` or `(double)f`.
3. **A type of your own that converts implicitly to a number or a character** can be sent differently, or need a cast.
   - `AddParam(name, value)`: one that converts to `decimal`, `double` or another of the types listed below is now converted. It was passed as the object itself, which SqlClient refuses. One that converts to `int` is still sent as the `int`.
   - `AddParam(name, value)`: one that converts to two unrelated types, such as `double` and `decimal`, no longer compiles, because the call is ambiguous (CS0121). Cast it to the one you mean.
   - `AddParameter(name, value)`: one that converts to `char`, `byte` or `float` is now sent as that type.

### New overloads

`AddParam(name, value)` and `AddParamIf(condition, name, value)` on a command have an overload for each of `float`, `double`, `decimal`, `byte`, `sbyte`, `short`, `ushort`, `uint` and `ulong`.

- **A constant zero of any of these types compiles.** `AddParam("x", 0m)`, `0d` and `(short)0` were ambiguous (CS0121), because a constant zero also converts to an enum such as `DbType`. That includes the `(byte)0` listed as ambiguous on the SQL Server command [under the 11.0 release candidates](#changes-since-rc16).
- **`Core` still converts an `sbyte` or a `ushort` to an `int`, and a `uint` to a `long`,** because SqlClient refuses those types. It refuses a `ulong` too, which is sent as itself, as before.

`AddParameter(name, value)` has a new overload for each of `char`, `byte`, `float` and `ulong`. A `ulong` did not compile (CS0121); it now does, and SqlClient refuses it when the command runs.

### sbyte, ushort and uint on SQL Server

**With the `MSSqlClient` package, an `sbyte` or a `ushort` is sent as an `int`, and a `uint` as a `bigint`, by every form of `AddParam` and `AddParams`, on a command or a definition.** SqlClient refuses these types, so only `AddParam(name, value)` on a command and `AddParameter` worked. `AddParam(value)`, `AddParams(object)`, the definitions (`DbQuery`, `DbNonQuery`) and a nullable value threw when the call ran.

- It also applies to an enum based on one of them, a `NULL` of one of them, and an output parameter read into one.
- When you state a type, on the call or with `ParamType`, that type is used.
- Other providers are given the number itself, as before: some have unsigned types.
- `AddParameter` on an `IDbCommand` does not do this, as before: C# widens the value (an `sbyte` to a `short`), and a nullable, an enum or an `object` is still sent as it is, which SqlClient refuses.
- A `ulong` is still refused. No integer type of SQL Server holds every value of it: cast it to `decimal`, or to `long` if it fits.

### Message for more than one row

`Single`, `SingleOrDefault` and their asynchronous forms, given more than one row, now say what to do about it. The message still starts with "Sequence contains more than one element", but no longer ends there.

### SQL text built at run time

**A command whose text is not a literal allocates less when it adds parameters.** With one to four `@name` markers in the text, each written once, it now allocates what the same text does as a literal: 144 bytes less per call with one parameter, 96 with two and 48 with three. Measured on .NET 11 and .NET 10 with in-memory SQLite.

- The text is read once more to count its markers, up to the fourth. The time that takes was not measured.
- A command given more parameters than its text has markers can allocate more than before: 192 bytes with one marker and three parameters.

**The dependencies of the packages** are the same as in 11.1.2.

## Version 11.1.2

Fewer allocations when a call waits, patched dependencies for SQL Server, and no public API changes, but on .NET 10 and later code that awaits a `ValueTask` twice can now fail (see the await-once note below). Every package is `11.1.2`: `Core`, `MSSqlClient`, `Channel`, `Dataflow` and `Unions`. The umbrella package `Open.Database.Extensions` was not published at 11.1.2; its latest before 11.2.0 is `11.0.1`.

Publish Core 11.1.2 first. Each of the other four asks for Core 11.1.2 or later, so none of them restores until that Core is on nuget.org. None of them depends on another, so they can follow in any order.

Update these together:

- **Update every package of this library that your project references to 11.1.2.** Each of them brings Core 11.1.2 or later with it.
- **`MSSqlClient` above all:** 11.1.1 brings versions of two dependencies that a security advisory covers (see below).
- **If one has to wait:** `Channel` 11.1.0, `Dataflow` 11.1.0 and `Unions` 11.1.1 work beside Core 11.1.2, without their own changes below. `Unions` 11.1.0 and earlier ask for one exact Core, so update `Unions` when you update Core.

**A call that waits allocates less.** On .NET 10 and later, the `async` methods in `Core`, `MSSqlClient`, `Channel` and `Dataflow` that return a `ValueTask` now all reuse their state instead of allocating it each time a call waits. The code of the `netstandard` builds, which .NET Framework, .NET 8 and .NET 9 applications use, and of the `net472` build of `MSSqlClient` is unchanged.

The `MSSqlClient` helpers, measured on .NET 11 against a live SQL Server with one call at a time:

| Helper | Bytes less per call |
|---|---|
| `ExecuteTransactionAsync` | 776 |
| `ExecuteTransactionAsync<T>` | 544 |
| `ExecuteTransactionConditionalAsync` | 520 |
| `ExecuteTransactionConditionalAsync<T>` | 272 |
| `ExecuteReaderAsync` | 200 to 224 |

- **`Channel` and `Dataflow`:** a row that waits for room allocates about 146 bytes less in `ToChannelHoldingConnection` and 149 less in `ToTargetBlockHoldingConnection` (the same setup, with a stall timeout set).
- **`Core`:** the methods changed here look up procedure parameter names and types, on a first call or when they are read again, so expect no saving on later calls.

No difference in time was detected beyond noise. Concurrent calls and .NET 10 were not measured.

**Await a returned `ValueTask` once, in every package.** On .NET 10 and later, code that awaits one twice, or reads its result before it completes, may have appeared to work until now and can now throw or get another call's result. To await it twice or share it, call `.AsTask()` once. Also on .NET 10 and later, a failed `ValueTask` from a method pooled in this release that is never awaited no longer raises `TaskScheduler.UnobservedTaskException`. For methods of your own around these calls, see [Your own async methods](memory-and-pooling.md#your-own-async-methods).

**A chain allocates less (`Unions`).** An operator on the task of a `DbResult<T>` or a `DbTry<T>` that has not completed now allocates one state machine less: with a synchronous step, one in place of two; with an asynchronous step that waits, two in place of three. Measured with `Then` on a synthetic input (.NET 11 x64), that is 120 bytes less per operator. `Or`, `OrDefault`, `OrNull`, `OrThrow` and `Match`, which end a chain, allocate as before.

A step may run on the thread that completed its input, as `DbOption` steps already do; don't rely on the thread a step runs on.

**Patched dependencies of `MSSqlClient`.** `Microsoft.Data.SqlClient` 8.0.0 asks for 10.0.15 of `Microsoft.Bcl.Cryptography` and `System.Text.Json`, which the advisory [GHSA-jhxf-6qff-p2jg](https://github.com/advisories/GHSA-jhxf-6qff-p2jg) (High) covers. `MSSqlClient` 11.1.2 asks for 11.0.1: of `Microsoft.Bcl.Cryptography` on `net10.0` and `net11.0`, and of `System.Text.Json` on `net472`. A direct reference of your own to the patched 10.0.16 is not enough: restore fails with a package downgrade (NU1605, an error by default) until you move it up to 11.0.1. On `net10.0` and `net11.0` that is so for `Microsoft.Bcl.Cryptography`; on `net472`, for either of the two.

## Version 11.1.1

Faster calls with fewer allocations, and nothing to change in your code. `Open.Database.Extensions.Core`, `Open.Database.Extensions.MSSqlClient` and `Open.Database.Extensions.Unions` are `11.1.1`; `Channel` and `Dataflow` stay `11.1.0` and work with it. The umbrella package `Open.Database.Extensions` is not part of this release; its latest on nuget.org is `11.0.1`.

Publish Core 11.1.1 first, then `MSSqlClient` and `Unions`, which depend on it.

Update these together:

- **`MSSqlClient`:** 11.1.1 needs Core 11.1.1 or later. `MSSqlClient` 11.1.0 on Core 11.1.1 works, and does not get the changes below that need the package.
- **`Unions`:** 11.1.0 asks for Core 11.1.0 exactly, so it cannot sit beside Core 11.1.1 (NuGet warns, NU1608, or fails the restore, NU1107). Take `Unions` 11.1.1 with Core 11.1.1. From 11.1.1 on, `Unions` asks for Core 11.1.1 or later, so a newer Core never has to wait for a new `Unions`.

**A call allocates 8 bytes less per parameter.** A definition keeps the names of its parameters once it has run twice, and a call that adds the same names in the same order keeps only its values. Two parameters save 16 bytes, three 24, seven 56 (live SQL Server 2022, against 11.1.0). A definition made for one call and dropped is 8 bytes larger, and no call costs more than before. No public API or behaviour changes.

**A `bool` or a small `int` parameter allocates no box on SQL Server.** With the `Open.Database.Extensions.MSSqlClient` package [switched on](parameters.md#when-it-starts), a `bool`, `bool?`, `int` or `int?` from -1 to 255 added with `AddParam` to a call of a definition shares one box for each value: 24 bytes less for each (96 for the four of a call, measured on SQL Server 2022). A provider whose package did not register this is given a box of its own each time the call runs, as ADO.NET gives it. See [what a call allocates](memory-and-pooling.md#what-a-call-allocates).

**An asynchronous scalar on SQL Server allocates less.** With the `Open.Database.Extensions.MSSqlClient` package [switched on](parameters.md#when-it-starts), `ExecuteScalarAsync` on a definition, on a command and after `.Try()` reads the value through a reader, in the steps SqlClient's own `ExecuteScalarAsync` takes: 336 bytes less per call (measured on .NET 11, SqlClient 8.0.0, SQL Server 2022). The value, the exception, output parameters and return values are as before. Synchronous calls, other providers and SqlClient without the package are unchanged. Core itself knows no provider; the package tells it about `SqlCommand`.

**What changes for monitoring.** SqlClient's diagnostic events now report such a call as a reader execution, which ends when the reader opens. An error that comes with the rows or a later result (a divide by zero in a `SELECT`, a failed conversion) is reported there as a success, though the call still throws. An error before the first result (a `RAISERROR`, a failed insert) is reported as before. Row queries already behave this way.

**Package dependencies of `Core`.** `System.Collections.Immutable`, `System.Linq.AsyncEnumerable`, `System.Threading.Channels` and `Microsoft.Bcl.AsyncInterfaces` move to 11.0.1 on `netstandard2.0`, and the first three to 10.0.16 on `netstandard2.1` (`Immutable` is already there). The `net10.0` and `net11.0` builds have no package dependencies.

**Core names no provider.** What a provider package does better than ADO.NET's default, such as the scalar read above, is switched on for one command type by that package (`MSSqlClient` does it for `SqlCommand`), and a provider whose package does not is run as ADO.NET describes. The query that reads a stored procedure's parameter names from SQL Server's catalog moved from Core into `MSSqlClient`. No public API changes, and a published `MSSqlClient` 11.1.0 keeps working on this Core.

**Core keeps what published packages use.** Every Core change in CI is now checked against the published 11.x packages that use Core's internals (`MSSqlClient`, `Channel`, `Dataflow`, `Unions`): a removed or changed member that one of them uses fails the build. The check reads what members exist and their shape, not what they do, so it does not replace the tests. It is why `Unions` no longer needs the exact Core it was built with.

**Using it well.** The Core package's README has a short guide for people and coding agents (define once in a `static readonly` field, call stored procedures with `DbQuery.Procedure`, state a type once on the definition, call the terminal directly, `.Try()` for a result, measure against hand-written ADO.NET), and the docs site publishes an `llms.txt` with one line for each of its pages.

## Version 11.1.0

Parameters can be given a type, and with `Open.Database.Extensions.MSSqlClient` 11.1 a stored procedure's own declarations are used. `Core`, `MSSqlClient`, `Channel`, `Dataflow` and `Unions` are `11.1.0`; the umbrella package `Open.Database.Extensions` was not published at 11.1 (its latest on nuget.org is `11.0.1`). `Channel`, `Dataflow` and `Unions` have no changes of their own beyond moving to Core 11.1 and, for `Dataflow`, a [dependency update](#package-dependencies).

Update these together with Core:

- **`MSSqlClient`:** version 11.0.1 does not apply a size, precision or scale given to its commands.
- **`Unions`:** version 11.0.2 requires Core 11.0.1 exactly. Beside Core 11.1, NuGet warns (NU1608, an error where warnings are errors), or fails the restore (NU1107) when your project gets Core only through other packages.

### What is sent differently with the MSSqlClient package

Without the package nothing in this list happens. With it, the changes apply to stored-procedure calls made through a `DbQuery` or `DbNonQuery` that derive a parameter name or use `AddParams`, on every input parameter of such a call (one you named yourself included), for values of the declared type's family. They start before the project's first call where the source generator adds its switch-on line; on C# 9 or 10, VB or F#, with analyzers off, on a target below .NET 5, or with `OdxGenerateProviderSetup` set to `false`, at the first use of any member of the package. See [SQL Server](parameters.md#sql-server).

1. A value is sent with the procedure's declared type and size instead of the inferred one (`varchar(32)` instead of `nvarchar(3)`).
2. A string or binary value longer than the declared size now throws `ParamException`, after the procedure is read again to confirm the size, where the database cut it silently. Trailing spaces count toward the size. In a transaction, or when the size cannot be read again, the value is sent as before.
3. A `DateTime` for a `datetime2` parameter keeps its full precision; it was sent as `datetime`, rounded to about 3 ms. For a `date` parameter it keeps its own day (a time just before midnight was rounded into the next day), and a date before 1753 can be sent.
4. A string for a `varchar` parameter is converted to the code page by SqlClient instead of by the database.
5. A `null` whose argument type is of the declared type's family is sent with the declared type.

A value outside the range of a `money`, `smallmoney` or `smalldatetime` parameter is still refused, now by SqlClient (`OverflowException`) instead of with `SqlException`. A `decimal` takes only its type from the procedure, so it is rounded and refused as before.

To decide a parameter yourself, state its type and size with `ParamType`.

### Typed parameters

- **`ParamType` on a `DbQuery` or `DbNonQuery`** declares a parameter's type, size, precision and scale once, or configures the provider's parameter with a delegate. `AddParam(name, value, DbType, ...)` gives them on a call, and the command form's `AddParam`, `AddParamIf` and `Param` take size, precision and scale. These work with `Core` alone. `MSSqlClient` adds the `SqlDbType` forms. See [Give a parameter its type](parameters.md#give-a-parameter-its-type).
- **A string or binary value longer than a size you state throws `ParamException`** before anything is sent. `ParamException` is a new `InvalidOperationException`.
- **A `ParamType` name that the command text or the procedure does not declare throws.**
- **The `Param` record struct has `Size`, `Precision` and `Scale`,** so its `ToString` and equality include them. A command class of your own that overrides `AddParams` does not apply them until it is updated.

### Stored-procedure parameter names

- **A timeout or deadlock no longer makes the next call read the names again** (with `MSSqlClient`), nor, on .NET 10 and later, does a failure the provider marks transient. A `ParamException` does not either. See [Parameter names are read once](parameters.md#parameter-names-are-read-once).
- **When the execute call of a `DbQuery` or `DbNonQuery` throws something other than a `DbException`** (SqlClient refusing a value), the next call now reads the names again. A cancellation reported as `OperationCanceledException` and a `ParamException` keep them.

### Async calls and generated readers

- **Await a `ValueTask` the library returns once.** On .NET 10 and later a call that suspends no longer allocates Core's async state machines: they are pooled, so a second `await` can throw or give another call's result. To await it twice or share it, call `.AsTask()` once. The `netstandard` builds, which .NET Framework, .NET 8 and .NET 9 applications use, are unchanged.
- **Generated row readers are marked `[GeneratedCode]` and excluded from code coverage.**

### Package dependencies

`System.Threading.Tasks.Dataflow` (`Dataflow`) moves from 11.0.0 to 11.0.1. On `netstandard2.1` it moves from 10.0.15 to 10.0.16, and so does `System.Collections.Immutable` (Core). The other dependencies of the packages are the same as in 11.0.1.

## Unions 11.0.2

Only the `Open.Database.Extensions.Unions` package changes, to `11.0.2`. Core and the other packages are unchanged, and the Unions package still pins Core `11.0.1` exactly.

A result now has only the cases that can happen. A call that cannot give no row returns a `DbTry<T>` (the value or the exception) where 11.0.1 returned a `DbResult<T>`. A new `DbOption<T>` is the value or `None`. An operator exists only while the case it acts on does: one that removes a case returns the smaller type, and when one case is left the chain gives the plain value. A `DbTry<T>` and a `DbOption<T>` convert to a `DbResult<T>` where you write that type. See [Unions](unions.md).

### Breaking changes: compile errors

- **Fourteen terminals return a `DbTry<...>`:** `ToListAsync`, `ToArrayAsync`, `ToImmutableArrayAsync`, `ToHashSetAsync` (2 overloads), `ToDictionaryAsync` (4 overloads), `AnyAsync`, `CountAsync`, `ExecuteNonQueryAsync`, `ExecuteReturnAsync<T>` and `ExecuteOutputAsync`. `FirstAsync`, `SingleAsync` and `ExecuteScalarAsync` still return a `DbResult<T>`. A `switch` that has a `None` arm for them no longer compiles (CS8121).
- **Operators absent on the smaller types.** On a `DbTry<T>`: `OnNone`, `OrElse(() => ...)`, `Or`, `OrDefault`, `OrNull`, `OrThrow(none)` and `Match` with a `none` handler. On a `DbOption<T>`: `OnFailure`, `Catch`, `OrElse(ex => ...)`, the three-handler `Match`, `Match(value, failure)`, `IsFailure`, `Error` and the per-item operators.
- **Catch-all `Catch` returns a smaller type:** a `DbOption<T>` on a `DbResult<T>`, and the plain value on a `DbTry<T>`. A second `Catch` or an `OnFailure` after it does not compile: put `OnFailure` and `OnSuccess` before the `Catch`.
- **`OrElse(() => ...)` on a `DbResult<T>` returns a `DbTry<T>`** when the function cannot give `None`: it returns a value or an exception, or only throws. `OnNone` or a `None` arm after it no longer compiles.
- **A task does not widen.** A `DbTry<T>` converts to a `DbResult<T>`, but a `ValueTask` of one does not. A method declared to return `ValueTask<DbResult<List<T>>>` that returns `query.Try().ToListAsync(ct)` without awaiting it is error CS0029, and so is the task of that `OrElse` or of a catch-all `Catch`. Change the declared type, or make the method `async` and `await` the call.
- **`OrElse(() => ...)` where `T` is `object`, `dynamic`, `ValueType` or `IUnion`** can be error CS0121, ambiguous, because a result converts to such a `T` and back. Give the lambda a return type: `OrElse(DbResult<object> () => ...)`.

### Breaking changes: no compiler message

- **A catch-all `Catch` handler that throws now leaves the chain.** In 11.0.1 the exception became the failure case. The result of a catch-all `Catch` has no failure case to hold it, so the exception is thrown from the chain, like a `throw` inside a `catch` block.
- **`OrElse(() => default)` on a `DbResult<T>` now gives `default(T)` as a value,** in a `DbTry<T>`. Write `default(DbResult<T>)` for the old meaning. For a reference type the compiler can now warn that a `null` is returned (CS8603).
- **A result held as `object` or `IUnion` is a `DbTry<>` or a `DbOption<>`** where the call now returns one (the fourteen terminals, that `OrElse`, a catch-all `Catch`), so `is DbResult<...>` is `false` for it.

### Cancellation, a reminder

This is 11.0.1 behaviour and has not changed: when the terminal's token is canceled while the call runs, the call throws `OperationCanceledException` with the provider's exception inside, so a `catch (SqlException)` or a `SqlException` arm that used to see it will not. See [Cancellation](unions.md#cancellation).

### Migrating from 11.0.1

| 11.0.1 code | Now | Fix |
|---|---|---|
| `await q.Try().ToListAsync(ct) switch { List<T> l => l, None or Exception => [] }` | `None or` is CS8121 | `.Catch(static ex => [])`, or an `Exception` arm alone |
| A `None` arm after `CountAsync`, `AnyAsync`, `ExecuteNonQueryAsync` and the other `DbTry` terminals | CS8121 | delete the arm; remove the `UnreachableException` |
| `DbResult<List<T>> r = await q.Try().ToListAsync(ct);` | still compiles | the value widens to a `DbResult<T>`; write `DbTry<List<T>>` to keep the smaller type |
| `result.OnNone(...)`, `result.Or(...)`, `OrDefault()` on a `DbTry<T>` | CS0411 or CS1929 | the call cannot return no row: delete it, or write `DbResult<T>` where you want `None` |
| `ValueTask<DbResult<T>> M() => ...` around a call that now gives the task of a smaller type | CS0029 | declare the smaller type, or `async` and `await` |
| `.Catch(recover).OnFailure(...)`, `.Catch(a).Catch(b)` | CS0411 or CS1929 | `OnFailure` and the typed `Catch` go before the catch-all `Catch` |
| `Catch(recover)` that returned a `DbResult<T>`, now a `DbOption<T>` or `T` | a `DbResult<T>` variable still compiles; `var` changes type | `Or(...)`, `OrDefault()` or a `switch` on the `DbOption<T>` ends it |
| `Catch(ex => throw ...)` | the throw leaves the chain | return the value or handle the exception outside |
| `OrElse(() => default)` on a `DbResult<T>` | `default(T)` as a value | `OrElse(() => default(DbResult<T>))` |
| `OrElse(() => ...)` on a `DbResult<object>` (also `dynamic`, `ValueType`, `IUnion`) | CS0121 | `OrElse(DbResult<object> () => ...)` |
| `result is DbResult<T>` on a terminal result held as `object` | `false` | test `DbTry<T>`, or `DbOption<T>` after a catch-all `Catch` |
| `ex => 5` in `OrElse` on a `DbTry<T>` | stays a `DbTry<T>`; the failure case remains | use `Catch` for a value in place of every failure |

## Version 11.0.1
A dependency update, and the `Open.Database.Extensions` meta-package is published again (below). The public API and what Core, Channel and Dataflow do are unchanged; the dependencies of the shipped packages are at the newest version that supports each target framework they are built for; the one exception, `netstandard2.1`, is explained below.

### The `Open.Database.Extensions.Unions` package

`Open.Database.Extensions.Unions` is a new package, `11.0.1`, a stable release, and it needs .NET 11. After `.Try()`, a call returns a `DbResult<T>`: the value, `None` (no row), or the exception that was thrown, as a C# union you `switch` on. `OnSuccess`, `OnNone` and `OnFailure` run a side effect for one case and pass the result on. Nothing in the other packages changes: a call without `.Try()` behaves as before. See [Unions](unions.md).

### The `Open.Database.Extensions` package

`Open.Database.Extensions` is published again. It is a meta-package: it installs `Open.Database.Extensions.Core` 11.0.1 and nothing else, so it is the same library as installing Core directly, and Core's source generator and build targets reach a project that references only the meta-package. Version 11.0.0 published four packages (Core, MSSqlClient, Channel, Dataflow) and not this one.

### Dependencies of the packages

| Package | Used by | 11.0.0 | 11.0.1 |
|---|---|---|---|
| `Microsoft.Data.SqlClient` | `MSSqlClient` (`net472`, `net10.0`, `net11.0`) | 7.1.1 | 8.0.0 |
| `System.Security.Cryptography.Pkcs` | `MSSqlClient` | 10.0.14 | 11.0.0 |
| `System.Linq.AsyncEnumerable`, `System.Threading.Channels`, `System.Collections.Immutable` | Core, on `netstandard2.0` and `netstandard2.1` | 10.0.14 | 11.0.0 on `netstandard2.0`; 10.0.15 on `netstandard2.1` |
| `Microsoft.Bcl.AsyncInterfaces` | Core, on `netstandard2.0` | 10.0.14 | 11.0.0 |
| `System.Threading.Tasks.Dataflow` | Dataflow | 10.0.14 | 11.0.0 on every target but `netstandard2.1`; 10.0.15 on `netstandard2.1` |

`System.Memory` and `System.Threading.Tasks.Extensions` (Core, `netstandard2.0`) are at 4.6.3, their newest version.

**Why `netstandard2.1` stays on 10.0.15.** .NET 8 and .NET 9 projects take the `netstandard2.1` build. The 11.0.0 `System.*` packages warn at build time for those projects ("doesn't support net8.0"), so that build takes the newest 10.0.x until .NET 8 and .NET 9 are out of support. Every other target takes 11.0.0. A reference is a minimum: a project of your own can resolve a higher version.

**What a consumer sees.**

- A .NET Framework project (it takes the `netstandard2.0` build) gets the 11.0.0 `System.*` packages, and `Microsoft.Bcl.AsyncInterfaces` 11.0.0.
- A project that references `MSSqlClient` gets `Microsoft.Data.SqlClient` 8.0.0. Read the SqlClient 8.0.0 release notes before you upgrade; the changes most likely to reach a program that uses this package are the minimum runtime and the connection defaults below. `net472` still works (SqlClient 8.0.0 ships a `net462` build), and so do `net10.0` and `net11.0`.
- SqlClient 8.0.0 needs .NET 10 or later on modern .NET. `MSSqlClient` targets `net472`, `net10.0` and `net11.0` (as in 11.0.0), so a .NET 8 or .NET 9 project could not use it before and cannot now.
- Connection defaults changed in SqlClient 8.0.0: `MultiSubnetFailover` is on by default, `UseOverallConnectTimeoutForPoolWait` is on by default (a connection that waits for the pool can time out sooner), and `TransparentNetworkIPResolution` is off by default on .NET Framework. Azure attestation moved to the `Microsoft.Data.SqlClient.Extensions.Azure` package, SQL Server 2005 and the Type System Version setting are gone, and `SqlParameterCollection.RemoveAt` throws another exception type for an index out of range. A SqlClient 8.0 build raises the warning `SQLCLIENT001` for a mixed set of SqlClient family package versions.

### The source generator

Core now ships the generator twice, built from the same sources: against Roslyn 4.14 in `analyzers/dotnet/roslyn4.14/cs` and against Roslyn 5.12 in `analyzers/dotnet/roslyn5.12/cs`. NuGet gives a project the highest folder its compiler supports, so a compiler that supports Roslyn 5.12 (the .NET 11 SDK) loads that build, an older SDK or Visual Studio loads the Roslyn 4.14 build, and a compiler older than Roslyn 4.14 loads neither, as before. Both builds come from the same sources, and the generator tests run against both.

### Internal changes in Core

Internal changes for the upcoming Unions package; no public change.

### Tools used to build and test

Not shipped; the main ones. `Microsoft.SourceLink.GitHub` 11.0.100, `Microsoft.CodeAnalysis.PublicApiAnalyzers` 5.6.0, `Microsoft.CodeAnalysis.Analyzers` 5.12.0, `Microsoft.NET.Test.Sdk` 18.12.0, `xunit.v3` 4.0.4, `xunit.runner.visualstudio` 4.0.2, `coverlet.collector` 10.1.1, `Microsoft.Data.Sqlite` 11.0.0 (10.0.15 in the `net472` consumer test project, because 11.0.0 supports .NET 10 and later only), `Microsoft.CodeAnalysis.CSharp` 5.12.0 in `Core.Tests` (`Generator.Tests` uses 4.14.0, and 5.12.0 when it runs against the Roslyn 5.12 generator build), `CommunityToolkit.Mvvm` 8.4.2, `docfx` 2.82.0 (`.config/dotnet-tools.json`). The NuGet package versions of the repository are in `Directory.Packages.props`; a project states a `VersionOverride` where it needs another. With xunit.v3 4.x the tests run through Microsoft.Testing.Platform: `dotnet test --project <project>` (`global.json` selects the runner).

## Version 11.0.0

There is no version 11 of the `Open.Database.Extensions.SqlClient` package (`System.Data.SqlClient`): use `Open.Database.Extensions.MSSqlClient` for SQL Server. The last release of the old package, 10.3.0, works with Core 10.x only, not with Core 11.

Version 11.0.0 is the first release of version 11 that is not a release candidate. What it is, and how to move a 10.x codebase to it, is in [Coming from earlier versions](whats-new-11.md). The changes made to it after the last release candidate are at the start of [Version 11 release candidates](#version-11-release-candidates), because only a project that used a release candidate needs them.

## Version 11 release candidates

Only for a project that used a release candidate (`11.0.0-rc.N`): what changed from one to the next, newest first. It starts with 11.0.0 itself. A project that starts with 11.0.0 does not need this section.

### Changes in 11.0.0 since rc.18

- **Changed: a return code read on a text command or a text definition no longer throws.** `ExecuteReturnAsync<T>()` on a call of a `DbNonQuery.Text` definition, a `ReturnValue` member in `ExecuteOutputAsync<TOut>()` on a text command or in `Output<TOut>()` on a text definition, and `CaptureReturn` (or a captured model with a `ReturnValue` member) on a text command or a text definition threw `InvalidOperationException` ("needs a stored procedure"); they now run and give what the provider reports for a text command (SQL Server: 0, and `RETURN n` in text is a server error). A return code comes from a stored procedure called by name; from text, read it with `EXEC @r = dbo.p` and an output parameter. The command of the SQL Server package is the exception: the next item.
- **Changed: the SQL Server command refuses a return code on a text command.** On an `ExpressiveSqlCommand` whose type is text, `ExecuteReturnAsync()`, `ExecuteReturnAsync<T>()` and `ExecuteReturn()` ran and gave 0 (`RETURN n` in text was a server error), and a `ReturnValue` member in `ExecuteOutputAsync<TOut>()` and `CaptureReturn` threw `InvalidOperationException` with a message about stored procedures; all of them now throw `InvalidOperationException` before a connection is used, and the message says to call the procedure by name or to read the code with `EXEC @r = dbo.p` and an output parameter. A stored procedure called by name is unchanged, and so is a definition (`DbNonQuery.Text`) on a `SqlConnection`, which gives what SQL Server reports.
- **Changed: `ExecuteReturnAsync<T>()` on a command refuses at the call.** A token that is already canceled, a capture of the return code beside the call, and the refusals above are thrown by the call itself, as `ExecuteReturnAsync()` already did, instead of by the returned task.
- **Changed: `MatchingOrdinals` takes the first column of a name that more than one column has.** With duplicate names in a result set, `MatchingOrdinals(sort: false)` gave the last of the columns and `MatchingOrdinals(sort: true)` gave all of them; both now give the first one, as `GetOrdinal` does, so the two modes agree and a name is one column. To read another column of the same name, alias it in SQL.
- **Fixed: `AddParameter(name, value, type, direction)` accepts a `null` name for a return value.** It threw `ArgumentNullException` for a `null` name whatever the direction, though a return value needs no name and `AddParameterType` already accepted it; it now adds an unnamed return parameter, as `AddParameterType` does, and still throws for any other direction.
- **Fixed: a canceled parameter-name lookup is no longer remembered as "no names".** When the call was canceled while the provider's `GetSchemaAsync` threw `ArgumentException`, `NotSupportedException` or `NotImplementedException`, the lookup took that as "the provider reports no names" and kept it, so later calls of the procedure did not look again; the call ends canceled (`OperationCanceledException`) and nothing is kept, as for the output-parameter metadata.
- **Changed: constructing a command or calling `Command` or `StoredProcedure` on a transaction that has no connection throws `InvalidOperationException`.** The constructors that take a transaction (`ExpressiveCommand`, `ExpressiveDbCommand`, `ExpressiveSqlCommand`) and the `Command` and `StoredProcedure` extensions of `IDbTransaction` and `DbTransaction` threw `ArgumentNullException` named `connection` for a transaction that has completed; they now throw `InvalidOperationException`, with a message that says the cause and the fix, as `CreateCommand` does. A `null` transaction still throws `ArgumentNullException` named `transaction`.

### Changes since rc.17

- **Removed: the protected `PrepareCommand(TConnection)` and `ConnectionProvider` of `ExpressiveCommandBase`.** A class of your own that derives from `ExpressiveCommandBase` and called one of them no longer compiles. There is no replacement: a terminal builds the command when it runs, and a subclass that needs the connection, pool or factory keeps its own reference to what it passed to the base constructor.
- **Changed: a procedure with a schema in its name has its parameter names read once per server and database, not once per source of connections.** A command or query of the library's own types that runs on a `DbConnection` which reports both its server (`DataSource`) and its `Database` finds the names of `dbo.get_author` there, whichever connection, factory, pool or transaction it was made from, so a connection created for each call no longer asks the database every time. The names are kept for the life of the process, for connections of one kind of provider (one connection class); up to 1024 procedures are shared, and past that new names stay with their source and nothing is dropped. A name without a schema, an answer of no names, a connection that reports no server or no database, and a command class of your own stay with the source of the connections, as before. The parameter modes and scales that the output-parameter check reads are shared the same way. What to know: every login of the process sees the names (a name that matches no parameter throws with the list of what the procedure declares); a server is told by the name it reports; a test fake that reports a fixed server name shares names with every other such fake, so give each its own name or none; and a failure that forgets the names forgets them for every connection. See [Parameter names are read once](parameters.md#parameter-names-are-read-once).
- **Fixed: a command made from a factory, a pool or a function read a procedure's parameter names again for every command.** A command made from a factory or pool that implements only the non-generic interface, or from a `Func<IDbConnection>` or a `Func<SqlConnection>` through `Command` or `StoredProcedure`, kept a separate cache per command, so the first run of every command asked the database for the names. Commands made from the same factory, pool or function now share one cache. Different factories, pools and functions still do not share. A function is told apart by the object its method belongs to: lambdas that capture nothing, in one class, are one source and share; a lambda that captures a local variable or a parameter and is built again for each call is a new source each time, so keep one factory for the application.
- **Fixed: a stored procedure's parameter names with an ordinal that is not a number.** A row of the `ProcedureParameters` schema collection whose `ORDINAL_POSITION` is not a number that fits an `int` failed the call that looks up the names; the row is now skipped, and the other parameters are still found.
- **Fixed: `UsingAsync` on a factory or a function disposes the connection asynchronously.** It called `Dispose`; a connection that implements `IAsyncDisposable` (every `DbConnection`) is now disposed with `DisposeAsync`, as the connection scopes do, and any other connection with `Dispose`.
- **Changed: `AddReturnParameter` treats a blank name as no name.** The overload that takes a `DbType` (and the SQL Server one that takes a `SqlDbType`) threw `ArgumentException` for an empty or white-space name; like the overload without a type, it now adds an unnamed return parameter, as it does for `null`.
- **Fixed: the name of the `ArgumentNullException` from `AsGeneric(IDbConnectionPool)`.** A `null` pool threw with the parameter name `source`; it is now `connectionPool`.
- **Changed: more exception messages say what to do.** A blank command (on `CreateCommand` of a connection too), a blank parameter name, a negative count or index, a type with no public constructor given to `Map<T>()`, a mapping with no property name, parameter names that collide, a parameter name that cannot be derived from an argument, and a stream enumerated a second time each name the cause and the fix.
- **Changed: `CreateCommand`, `CreateTextCommand` and `CreateStoredProcedureCommand` on a transaction that has no connection check the connection first.** With a null or blank command text as well, they now throw the `InvalidOperationException` for the missing connection; before, the text was checked first and `ArgumentException` was thrown.

### Changes since rc.16

- **Generated row readers for `DbQuery` too.** A plain `Map<T>()` on a `DbQuery`, a `DbQuery<TParams>` or a query bound with `Using` now gets its row reader written at build time, as on a command or a reader; before, it used the runtime map. The runtime map's conversions are therefore no longer applied there: see [Generated readers](generated-readers.md) for the differences and the switch.
- **New: output parameters are checked against the procedure's metadata before the run.** When the database reports a procedure's parameters (the ADO.NET `ProcedureParameters` schema collection, which SQL Server answers), a call that reads output parameters throws `InvalidOperationException` before the command runs if a member reads a parameter whose mode is `IN` (an input parameter), or if a `decimal` member declares a scale lower than the parameter's (the value would be rounded); a higher scale passes, and no precision is checked. The metadata is read once per procedure, only for such a call, and only checks: it never fills a value, a type or a scale. Without it the call runs as before and the provider's own error applies (SQL Server: 8162 for an output on an `IN` parameter). See [Output parameters](output-parameters.md).
- **Fixed: a cancel during `AsAsyncEnumerable(pool)`.** On a `DbDataReader`, `AsAsyncEnumerable(arrayPool)` with a pool (the form that reads every column) did not pass its token to `ReadAsync`, so a read the provider cancelled threw out of the enumeration. It now ends the enumeration quietly with the rows already yielded, as the other forms do.
- **Fixed: `CreateCommand` on a `SqlTransaction` that has no connection throws `InvalidOperationException`.** The SQL Server package threw `ArgumentNullException` named `connection`; both packages now throw `InvalidOperationException`, with a message that says the cause and the fix. `CreateTextCommand` and `CreateStoredProcedureCommand` follow.
- **Fixed: a failed read through `ToChannel` or `ToChannelReader` was also raised as an unobserved task exception.** The failure reached the channel, as documented, but the read's task was dropped by the forms that do not return the count, so `TaskScheduler.UnobservedTaskException` fired when the task was collected. The task's fault is now read, so nothing is raised; the count you ask for with `ToChannel(out Task<long> readCount)` still throws when awaited.
- **Removed: parameter directions on the fluent chain.** `AddParam` and `AddParamIf` no longer take a `ParameterDirection`; `AddReturnParam` is gone, and `AddParam(name, direction)`, `AddParamIf(condition, name, direction)`, `AddParam(name, type)` and `AddParamIf(condition, name, type)` are now compile errors that say what to do instead. The forms that took a direction after the value, `AddParam(name, value, ParameterDirection)` and `AddParam(name, value, type, direction)` (the SQL Server forms with a database type and a direction too), fail to compile with the compiler's own argument error, without a message of their own. A parameter on the chain is an input. `Param` has no `direction` constructor parameter and no `Direction` property.
- **To set a direction, or read an output:** use `ExecuteAsync(command => ...)` with the raw `AddParameter`, `AddParameterType` and `AddReturnParameter` extensions, or read the output with `ExecuteOutputAsync`.
- **Changed: `AddParam(name, (byte)0)` on the SQL Server command is an ambiguous call.** A constant zero of type `byte` used to bind silently to the direction overload; it now fails to compile (CS0121). Pass a variable, or give the database type, `AddParam(name, value, SqlDbType.TinyInt)`. Calls that never passed a direction compile unchanged.
- **Read output parameters: `ExecuteOutputAsync<TOut>()`.** It maps a command's output parameters and return code into a model by name, with the `Map<T>()` rules; `ExecuteOutputAsync<T>(name)` reads one value, and `CaptureOutput(out DbCapture<T> value, name)` captures one; a name finds its parameter the way `AddParam`'s name does (exactly, else ignoring case, else ignoring case and underscores, else without a common prefix such as `p_`), so `"totalCount"` finds `@total_count`. A `decimal` declares its SQL type: `[Column(TypeName = "decimal(p,s)")]` on a member, or `ExecuteOutputAsync<decimal>(name, precision, scale)` (`ExecuteOutputDecimalAsync`) for one value. See [Output parameters](output-parameters.md).
- **New: captures, output parameters beside rows.** `CaptureOutput` (a model, one value, or a `decimal` with its precision and scale), `CaptureOutputDecimal` and `CaptureReturn` on an expressive command, a mapped query and its `Skip` and `Take` views give a `DbCapture<T>` as an `out` argument; the async terminal fills it, and a stream fills it when its loop ends, a `break` included. A capture runs once and needs an async terminal; a query's run fills the captures its command has when the run starts, including one added after `Map`. Misuse throws at the call, except that the return code of a command that is not a stored procedure is refused when the run starts: `NotSupportedException` on a query that does not read from an expressive command, `InvalidOperationException` otherwise. A command whose type re-implements `IExecuteReader` is refused too, as `NotSupportedException` on a query capture and `InvalidOperationException` when a command capture runs. See [Output parameters beside rows](output-parameters.md#output-parameters-beside-rows).
- **New: definitions declare and read outputs.** `DbNonQuery.Procedure(name).Output<TOut>()` declares that a write reads its output parameters and return code into a model; `Output<T>(name)`, `Output<decimal>(name, precision, scale)` and `OutputDecimal(name, precision, scale)` read one value. A bound call reads it with `ExecuteOutputAsync()`, and `ExecuteReturnAsync<T>()` reads a stored procedure's return code. The model is checked when the definition is declared; `Params<TParams>()` combines with `Output` in either order. See [Output parameters](output-parameters.md).
- **New: captures on the calls of a stored definition.** `CaptureOutput`, `CaptureOutputDecimal` and `CaptureReturn` go on the call that `Using` and `AddParam` make from a definition: a mapped query, a write or a scalar. A capture is per call, never on the stored definition. It takes the name of its variable, as in `CaptureOutput(out DbCapture<int> total)`, with the name passed last when it differs. See [Output parameters beside rows](output-parameters.md#output-parameters-beside-rows).
- **New: `ToArrayAsync` and `ToImmutableArrayAsync` on a `DbDataReader`.** Like `ToListAsync(transform)`, they read the remaining rows of the current result set through an asynchronous transform into pooled chunks and copy them once, into an array of exactly their number; on .NET 8 and later the immutable array wraps that array and does not copy it again (on .NET Standard it is a copy).
- **Changed: the collecting terminals clear their value rows when no pool is offered.** `ToList`, `ToArray`, `ToImmutableArray`, `ToHashSet` and the dictionaries, asynchronous and synchronous, on a view or on a `DbDataReader`, copy their rows out and never show their pooled arrays, so they hide their pooling: a query that does not call `UsePool` now always clears the used rows of those arrays before they go back, plain value rows included, whatever the `Open.Database.Extensions.ClearPooledArrays` switch says. `UsePool(pool, clearOnReturn)` is followed as before, so `clearOnReturn: false` still keeps the rows. Rows that hold references were always cleared. The buffers and streams are unchanged: their default is still not to clear value rows. A chunk of 128 KB or more is cleared in the background, as before, and the allocation of a call is the same.
- **Changed: the synchronous `ToList()` reads into pooled chunks, as `ToListAsync` does.** On a view or a reader it grew a list of its own, and so allocated the growth as well as the result and rented no pooled array; it now reads into the chain of pooled arrays and copies the rows once into a list of exactly their number, so the copy-out clearing above applies to it too. The growth is gone: 100,000 `int` rows allocate about 400 KB instead of about 1.05 MB, and 1,000 rows about 28.8 KB instead of 33.2 KB.
- **New: `WithOptions(QueryOptions)` sets the four switches of a mapped query at once.** `QueryOptions` is a flags enum (`None`, `AsyncReads`, `SingleResult`, `CancelOnEarlyStop`, `SequentialAccess`), and `WithOptions(x)` on `MappedQuery<T>` (also after `Skip` or `Take`), `MappedCommand<T>`, `MappedDbQuery<T>` and `MappedDbQuery<TParams, T>` is the same query as the calls that set those switches one by one. It sets, it does not add: a switch that is not in the value is off, also one a command chose before `Map` (`SingleResult()`, `AsyncReads()`), so `WithOptions(QueryOptions.None)` turns all of them off. A value with a bit that is no switch throws `ArgumentOutOfRangeException` that names the valid ones. The four methods keep working as before.
- **Changed: several exception messages now say what to do.** A blank command, a command whose type does not match the connection's provider, concurrent use of a single connection, a reader of the wrong type and a transaction without a connection each name the cause and the fix. The messages of a captured `ExecuteReturnAsync` show the typed form of the call (`ExecuteReturnAsync<int>()`), as the uncaptured one does.
- **Changed: `AsSourceBlock` with options whose own `CancellationToken` is already canceled.** The block is created completed, and its pass now ends without running the command; before, it ran the query and stopped at the first row. The block ends canceled either way. A canceled token passed to the call itself still throws `OperationCanceledException` at the call.

### Changes since rc.15

- **Changed: sequential access is opt-in.** The library reads with the default access mode on every path; it no longer asks for `CommandBehavior.SequentialAccess` itself, as `Map<T>()`, `AsObjectArrays()`, `AsDictionaryRows()`, `AnyAsync`, `CountAsync` and `LoadTable`/`LoadTables` did, and the default `behavior` of `ToDataTable` and `ToDataTables` on an `IDbCommand` is now `CommandBehavior.Default`. SqlClient's default mode reads each row whole before your code reads it. Call `SequentialAccess()` on a command, a mapped view or a definition to opt in, above all for very large values; with `AsyncReads()` on such a value, opt in. See [Sequential access](expressive-commands.md#sequential-access-for-very-large-values).
- **New: generated row readers, on by default.** The Core package carries a source generator: with C# 12 or later and the .NET 9.0.300 SDK or Visual Studio 17.14, or newer, a plain `Map<T>()` on a command or a reader gets its row reader written at build time. A generated reader reads each member with the provider's getter for the member's type, as a hand-written reader does, and does not make the runtime map's conversions; a model that declares every column's ordinal is read by position, unchecked. `<OdxGenerateMaps>false</OdxGenerateMaps>` switches it off. See [Generated readers](generated-readers.md).
- **Stored-procedure parameter names are read once and kept, an answer of no names included.** A call that cannot be built, or that the database rejects, forgets them and the next call reads them again. The kept names do not expire, and an argument they lack does not read them again before the call. See [Parameter names are read once](parameters.md#parameter-names-are-read-once).
- **Loop over a pooled buffer while it reads.** `AsAsyncEnumerable()` on what `ToPooledBuffer` returns gives its rows as a stream while the query is still running; each loop starts at the first row, and the rows can be looped over again until the buffer is disposed. Rows arrive an array at a time (16 rows, then 32, and so on). `Items` is unchanged. See [looping over the buffer](async-buffers.md#looping-over-the-buffer).

### Changes since rc.14

- **`Stream(stallTimeout, cancellationToken)` and `StreamBuffered(stallTimeout, 0, cancellationToken)` read each row when your loop pulls it, on your own thread, and read nothing ahead.** There is no channel and no producer thread. A row costs no thread hop when the next one is ready. A synchronous row read blocks the loop's thread unless the query asks for `AsyncReads()`; a cancel while your loop holds a row is seen at the next pull. A stall still ends the stream with a `TimeoutException` on the next pull. `StreamBuffered` with a buffer of 1 or more is unchanged. See [the three ways to read rows as they arrive](mapping.md#terminals).
- **New: `DbNonQuery` and `DbQuery.Scalar<T>()`.** A `DbNonQuery` (`DbNonQuery.Text(sql)` or `DbNonQuery.Procedure(name)`, with `SetTimeout`) is a write defined once; `ExecuteNonQueryAsync` returns the row count the provider reports (-1 is possible, for example with `SET NOCOUNT ON`). `Scalar<T>()` on a `DbQuery` gives a `ScalarDbQuery<T>`; `ExecuteScalarAsync` returns the first column of the first row, converted as `Map<T>()` does: NULL or no row is `null` for a nullable or reference `T`, and throws `ValueMappingException` for a non-nullable value type. Both bind like a `DbQuery`: `Using(connection | transaction | pool | factory)`, then `AddParam` (named, or derived from the argument) or `AddParams`, before or after `Using`, or typed with `Params<TParams>()`. The connection is opened late, and only a connection the call opened is closed, also when the call throws. The terminals are extension methods, so add `using Open.Database.Extensions;`. Output and return parameters are not supported. See [Writes and scalars](expressive-commands.md#writes-and-scalars).

  ```csharp
  static readonly DbNonQuery SetTitle = DbNonQuery.Text("update Posts set Title = @title where Id = @id");
  int rows = await SetTitle.Using(factory).AddParam(title).AddParam(id).ExecuteNonQueryAsync(ct);
  int count = await PostCount.Using(factory).AddParam(authorId).ExecuteScalarAsync(ct); // PostCount: DbQuery.Text(...).Scalar<int>()
  ```
- **New: `Params<TParams>()` on `MappedDbQuery<T>`.** Typed parameter values are given before or after `Map<T>()`, in either order, as on `DbQuery`; it returns a `MappedDbQuery<TParams, T>`.
- **`ColumnOrdinal` replaces the `(string Name, int Ordinal)` tuple** in `GetOrdinalMapping`, `MatchingOrdinals`, the three `OrdinalMapping` overloads and the three `ToDictionary(ordinalMapping)` overloads. It is a `readonly record struct` built with `new ColumnOrdinal(name, ordinal)`, with get-only `Name` and `Ordinal`, value equality, `Deconstruct`, and `ToString()` returning `(name, ordinal)`. `.Name`, `.Ordinal` and deconstruction compile unchanged; there is no tuple conversion and no ordering, so sort by `.Ordinal` or `.Name`. A `default(ColumnOrdinal)` has a `null` `Name`, and a method that reads columns throws `ArgumentException` when given one; the constructor throws `ArgumentNullException` for a `null` name.
- **New, opt-in: `CancelOnEarlyStop()` cancels the command when a terminal stops with rows left.** SQL Server sends every row of a result, the ones you did not ask for included; with the opt-in, `First`, `FirstOrDefault`, `AnyAsync`, `Single` on a second row, `Take(n)` at its limit, `Take(0)`, and a stream that is broken, disposed, stalled or canceled cancel the command before the reader closes, so the rest are discarded. It is off unless you call it: without it nothing changes. It is on mapped queries, on the results of `Skip` and `Take`, on mapped commands and on mapped definitions (`MappedDbQuery<T>` and `MappedDbQuery<TParams, T>`), six methods in all. Use it when the query can return far more rows than the terminal needs and the SQL cannot limit them: on SQL Server LocalDB, `FirstOrDefaultAsync` over 3 million rows took 202 ms without it and 0.4 ms with it, and `SingleResult()` alone took the same 202 ms. Do not use it for a `TOP 1` or key lookup: a one-row lookup took about 80 microseconds either way. After a cancel, a later statement of the batch may or may not run, and its error is not reported. It throws `InvalidOperationException` before the command runs when the command has a `Transaction`, an output, input-output or return-value parameter, an ambient `TransactionScope`, or a source with no command; a `BEGIN TRAN` or `XACT_ABORT` inside the SQL cannot be detected. See [Stopping early](stop-early.md).

  ```csharp
  Post? newest = await DbQuery.Procedure("GetPostsNewestFirst")
      .Using(factory)
      .Map<Post>()
      .CancelOnEarlyStop()
      .FirstOrDefaultAsync(cancellationToken);
  ```
- **New: `AnyAsync()` and `CountAsync()`.** Async only, with no predicate overloads, on every mapped view and also without `Map<T>()`: on a bound `DbQuery` (also after `AddParam`) and on an expressive command. Neither maps a row or reads a column. `AnyAsync` stops at the first row, as `FirstAsync` does; without `CancelOnEarlyStop()` it still reads through the later result sets and cancels nothing. `CountAsync` reads and counts the rows here, not in the database, and honors `Skip` and `Take`; when you write the SQL, `COUNT` or `EXISTS` sends less. See [Any and count](mapping.md#any-and-count).

  ```csharp
  bool pending = await DbQuery.Procedure("GetPendingPosts")
      .Using(factory)
      .AnyAsync(cancellationToken);
  ```
- **Fixed: `GetOrdinalMapping`'s error message** listed a valid column as invalid when it was requested in different casing. The check now ignores case.
- **Fixed: `ToDictionary(columnMap)` and `ToDictionary(ordinalMapping)` with a null record** now throw `ArgumentNullException` instead of a `NullReferenceException`. A null record with an empty input used to return an empty dictionary; it now throws.
- **Fixed: a null delegate passed to `Execute` or `ExecuteAsync` on a command typed as `IExecuteCommand`** now throws `ArgumentNullException` before the connection is opened. It used to open the connection, build the command and then fail with a `NullReferenceException`. `ExecuteAsync` throws from the call itself, not through the returned task.

### Changes since rc.13

- **A NULL into a non-nullable member is an error.** It used to leave the member at its initializer or default. A NULL into `int Likes` or `string Title` now throws `ValueMappingException` naming the model and the 0-based row; a nullable member (`int?`, `string?`) gets `null`. The typed read has no NULL check, so the rule costs nothing per cell. The same holds for a single value (`Map<int>()`) and `ExecuteScalarAsync<int>()`.
- **`ExecuteScalarAsync<T>()` and `ExecuteScalar<T>()` throw `ValueMappingException` when the query returns no rows and `T` cannot hold `null`.** They used to return `default`. A nullable or reference `T` still gets `null`: for a fallback, ask for `int?` and write `(await command.ExecuteScalarAsync<int?>()) ?? -1`.
- **New: `[NullPolicy]` and `[NullValue]`** say otherwise, on the model type or on one member. `NullAction.Throw` checks and names the member, the column and the row; `NullAction.Default` keeps the initializer (a constructor parameter's declared default); `NullAction.None` is no check. `[NullValue(0)]` replaces a NULL with a constant. Each check costs one NULL test per covered member per row; a model without them reads at full speed. See [the NULL rules](correct-by-default.md#null-in-a-non-nullable-column).
- **Renamed, with no `[Obsolete]` step: `ToAsyncBuffer` is `ToPooledBuffer`, `ToAsyncBufferStream` is `ToPooledBufferStream`, and `ToBufferedAsyncStream` is `ToPooledStream`.** They behave as before; a call to an old name no longer compiles. `Stream` keeps its name.
- **New: `StreamBuffered(stallTimeout, cancellationToken)`**, and an overload that takes a `bufferSize`, on every typed view and `IMappedQuery<T>`. The read buffers up to 1,024 rows ahead of your loop and holds one more while it waits for room (`bufferSize` sets the 1,024; it counts rows, not bytes), so a loop that does slow or async work per row does not hold the read back on every row. A stall is measured once the buffer is full. A size of 0 reads as `Stream` does; a negative size throws `ArgumentOutOfRangeException`. A custom `IMappedQuery<T>` implements both overloads. See [the three ways to read rows as they arrive](mapping.md#terminals).
- **A `DbQuery` procedure whose parameter names the provider does not report is asked again only after a short while**, as a command does; it used to ask on every run.
- **`AddParamIf(false, value)` adds nothing and does not look at the argument.** It used to throw `ArgumentException` when no parameter name could be derived from the argument, even when the condition was false.
- **Docs.** The guide's statements were checked against the code, and each mismatch found is fixed.

### Changes since rc.12

The [migration guide](whats-new-11.md) lists each removal with what to call instead.

- **One way per job: the second ways are removed, with no `[Obsolete]` step.** The command shortcut terminals `ToListAsync<T>`, `ToArrayAsync<T>`, `ToImmutableArrayAsync<T>`, `ToHashSetAsync<T>`, `FirstAsync<T>`, `FirstOrDefaultAsync<T>`, `SingleAsync<T>` and `SingleOrDefaultAsync<T>` on a command are gone: call `command.Map<T>().ToListAsync(cancellationToken)` and its siblings. `AsAsyncEnumerable(n, params others)` is gone: pass `[n, ..others]` to the `IEnumerable<int>` overloads. `GetMatchingOrdinals` is gone: `MatchingOrdinals(names, sort).ToArray()`. `ConnectionFactoryToPoolAdapter` is internal: `AsPool()` returns `IDbConnectionPool` (or `IDbConnectionPool<TConnection>`).
- **Channel and Dataflow are rebuilt over `Map<T>()`** and are published with the final 11.0.0, not in a release candidate. Their extensions on readers, commands and `IExecuteReader` are removed: call `Map<T>()` first, then `ToChannelReader`, `ToChannel`, `ToTargetBlock` or `AsSourceBlock`. Channel no longer depends on `Open.ChannelExtensions`.
- **Classic command parameters.** A command built with `Command(...)` on a literal text sizes its parameter list from the `@names` the text declares, and sends an input parameter written without its `@` (or in another case) under the text's own spelling, as a `DbQuery` does. An output, input-output or return-value parameter keeps the name it was added with, so `Parameters["id"]` reads it back. Two spellings of one declared name are sent as written.
- **The raw reader's `ToListAsync(Func<IDataRecord, ValueTask<T>>)` collects into pooled chunks** and copies once into a list of exactly the number of rows, as the mapped terminals do, instead of growing a list.
- **Docs.** New pages: a controller with no service layer, and the same with minimal APIs. The XML documentation of Core and MSSqlClient says what a caller needs and what a streaming member costs; every docsite page, README and sample is cut to what a reader needs, and the README performance figures come from the recorded data.

### Changes since rc.11

The [migration guide](whats-new-11.md) groups the removals by theme, with what to call instead.

- **Everything marked `[Obsolete]` is removed, with the `Results` family and the per-row command terminals that duplicate a `Map` terminal.** `Results<T>`, `ResultsAsync<T>`, `ResultsBuffered<T>`, `ResultsFromDataTable`, `DataTable.To<T>`, the selector forms of `First`, `FirstOrDefault`, `Single`, `SingleOrDefault`, `Take`, `Skip`, `SkipThenTake`, `ToList`, `ToArray` and `ToImmutableArray`, `ExpressiveDbCommandBase.TakeAsync`, `IterateReader*`, `ForEachAsync` on commands, `QueryResultCollection<T>`, `DequeueAs<T>`, the token-first `ReadAsync`, the `bool configureAwait` overloads of `EnsureOpenAsync` and `OpenAsync`, and the protected `ExpressiveCommandBase.Concat<T>` are gone. Call `Map<T>().ToListAsync(cancellationToken)` or `Map(selector)` with the terminal you need; add `.SingleResult()` before `Map` where the old call read only the first result set. Behavior a caller will notice: `Results` and `ResultsAsync` were lazy and `ToList` buffers every row; an empty `DataTable` does not report a missing `required` column (`table.Map(map).ToList()` reports at the first row); `Take(0)` runs the command.
- **Rows without a model: `AsObjectArrays()` and `AsDictionaryRows()`.** They are mapped views like `Map<T>()` (the same terminals, `Skip` and `Take`, `SingleResult()`, `AsyncReads()`, `UsePool`, read-through and pooling) on `IExecuteReader`, `IDbCommand`, `IDataReader`, `DataTable` and the `DbQuery` definition. `DictionaryRow` is a `readonly struct` over one `object?[]` and the column names that every row of the result set shares; `row["Id"]` matches the exact name, else ignoring case, and `row.ToDictionary()` copies. A database NULL is `null`. They replace `Retrieve`, `RetrieveAsync`, `QueryResult<T>`, `QueryResultQueue<T>`, `DequeueAs<T>`, `DequeueAsMappedDictionaries`, `AsMappedDictionaries`, `FirstOrdinalResults` and `FirstOrdinalResultsAsync`, `AsEnumerable(IDataReader, ...)`, `GetValues(IDataRecord, ...)` and `GetValuesFromOrdinals`, which are removed with no `[Obsolete]` step.
- **`Core.Transformer<T>` is removed:** map with `Map<T>()`, or a `RowMap<T>` passed to `Map`. The mapped overloads of the Channel and Dataflow packages rent their row arrays from `ArrayPool<object>.Shared` and clear them on return.
- **The blocking calls are in `Open.Database.Extensions.Synchronous`.** Add `using Open.Database.Extensions.Synchronous;` where the compiler says a blocking call is missing (CS1061, CS1929). Nothing a blocking call does changes. `Execute<T>(f)` and `ExecuteReader<T>(f)` infer `T`, so a call that named `T` alone needs both type arguments or none. A command type of your own has no blocking side: a blocking call throws `NotSupportedException` and the message says to use the async call. The `ExecuteTransaction*` overloads that took the token right after the connection are removed: pass it after the callback.
- **`Stream(stallTimeout, cancellationToken)` is the one unbuffered read.** It is on `MappedQuery<T>`, `MappedQueryWithSkip<T>`, `MappedQueryWithTake<T>` and `MappedCommand<T>` and returns an `IAsyncEnumerable<T>`: lazy, enumerated once. The timeout is required: the longest the consumer may go without pulling the next row. A stalled consumer stops the read, cancels the command, closes the connection the library opened and gets a `TimeoutException` on its next pull; `Timeout.InfiniteTimeSpan` accepts an unbounded hold. It replaces `Read`, `Read<TResult>`, `ReadAsync` and `ReadAsync<TResult>` on those four views. `IMappedQuery<T>` has two members, `ToAsyncBufferStream` and `Stream`; its extension terminals are gone (call the terminal on the view), and the `IExecuteReaderSync`, `IExecuteCommandSync` and `IMappedQuerySync<T>` interfaces are not public. `MappedReader<T>` and `MappedTable<T>` keep their own `Read` and `ReadAsync`.
- **The cancellation token can be passed positionally.** Every terminal with an optional comparer, command behavior or flag has an overload that ends in `CancellationToken cancellationToken = default`: `await query.ToDictionaryAsync(post => post.Id, cancellationToken)`. The comparer or behavior on the original member is required (source-level only; compiled callers are unaffected). A bare `default` in that slot binds the token overload: `reader.ForEachAsync(handler, default)` reads with `ReadAsync`, where it bound the flag (`false`, synchronous reads) before. Pass `false` to keep synchronous reads.
- **`DbQuery` takes `Map<T>()` on the definition.** `DbQuery.Text(sql).Map<Post>()` (also `Map(RowMap<T>)` and `Map(selector)`, and the same on `DbQuery<TParams>`) is an immutable `MappedDbQuery<T>`: the map and its compiled reader live with the definition. `Using(connection | transaction | pool | factory)` returns the mapped view, and parameters go before or after `Using` with the same command either way. `PooledBuffer<T>.From(rows)` makes a finished buffer from rows you already have. A read that finds no rows completes `Items` with the shared `PooledArray<T>.Empty`, which keeps working after the buffer is disposed.
- **Decorated models are hard instructions.** `[Column(Name)]`, `[Column(Order = n)]` and `[NotMapped]` on a model are honored by the runtime map: a declared column that is missing, or not at its declared ordinal, throws `ValueMappingException` (checked once per result set, nothing per row); a declared name matches exactly or ignoring case, never by inference; `[NotMapped]` members are never read; contradictions throw `InvalidOperationException` at the call; a `RowMap<T>` pair on a member overrides its declarations.
- **The pool hand-off is by bytes.** A released chunk is cleared by the recycle bin from 128 KB of rows (rows times row size), value rows included; a smaller one is cleared in place.
- **Null arguments are refused with `ArgumentNullException`,** thrown at the call, for `IDbConnection.OpenAsync`, `AsPool`, the `Func` connection-source `Command` and `StoredProcedure` extensions, `ReadAsync` and the `DataRecord` ordinal helpers. A connection that reported `Open | Broken` is closed again after a transaction call, and the transaction `CreateCommand` extensions dispose the command if the provider refuses the transaction.
- **`DbQueryCall` is a `readonly struct`.** `DbQueryCall?` is `Nullable<DbQueryCall>`, so `== null` no longer compiles. A parameter name written by hand that the SQL text declares (with or without `@`, any case) is sent as the text writes it (`@name`); an undeclared name is sent as written; procedures are unchanged.
- **`Open.Database.Extensions.SqlClient` (System.Data.SqlClient) is not published for version 11.** Use `Open.Database.Extensions.MSSqlClient` (Microsoft.Data.SqlClient). The Channel and Dataflow packages are published with the final 11.0.0.
- **Docs and benchmarks.** The XML documentation of Core and MSSqlClient is rewritten; the `DictionaryRow` remarks say which reads allocate nothing; the pooling page has the bin proof; the library comparison is a newer run; the two LocalDB benchmark classes are gone and the SQL Server benchmark databases keep their files in the scratch folder.

### Changes since rc.10

- **A query can be defined once and bound where it runs: `DbQuery`.** `DbQuery.Text(sql)` and `DbQuery.Procedure(name)` make an immutable definition (a static field is the natural home); `Using(connection | transaction | pool | factory)` binds it to wherever it runs, and each `AddParam` returns a new immutable call. `Params<T>()` declares a struct of values the compiler checks. Parameter names are resolved as a command resolves them. The connection is opened late and closed only when the call opened it (closed or broken); a factory's connection is disposed and a pool's is given back even when the run throws; a transaction's connection is never opened or closed. See [Expressive commands](expressive-commands.md).
- **Pooled arrays follow one clearing rule.** Rows that hold references are always cleared before their array goes back to the pool; nothing turns that off. Rows without references are cleared only when you ask: per query with `clearOnReturn: true`, or for the whole app with the switch `Open.Database.Extensions.ClearPooledArrays`. Only the rows that were written are cleared, and a chunk of 128 KB or more of rows is cleared off the read path. See [Async buffers and streams](memory-and-pooling.md#pooled-memory).
- **New: `.UsePool(ArrayPool<T> pool, bool clearOnReturn)` after `Map`** chooses the pool and the clearing for one query; both arguments are required, and every pooling terminal (`ToListAsync`, `ToArrayAsync`, `ToImmutableArrayAsync`, `ToHashSetAsync`, `ToDictionaryAsync`, the buffers and streams) rents from it. An explicit `clearOnReturn: false` wins over the app-wide switch for that query, except for reference rows. Used through the `IMappedQuery<T>` interface it is honoured the same way; a query that is not ODX's own is collected without pooling.
- **Removed: the flag and pool overloads of `ToAsyncBuffer`, `ToAsyncBufferStream` and `ToBufferedAsyncStream`** (`clearOnDispose` / `clearOnReturn` and `MemoryPool<T>`). Each now takes only a cancellation token: `query.UsePool(pool, clearOnReturn: true).ToAsyncBuffer(cancellationToken)` replaces `query.ToAsyncBuffer(pool, true, cancellationToken)`.
- **New: `ConnectionScope<TConnection>`, with `EnsureOpenScope` and `EnsureOpenScopeAsync`** on a connection, a connection factory and a connection pool. The scope opens the connection if it needs it and, when disposed, lets go of it the way its source calls for: a connection you already hold is closed again if the scope opened it (never disposed), a factory's connection is disposed, a pool's is given back. `await using var _ = await connection.EnsureOpenScopeAsync(cancellationToken);` replaces the open-and-close `try`/`finally`; `scope.Connection` and `scope.PriorState` give the connection and the state it was found in, and `scope.ReaderBehavior()` adds `CommandBehavior.CloseConnection` when the scope opened the connection. The `Open`, `OpenAsync`, `Using` and `UsingAsync` callbacks of a factory or a pool are built on it, so the asynchronous factory callbacks now dispose with `DisposeAsync`.
- **A broken connection is closed again afterwards, and one that is not a `DbConnection` is not leaked.** The checks that decide whether a command closes a connection it opened share one definition (closed, connecting or broken). A `DbQuery` factory or pool that supplies something that is not a `DbConnection` has it disposed or given back, and the run throws `InvalidOperationException` naming the type.
- **Docs.** The benchmarks pages: one per exploration and one shared page for the method.

### Changes since rc.9
- **`ToListAsync`, `ToArrayAsync`, `ToImmutableArrayAsync`, `ToHashSetAsync` and `ToDictionaryAsync` build an exactly sized result, once.** A list or array used to grow while the reader was open (doubling, so a 10,000-row list kept room for 16,384). The rows now go into a chain of pooled chunks on the calling flow, with no background producer, and the result is built right after the last row: one block copy for a list, an array or an immutable array, and a hash set or dictionary created at the size of the result, so it never regrows. `ToImmutableArrayAsync` wraps the array without a copy on .NET 8 and later. The synchronous `ToHashSet` and `ToDictionary` work the same way. In the library's synthetic benchmark, 10,000 rows into `ToListAsync` take 206 µs, against 522 µs in rc.9; with a 50 µs network link every route is within 3%, so expect less time on the CPU and less garbage, not a faster query. Bytes per call against SQL Server LocalDB are at most 16 B above rc.9 for 1 and 100 rows, and 1,320 B below it for a 100-row list. One change you can see: a duplicate or null key in `ToDictionary` and `ToDictionaryAsync` throws the same exception as before, but only after every row has been read, and the key and value selectors run after the read. New: `PooledArray<T>.ToArray()` and `ToList()` copy a buffer's rows into an exactly sized array or list.

- **Derived parameter names allocate no more than explicit ones when the SQL text is built at run time, and nothing is stored for such a text.** The `@name` markers of a text command were remembered per string object, so a text assembled on every call was parsed again on every call and left an entry behind: 680 B more per call for one parameter, 1,360 B for four. Now only a literal or `const` text (an interned string) is parsed once and remembered. Any other text is matched by a scan that allocates nothing and stores nothing, so a rebuilt text costs within 16 B of naming the parameters yourself. The price is CPU time: the scan runs on every call, and it grows with the length of the text and the number of parameters. In a single-threaded benchmark it took about 0.5 µs for a 200-character text with one parameter and about 20 µs for a 2,000-character text with four. A `static readonly` text that is built at startup is not interned either, so it is scanned on every call too. Where that matters, keep the SQL in a literal or `const`, or name the parameters. No API changes.

- **An unreadable procedure is looked up once in 15 seconds, not once per run, and a stale list no longer outlives an empty answer.** When the provider reported no parameter names for a stored procedure (the login cannot see it, it does not exist, or it declares no parameters), nothing was remembered, so every run read the names again: one extra schema query per execute while the connection was open. And when such an answer came after an older list, the older list stayed for the full five minutes, so a procedure that had lost its parameters was still sent the old ones. An empty answer now replaces the older list and is remembered for 15 seconds (a fraction of the five minutes for known names, so a procedure that is created or changed shows up soon). Derived names are sent as written until then. No API changes.

- **A parameter added to a stored procedure is no longer silently left out of an `AddParams` call.** `AddParams(new { Id, Title })` against a procedure that declared only `@Id` remembered those names, and when the procedure later gained `@Title` (inside the five minutes the names are remembered), the run dropped `Title` with no error and the procedure used its default. A member that the remembered names do not declare now makes the library read the names once more before it drops the member, as an unmatched `AddParam(value)` argument already did. If the second read still lacks the member it is dropped as before, and that read is remembered, so a member the procedure never takes costs one extra read per five minutes, not one per run (a procedure that declares no parameters: every 15 seconds, see above). No signatures change. See [Remembered names](parameters.md#parameter-names-are-read-once).

- **A mapped read no longer boxes a date, a decimal or a bool that the provider hands over as another type.** SQLite stores a date and a decimal as text and a bool as an integer, so the column type differs from the member type, and each such cell cost a box on top of the value: 24 bytes for a `DateTime`, 32 for a `decimal`, 48 for a `bool`, per row (the nullable members too). The map now reads them through a typed conversion with the same culture, the same failures and the same NULL rules as before, and allocates what the hand-written read does. No signatures change.

- **Docs.** A "Start here" at the top of the what-is-new page. New articles: [Shaping rows](shaping-rows.md) and [How little code](how-little-code.md) (the same four tasks with ODX, Dapper, EF Core and ADO.NET). The streaming members are documented as not the recommended way to read rows, because they hold the connection for every row. [Async buffers and streams](async-buffers.md) covers who owns a `PooledBuffer` and for how long, including returning one from a controller. [Mapping](mapping.md) shows how to get an immutable or frozen result from the terminals.

### Changes since rc.8

- **A NULL passed to a typed `AddParam` overload is now sent with that type.** `AddParam("@id", (long?)null)`, `AddParam("@x", default(int?))` and `AddParam("@s", (string?)null)` (and the same forms of `AddParamIf`) used to send the NULL with no database type, so the provider chose its own default. A consumer reported that as a different parameter type, an implicit conversion and a different query plan on SQL Server. The parameter now takes the database type of the overload's static type, the same mapping `AddParams` already used for a NULL member. A database type you pass always wins, and a value is left to the provider as before. Two things to know: a bare `AddParam("@a", null)` literal binds the `string?` overload, so it is now sent as a `String` NULL; and a value of type `object`, or a call that gives the direction by position (`AddParam(name, value, ParameterDirection.Input)`), has no type to use, so pass a database type or write `direction: ...`. No signatures change.

### Changes since rc.7

- **New: `ToAsyncBuffer`, `ToAsyncBufferStream` and `ToBufferedAsyncStream` on the typed views** (what `Map<T>()` returns, with `Skip` and `Take`). Each reads the query on its own background producer into pooled chunks, so the connection is released as soon as the last row is read, however slowly the consumer works. `ToAsyncBuffer` starts the read at the call and returns a `PooledBuffer<T>` that you can hand to another layer (a controller, say) and read later: `await buffer.Items` gives a `PooledArray<T>`, a read-only list with an O(1) indexer that LINQ copies quickly. Disposing the buffer returns the arrays to the pool, and cancels the query if it is still running. `ToAsyncBufferStream` is a lazy, single-use `IAsyncEnumerable<ReadOnlyMemory<T>>` of chunks, and `ToBufferedAsyncStream` is the same stream element by element. Each took a `clearOnDispose` or `clearOnReturn` flag and optionally a `MemoryPool<T>`; in rc.11 they take only a cancellation token, and the pool and the clearing are chosen once with `.UsePool(ArrayPool<T> pool, bool clearOnReturn)` after `Map` (see "Changes since rc.10"). Rows that hold references are always cleared before their array goes back; rows without references only when you ask. See [Async buffers and streams](async-buffers.md).
- **Clearing a large chunk is done off the read path, and bounded.** (Changed in rc.12: see "Changes since rc.11".) A chunk of rows that hold references and is 4,096 rows or more is cleared on one background loop; a smaller one is cleared where it is released. If the loop cannot take a chunk (it is behind, or it throws), the chunk is cleared where it is released instead: nothing is skipped, left dirty or lost. See [Pooled memory](memory-and-pooling.md#pooled-memory).
- **Removed: `ToChannelReader` and `ToChannel` on the typed views** (what `Map<T>()` returns, with `Skip` and `Take`): 48 signatures in all. A call to one no longer compiles. They are planned to come back in the Channel library. To read a query while a consumer works, use `ToBufferedAsyncStream` (the elements) or `ToAsyncBufferStream` (the chunks): the query is read on a background producer and the connection is released as soon as the last row is read. For a projection after the map, use `System.Linq.Async` over the stream. The row count that `ToChannel(out Task<long> readCount, ...)` returned has no replacement: count the rows as you read them, or read `Items.Count` of a buffer. See [Channels and Dataflow](channels-and-dataflow.md). The `ToChannel` overloads of the Channel library, on a command or a reader, are not affected.

### Changes since rc.6

- **A cancel that cuts a reader-level read short now throws `OperationCanceledException`.** `ForEach`, `IterateWhile`, `Select` and `SelectAsync` on a reader, their async forms, and the reader-level `ToChannel` overloads that take a transform used to end quietly by default and return a partial result that looked complete. They now check the token at the top of the loop, before each read, and the async forms hand it to `ReadAsync` and `NextResultAsync`, so the provider cancels the read itself. A read that already returned its last row is complete: a cancel after that is not an error. **Removed:** the `throwOnCancellation` parameter on `ForEach`, `IterateWhile`, `Select` and `SelectAsync`, six signatures in all. A call that passed it no longer compiles (CS1503 or CS1501): delete the argument, as in `Select(reader, transform, cancellationToken)`. To stop early without an exception, return `false` from the predicate or leave the loop. A mapped query over a plain `IDataReader` now forwards the token, so a cancel between rows throws.
- **`AddParam` and `AddParamIf` take an `object?` value** in the `(name, value, type, direction)` forms, so a typed NULL such as `AddParam(name, (byte[]?)null, SqlDbType.VarBinary)` compiles without a nullability warning and sends `DBNull`. No existing call changes.
- **A stored procedure's parameter names are resolved on every run.** A command that gets its names from the database (`AddParam(value)` with no name) used to resolve them once and write them into `Params`, so a second run of the same command object, after a change of connection, database or procedure, could send the first run's names. The names are now resolved on every run into a list of their own, and `Params` keeps what you added. No API changes. One visible change: after a run, `Params` shows what you added, not the resolved names. To see what was sent, read the provider command's `Parameters` in `Execute(command => ...)`.
- **Documentation:** a new [AsyncReads()](async-reads.md) page says why rows are read with `Read()` by default, what the opt-in costs and when to use it. The [Performance](performance.md) page now leads with ranked charts, with their data tables and CSVs in [Performance data](performance-data.md), and the same charts are on a [benchmark charts](../benchmarks/ranking.html) page. The Core README has a section on trimming and native AOT, with a recipe for a trimmed app (see "Known limitations"). The examples in the README, the mapping article, the samples and the XML documentation use async terminals with a real `CancellationToken`, `static` lambdas and one pair per line.

### Changes since rc.5

- **Rows are read with `Read()` by default, on async terminals too.** `ToListAsync`, `FirstOrDefaultAsync` and the other async terminals still execute the command and open the connection asynchronously, but they read the rows with `Read()`. On the measured runs a synchronous row read costs less CPU, and about 40% less memory on the `Map(Func)` path, for the same wall time over a real network link. To read the rows with `ReadAsync()`, for a caller whose thread must not block while rows arrive, call `AsyncReads()`: `cmd.AsyncReads().Map<T>()`, or `dbCommand.Map<T>().AsyncReads()`. **Removed, with no bridge:** `EnableAsyncRead(bool)` and the `UseAsyncRead` property. Replace `EnableAsyncRead()` with `AsyncReads()`. A plain `IDataReader` read by an async terminal now checks the cancellation token on every row.
- **`RowMap<T>.From(factory, pairs)` builds a map from a delegate**, such as a lambda, a method group or a constructor wrapper. Its parameters bind to columns by the rules a constructor already uses: a pair renames a parameter to a column, then columns match by name, ignoring case. A missing or `NULL` value in a non-nullable parameter gets the parameter's declared default, else `default`. Declare the map once:

  ```cs
  static readonly RowMap<PostSummary> Summary = RowMap<PostSummary>.From(
  	static (int id, string title) => new PostSummary(id, title));

  List<PostSummary> posts = await cmd
  	.Map(Summary)
  	.ToListAsync(cancellationToken);
  ```

  On C# 12 the pairs argument must be written out. A single target-typed `new(...)` as the only pair does not compile: write the element type.
- **The `Map<T>(pair...)` overloads are removed.** There is one way to pass pairs: a `RowMap<T>`, declared once and passed to `Map`. A one-off is `Map(new RowMap<T>(pair, pair))`. `Map<T>([...])`, with a collection expression, still compiles: it converts to a `RowMap<T>`. One behavior change comes with it, with no compile error: `Map<int>([])` now throws (see [Coming from earlier versions](whats-new-11.md)).
- **`Select(selector)` on an `IMappedQuery<T>`, added in rc.5, is removed:** it built a second object for every row while the reader was open. Shape each row into the result type with `Map(RowMap<TResult>.From(factory))` instead. A data class can return that mapped query and let each caller choose the terminal. The reader-level `Select` is unchanged.
- **Fix:** the async terminals on an `IMappedQuery<T>` that this library did not build (your own implementation) no longer resume on the caller's synchronization context.
- **Fix:** an `AddParams` member that the procedure, or the command text, does not declare is no longer sent under a stale name left in a shared pool.
- A package built in a Release build no longer carries the build machine's folder names: the SDK's `DeterministicSourcePaths` maps the repository folder to a neutral prefix in the dll, the debug symbols and the Source Link mapping.

### Changes since rc.4

- Version 11 targets .NET 11: every package adds `net11.0` next to `net10.0` (LTS), `netstandard2.0` and `netstandard2.1` (`MSSqlClient`: `net472`, `net10.0` and `net11.0`). Each major version of the library targets the matching .NET. Building the repository needs the .NET 11 SDK (`global.json`).
- `.SingleResult()` can be written before `Map`, so a query reads as behavior first, then shape: `command.SingleResult().Map<Post>().ToListAsync(cancellationToken)`. It works on an expressive command (`IExecuteReader`) and on a raw `IDbCommand` or `DbCommand`, with the same `Map` overloads as before, and it is the same as `command.Map<Post>().SingleResult()`, which still works. There is none on `IDataReader` or `DataTable`: their views never read through, so there is nothing to opt out of. Nothing changes by default: without it a `Map` terminal still reads through the later result sets.
- **`ExecuteScalar<T>()` and `ExecuteScalarAsync<T>()` convert the way `Map<T>()` does.** They cast the provider's value exactly, so a `bigint` read as `int`, or a `numeric` read as `long`, threw `InvalidCastException`, which a port from Dapper met only on a real database. Now a value that is already a `T` is returned as it is, an integer converts to another integer type with a range check, and any other value is converted by the same code `Map<T>()` uses. `NULL` and no row still give `default(T)`. A value that cannot be converted, or does not fit, throws `ValueMappingException` with the conversion's error inside. **Behavior change:** a call that threw `InvalidCastException` now converts, or throws that exception. `ExecuteReturn<T>()` and `ExecuteReturnAsync<T>()` convert the same way. The overloads that take a `Func<object?, T>` are unchanged.
- A `RowMap<T>` takes a converter for a column that needs a trim, a parse or a format on its way to a member: `map.Convert<long, string>(nameof(Order.OrderNum), n => n.ToString("D6"))`, or `Convert<TColumn, TMember>(member, column, convert)` to name the column as well. It returns a new map, and the delegate runs inside the compiled row reader, so a result maps straight into the type you want, with no row type to copy from. A converter is not called for a NULL cell (the member follows the NULL rules); a `Nullable<>` `TColumn` is called with null. See [Converting a column](mapping.md#converting-a-column).
- `First()` and `Single()` (and `FirstAsync(cancellationToken)`, `SingleAsync(cancellationToken)`) on `Map<T>()` throw `InvalidOperationException` when the query returns no row, and `Single` also when it returns more than one. An insert that returns its new id is one `await command.Map<long>().SingleAsync(cancellationToken)`, with no handler to check the row count. The commands have the shortcuts too: `command.SingleAsync<long>(cancellationToken)`. A `NULL` value is still a row. The error for no rows is thrown after the connection is released and the later result sets are read, so a failure in one of them comes first. See [Terminals](mapping.md#terminals).
- `ToDictionary` and `ToDictionaryAsync` on `Map<T>()` take a value selector: `ToDictionaryAsync(post => post.Id, post => post.Body ?? "")` builds the lookup in one pass, without keeping the rows. A duplicate key throws, as it does without the value selector.

### Breaking in rc.4

Rebuild consumers of rc.3. Both changes are source-compatible for every call except the ones noted.

- `ExpressiveDbCommand.RetrieveAsync` takes a trailing `CancellationToken cancellationToken = default` on the three overloads that can: `RetrieveAsync(CancellationToken)`, `RetrieveAsync(IEnumerable<int>, CancellationToken)` and `RetrieveAsync(IEnumerable<string>, bool, CancellationToken)`. The token is used together with the command's own token. A `params` list must come last, so the two `params` overloads (`RetrieveAsync(int, params IEnumerable<int>)` and `RetrieveAsync(string, params IEnumerable<string>)`) are unchanged and take no token: pass the ordinals or names as a collection to the `IEnumerable` overload to cancel. A call that passed no token binds to the same overload as before, but the signatures are new, so rebuild.
- Three parameters are renamed to say what they hold. This breaks only a caller that passes the argument by name: `CreateTextCommand(SqlTransaction, ...)` in `SqlClient` and `MSSqlClient` takes `commandText` (it was `procedureName`), `CreateStoredProcedureCommand(IDbConnection, ...)` in Core takes `procedureName` (it was `commandText`), and the type parameter `TConn` of the `Using` and `UsingAsync` connection helpers is now `TConnection`. The type-parameter rename breaks no caller.

### Changes since rc.3

- The asynchronous terminals on a command take the element type: `await command.ToArrayAsync<int>(cancellationToken)` is `Map<int>()` then the terminal. `Map<T>()` of a single value such as `int` reads the first column.
- `reader.Map<T>()` and `command.Map<T>()` map a plain `IDataReader` or `IDbCommand` with the same terminals as an expressive command's `Map<T>()`. The reader is never opened, closed, disposed or advanced to the next result set; a command opens and closes only the connection it opened. See [Mapping a reader or a command you already have](mapping.md#mapping-a-reader-or-a-command-you-already-have).
- `table.Map<T>()` maps a DataTable you already have (a `MappedTable<T>`; each terminal reads through its own DataTableReader).
- A null `RowMap<T>` passed to `Map<T>(map)` no longer throws `ArgumentNullException`: it maps exactly as `Map<T>()` does (a single value reads the first column).
- A type of your own that implements both `IExecuteReader` and `IDbCommand` (or `IDataReader`) now gets an ambiguous `Map` call (CS0121); cast it to the interface you mean.
- A `default` `MappedQuery<T>` (or `MappedQueryWithSkip<T>`, `MappedQueryWithTake<T>`) now throws `InvalidOperationException` when used, where it threw `NullReferenceException`.
- Members with a better route are marked `[Obsolete]`. Each message names the replacement, and they are removed in rc.12. They are warnings, never errors, but a build that treats warnings as errors stops on them until you move to the replacement or suppress `CS0618`.
- The asynchronous command paths dispose their reader with `ConfigureAwait(false)` on `netstandard2.1`, `net10.0` and `net11.0`.
- The `Map<T>` documentation now says how columns match by default: exactly, else ignoring case, else ignoring case and underscores (`author_id` feeds `AuthorId`).

### Changes since rc.2

- A `Map` terminal now reads through the later result sets after the first, so a failure in a later statement is thrown, where rc.2 returned the rows and lost it. This is a behavior change from rc.2. `Map` still returns only the first set's rows. `.SingleResult()` after `Map` stops after the first set and does not see a later failure. A later failure can follow a write that already committed, so a caller that retries can repeat it. The older command methods, Channel and Dataflow do not read through yet.
- `ToDataTable` now reads one result set and leaves the reader on it, so `NextResult` works after it. A second `ToDataTable` call in a row returns no rows, because the reader is still on that set and its rows are already read. A loop on `while (!reader.IsClosed)` around `ToDataTable` no longer ends: use `NextResult`. `ToDataTables` returns one table per result set.
- A connection the library opened is closed when the provider fails to start a reader, in Core and in the two SQL Server packages.
- `EnsureOpenAsync` and `OpenAsync` always use `ConfigureAwait(false)`. The overloads with a `bool configureAwait` are obsolete and ignore it (removed in rc.12).
- A null collection is treated as empty, and a null reader or selector is checked once.

### Changes since rc.1

- Generic commands (`ExpressiveCommand`, `ExpressiveDbCommand`) send each parameter's direction, so output parameters work.
- `AddParam(name, DbType, direction)` works on the SQL Server commands.
- `AddParams(x)` with `x` typed `object` sends the members of its real type.
- `AddParam(value)` finds a stored procedure's parameter names through the `ProcedureParameters` schema on any `DbConnection`.
- On a text command, `AddParam(value)` and `AddParams(object)` use the `@name` markers in the SQL.
- `Map<T>()` on a dictionary or `ExpandoObject` throws, where it used to return empty rows.

### Fixes in 11.0, since 10.1.0

- **`ExecuteReturn<T>()` and `ExecuteReturnAsync<T>()`** return `default(T)` for a NULL return value instead of throwing `NullReferenceException` for a value type.
- **Channels and Dataflow.** With `complete: false`, the command no longer runs twice. The mapped `ToChannel<T>`, `ToChannelAsync<T>` and `ToTargetBlock<T>` overloads complete your target only after every row has been delivered and the reader released (before, up to about 1,024 buffered rows could be lost with a bounded target). They no longer lose the last row when the reader fails mid-stream, and they map correctly when the reader has extra unmapped columns.
- **Connections and commands.** `OpenAsync(IDbConnection)` no longer opens a `DbConnection` twice. `EnsureOpenAsync` closes a connection that finished opening just as cancellation arrived. `FirstOrdinalResults<T>(IDbCommand, behavior)` honors `behavior`.
- **The synchronization context.** The async transaction helpers and the `ExecuteReaderAsync` overloads of the two SQL Server packages no longer resume on the caller's synchronization context: they await with `ConfigureAwait(false)`, and so does the connection open they trigger. A caller that blocked on one from a thread with a synchronization context no longer waits on that context inside the library.
- **A parameter with no value is now sent by both SQL Server packages.** It was never added to the command, so an output parameter (`AddParam(name, direction)`) never reached SQL Server. SQL Server needs a type and size for an output parameter and refuses the command without them.
- **`AddParam("name", someString)` swapped the name and the value on a compiler older than C# 13** (the .NET 8 SDK). It was found in `11.0.0-preview05` and fixed in `11.0.0-preview06`: `AddParam(string, string?)` and `AddParamIf(bool, string, string?)` use the name you write on every compiler.
- **`AddParam(name, value, dbType)` compiles again.** In the 11.0 previews a call that gave a value and a database type, such as `AddParam("@id", id, SqlDbType.Int)`, failed with an ambiguous-call error (CS0121) for an `int`, `long`, `short`, `byte` or `string` value (the `int` forms compiled in 10.1.0). New overloads with a required database type, on `AddParam` and `AddParamIf`, make every such call bind to one overload; no existing member changed.
- **A `char` is sent as the character again.** In the 11.0 previews, `AddParam("x", 'c')` bound to the `int` overload and sent the number 99; 10.1.0 sent the character. It does again.

## Earlier versions

### 10.1.0

A modernization and allocation-reduction pass. Source-compatible with 10.0: existing code recompiles cleanly.

- **Target frameworks.** `net10.0` is the primary, modern target. `netstandard2.0` and `netstandard2.1` are retained as shimmed legacy paths (.NET 8 and .NET 9 consumers use the `netstandard2.1` build). `Open.Database.Extensions.MSSqlClient` also targets `net472`. The explicit `net8.0` and `net9.0` targets were dropped.
- **Fewer allocations on the hot paths.** Case-insensitive column-to-property matching uses `StringComparer.OrdinalIgnoreCase` (and `FrozenDictionary` on `net10.0`) instead of allocating an upper-cased string per column. Assorted per-query LINQ and dead code were removed.
- **Ergonomic field-mapping overrides.** `Results<T>`, `ResultsAsync<T>`, `To<T>` and similar methods accept target-typed `new(...)` and collection expressions:

  ```cs
  cmd.Results<Person>(new("FirstName", "first_name"), new("LastName", "last_name"));
  cmd.Results<Person>([new("FirstName", "first_name"), new("LastName", "last_name")]);
  ```

  In 11, `Results<T>` and `ResultsAsync<T>` are removed: see [Coming from earlier versions](whats-new-11.md).

- **Modernized `params`.** Ordinal helpers (`Retrieve`, `AsEnumerable` and others) accept `params IEnumerable<int>` and `params IEnumerable<string>`: any enumerable, not just arrays.
- **Read-only inputs.** Several read-only `IList<T>` parameters were widened to `IReadOnlyList<T>` (`GetValuesFromOrdinals`, `EnumerateValuesFromOrdinals`, `ToDictionary`). Arrays, `List<T>`, `ImmutableArray<T>` and similar types still bind. A custom type that implements only `IList<T>`, and not also `IReadOnlyList<T>`, would need to recompile; no BCL collection is affected.
- **Lower per-query overhead.** `Transformer<T>` caches its per-type reflection once instead of rebuilding it on every query. Buffered and data-table paths pre-size collections and avoid redundant `Select` iterators.
- Fixed a wasted-allocation and incorrect-return bug in `CopyToDBNullAsNull`.
- The public API surface is tracked with `Microsoft.CodeAnalysis.PublicApiAnalyzers`, and unit-test coverage was substantially expanded.

### 9.0

- The `Open.Database.Extensions` meta-package is discontinued.
- .NET 9.0 was added to the targets so that compilation and performance improvements are available.
- Some .NET 8 and .NET 9 specific features were implemented.
- Significant cleanup and simplification where possible.

### 8.0

- All `.ConfigureAwait(true)` became `.ConfigureAwait(false)`, as they should be. A caller that needs to resume on the calling context must `.ConfigureAwait(true)` itself.
- Added `Open.Database.Extensions.MSSqlClient` for `Microsoft.Data.SqlClient` support.
- .NET 8.0 was added to the targets so that compilation and performance improvements are available.
- Improved nullable integrity.
