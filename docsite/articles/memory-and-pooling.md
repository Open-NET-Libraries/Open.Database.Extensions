# Memory and pooling

What a call allocates, your own async methods around it, which pool the arrays come from, what is cleared, your own pool, and when the clear happens.

## What a call allocates

A call of a `DbQuery` or `DbNonQuery` defined once uses the same provider command and parameters as hand-written ADO.NET, and a value type is boxed once, as `parameter.Value = 1` boxes it. With the `Open.Database.Extensions.MSSqlClient` package [switched on](parameters.md#when-it-starts), a `bool` or `bool?`, and an `int` or `int?` from -1 to 255, added with `AddParam` to a call of a definition allocates no box on a `SqlCommand`: every call shares one for each value. Any other provider is given a box of its own each time the call runs, as ADO.NET gives it. A value held as `object`, a member of an `AddParams` object, and a value added to a command of your own (`connection.Command(sql).AddParam(...)`) are boxed once, as before. What the library adds:

- **The parameter array.** A call with parameters keeps them in one `object[]`, because it is built before there is a connection or a command. On a 64-bit process it is about 24 + 8n bytes for n parameters: 32, 40 and 48 bytes for one to three, 80 for seven. A call whose names the definition does not hold yet, or that differ from the ones it holds, keeps them in the array too: about 24 + 16n.
- **No array** for a call with no parameters. A call whose values are all one `AddParams` object, such as the typed values of [`Params<TParams>()`](ways-to-run-a-query.md#4-map-the-definition-too), holds them in one small object instead.
- **Types given on a call** can add bytes: see [Type a parameter on the call](parameters.md#type-a-parameter-on-the-call).

A definition or a command built on each call is [built again each time](ways-to-run-a-query.md).

### Rows

`Map(selector)` allocates the least: it does not check the result's columns, so a row costs what your function makes.

[!code-csharp[](../samples/Allocation.cs#allocation_selector)]

`Map<T>()` also checks, on each call, that the result has the columns its reader was made for. A [generated reader](generated-readers.md) reads the column names for this, and the runtime map reads the names and the types. What that costs is what your provider allocates to answer. `Microsoft.Data.Sqlite` builds them for every reader: for seven columns, 272 bytes with a generated reader and 352 with the runtime map (measured on .NET 11, x64).

### Async

When the provider has to wait, each async method that waits needs its state kept on the heap.

- **The `net10.0` and `net11.0` builds** of `Core`, `MSSqlClient`, `Channel` and `Dataflow` reuse that memory. This is why a returned `ValueTask` is [awaited once](mapping.md#terminals).
- **The `netstandard2.0` and `netstandard2.1` builds,** which .NET Framework, .NET 8 and .NET 9 applications use, allocate it each time a call waits.

On SQL Server, SqlClient's `ExecuteScalarAsync` allocates more than reading the same value through a reader. With the `Open.Database.Extensions.MSSqlClient` package [switched on](parameters.md#when-it-starts), ODX's `ExecuteScalarAsync` reads it that way for a `SqlCommand`: 336 bytes less per call (measured on .NET 11, x64, SqlClient 8.0.0), with the same value and the same exception. Without the package, or on another provider, the call is the provider's own `ExecuteScalarAsync`. SqlClient's [diagnostic events differ](release-notes.md#version-1111).

## Your own async methods

A terminal such as `ToArrayAsync` returns a [`ValueTask`](https://learn.microsoft.com/en-us/dotnet/api/system.threading.tasks.valuetask-1), and a method of your own around it either hands that on or awaits it.

**Await the returned `ValueTask` once.** Never read its `.Result` or call `.GetAwaiter().GetResult()` before it completes, after you have awaited it, or twice. To keep the `ValueTask` for later, or to await it more than once, call `.AsTask()` once and use the `Task`, [as for every `ValueTask` ODX returns](mapping.md#terminals).

**Hand it on when nothing happens after the call.** Return it without `async`: the method then has no state of its own to keep, so there is nothing to pool.

[!code-csharp[](../samples/OwnAsync.cs#own_async_pass_through)]

Keep `async` when something has to happen around the call: a `using`, a `try`, or work on the result. Without `async`, a `using` disposes while the call may still be running, and a `catch` does not see a failure that arrives later.

**A method that stays `async` on a hot path** (a retry, logging or mapping around the call) can pool its state. On .NET 6 or later (C# 10), [`AsyncMethodBuilder`](https://learn.microsoft.com/en-us/dotnet/csharp/language-reference/language-specification/attributes#2355-the-asyncmethodbuilder-attribute) with [`PoolingAsyncValueTaskMethodBuilder<TResult>`](https://learn.microsoft.com/en-us/dotnet/api/system.runtime.compilerservices.poolingasyncvaluetaskmethodbuilder-1), both in `System.Runtime.CompilerServices`, reuses that state. For a method that returns `ValueTask` with no result, name `PoolingAsyncValueTaskMethodBuilder`.

[!code-csharp[](../samples/OwnAsync.cs#own_async_pooled)]

- The attribute goes on each method: C# has no class or assembly switch for it.
- Pooling is not always faster, so measure with it and without.
- Your method's `ValueTask` is pooled too, so its callers follow the same await-once rule.

## Pooled memory

The rows of a buffer or a stream, and the chunks a collector (`ToListAsync`, `ToArrayAsync` and the rest) reads into before it copies the result once, live in arrays rented from a pool. By default the pool is `ArrayPool<T>.Shared`. An array goes back to its pool when the call, the buffer or the stream is done, and what is in it then is the question this section answers.

The measurements behind these choices (which pool, how rows are cleared, and where) are on [Pooling and clearing](benchmarks/pooling-and-clearing.md).

### What is cleared

A pooled array that goes back with rows in it keeps them reachable while it sits in the pool, and any other code in the process can rent the same array next. So ODX decides, for every array it rents, with one rule:

1. **Rows that hold references are always cleared.** A class, a string, a struct that contains either: the used rows are cleared before the array goes back, so a pooled array never keeps a row alive. Nothing turns this off. On `netstandard2.0` every row type counts as holding references, so there every array is cleared and neither the switch nor `clearOnReturn: false` turns it off.
2. **Rows with no references depend on the terminal.** An `int` or a plain struct holds nothing to keep alive, so clearing them costs time for no gain unless the values are sensitive. A collecting terminal (`ToList`, `ToArray`, `ToImmutableArray`, `ToHashSet`, the dictionaries, on a view or on a reader) copies its rows out and never shows its arrays, so it hides its pooling: with no pool offered it **always clears**, whatever the switch says, and with `UsePool(pool, clearOnReturn)` it follows `clearOnReturn`. A buffer or a stream hands its arrays to you, so it does not clear them unless asked, as follows.

Two settings raise that default for the buffers and streams, and the more specific one wins.

**The app-wide switch** `Open.Database.Extensions.ClearPooledArrays` clears every array ODX rents for a buffer or a stream, value rows included, for every query that does not say otherwise. It is off by default and is read once, so set it before the first query. The way to set it is in the application's project file, which puts it in `runtimeconfig.json`, where an operator can also change it:

```xml
<ItemGroup>
  <RuntimeHostConfigurationOption Include="Open.Database.Extensions.ClearPooledArrays" Value="true" />
</ItemGroup>
```

Or in code, before the first query: `AppContext.SetSwitch("Open.Database.Extensions.ClearPooledArrays", true)`.

**`UsePool(pool, clearOnReturn)`** decides for one query. It goes after `Map`, and both arguments are required, so the choice is always visible at the call. Write the second by name:

[!code-csharp[](../samples/AsyncBuffers.cs#buffers_clearing_shared)]

An explicit `clearOnReturn: true` clears value rows whatever the switch says. An explicit `clearOnReturn: false` keeps them as they are, also when the switch is on: this is the opt-out, and it is per query, for the collecting terminals as well as for the buffers and streams. It cannot lower the floor: `clearOnReturn` controls rows with no references, and rows that hold references are always cleared. The switch has no part in a collecting terminal: with no `UsePool` it clears anyway.

### Your own pool

`UsePool` takes any `ArrayPool<T>`. Every pooling terminal of that query rents from it: the collectors and the three buffer terminals. `ArrayPool<T>.Shared` is what a query without `UsePool` uses.

[!code-csharp[](../samples/AsyncBuffers.cs#buffers_overloads)]

The rules of a pool of your own:

- **It is yours.** ODX rents from it and gives back to it, and never disposes it. A null pool throws `ArgumentNullException` at the call.
- **It decides how long its arrays are.** ODX takes what the pool gives, uses the whole array, writes only the rows it has, and clears only those, not the rest. A pool that gives a shorter array than was asked for makes the read throw `InvalidOperationException`; that array, and every array before it, is given back.
- **It may round up.** A pool that returns a longer array than asked for is fine, as `ArrayPool<T>.Shared` does; the extra room is used, and only the rows are copied.
- **Returning an array must not throw.** If it does, every other array is still returned, and the first exception is thrown after the last. In the cleanup queue (below) a return that throws is swallowed and costs only that array.

The samples use a pool of their own to check the claims on this page:

[!code-csharp[](../samples/AsyncBuffers.cs#buffers_counting_pool)]

[!code-csharp[](../samples/AsyncBuffers.cs#buffers_clearing)]

### When the clear happens

- What is cleared is the rows that were written, never the rest of a longer array. When every slot of an array was written, the pool is asked to clear it (`Return(array, clearArray: true)`); otherwise only the written slots are cleared and the array goes back without the flag.
- For a buffer, the clear takes effect when the buffer, or its `PooledArray<T>` view, is disposed. For a stream, as each chunk goes back: at the next step, or when the enumeration ends or is disposed. For a collector, when the call ends, after the result is built.
- A chunk of 128 KB or more of rows, value rows included, is cleared and returned on one background loop, so neither the read nor the consumer waits. A smaller chunk is cleared where it is released.
- If 10,240 clears are ever waiting (a stalled custom pool, or an extreme burst), the next chunk is cleared and returned by the code that releases it, as a small one is. A dirty array never reaches a pool, and none is left behind with its rows.
- A custom pool's `Return` should not block: the loop is shared by every pool.
