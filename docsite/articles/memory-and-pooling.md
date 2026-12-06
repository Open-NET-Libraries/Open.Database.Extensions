# Memory and pooling

Which pool the arrays come from, what is cleared, your own pool, and when the clear happens.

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
