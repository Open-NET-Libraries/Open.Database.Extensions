# Row reads: sync by default, AsyncReads() to opt in

Every command-level terminal and mapped view reads its rows with `Read()`, and that includes the async terminals. `ToListAsync`, `FirstOrDefaultAsync` and the rest still execute the command, and open the connection, asynchronously; only the row reads are synchronous. `AsyncReads()` opts one call in to reading the rows with `ReadAsync(token)`.

## The default, stated plainly

This covers every terminal on a command (`cmd.Map<T>().ToListAsync(token)`, `FirstOrDefaultAsync`, `ToArrayAsync` and the others), and every mapped view: `Map<T>()` and `Map(Func)`, on an expressive command and on a plain `IDbCommand`. The command still executes, and the connection still opens, asynchronously. Only the rows are read with `Read()`.

`AsyncReads()` opts one call in to `ReadAsync(token)`, with synchronous getters. It changes only the row read: every async terminal reads through the later result sets with `NextResultAsync(token)`, with or without it.

The raw reader extensions stay raw. The async members you call on a reader you opened (`AsAsyncEnumerable`, `SelectAsync`, `ForEachAsync` and `IterateWhileAsync`) read with `ReadAsync`: there you opened the reader and asked to iterate it asynchronously. `ForEachAsync` and `IterateWhileAsync` also have a form with a `useReadAsync` flag; pass `false` to read with `Read`.

The same query, both ways:

<div class="side-by-side">
<div>

**Default**

[!code-csharp[](../samples/AsyncReads.cs#asyncreads_default)]

</div>
<div>

**Opt in**

On a declared query the opt-in is part of the declaration, so every call of that query reads with `ReadAsync`:

[!code-csharp[](../samples/Defined.cs#defined_async_reads)]

Or, simply expressive, ad hoc:

[!code-csharp[](../samples/AsyncReads.cs#asyncreads_optin)]

</div>
</div>

Both return the same rows. The sample cannot show which read was used: SQLite's `ReadAsync` completes synchronously.

## What an async terminal does, and where a thread waits

An async terminal has three stages: it executes the command, it opens the connection, and it reads the rows. The first two are awaited in both lanes of the figure, so the thread is free while they run. The lanes differ at the third. While a row is still on the network, `Read()` holds the thread until the row arrives. `ReadAsync` returns an incomplete task, the thread goes back to the pool, and a continuation resumes when the row arrives.

<div style="overflow-x: auto; margin: 1rem 0;"><img src="../images/asyncreads-flow.svg" alt="Two lanes. Default: the thread reads with Read and is blocked while a row is on the wire. Opt in: ReadAsync releases the thread while the row is on the wire." style="display: block; width: 100%; min-width: 600px; height: auto;"></div>

The figure has no numbers. It shows the two lanes described above.

## Why the default is sync: the measured reasons

Three things were measured: CPU, memory, and wall time over a real link. Each has a benchmark page with the chart, the numbers and how they were made.

- **CPU.** The synchronous read costs less. With nothing waiting, `ReadAsync()` for every row cost 4.8% more than the fully synchronous read (80.0 against 76.3 µs for 1,000 rows of 20 columns). [Sync reads against async reads](benchmarks/sync-vs-async.md).
- **Memory.** On `Map(Func)` over SQL Server, the default allocated about 42% less (9,713 against 16,812 KB). `Map<T>()`, measured with `SequentialAccess()`, was equal. [Slow links and large values](benchmarks/slow-links-and-large-values.md#memory).
- **Wall time on a real link.** The same: over a 5 ms, 100 Mbit link the link sets the time, and every read path took 537 to 541 ms for 10,000 rows. [Slow links and large values](benchmarks/slow-links-and-large-values.md#time-over-the-link).

## AsyncReads(): why it exists

The default is the right read for most calls. A few callers cannot spend a thread on waiting for the network, and `AsyncReads()` is for them. It is per call: nothing else in the application changes.

### What it does

Rows are read with `ReadAsync(token)` and synchronous getters. The executing, the opening and the read through the later result sets (`NextResultAsync(token)`) are asynchronous with or without it. It changes nothing on a synchronous terminal.

It is available in these places:

- on the expressive command, before `Map`: `cmd.AsyncReads().Map<T>()`, as in the side-by-side above;
- on every mapped view, after `Map`, in any order with `Skip`, `Take` and `SingleResult`: `cmd.Map<T>().AsyncReads()`;
- on the mapped view of a plain `IDbCommand`: `dbCommand.Map<T>().AsyncReads()`.

[!code-csharp[](../samples/AsyncReads.cs#asyncreads_view)]

[!code-csharp[](../samples/AsyncReads.cs#asyncreads_dbcommand)]

[!code-csharp[](../samples/AsyncReads.cs#asyncreads_order)]

A plain `IDataReader` (one that is not a `DbDataReader`) that an async terminal reads checks the cancellation token on every row.

A cancel reaches a buffer or a stream per row with the default read. With `AsyncReads()` the provider sees the token, so a provider that ignores it delays a cancel (or a dispose) to the next chunk: up to the rows of the current chunk.

### When to use it

Use it when the calling thread must not block on network waits for rows: for example, a slow link with large result sets, where blocked threads are the scarce resource.

That benefit, a thread released while rows are on the wire, is UNMEASURED: no run measured a gain from releasing the thread.

### What it costs

On `Map(Func)`, +73% memory at equal time: 9,713 KB against 16,812 KB, and 538.3 against 538.2 ms.

[!code-csharp[](../samples/AsyncReads.cs#asyncreads_func)]

On `Map<T>()`, measured with `SequentialAccess()`, equal memory (219.2 against 219.1 KB per 1,000 rows). CPU, with nothing waiting, is +3.4% against the default at width 20 (80.0 against 77.4 µs per 1,000 rows), on a synthetic provider where every `ReadAsync` completes at once. See [Slow links and large values](benchmarks/slow-links-and-large-values.md) and [Sync reads against async reads](benchmarks/sync-vs-async.md).

### The busy-pool hazard

Measured, synthetic, `Map<T>()` shape: with a read wait every 100 rows (20 µs) and 8 busy thread-pool items, 1,000 rows at width 20 took 2.23 ms with the opt-in against 0.28 ms with the default (8.0 times as long). This is a synthetic provider, one run, one width; do not generalize past that setup. See [Sync reads against async reads](benchmarks/sync-vs-async.md).

On a real link it is UNMEASURED.

### The large-value warning

One value of 100 MB (one row, SQL Server, over a simulated slow link) took 8.86 s with a raw sync `Read` and 48.0 s with raw `Default` and `ReadAsync`: 5.4 times as long. `Map<T>()` with `AsyncReads()` and sequential access took 8.86 s, as the raw `SequentialAccess` cell did. Every map reads with the default access mode, so with `AsyncReads()` on a very large value, add [`SequentialAccess()`](expressive-commands.md#sequential-access-for-very-large-values); without it the 48.0 s cell is the one that applies. ODX with `AsyncReads()` and default access on a 100 MB value was NOT measured: its cost is inferred from the raw cell. The chart and the table are on [Slow links and large values](benchmarks/slow-links-and-large-values.md#one-100-mb-value).

The default, a synchronous `Read`, is the safe choice for large values.

## Sources

Every number on this page is on a benchmark page, with its chart, its table, and how it was made: [Sync reads against async reads](benchmarks/sync-vs-async.md) (the model) and [Slow links and large values](benchmarks/slow-links-and-large-values.md) (SQL Server over a simulated link).

Two claims here are not measurements. Which reader behavior each map uses (`Default`, adding `SingleResult` after `.SingleResult()` and `SequentialAccess` after `.SequentialAccess()`) comes from the library source. That an async terminal calls `Read` and not `ReadAsync` by default, and the reverse after `AsyncReads()`, is pinned by `AsyncReadsTests` in the Core tests.
