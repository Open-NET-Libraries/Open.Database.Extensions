# Ways to run a query

**For a query you run more than once, define and map it once in a `static readonly` field, then give each call its source and values** ([step 4](#4-map-the-definition-too)). It is recommended because it is declared once and safe to share, its text is parsed once and its map is chosen once. Declare the type of its values too, as step 4 also shows, and the compiler checks them.

Two things hold on every step:

- A plain `Map<T>()` of a model uses one map per type, shared by the whole process, with a compiled reader for each result-set shape (column names and types). You do not need a definition to get that.
- The library keeps no provider command and no connection for later calls.

## 1. Reader and command helpers

**Pick it when** you already have your own command or reader and want less ADO.NET code.

[!code-csharp[](../samples/WaysToRun.cs#ways_helpers)]

You create the command, its text and its parameters on each call. `command.Map<T>()` and `reader.Map<T>()` use the shared map. See [Reader and command helpers](reader-and-command-helpers.md) and [Mapping a reader or a command you already have](mapping.md#mapping-a-reader-or-a-command-you-already-have).

## 2. Building a command where you need it

**Pick it when** the query is a one-off, or the command is built from what the caller supplies. Start from a factory or from your own connection.

[!code-csharp[](../samples/WaysToRun.cs#ways_command)]

It keeps nothing on the command itself and does the best it can with what is shared:

- the shared map;
- a stored procedure's [parameter names](parameters.md#parameter-names-are-read-once), once a call needs them;
- the `@name` markers of SQL that is a literal or a `const`;
- how argument names matched those names and markers;
- the member getters of an `AddParams` object.

Each call builds the command and its parameter list again, then the provider command. A factory also creates and disposes a connection for every terminal (see [who owns the connection](who-owns-the-connection.md)).

Some habits add work to every call:

- A `RowMap<T>` written at the call site is built and compiled on every call, which [costs 0.19 to 0.87 ms](benchmarks/map-cost.md) for 1 to 20 columns. Declare it once.
- A procedure name without a schema is remembered per factory, pool or connection. With a new one on each call, a call that needs the names looks them up each time.

See [Building a command where you need it](expressive-commands.md#building-a-command-where-you-need-it).

## 3. Defining a query once

**Pick it when** the same command runs from several places: a `DbQuery` for rows or a scalar, a `DbNonQuery` for a write.

[!code-csharp[](../samples/WaysToRun.cs#ways_definition)]

- **Kept on the definition:** the text, the command type, the timeout, the `@name` markers of its text (found once, when it is made, whether or not the text is a literal), how the members of up to four values types matched, and how many parameters its calls hold.
- **Done on each call:** `Using(source)`, the values, the provider command and the connection.

A procedure's parameter names are remembered as in step 2, not on the definition. See [Defining a query once](expressive-commands.md#defining-a-query-once).

## 4. Map the definition too

**Pick it when** the call runs again and again.

[!code-csharp[](../samples/WaysToRun.cs#ways_mapped)]

- **Kept on the definition:** what step 3 keeps, plus the map or selector and switches such as `SingleResult()`.
- **Done on each call:** what belongs to that call, which is the source, the values, `Skip` and `Take`, and running it.

To have the compiler check the values, declare their type with `Params<TParams>()`:

[!code-csharp[](../samples/WaysToRun.cs#ways_typed)]

See [Map the definition too](expressive-commands.md#map-the-definition-too).

## SQL text built at run time

A definition holds one fixed text: define fixed SQL once, in a `static readonly` field. Text that is put together at run time goes to a command, `factory.Command(sql)` or `connection.Command(sql)`:

[!code-csharp[](../samples/WaysToRun.cs#ways_runtime)]

Such text is not remembered from call to call, so any number of different texts adds nothing to what the library keeps.

## Declared maps and local definitions

- Declare a `RowMap<T>` only when a plain `Map<T>()` is not enough, such as for [a column named differently](mapping.md#columns-named-differently). A declared map [does not read faster](benchmarks/map-cost.md) than `Map<T>()`; declaring it once avoids building it on every call.
- A definition built inside a method keeps nothing for the next call: its SQL text is parsed again each time. It also allocates more on every call, on the order of 1 KB: about 800 bytes in one application's measurement, and about 1.4 KB more than a stored definition in a test with SQLite and one parameter. Whether that cost is acceptable is your choice. The shared map is still reused, and so are a procedure's parameter names, unless the name has no schema and the factory, pool or connection is new, as in step 2.

See also [Generated readers](generated-readers.md) and [Benchmarks](performance.md).
