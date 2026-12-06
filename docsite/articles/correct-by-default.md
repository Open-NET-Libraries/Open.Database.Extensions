# Correct by default

Types and NULL, a NULL in a non-nullable column, the null policy, values that cannot be mapped, and a failure in a later result set.

## Types and NULL

This section, and the NULL messages below, describe the runtime map; a [generated reader](generated-readers.md) reads each member with its type's getter and converts nothing of its own. Values are read with the provider's typed getters (`GetInt32`, `GetString`, ...), so nothing is boxed on the common path. When the column type and the property type differ:

- integers convert to other integer types and to enums, range-checked (an overflow throws `ValueMappingException`);
- integers and floating-point values widen to `float`, `double` and `decimal`;
- a `DateTime`, a `DateTimeOffset`, a `TimeSpan` or text goes to a `DateOnly`, `TimeOnly`, `DateTimeOffset` or `TimeSpan` property (`DateOnly` and `TimeOnly` on .NET 10 and later): a date column arrives as a `DateTime`, a time column as a `TimeSpan`, and SQLite returns text, which is read with the invariant culture;
- anything else goes through a general conversion: a string to an enum (ignoring case) or a `Guid`, a `byte[]` to a `Guid`, any value to `string` except a `byte[]`, which throws, and otherwise `Convert.ChangeType`, so a fractional value rounds (halves to even) into an integer property.

## NULL in a non-nullable column

If the type says `int`, it is an `int`. A NULL into a member the C# type declares non-nullable is an error: a value type (`int`, `bool`, `DateTime`, an enum, ...), and a reference type when nullable annotations are on (`string` or `object`, not `string?` or `object?`). The row throws `ValueMappingException` naming the model and the 0-based row of the result set, with the provider's error as its inner exception. Which message you get depends on that error:

| The provider | Its error on NULL | The message |
|---|---|---|
| SqlClient | `SqlNullValueException` | `A NULL was read into a non-nullable member of Post at row 3. Declare the member nullable (int?, string?).` |
| Microsoft.Data.Sqlite, a column typed as its member | `InvalidOperationException` | `Unable to map row 3 to 'Post'.` |
| Any provider, a column that is converted (another type, or none, as for SQLite's `null as title`) | none: ODX detects the NULL | The NULL message, with `SqlNullValueException` inside |
| A provider whose getter casts | `InvalidCastException` | A message that names both causes: a NULL, or a column type that does not convert |

A member that accepts a NULL gets `null`. To accept a NULL, declare the member nullable, give it a [null policy](#null-policy), or give it a [converter](mapping.md#converting-a-column) whose column type is nullable.

[!code-csharp[](../samples/Mapping.cs#map_null_error)]

The same holds for a single value (see [One value per row](mapping.md#one-value-per-row)): `Map<int>()` over a NULL throws (`A NULL was read into a non-nullable Int32 at row 0. Declare it nullable (Int32?).`), while `Map<int?>()` and `Map<string>()` give `null`. `ExecuteScalarAsync<int>()` over a NULL throws too, and so does no row, with a message that asks for `int?`; `ExecuteScalarAsync<int?>()` gives `null` for both.

The rule reads the nullable annotations the compiler stores in the assembly, so it needs `<Nullable>enable</Nullable>` (or `#nullable enable`) in the code that declares the model.

### Null policy

`[NullPolicy]` on a member, or on the model type for all its members, says what a NULL does. `[NullValue]` on a member replaces a NULL with its value. Both always apply, whatever the member's type.

| The declaration | A NULL gives |
|---|---|
| None, or `[NullPolicy(NullAction.None)]` | The rule above, with no check: `null` for a nullable member, `ValueMappingException` naming the model and the row for a non-nullable one |
| `[NullPolicy(NullAction.Throw)]` | `ValueMappingException` naming the member, the column and the row: `A NULL was read from column 'Likes' into 'Likes' of Post at row 3, whose null policy is Throw.` |
| `[NullPolicy(NullAction.Default)]` | The member's initializer, else its default; a constructor parameter's declared default, else its default |
| `[NullValue(0)]` (a member only) | The value, converted to the member's type when the map is created |

[!code-csharp[](../samples/Models.cs#post_counts_model)]

- **`[NullValue]` wins.** It overrides any policy: the type's, and the member's own.
- **A member's policy overrides the type's.** `[NullPolicy(NullAction.None)]` on one member of a `Throw` type takes that member out of the check.
- **A null value is a constant:** `null`, a string, a bool, a char, a number or an enum value. It converts as a column does (text to a `DateTime`, a number to an enum). One that does not convert to the member's type, or a `Type` or an array, throws `ArgumentException` when the map is created, not at the first NULL.
- **A positional record** takes the declaration on the parameter, or `[property: NullValue(...)]` on its property.
- **A base type's policy covers a derived model.** The nearest declaration wins: the derived type's own policy, then its base type's; a member's own policy beats both, and `[NullValue]` beats all.
- **A `RowMap<T>` pair or converter that names the member overrides the member's own declarations** in that map; the type's policy still covers it. A converter whose column type is nullable receives the NULL itself, and no policy applies.
- **Cost.** `Throw`, `Default` and a null value test the cell for NULL, once per covered member per row; `None` and no declaration add nothing. They are read once per type, when its map is built.

#### Find the NULL in Debug, pay nothing in Release

With no attribute the default read is the fast path, and a NULL into a non-nullable member names only the model and the row. To find the member and the column while you develop, put `[NullPolicy(NullAction.Throw)]` on the model under `#if DEBUG`: Debug builds name the member, the column and the row, and Release builds compile the attribute out and pay nothing.

[!code-csharp[](../samples/NullDebug.cs#null_debug_model)]

[!code-csharp[](../samples/NullDebug.cs#null_debug_use)]

## Values that cannot be mapped

A row that cannot be mapped (an unconvertible value, an overflow, a NULL into a non-nullable member, a constructor that throws) throws `ValueMappingException`, a `DataException` (not an `InvalidOperationException`). Its message names the model and, when the row is known, the 0-based row of the result set (`Unable to map row 0 to 'Post'.`; a mapper called outside the library's own read loop cannot know the row), `TargetType` is the model (the value's type for `Map<int>()`), and the error that stopped the row is its `InnerException`. For a bad value it names no member or column: the reader reads nothing more once a row fails. To have a NULL named by member and column, give the member `[NullPolicy(NullAction.Throw)]` (see [Null policy](#null-policy)). A `required` property no column feeds throws it too, naming the property and the column, without an inner exception (see [`required` and `init` members](records-and-constructors.md#required-and-init-members)). Provider exceptions (`DbException`) and cancellation pass through unwrapped.

[!code-csharp[](../samples/Mapping.cs#map_value_error)]

## Results, and a failure after the first one

A *result* here is one whole result set: what `NextResult` moves between. It is never a row.

`Map` returns the rows of the first result set only. Later sets are never mapped. After the rows are read, the terminal reads through the later sets without reading their rows, so a failure in a later statement (a stored procedure or a text batch that fails after its first `SELECT`) is thrown to you as the provider raised it, not lost when the reader is disposed. A trailing status set does not throw and adds no rows.

These do not read through, so a later failure goes unseen: a terminal that canceled the command (see [Stop early](stop-early.md)), `.SingleResult()` (before `Map`, or after it), and an enumeration you stopped early (a `break` out of the rows, `First()` on them) or that ended in an exception of yours (the mapping, your selector, `Single` or `SingleOrDefault` finding two rows, your handler). Your own exception is never replaced by a later one. Without [`CancelOnEarlyStop()`](stop-early.md), `First`, `FirstOrDefault`, `AnyAsync` and `Take` are not stopping early: they return their answer and still read through, and the provider discards the first set's unread rows on the way.

`.SingleResult()` goes before `Map`, on an expressive command and on a raw `IDbCommand` or `DbCommand`: `command.SingleResult().Map<T>()`. It reads as behavior first, then shape. `command.Map<T>().SingleResult()` is the same, on the result of `Skip` and `Take` too. It asserts nothing: it does not check that there is only one result set. It stops after the first, so a later failure is not seen, and the reader is asked for `SingleResult` (`SingleRow` too for `First`, `FirstOrDefault` and `AnyAsync` when nothing is skipped and `CancelOnEarlyStop()` was not called), which lets the provider stop early:

```csharp
var ids = await command
    .SingleResult()
    .Map<int>()
    .ToListAsync(cancellationToken);
```

A reader and a `DataTable` have no `.SingleResult()` before `Map`: their views never read through, so there is nothing to opt out of.

> [!WARNING]
> A later failure can follow a write that has already committed, so a caller that retries on it can repeat the write. The rows already read are lost when the failure is thrown.
