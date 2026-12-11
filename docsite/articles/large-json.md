# A large JSON column

Deserialize one JSON document that SQL Server returns as `nvarchar(max)` without making a string of it first.

A helper of your own over `ExecuteReaderAsync` reads the characters into a pooled buffer and hands them to the serializer. It needs the `MSSqlClient` package; the library itself has no JSON dependency.

[!code-csharp[](../samples/LargeJson.cs#json_column)]

[!code-csharp[](../samples/LargeJson.cs#json_column_use)]

Allocated per call, in one test on .NET 11 and SQL Server 2022:

| Document | This helper | A string, with [`SequentialAccess`](expressive-commands.md#sequential-access-for-very-large-values) | A string, default access |
|---|---:|---:|---:|
| about 4,000 characters | about 17.5 KB | about 25 KB | about 42 KB |
| about 8,000 characters | about 30 KB | about 46 KB | about 97 KB |

Both string columns read with `ReadAsync`. `Map<string>()` allocates about what the middle column does.

## Before you use it

- `GetChars` is synchronous: if the rest of the value has not arrived, it holds a thread while it waits, and it takes no cancellation token.
- The reads see the token you pass to the helper, not one set with `UseCancellationToken`.
- The buffers go back to the pool as they are. For sensitive documents, pass `clearArray: true` to both `Return` calls.
- It reads one value in one row. `FOR JSON` on its own comes back split over several rows, and only the first would be read: wrap it in a scalar function, or assign it to a variable and select that.
- `NULL` or no row gives `default`. An empty string is not JSON: it throws `JsonException`.

## Reading it asynchronously

To read the value without a blocking call, have SQL Server (2019 or later) send it as UTF-8 bytes:

```sql
CAST(CAST(doc COLLATE Latin1_General_100_BIN2_UTF8 AS varchar(max)) AS varbinary(max))
```

The `COLLATE` makes the bytes UTF-8, so no character is lost, and the cast to `varbinary` is there because `GetStream` does not read text columns. With `SequentialAccess`, call `ReadAsync` and check for `NULL` as the helper does, then pass `GetStream(0)` to `JsonSerializer.DeserializeAsync`.
