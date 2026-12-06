# Streaming, safely

`Stream`, `StreamBuffered` and `ToPooledStream`: what each buffers, how long each holds the connection, and which to use.

Buffered terminals are the way to read all the rows: use `ToArrayAsync` unless you need rows as they arrive. **`Stream(stallTimeout, cancellationToken)` holds the reader and the connection open while your loop works on each row**, so keep that loop fast; to hand rows to another consumer, use [`ToPooledStream`](channels-and-dataflow.md); for the raw reader, use `ExecuteReaderAsync`:

[!code-csharp[](../samples/Defined.cs#defined_stream_early)]

Or, simply expressive, ad hoc:

[!code-csharp[](../samples/Mapping.cs#map_stream)]

To read rows as they arrive there are three ways, and they differ in what they buffer and how long they hold the connection:

| | Buffer | Threads | Connection held until | Stall protection |
|---|---|---|---|---|
| `Stream(stallTimeout, ct)` | none: no row is read ahead | your loop's thread, with no producer task and no channel (with `AsyncReads()`, the thread that finishes each read) | you pull past the last row | yes, on every pull |
| `StreamBuffered(stallTimeout, ct)` | up to 1,024 rows, plus one the read holds while it waits for room (`bufferSize` sets the 1,024; it counts rows, not bytes) | a producer task and your loop | the read ends, or, once the buffer is full, the stall timeout passes without a pull (never with an infinite timeout) | yes, once the buffer is full |
| `ToPooledStream` | unbounded: pooled chunks, the whole result if you are slow | a producer task and your loop | the read ends, however slowly you read | none |

Which to use: a fast loop, `Stream`; slow or async work per row, `StreamBuffered`; to free the connection as soon as possible, `ToPooledStream`. `Stream` reads each row on your own thread as you pull it, so a slow loop holds the connection open for its whole length; `StreamBuffered(stallTimeout, 0, ct)` is the same read.
`StreamBuffered` is the shortcut for a bounded read. Rows still waiting in the buffer when a stall trips are discarded, not delivered. A result that fits in the buffer is read whole, the later result sets included, and the connection is released before you have pulled every row. Breaking out early never throws for rows or result sets you did not reach. Wide rows (blobs) make the buffer cost memory for each stream running at once. All three are lazy: calling one does nothing until the first `MoveNextAsync`. A slow or hung database read is bounded by the command's `CommandTimeout` and your cancellation token on every one of them; the stall timeout is only about a slow consumer, and a cancel or a dispose stops the read promptly only as far as the provider honors the cancellation.
