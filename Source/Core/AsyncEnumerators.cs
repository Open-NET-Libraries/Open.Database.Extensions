namespace Open.Database.Extensions.Core;

/// <summary>
/// What the Channel and Dataflow pumps share about the enumerators they take.
/// </summary>
internal static class AsyncEnumerators
{
	// Disposes an enumerator that will not be read; the pumps' answer for
	// "nothing to read" is null.
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	public static async ValueTask<IAsyncEnumerator<TItem>?> CloseAsync<TItem>(
		IAsyncEnumerator<TItem> rows)
	{
		await rows.DisposeAsync()
			.ConfigureAwait(false);
		return null;
	}
}
