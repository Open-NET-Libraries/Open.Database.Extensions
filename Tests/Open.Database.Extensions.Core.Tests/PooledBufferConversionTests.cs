namespace Open.Database.Extensions.Tests;

// A PooledBuffer<T> converts to Task<PooledArray<T>> as its Items does, so an action can return the buffer where it
// declares the task. What it pins: the same task as Items, the rows, the disposed buffer's refusal, and the null refusal.
[ExcludeFromCodeCoverage]
public static class PooledBufferConversionTests
{
	[Fact]
	public static async Task Conversion_IsTheItemsTask()
	{
		await using var buffer = PooledBuffer<int>.From([5, 6, 7]);

		Task<PooledArray<int>> converted = buffer;

		Assert.Same(buffer.Items, converted);
	}

	[Fact]
	public static async Task Conversion_GivesTheRows()
	{
		await using var buffer = PooledBuffer<int>.From([5, 6, 7]);

		Task<PooledArray<int>> converted = buffer;

		using PooledArray<int> rows = await converted;
		Assert.Equal([5, 6, 7], rows);
	}

	[Fact]
	public static async Task Conversion_OfADisposedBuffer_ThrowsObjectDisposedException()
	{
		PooledBuffer<int> buffer = PooledBuffer<int>.From([5, 6, 7]);
		await buffer.DisposeAsync();

		Assert.Throws<ObjectDisposedException>(
			(Action)(() => _ = (Task<PooledArray<int>>)buffer));
	}

	[Fact]
	public static void Conversion_OfNull_ThrowsArgumentNullException()
	{
		PooledBuffer<int> buffer = null;

		ArgumentNullException ex = Assert.Throws<ArgumentNullException>(
			(Action)(() => _ = (Task<PooledArray<int>>)buffer));

		Assert.Equal("buffer", ex.ParamName);
		Assert.Contains(PooledBuffer<int>._nullBuffer, ex.Message);
	}
}
