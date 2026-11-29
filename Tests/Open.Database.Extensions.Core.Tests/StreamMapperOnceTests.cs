using Open.Database.Extensions.Core;
using System.Data.Common;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The lazy row loops make their mapper once, after the first row: none for an empty result, and a take stops without a read it does not need.
[ExcludeFromCodeCoverage]
public static class StreamMapperOnceTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	sealed class CountingSource : IRowSource<int>
	{
		public int Mappers { get; private set; }

		public Func<DbDataReader, int> Mapper(DbDataReader reader)
		{
			Mappers++;
			return static r => r.GetInt32(0);
		}

		public Func<IDataRecord, int> Mapper(IDataRecord reader)
		{
			Mappers++;
			return static r => r.GetInt32(0);
		}
	}

	static DataTableReader Rows(int count)
	{
		DataTable table = new();
		table.Columns.Add("Id", typeof(int));
		for (int i = 1; i <= count; i++) table.Rows.Add(i);
		return table.CreateDataReader();
	}

	// rows, skip, take, the rows expected, whether a row is left unread
	public static TheoryData<int, int, int, int[], bool> Shapes => new()
	{
		{ 0, 0, -1, [], false },
		{ 3, 0, -1, [1, 2, 3], false },
		{ 3, 1, -1, [2, 3], false },
		{ 3, 3, -1, [], false },
		{ 3, 4, -1, [], false },
		{ 3, 0, 2, [1, 2], true },
		{ 3, 0, 5, [1, 2, 3], false },
		{ 3, 0, 0, [], true },
	};

	[Theory]
	[MemberData(nameof(Shapes))]
	public static void Stream(int rows, int skip, int take, int[] expected, bool unread)
	{
		foreach (bool bare in new[] { false, true })
		{
			CountingSource source = new();
			using DataTableReader inner = Rows(rows);
			IDataReader reader = bare ? new NullRuleRouteTests.NotADbDataReader(inner) : inner;

			Assert.Equal(expected, RowReader.Stream(source, reader, skip, take, token: Ct).ToArray());
			Assert.Equal(expected.Length == 0 ? 0 : 1, source.Mappers);
			Assert.Equal(unread, inner.Read());
		}
	}

	[Theory]
	[MemberData(nameof(Shapes))]
	public static async Task StreamAsync(int rows, int skip, int take, int[] expected, bool unread)
	{
		foreach (bool useReadAsync in new[] { false, true })
		{
			CountingSource source = new();
			await using DataTableReader reader = Rows(rows);
			List<int> read = [];

			await foreach (int row in RowReader.StreamAsync(source, reader, skip, take, useReadAsync, false, cancellationToken: Ct))
				read.Add(row);

			Assert.Equal(expected, read);
			Assert.Equal(expected.Length == 0 ? 0 : 1, source.Mappers);
			Assert.Equal(unread, reader.Read());
		}
	}

	// A bare IDataReader has no token of its own: the loop checks it before each read, the first included.
	[Theory]
	[InlineData(0)]
	[InlineData(1)]
	public static void ABareReader_IsNotReadAfterACancel(int rowsBeforeCancel)
	{
		using CancellationTokenSource cts = new();
		using DataTableReader inner = Rows(3);
		using IEnumerator<int> rows = RowReader
			.Stream(new CountingSource(), new NullRuleRouteTests.NotADbDataReader(inner), 0, -1, token: cts.Token)
			.GetEnumerator();

		for (int i = 0; i < rowsBeforeCancel; i++) Assert.True(rows.MoveNext());
		cts.Cancel();

		Assert.Throws<OperationCanceledException>(() => rows.MoveNext());
		Assert.True(inner.Read());
		Assert.Equal(rowsBeforeCancel + 1, inner.GetInt32(0));
	}
}
