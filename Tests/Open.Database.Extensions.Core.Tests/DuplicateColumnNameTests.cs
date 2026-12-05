namespace Open.Database.Extensions.Tests;

#nullable enable

[ExcludeFromCodeCoverage]
public static class DuplicateColumnNameTests
{
	// SELECT 1 AS Id, 2 AS Id: GetOrdinal of a provider returns the first.
	static IDataRecord PositionedRecord()
	{
		IDataReader reader = FakeReader.Create(["Id", "Id", "Name"], [1, 2, "x"]);
		Assert.True(reader.Read());
		return reader;
	}

	[Fact]
	public static void GetOrdinalMapping_TakesTheFirstColumn()
		=> Assert.Equal(
			[new ColumnOrdinal("Id", 0)],
			PositionedRecord().GetOrdinalMapping(["Id"]));

	[Fact]
	public static void MatchingOrdinals_Unsorted_TakesTheFirstColumn()
		=> Assert.Equal(
			[new ColumnOrdinal("Id", 0)],
			PositionedRecord()
				.MatchingOrdinals(["Id"], sort: false)
				.ToArray());

	[Fact]
	public static void MatchingOrdinals_Sorted_TakesTheFirstColumn()
		=> Assert.Equal(
			[new ColumnOrdinal("Id", 0)],
			PositionedRecord()
				.MatchingOrdinals(["Id"], sort: true)
				.ToArray());

	[Fact]
	public static void MatchingOrdinals_SortedAndUnsorted_GiveTheSameColumns()
	{
		IDataRecord record = PositionedRecord();

		Assert.Equal(
			record.MatchingOrdinals(["Id", "Name"], sort: false).ToArray(),
			record.MatchingOrdinals(["Id", "Name"], sort: true).ToArray());
	}

	[Fact]
	public static void MatchingOrdinals_Sorted_CanBeEnumeratedTwice()
	{
		IEnumerable<ColumnOrdinal> matches
			= PositionedRecord().MatchingOrdinals(["Id", "Name"], sort: true);

		ColumnOrdinal[] expected = [new("Id", 0), new("Name", 2)];

		Assert.Equal(expected, matches.ToArray());
		Assert.Equal(expected, matches.ToArray());
	}

	[Fact]
	public static void MatchingOrdinals_Unsorted_KeepsTheRequestedOrder()
		=> Assert.Equal(
			[new ColumnOrdinal("Name", 2), new ColumnOrdinal("Id", 0)],
			PositionedRecord()
				.MatchingOrdinals(["Name", "Id"], sort: false)
				.ToArray());

	[Fact]
	public static void MatchingOrdinals_Sorted_KeepsTheRecordOrder()
		=> Assert.Equal(
			[new ColumnOrdinal("Id", 0), new ColumnOrdinal("Name", 2)],
			PositionedRecord()
				.MatchingOrdinals(["Name", "Id"], sort: true)
				.ToArray());

	[Fact]
	public static void MatchingOrdinals_Unsorted_NamesDifferingInCase_AreOneName()
	{
		IDataReader reader = FakeReader.Create(["ID", "id"], [1, 2]);
		Assert.True(reader.Read());

		Assert.Equal(
			[new ColumnOrdinal("ID", 0)],
			reader.MatchingOrdinals(["Id"], sort: false).ToArray());
	}

	[Fact]
	public static void MatchingOrdinals_Sorted_NamesDifferingInCase_AreOneName()
	{
		IDataReader reader = FakeReader.Create(["ID", "id"], [1, 2]);
		Assert.True(reader.Read());

		Assert.Equal(
			[new ColumnOrdinal("ID", 0)],
			reader.MatchingOrdinals(["Id"], sort: true).ToArray());
	}
}
