namespace Open.Database.Extensions.Tests;

#nullable enable

/// <summary>
/// The rows of a reader of one <see cref="int"/> column, made once: a reader
/// over it allocates only itself, so the same column serves every call of an
/// allocation probe.
/// </summary>
/// <param name="Values">The value of each row.</param>
[ExcludeFromCodeCoverage]
internal sealed record Int32Column(int[] Values)
{
	/// <summary>The columns every reader reports.</summary>
	public static readonly ImmutableArray<ColumnDef> Columns = [new("Id", typeof(int))];

	/// <summary>One empty slot per row, which the base reader steps through.</summary>
	public object?[][] Slots { get; } = new object?[Values.Length][];

	/// <summary>Makes the column of <paramref name="rows"/> rows: 0, 1, 2, ....</summary>
	/// <param name="rows">The number of rows.</param>
	/// <returns>The column.</returns>
	public static Int32Column Of(int rows)
	{
		var values = new int[rows];
		for (int i = 0; i < rows; i++) values[i] = i;
		return new(values);
	}
}

/// <summary>
/// An in-memory <see cref="System.Data.Common.DbDataReader"/> over one
/// <see cref="int"/> column whose typed getter does not allocate, as a
/// provider's does not. A <c>DataTableReader</c> boxes each value until the
/// JIT has optimized the read, so an allocation probe over one counts the
/// JIT's timing as well as the library's.
/// </summary>
/// <param name="column">The rows.</param>
[ExcludeFromCodeCoverage]
internal sealed class Int32ColumnReader(Int32Column column)
	: TypedReader(Int32Column.Columns, column.Slots)
{
	int _at = -1;

	public override bool Read()
	{
		if (!base.Read()) return false;
		++_at;
		return true;
	}

	public override int GetInt32(int ordinal)
		=> column.Values[_at];

	public override bool IsDBNull(int ordinal)
		=> false;

	public override object GetValue(int ordinal)
		=> column.Values[_at];

	public override T GetFieldValue<T>(int ordinal)
		=> (T)(object)column.Values[_at];
}
