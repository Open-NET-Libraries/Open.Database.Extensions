using BenchmarkDotNet.Engines;
using System.Data;
using System.Data.Common;

namespace Open.Database.Extensions.Benchmarks;

/// <summary>
/// The plain read loop of the real providers: a <see cref="DbDataReader"/> loop that calls the typed getter for every cell, asks <c>IsDBNull</c> only
/// on the columns that can be NULL (as the hand-written loops do), and builds no object. What a method takes above it is the method's own time; the
/// rest is the database and the provider.
/// </summary>
/// <remarks>
/// Through the same connection the library and Dapper variants get (the timing wrapper), so its forwarding cost is in the loop as it is in them.
/// Default access, as the library's row-map reads and V9c open the reader. Widths 5 and 20, the columns of <see cref="SynRow"/> in order.
/// Every value read goes to <see cref="DeadCodeEliminationHelper.KeepAliveWithoutBoxing{T}(T)"/>: a getter the JIT inlines must still produce it,
/// or the loop would not do the reading it stands for. The call costs the loop a little per cell, which only raises the floor.
/// </remarks>
public static class RealProviderPlainReadLoop
{
	/// <summary>Reads every cell of every row and returns the number of rows.</summary>
	public static int Read(DbConnection connection, int width)
	{
		Action<DbDataReader> row = width switch
		{
			5 => Row5,
			20 => Row20,
			_ => throw new ArgumentOutOfRangeException(nameof(width), "The plain read loop exists for widths 5 and 20."),
		};

		using DbCommand command = connection.CreateCommand();
		command.CommandText = RealProviderVariants.Sql;
		using DbDataReader reader = command.ExecuteReader(CommandBehavior.Default);
		int rows = 0;
		while (reader.Read())
		{
			row(reader);
			rows++;
		}

		while (reader.NextResult()) { }
		return rows;
	}

	static void Keep<T>(T value) => DeadCodeEliminationHelper.KeepAliveWithoutBoxing(value);

	static void Row5(DbDataReader r)
	{
		Keep(r.GetInt32(0));
		Keep(r.GetDateTime(1));
		Keep(r.GetString(2));
		Keep(r.GetDecimal(3));
		if (!r.IsDBNull(4)) Keep(r.GetInt32(4));
	}

	static void Row20(DbDataReader r)
	{
		Row5(r);
		Keep(r.GetBoolean(5));
		Keep(r.GetGuid(6));
		Keep(r.GetDouble(7));
		if (!r.IsDBNull(8)) Keep(r.GetString(8));
		Keep(r.GetValue(9));
		Keep(r.GetInt64(10));
		Keep(r.GetString(11));
		if (!r.IsDBNull(12)) Keep(r.GetDecimal(12));
		if (!r.IsDBNull(13)) Keep(r.GetDateTime(13));
		Keep(r.GetString(14));
		Keep(r.GetDouble(15));
		if (!r.IsDBNull(16)) Keep(r.GetBoolean(16));
		if (!r.IsDBNull(17)) Keep(r.GetGuid(17));
		Keep(r.GetInt64(18));
		if (!r.IsDBNull(19)) Keep(r.GetString(19));
	}
}
