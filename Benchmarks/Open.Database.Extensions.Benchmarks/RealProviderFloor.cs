using System.Data;
using System.Data.Common;

namespace Open.Database.Extensions.Benchmarks;

/// <summary>
/// The floor of the real providers: a plain <see cref="DbDataReader"/> loop that asks <c>IsDBNull</c> and calls the typed getter for every cell and
/// builds no object. What a method takes above it is the method's own time; the rest is the database and the provider.
/// </summary>
/// <remarks>
/// Through the same connection the library and Dapper variants get (the timing wrapper), so its forwarding cost is in the floor as it is in them.
/// SequentialAccess, as the library's row-map reads and V9c open the reader. Widths 5 and 20, the columns of <see cref="SynRow"/> in order.
/// </remarks>
public static class RealProviderFloor
{
	/// <summary>Reads every cell of every row and returns the number of rows.</summary>
	public static int Read(DbConnection connection, int width)
	{
		Action<DbDataReader> row = width switch
		{
			5 => Row5,
			20 => Row20,
			_ => throw new ArgumentOutOfRangeException(nameof(width), "The floor exists for widths 5 and 20."),
		};

		using DbCommand command = connection.CreateCommand();
		command.CommandText = RealProviderVariants.Sql;
		using DbDataReader reader = command.ExecuteReader(CommandBehavior.SequentialAccess);
		int rows = 0;
		while (reader.Read())
		{
			row(reader);
			rows++;
		}

		while (reader.NextResult()) { }
		return rows;
	}

	// The values are dropped: a getter is a call into the provider, which cannot be removed.
	static void Row5(DbDataReader r)
	{
		if (!r.IsDBNull(0)) _ = r.GetInt32(0);
		if (!r.IsDBNull(1)) _ = r.GetDateTime(1);
		if (!r.IsDBNull(2)) _ = r.GetString(2);
		if (!r.IsDBNull(3)) _ = r.GetDecimal(3);
		if (!r.IsDBNull(4)) _ = r.GetInt32(4);
	}

	static void Row20(DbDataReader r)
	{
		Row5(r);
		if (!r.IsDBNull(5)) _ = r.GetBoolean(5);
		if (!r.IsDBNull(6)) _ = r.GetGuid(6);
		if (!r.IsDBNull(7)) _ = r.GetDouble(7);
		if (!r.IsDBNull(8)) _ = r.GetString(8);
		if (!r.IsDBNull(9)) _ = r.GetValue(9);
		if (!r.IsDBNull(10)) _ = r.GetInt64(10);
		if (!r.IsDBNull(11)) _ = r.GetString(11);
		if (!r.IsDBNull(12)) _ = r.GetDecimal(12);
		if (!r.IsDBNull(13)) _ = r.GetDateTime(13);
		if (!r.IsDBNull(14)) _ = r.GetString(14);
		if (!r.IsDBNull(15)) _ = r.GetDouble(15);
		if (!r.IsDBNull(16)) _ = r.GetBoolean(16);
		if (!r.IsDBNull(17)) _ = r.GetGuid(17);
		if (!r.IsDBNull(18)) _ = r.GetInt64(18);
		if (!r.IsDBNull(19)) _ = r.GetString(19);
	}
}
