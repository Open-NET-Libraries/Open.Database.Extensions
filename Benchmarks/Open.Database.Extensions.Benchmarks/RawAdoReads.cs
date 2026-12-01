using Open.Database.Extensions.Generator.Models;
using System.Data;
using System.Data.Common;

namespace Open.Database.Extensions.Benchmarks;

/// <summary>
/// Plain ADO.NET, no library: the gate's reference rung (not gated). The same work as an ODX rung does around its row reader: create the command,
/// open the reader in the table's mode, list every row at constant ordinals, read through any later result set, dispose.
/// What it takes less than the hand-written rung is the library's own cost.
/// </summary>
public static class RawAdoReads
{
	public static List<GenRowT10> T10(DbConnection connection, CommandBehavior behavior)
	{
		using DbCommand command = connection.CreateCommand();
		command.CommandText = RealProviderVariants.Sql;
		using DbDataReader r = command.ExecuteReader(behavior);
		var list = new List<GenRowT10>();
		while (r.Read())
		{
			list.Add(new()
			{
				Id = r.GetInt32(0),
				Created = r.GetDateTime(1),
				Title = r.GetString(2),
				Price = r.GetDecimal(3),
				Qty = r.IsDBNull(4) ? null : r.GetInt32(4),
				IsActive = r.GetBoolean(5),
				Key = r.GetGuid(6),
				Score = r.GetDouble(7),
				Note = r.IsDBNull(8) ? null : r.GetString(8),
				Blob = (byte[])r.GetValue(9),
			});
		}

		while (r.NextResult()) { }
		return list;
	}

	public static List<GenRowT20> T20(DbConnection connection, CommandBehavior behavior)
	{
		using DbCommand command = connection.CreateCommand();
		command.CommandText = RealProviderVariants.Sql;
		using DbDataReader r = command.ExecuteReader(behavior);
		var list = new List<GenRowT20>();
		while (r.Read())
		{
			list.Add(new()
			{
				Id = r.GetInt32(0),
				Created = r.GetDateTime(1),
				Title = r.GetString(2),
				Price = r.GetDecimal(3),
				Qty = r.IsDBNull(4) ? null : r.GetInt32(4),
				IsActive = r.GetBoolean(5),
				Key = r.GetGuid(6),
				Score = r.GetDouble(7),
				Note = r.IsDBNull(8) ? null : r.GetString(8),
				Blob = (byte[])r.GetValue(9),
				Big = r.GetInt64(10),
				Body = r.GetString(11),
				Amount = r.IsDBNull(12) ? null : r.GetDecimal(12),
				Stamp = r.IsDBNull(13) ? null : r.GetDateTime(13),
				Tag = r.GetString(14),
				Ratio = r.GetDouble(15),
				Flag = r.IsDBNull(16) ? null : r.GetBoolean(16),
				Link = r.IsDBNull(17) ? null : r.GetGuid(17),
				Count = r.GetInt64(18),
				Summary = r.IsDBNull(19) ? null : r.GetString(19),
			});
		}

		while (r.NextResult()) { }
		return list;
	}

	/// <summary>The single-value table's reference rung: column 0 of every row.</summary>
	public static List<int> Values(DbConnection connection)
	{
		using DbCommand command = connection.CreateCommand();
		command.CommandText = RealProviderVariants.Sql;
		using DbDataReader r = command.ExecuteReader(CommandBehavior.Default);
		var list = new List<int>();
		while (r.Read()) list.Add(r.GetInt32(0));
		while (r.NextResult()) { }
		return list;
	}
}
