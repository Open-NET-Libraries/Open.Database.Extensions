using Open.Database.Extensions.Generator.Models;
using Open.Database.Extensions.Synchronous;
using System.Data;

namespace Open.Database.Extensions.Benchmarks.Generated;

/// <summary>
/// The ODX rungs of the cost-per-column table: the annotated generated reader and the hand-written selector, both building the same row class
/// (<see cref="GenRowD1"/> at one column, <see cref="GenRowD20"/> at twenty). The hand selector reads each member as the generated reader does:
/// constant ordinals, a NULL test on the nullable members only.
/// </summary>
public static class CostPerColumnReads
{
	public static List<GenRowD1> Hand1(IExecuteReader command)
		=> command.Map(static r => new GenRowD1 { Id = r.GetInt32(0) }).ToList();

	/// <summary>The A/A control of <see cref="Hand1"/>.</summary>
	public static List<GenRowD1> HandCopy1(IExecuteReader command)
		=> command.Map(static r => new GenRowD1 { Id = r.GetInt32(0) }).ToList();

	public static List<GenRowD1> Generated1(IExecuteReader command)
		=> command.Map<GenRowD1>().ToList();

	public static List<GenRowD20> Hand20(IExecuteReader command)
		=> command.Map(static r => Read20(r)).ToList();

	/// <summary>The A/A control of <see cref="Hand20"/>.</summary>
	public static List<GenRowD20> HandCopy20(IExecuteReader command)
		=> command.Map(static r => ReadCopy20(r)).ToList();

	public static List<GenRowD20> Generated20(IExecuteReader command)
		=> command.Map<GenRowD20>().ToList();

	static GenRowD20 Read20(IDataRecord r) => new()
	{
		Id = r.GetInt32(0),
		Created = r.GetDateTime(1),
		Title = r.IsDBNull(2) ? null : r.GetString(2),
		Price = r.GetDecimal(3),
		Qty = r.IsDBNull(4) ? null : r.GetInt32(4),
		IsActive = r.GetBoolean(5),
		Key = r.GetGuid(6),
		Score = r.GetDouble(7),
		Note = r.IsDBNull(8) ? null : r.GetString(8),
		Blob = r.IsDBNull(9) ? null : (byte[])r.GetValue(9),
		Big = r.GetInt64(10),
		Body = r.IsDBNull(11) ? null : r.GetString(11),
		Amount = r.IsDBNull(12) ? null : r.GetDecimal(12),
		Stamp = r.IsDBNull(13) ? null : r.GetDateTime(13),
		Tag = r.IsDBNull(14) ? null : r.GetString(14),
		Ratio = r.GetDouble(15),
		Flag = r.IsDBNull(16) ? null : r.GetBoolean(16),
		Link = r.IsDBNull(17) ? null : r.GetGuid(17),
		Count = r.GetInt64(18),
		Summary = r.IsDBNull(19) ? null : r.GetString(19),
	};

	static GenRowD20 ReadCopy20(IDataRecord r) => new()
	{
		Id = r.GetInt32(0),
		Created = r.GetDateTime(1),
		Title = r.IsDBNull(2) ? null : r.GetString(2),
		Price = r.GetDecimal(3),
		Qty = r.IsDBNull(4) ? null : r.GetInt32(4),
		IsActive = r.GetBoolean(5),
		Key = r.GetGuid(6),
		Score = r.GetDouble(7),
		Note = r.IsDBNull(8) ? null : r.GetString(8),
		Blob = r.IsDBNull(9) ? null : (byte[])r.GetValue(9),
		Big = r.GetInt64(10),
		Body = r.IsDBNull(11) ? null : r.GetString(11),
		Amount = r.IsDBNull(12) ? null : r.GetDecimal(12),
		Stamp = r.IsDBNull(13) ? null : r.GetDateTime(13),
		Tag = r.IsDBNull(14) ? null : r.GetString(14),
		Ratio = r.GetDouble(15),
		Flag = r.IsDBNull(16) ? null : r.GetBoolean(16),
		Link = r.IsDBNull(17) ? null : r.GetGuid(17),
		Count = r.GetInt64(18),
		Summary = r.IsDBNull(19) ? null : r.GetString(19),
	};
}
