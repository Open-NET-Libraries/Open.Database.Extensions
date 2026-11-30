using Dapper;
using Open.Database.Extensions.Generator.Models;

namespace Open.Database.Extensions.Benchmarks;

/// <summary>
/// V7a: the V7 call (<see cref="SyntheticDapper.V1"/>: buffered <c>Query&lt;SynRow&gt;(sql).AsList()</c>) through Dapper.AOT's intercepted path.
/// Dapper.AOT is off unless asked for: only this class carries <c>[DapperAot]</c>, so only the call sites in this file are intercepted and V7 (SyntheticDapper.cs) stays on plain Dapper.
/// </summary>
[DapperAot]
public static class SyntheticDapperAot
{
	const string Sql = SyntheticVariants.Sql;

	/// <summary>
	/// V7a_T: the same buffered Query building Gen_T's row types (<see cref="GenRowT10"/>, <see cref="GenRowT20"/>), so Dapper.AOT and Gen_T build the
	/// same rows member for member. Widths 10 and 20.
	/// The reading differs: Dapper.AOT runs its own command path, looks at the columns once per query and chooses per cell between a typed read and a
	/// converting one. Its CommandBehavior is its own: do not state it has the generated rung's access mode.
	/// </summary>
	public static object T(SyntheticConnection connection, int width)
		=> width == 10
			? connection.Query<GenRowT10>(Sql).AsList()
			: connection.Query<GenRowT20>(Sql).AsList();

	/// <summary>V7a_V1: buffered Query of the typed row, the same call as V7_V1.</summary>
	public static List<SynRow> V1(SyntheticConnection connection) => connection.Query<SynRow>(Sql).AsList();
}
