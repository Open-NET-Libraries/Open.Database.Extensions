using System.Data.Common;
using Dapper;
using Open.Database.Extensions.Generator.Models;

namespace Open.Database.Extensions.Benchmarks;

/// <summary>
/// V7a over the real providers: the V7 call (<see cref="RealProviderVariants.V7"/>: buffered <c>Query&lt;SynRow&gt;(sql).AsList()</c>) through Dapper.AOT's intercepted path.
/// Only this class carries <c>[DapperAot]</c>, so only this call site is intercepted and V7 stays on plain Dapper. One call site serves both providers: the interceptor takes the
/// <see cref="System.Data.IDbConnection"/> it is given, and its generated row factory reads by column name and type at run time.
/// </summary>
[DapperAot]
public static class RealProviderDapperAot
{
	public static List<SynRow> V7a(DbConnection connection) => connection.Query<SynRow>(RealProviderVariants.Sql).AsList();

	/// <summary>The same call building the generated rung's row type (<see cref="GenRowT20"/>); width 20.</summary>
	public static List<GenRowT20> V7aT(DbConnection connection) => connection.Query<GenRowT20>(RealProviderVariants.Sql).AsList();

	/// <summary><see cref="V7aT"/> at width 10, building <see cref="GenRowT10"/>.</summary>
	public static List<GenRowT10> V7aT10(DbConnection connection) => connection.Query<GenRowT10>(RealProviderVariants.Sql).AsList();

	/// <summary>The single-value gate table's call: column 0 of every row.</summary>
	public static List<int> V7aValues(DbConnection connection) => connection.Query<int>(RealProviderVariants.Sql).AsList();
}
