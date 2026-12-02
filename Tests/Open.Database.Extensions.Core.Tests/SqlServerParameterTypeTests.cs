extern alias mssql;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The SQL Server commands add no overloads of their own: a literal 0, a char, a string and a SqlDbType keep their meaning, on both packages (System.Data.SqlClient and Microsoft.Data.SqlClient, the second reached through an extern alias, as both define ExpressiveSqlCommand).
[ExcludeFromCodeCoverage]
public static class SqlServerParameterTypeTests
{
#pragma warning disable CS0618 // System.Data.SqlClient is obsolete; it is one of the two packages under test
	static ExpressiveSqlCommand Legacy()
		=> new(new System.Data.SqlClient.SqlConnection(), CommandType.StoredProcedure, "dbo.p");
#pragma warning restore CS0618

	static mssql::Open.Database.Extensions.ExpressiveSqlCommand Microsoft()
		=> new(new Microsoft.Data.SqlClient.SqlConnection(), CommandType.StoredProcedure, "dbo.p");

	static string Show(object? value)
		=> value is null ? "null" : value is DBNull ? "DBNull" : Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture)!;

	// What the command holds: name=value databaseType direction, "-" when no database type was given.
#pragma warning disable CS0618 // Obsolete in 11.0, removed in 12: kept covered until then.
	static string Sent(ExpressiveSqlCommand command)
		=> string.Join("; ", command.Params.Select(p => $"{p.Name}={Show(p.Value)} {(p.Type.HasValue ? p.Type.Value.ToString() : "-")} {p.Direction}"));
#pragma warning restore CS0618

	static string Sent(mssql::Open.Database.Extensions.ExpressiveSqlCommand command)
		=> string.Join("; ", command.Params.Select(p => $"{p.Name}={Show(p.Value)} {(p.Type.HasValue ? p.Type.Value.ToString() : "-")} {p.Direction}"));

	// ---- the calls that must keep their meaning ----

	[Fact]
	[SuppressMessage("Roslynator", "RCS1118:Mark local variable as const", Justification = "The local is a variable on purpose: a literal 0 converts implicitly to any enum, a variable does not, and the test pins both.")]
	public static void AValueIsStillAValue_AboveAllALiteralZero()
	{
		int zero = 0;

		Assert.Equal("@x=0 - Input", Sent(Legacy().AddParam("@x", 0)));
		Assert.Equal("@x=0 - Input", Sent(Microsoft().AddParam("@x", 0)));
		Assert.Equal("@x=0 - Input", Sent(Legacy().AddParam("@x", zero)));
		Assert.Equal("@x=0 - Input", Sent(Microsoft().AddParam("@x", zero)));
		Assert.Equal("@x=0 - Input", Sent(Legacy().AddParam("@x", 0L)));
		Assert.Equal("@x=0 Int Input", Sent(Microsoft().AddParam("@x", 0, SqlDbType.Int)));
		Assert.Equal("@x=0 Int Input", Sent(Legacy().AddParamIf(true, "@x", 0, SqlDbType.Int)));
		Assert.Equal("@x=0 - Input", Sent(Microsoft().AddParamIf(true, "@x", 0)));
		Assert.Equal("@x=c - Input", Sent(Legacy().AddParam("@x", 'c')));
		Assert.Equal("@x=c - Input", Sent(Microsoft().AddParam("@x", 'c')));
		Assert.Equal("@x=a - Input", Sent(Microsoft().AddParam("@x", "a")));
	}

	[Fact]
	public static void ASqlDbTypeIsStillASqlDbType()
	{
		Assert.Equal("@x=5 Int Input", Sent(Legacy().AddParam("@x", 5, SqlDbType.Int)));
	}
}
