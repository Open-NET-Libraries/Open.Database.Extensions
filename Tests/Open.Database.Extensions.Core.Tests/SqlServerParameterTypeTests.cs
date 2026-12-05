extern alias mssql;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The SQL Server commands add no overloads of their own: a literal 0, a char, a string and a SqlDbType keep their meaning, on the Microsoft.Data.SqlClient package (reached through an extern alias).
[ExcludeFromCodeCoverage]
public static class SqlServerParameterTypeTests
{
	static mssql::Open.Database.Extensions.ExpressiveSqlCommand Microsoft()
		=> new(new Microsoft.Data.SqlClient.SqlConnection(), CommandType.StoredProcedure, "dbo.p");

	static string Show(object? value)
		=> value is null ? "null" : value is DBNull ? "DBNull" : Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture)!;

	// What the command holds: name=value databaseType, "-" when no database type was given.
	static string Sent(mssql::Open.Database.Extensions.ExpressiveSqlCommand command)
		=> string.Join("; ", command.Params.Select(p => $"{p.Name}={Show(p.Value)} {(p.Type.HasValue ? p.Type.Value.ToString() : "-")}"));

	// ---- the calls that must keep their meaning ----

	[Fact]
	[SuppressMessage("Roslynator", "RCS1118:Mark local variable as const", Justification = "The local is a variable on purpose: a literal 0 converts implicitly to any enum, a variable does not, and the test pins both.")]
	public static void AValueIsStillAValue_AboveAllALiteralZero()
	{
		int zero = 0;

		Assert.Equal("@x=0 -", Sent(Microsoft().AddParam("@x", 0)));
		Assert.Equal("@x=0 -", Sent(Microsoft().AddParam("@x", zero)));
		Assert.Equal("@x=0 -", Sent(Microsoft().AddParam("@x", 0L)));
		Assert.Equal("@x=0 Int", Sent(Microsoft().AddParam("@x", 0, SqlDbType.Int)));
		Assert.Equal("@x=0 Int", Sent(Microsoft().AddParamIf(true, "@x", 0, SqlDbType.Int)));
		Assert.Equal("@x=0 -", Sent(Microsoft().AddParamIf(true, "@x", 0)));
		Assert.Equal("@x=c -", Sent(Microsoft().AddParam("@x", 'c')));
		Assert.Equal("@x=a -", Sent(Microsoft().AddParam("@x", "a")));
	}

	[Fact]
	public static void ASqlDbTypeIsStillASqlDbType()
		=> Assert.Equal("@x=5 Int", Sent(Microsoft().AddParam("@x", 5, SqlDbType.Int)));
}
