using Open.Database.Extensions;
using System.Data;

[assembly: AssemblyFixture(typeof(Open.Database.Extensions.PackageConsumer.Tests.ProviderBeforeAnyTest))]

namespace Open.Database.Extensions.PackageConsumer.Tests;

/// <summary>The provider package that was switched on when the first test had not yet run: other tests use the SQL Server package, and so switch it on.</summary>
public sealed class ProviderBeforeAnyTest
{
	public ProviderBeforeAnyTest()
		=> Provider = Current();

	public object? Provider { get; }

	public static object? Current()
		=> typeof(DbQuery).Assembly
			.GetType("Open.Database.Extensions.ProviderParamTypes", throwOnError: true)!
			.GetProperty("Current")!
			.GetValue(null);
}

/// <summary>
/// The SQL Server package of a project that references it and, up to here, uses none of it: on .NET 5 or later the build's own line has switched it
/// on; on .NET Framework, or with OdxGenerateProviderSetup=false, its first use does.
/// </summary>
public class ProviderSwitchOnTests(ProviderBeforeAnyTest before)
{
#if ODX_SQL_PACKAGE
	[Fact]
	public void The_referenced_package_is_switched_on_by_the_build_or_by_its_first_use()
	{
#if ODX_PROVIDER_SETUP
		Assert.NotNull(before.Provider);
#else
		Assert.Null(before.Provider);
		_ = DbQuery.Text("select @id").ParamType("@id", SqlDbType.Int);
		Assert.NotNull(ProviderBeforeAnyTest.Current());
#endif
	}
#else
	[Fact]
	public void Without_the_SQL_Server_package_no_provider_is_switched_on()
	{
		Assert.Null(before.Provider);
		Assert.Null(ProviderBeforeAnyTest.Current());
	}
#endif
}
