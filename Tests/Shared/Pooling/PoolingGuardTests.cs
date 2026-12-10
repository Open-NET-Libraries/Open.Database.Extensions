#if NET10_0_OR_GREATER
using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using Xunit;

namespace Open.Database.Extensions.Tests;

// On .NET 6 and later, an async method of Core, MSSqlClient, Channel or Dataflow that returns a ValueTask reuses its state machine
// (PoolingAsyncValueTaskMethodBuilder), so a call that suspends does not have to allocate one. The attribute works only on each method or lambda itself,
// so this is what stops a new one from being added without it.
// Compiled into the Core tests (net11.0) and the LegacyCompiler tests (its net10.0 leg), so both builds of Core are checked.
// The Core tests also run the same check on MSSqlClient, Channel and Dataflow (PackagePoolingGuardTests).
// Unions is not covered: its chain operators deliberately do not pool (see ChainBuilderTests in its tests).
public static class PoolingGuardTests
{
	// Type.Member, where the member of a lambda or a local function is the method that declares it. Each entry stands for exactly one method.
	// Empty: every async ValueTask method of Core pools. An exclusion needs a reason.
	static readonly Dictionary<string, string> Excluded = [];

	// The call paths that must be found, and pooled: without them the check could pass by finding nothing.
	static readonly string[] Required =
	[
		"DbQueryRunner.ExecuteAsync", "DbQueryRunner.RunAsync", "DbQueryRunner.CapturedAsync",
		"RowReader.TryFirstAsync", "RowReader.TrySingleAsync", "RowReader.FillAsync", "RowReader.CollectAsync",
		"RowReader.AnyAsync", "RowReader.CountAsync", "RowReader.ReadThroughAsync",
		"MappedQueryCore.RunAsync", "MappedQueryCore.FirstAsync", "MappedQueryCore.SingleAsync",
		"MappedQueryCore.FirstOrDefaultAsync", "MappedQueryCore.SingleOrDefaultAsync",
		"MappedQueryCore.TryFirstAsync", "MappedQueryCore.TrySingleAsync",
		"ExpressiveDbCommandBase.ExecuteScalarAsync",
		"ExpressiveCommandBase.ExecutePlainAsync", "ExpressiveCommandBase.ExecuteCapturedAsync",
	];

	const BindingFlags Declared
		= BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;

	[Fact]
	public static void EveryAsyncValueTaskMethodOfCore_UsesThePoolingBuilder_OrIsExcludedWithAReason()
		=> AssertPools(typeof(DbQuery).Assembly, Excluded, Required);

	internal static void AssertPools(
		Assembly assembly,
		Dictionary<string, string> excluded,
		string[] required)
	{
		var pooled = new List<string>();
		var unpooled = new List<string>();

		// GetTypes includes the compiler's closure classes, where the async lambdas live.
		foreach (Type type in assembly.GetTypes())
		{
			foreach (MethodInfo method in type.GetMethods(Declared))
			{
				if (method.GetCustomAttribute<AsyncStateMachineAttribute>() == null || !ReturnsValueTask(method)) continue;

				Type builder = method.GetCustomAttribute<AsyncMethodBuilderAttribute>()?.BuilderType;
				bool pools = builder == typeof(PoolingAsyncValueTaskMethodBuilder)
					|| builder == typeof(PoolingAsyncValueTaskMethodBuilder<>);

				(pools ? pooled : unpooled).Add(NameOf(method));
			}
		}

		string[] missing = unpooled.Where(name => !excluded.ContainsKey(name)).OrderBy(name => name).ToArray();
		Assert.True(
			missing.Length == 0,
			$"These async ValueTask methods of {assembly.GetName().Name} have no pooling builder. "
			+ "Add [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))] (without <> for a ValueTask) inside #if NET6_0_OR_GREATER, "
			+ "or exclude the method with the reason: " + string.Join(", ", missing));

		// None means the entry is stale; more than one means an overload, lambda or local function is hiding behind its name.
		string[] wrong = excluded.Keys.Where(name => unpooled.Count(found => found == name) != 1).OrderBy(name => name).ToArray();
		Assert.True(
			wrong.Length == 0,
			"Each name excluded here must be exactly one method without the pooling builder. Remove an entry that matches none; where it matches "
			+ "several, give the new one the builder: " + string.Join(", ", wrong));
		Assert.Empty(required.Except(pooled));
	}

	static bool ReturnsValueTask(MethodInfo method)
	{
		Type type = method.ReturnType;
		return type == typeof(ValueTask)
			|| type.IsGenericType && type.GetGenericTypeDefinition() == typeof(ValueTask<>);
	}

	static string NameOf(MethodInfo method)
	{
		Type type = method.DeclaringType;
		while (type.Name.StartsWith('<'))
		{
			type = type.DeclaringType;
		}

		// A lambda is <Method>b__n and a local function <Method>g__Name|n.
		string member = method.Name;
		if (member.StartsWith('<'))
		{
			member = member[1..member.LastIndexOf('>')];
		}

		return $"{type.Name.Split('`')[0]}.{member[(member.LastIndexOf('.') + 1)..]}";
	}
}
#endif
