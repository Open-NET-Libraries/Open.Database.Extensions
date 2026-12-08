extern alias mssql;

using System.Reflection;
using System.Reflection.Emit;
using SqlParamExtensions = mssql::Open.Database.Extensions.SqlParamExtensions;
using SqlTypes = mssql::Open.Database.Extensions.SqlParamTypes;

namespace Open.Database.Extensions.Tests;

#nullable enable

// Design 3.1 and 9.2 item 10: the number that stands for a provider's enum is cast, never boxed, from the package's public
// members to the parameter. Not on the path: Describe and the procedure read. A value itself is boxed when ADO.NET takes it.
[ExcludeFromCodeCoverage]
public static class ParamTypeGateBoxingTests
{
	const BindingFlags Declared
		= BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;

	static IEnumerable<MethodBase> Members(Type type, params string[] names)
	{
		MethodBase[] all =
		[
			.. type.GetMethods(Declared),
			.. type.GetConstructors(Declared).Where(c => !c.IsStatic),
		];

		if (names.Length == 0) return all;

		// A name that is gone would leave the check with nothing to look at.
		Assert.All(names, name => Assert.Contains(all, m => m.Name == name));
		return all.Where(m => names.Contains(m.Name));
	}

	static IEnumerable<MethodBase> HookPath()
		=>
		[
			.. Members(typeof(ProviderParamType<>), "Spec", "TryApply", "Equivalent"),
			.. Members(typeof(ParamSpec)),
			.. Members(typeof(ParamTypeRules)),
			.. Members(typeof(ProviderParamTypes), "get_Current"),
			.. Members(typeof(DbQuery), "PairFor", "DeclaredFor"),
			.. Members(typeof(TypedName)),
			.. Members(typeof(SqlTypes), "Store", "Load", "TryApply", "Equivalent"),
			.. Members(typeof(SqlParamExtensions)),
		];

	static bool Boxes(MethodBase method)
		=> ParamTypeGateIl.Read(method).Any(i => i.Code == OpCodes.Box);

	[Fact]
	public static void TheHookPath_HoldsNoBoxInstruction()
	{
		MethodBase[] path = [.. HookPath().Where(m => m.GetMethodBody() is not null)];

		// 12 extensions, 4 of the package's overrides, 3 of the typed layer, and Core's own.
		Assert.True(path.Length >= 30, $"Only {path.Length} methods were found.");
		Assert.Empty(path.Where(Boxes).Select(m => $"{m.DeclaringType!.Name}.{m.Name}"));
	}

	[SuppressMessage("Performance", "CA1859:Use concrete types when possible for improved performance", Justification = "The box is what is looked for.")]
	static object Boxed(int value)
		=> value;

	[Fact]
	public static void TheCheck_SeesABoxWhereThereIsOne()
		=> Assert.True(Boxes(((Func<int, object>)Boxed).Method));
}
