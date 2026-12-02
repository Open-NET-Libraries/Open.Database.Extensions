using System.Reflection;

#nullable enable

namespace Open.Database.Extensions.Tests;

// 11.0 removes every member that earlier releases marked [Obsolete] (and the Results family and the per-row command terminals that Map replaces),
// so the Core package ships nothing obsolete. A member that is deprecated again in a later release is a new decision, not an accident: this fails so it is made on purpose.
// This guards the attribute only. That the removed members stay gone is guarded by the *REMOVED* lines in PublicAPI.Unshipped.txt: re-adding one fails the public API analyzer.
[ExcludeFromCodeCoverage]
public static class RemovedMembersTests
{
	const BindingFlags All = BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static | BindingFlags.Instance | BindingFlags.DeclaredOnly;

	[Fact]
	public static void TheCorePackage_ShipsNothingObsolete()
	{
		var obsolete = new List<string>();
		int chainTraps = 0;
		foreach (Type type in typeof(CoreExtensions).Assembly.GetExportedTypes())
		{
			if (type.GetCustomAttribute<ObsoleteAttribute>() is not null) obsolete.Add(type.FullName!);
			foreach (MemberInfo member in type.GetMembers(All))
			{
				if (member.GetCustomAttribute<ObsoleteAttribute>() is not { } attribute) continue;

				// The four chain overloads that would otherwise rebind silently are compile errors, kept on purpose (see ChainTrapOverloadTests).
				if (attribute.IsError && IsChainTrap(type, member))
				{
					chainTraps++;
					continue;
				}

				obsolete.Add($"{type.FullName}.{member.Name}");
			}
		}

		Assert.Empty(obsolete);
		Assert.Equal(4, chainTraps);
	}

	static bool IsChainTrap(Type type, MemberInfo member)
		=> type.IsGenericTypeDefinition
		&& type.Name.StartsWith("ExpressiveCommandBase`", StringComparison.Ordinal)
		&& member.Name is "AddParam" or "AddParamIf";
}
