using System.Reflection;
using Open.Database.Extensions.Synchronous;
using Open.Database.Extensions.Generator.Models;

namespace Open.Database.Extensions.Benchmarks.Generated;

/// <summary>
/// Gen and GenD: a plain <c>Map&lt;T&gt;()</c> with a closed T on each catalog width's twin, intercepted by the prototype generator.
/// The caller passes the command (the Benchmarks project's <c>connection.Command(Sql)</c>, as V2 builds it).
/// </summary>
/// <remarks>
/// The interceptor passes a RowMap made by Core's hidden <c>GeneratedRowMap.Create</c> to <c>Map(RowMap&lt;T&gt;)</c>: Core's loop binds it once per
/// result set and invokes its row delegate per row, as it invokes V2's selector. The row delegate tests IsDBNull on the members the types declare
/// nullable and reads a non-nullable member unchecked (GenRowN declares Title, Body, Tag and Blob nullable, which V2 reads with no test; GenRowT20
/// declares V2's types, so its reads are V2's).
/// Twins exist for the catalog widths (1, 3, 5, 10, 20), as V2's hand-written selectors do; another width (ODX_SYN_WIDTHS, --widths) throws, as V2's Hand does.
/// The twins of widths 1 to 10 have only that many members, while V2 builds a full SynRow at every width. At width 20, Gen tests four members V2 does not:
/// the like-for-like bars are Gen_T against V2 and Ctl_T, and Gen against Ctl.
/// </remarks>
public static class GeneratedReads
{
	/// <summary>The undecorated twin of the width: matched by name.</summary>
	public static object Gen(IExecuteReader command, int width) => width switch
	{
		1 => command.Map<GenRow1>().ToList(),
		3 => command.Map<GenRow3>().ToList(),
		5 => command.Map<GenRow5>().ToList(),
		10 => command.Map<GenRow10>().ToList(),
		20 => command.Map<GenRow20>().ToList(),
		_ => throw new ArgumentOutOfRangeException(nameof(width), "Generated twins exist for widths 1, 3, 5, 10 and 20."),
	};

	/// <summary>The decorated twin of the width: [Column(Name, Order)] on every member, read at constant ordinals.</summary>
	public static object GenD(IExecuteReader command, int width) => width switch
	{
		1 => command.Map<GenRowD1>().ToList(),
		3 => command.Map<GenRowD3>().ToList(),
		5 => command.Map<GenRowD5>().ToList(),
		10 => command.Map<GenRowD10>().ToList(),
		20 => command.Map<GenRowD20>().ToList(),
		_ => throw new ArgumentOutOfRangeException(nameof(width), "Generated twins exist for widths 1, 3, 5, 10 and 20."),
	};

	/// <summary>Gen_T: the width-20 twin whose member types are V2's assumptions (non-nullable Title, Body, Tag, Blob): the generated reads are V2's reads.</summary>
	public static object GenT20(IExecuteReader command) => command.Map<GenRowT20>().ToList();

	/// <summary>Gen_T at width 10: as <see cref="GenT20"/>, on the first ten of its members.</summary>
	public static object GenT10(IExecuteReader command) => command.Map<GenRowT10>().ToList();

	/// <summary>GenD_T: <see cref="GenT20"/> on the decorated twin, so the reader is trusted: constant ordinals, nothing about the result checked.</summary>
	public static object GenDT20(IExecuteReader command) => command.Map<GenRowDT20>().ToList();

	/// <summary>GenD_T at width 10: as <see cref="GenDT20"/>, on the first ten of its members.</summary>
	public static object GenDT10(IExecuteReader command) => command.Map<GenRowDT10>().ToList();

	/// <summary>How many Map&lt;T&gt;() calls of this assembly the generator intercepted: the methods of its generated interceptor class (14 when it ran).</summary>
	public static int InterceptedCallSites()
	{
		foreach (Type type in typeof(GeneratedReads).Assembly.GetTypes())
		{
			if (type.Namespace == "Open.Database.Extensions.Generated" && type.Name.EndsWith("OdxInterceptors", StringComparison.Ordinal))
				return type.GetMethods(BindingFlags.Public | BindingFlags.Static).Count(m => m.Name.StartsWith("Map_", StringComparison.Ordinal));
		}

		return 0;
	}
}
