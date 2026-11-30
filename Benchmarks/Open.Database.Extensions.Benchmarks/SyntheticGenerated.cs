using System.Collections;
using System.Reflection;
using Open.Database.Extensions.Benchmarks.Generated;
using Open.Database.Extensions.Generator.Models;

namespace Open.Database.Extensions.Benchmarks;

// Gen and GenD (SG.md 5f): the prototype source generator, measured beside V2 (the hand-written selector).
//
//   Gen   command.Map<GenRowN>().ToList(): an undecorated twin of SynRow's first N members, matched by name, read by the generated row reader.
//   GenD  command.Map<GenRowDN>().ToList(): the decorated twin ([Column(Name, Order)] on every member), read at constant ordinals.
//
// Gen and GenD against V2: not like-for-like even at width 20. GenRow20 and GenRowD20 declare Title, Body, Tag and Blob nullable, so the generated reader
// tests those four for NULL where V2 reads them with no test. The like-for-like bars are Gen_T and Ctl_T (the twin with V2's member types, Ctl_T's reads
// V2's Read20 cell for cell) against V2, and Gen against Ctl. Gen and CtlH_T enter through Map(RowMap) (Core's GeneratedRowMap hook), the other controls and V2 through
// Map(Func): the same loop and the same per-row delegate invoke, but a RowMap query opens the reader with SequentialAccess and a selector with Default.
// The twins of widths 1, 3, 5 and 10 have only that many members, while V2's Hand(width) builds a full SynRow, so at those widths the twin also allocates less
// (fewer members) and nothing compares with V2 in time or in allocation.
//
// The intercepted call sites are in Open.Database.Extensions.Benchmarks.Generated (GeneratedReads): the generator intercepts every plain Map<T>()
// of the project it runs in, and this project's V1 and the other runtime variants must stay the runtime map. The command is built here, as V2 builds it.
public static class SyntheticGenerated
{
	public static object Gen(SyntheticConnection connection, int width)
		=> GeneratedReads.Gen(connection.Command(SyntheticVariants.Sql), width);

	public static object GenD(SyntheticConnection connection, int width)
		=> GeneratedReads.GenD(connection.Command(SyntheticVariants.Sql), width);

	/// <summary>The control of Gen at width 20: the selector the generator would write for Gen's twin (its NULL tests included), written by hand in the generated project's assembly.</summary>
	public static object Ctl(SyntheticConnection connection)
		=> GeneratedControl.Control20(connection.Command(SyntheticVariants.Sql));

	/// <summary>Gen_T (widths 10 and 20): the twin whose Title, Body, Tag and Blob are non-nullable, as V2 assumes: read as V2 reads them (Blob a plain cast of GetValue).</summary>
	public static object GenT(SyntheticConnection connection, int width)
		=> width == 10
			? GeneratedReads.GenT10(connection.Command(SyntheticVariants.Sql))
			: GeneratedReads.GenT20(connection.Command(SyntheticVariants.Sql));

	/// <summary>GenD_T (widths 10 and 20): Gen_T's twin decorated, read by the trusted generated reader. Its bar is CtlH_T: hand-written reads, same entry.</summary>
	public static object GenDT(SyntheticConnection connection, int width)
		=> width == 10
			? GeneratedReads.GenDT10(connection.Command(SyntheticVariants.Sql))
			: GeneratedReads.GenDT20(connection.Command(SyntheticVariants.Sql));

	/// <summary>The control of Gen_T: the hand-written selector of Gen_T's twin, compiled beside it; its reads are V2's Read20 cell for cell (only the row type differs).</summary>
	public static object CtlT(SyntheticConnection connection, int width)
		=> width == 10
			? GeneratedControl.ControlT10(connection.Command(SyntheticVariants.Sql))
			: GeneratedControl.ControlT20(connection.Command(SyntheticVariants.Sql));

	/// <summary>CtlH_T: the hand-written reads of Ctl_T as a static lambda on DbDataReader, entered through the GeneratedRowMap hook (the same entry, access mode and delegate form as Gen_T).</summary>
	public static object CtlHT(SyntheticConnection connection, int width)
		=> width == 10
			? GeneratedControl.ControlHookedT10(connection.Command(SyntheticVariants.Sql))
			: GeneratedControl.ControlHookedT20(connection.Command(SyntheticVariants.Sql));

	/// <summary>CtlS: Ctl's selector and row type and assembly, with the delegate a static readonly field instead of a method group at each call. Isolates delegate creation.</summary>
	public static object CtlS(SyntheticConnection connection)
		=> GeneratedControl.Control20S(connection.Command(SyntheticVariants.Sql));

	// V2's selector, copied byte for byte (SyntheticVariants.Read20: no NULL test on Title, Body, Tag or Blob), but producing GenRow20 and compiled in THIS assembly
	// (the Benchmarks assembly, V2's own). GenRow20 comes from the Generator.Models assembly, which this project reaches through its reference to the Generated project
	// (a project reference is transitive). Held in a static readonly field, as V2's Hand20 is.
	static readonly Func<System.Data.IDataRecord, GenRow20> ReadB = static r => new()
	{
		Id = r.GetInt32(0),
		Created = r.GetDateTime(1),
		Title = r.GetString(2),
		Price = r.GetDecimal(3),
		Qty = r.IsDBNull(4) ? null : r.GetInt32(4),
		IsActive = r.GetBoolean(5),
		Key = r.GetGuid(6),
		Score = r.GetDouble(7),
		Note = r.IsDBNull(8) ? null : r.GetString(8),
		Blob = (byte[])r.GetValue(9),
		Big = r.GetInt64(10),
		Body = r.GetString(11),
		Amount = r.IsDBNull(12) ? null : r.GetDecimal(12),
		Stamp = r.IsDBNull(13) ? null : r.GetDateTime(13),
		Tag = r.GetString(14),
		Ratio = r.GetDouble(15),
		Flag = r.IsDBNull(16) ? null : r.GetBoolean(16),
		Link = r.IsDBNull(17) ? null : r.GetGuid(17),
		Count = r.GetInt64(18),
		Summary = r.IsDBNull(19) ? null : r.GetString(19),
	};

	/// <summary>
	/// CtlB: V2's selector copied into the BENCHMARKS assembly, producing GenRow20, through Map(selector) with a static readonly delegate (exactly V2's path). Against V2_Sync it
	/// isolates the ROW TYPE (GenRow20 against SynRow) from the assembly; against Ctl_Sync (same row type, other assembly, NULL tests on four members, method-group delegate) the rest.
	/// </summary>
	public static List<GenRow20> CtlB(SyntheticConnection connection)
		=> connection.Command(SyntheticVariants.Sql).Map(ReadB).ToList();
}

public static partial class SyntheticChecks
{
	// Gen and GenD: the same rows as V2, member by member (the twins carry SynRow's member names and types), and the calls were intercepted.
	static void VerifyGenerated(Report report, SyntheticConnection conn, int width, List<SynRow> v2, string where)
	{
		int sites = GeneratedReads.InterceptedCallSites();
		report.Check(sites == 14, $"Gen/GenD: {sites} intercepted call sites, expected the 14 of GeneratedReads (is the generator referenced there?)");

		// And none here: V1 (the baseline) and every other runtime variant of this project stay the runtime map.
		bool interceptedHere = typeof(SyntheticChecks).Assembly.GetTypes().Any(static t => t.Name.EndsWith("OdxInterceptors", StringComparison.Ordinal));
		report.Check(!interceptedHere, "the Benchmarks assembly carries generated interceptors: its runtime variants would not be the runtime map");
		CompareGenerated(report, "Gen vs V2", where, v2, (IList)SyntheticGenerated.Gen(conn, width));
		CompareGenerated(report, "GenD vs V2", where, v2, (IList)SyntheticGenerated.GenD(conn, width));

		// Gen_T and its two controls have a twin at widths 10 and 20.
		if (HasTypedTwin(width))
		{
			CompareGenerated(report, "Gen_T vs V2", where, v2, (IList)SyntheticGenerated.GenT(conn, width));
			CompareGenerated(report, "GenD_T vs V2", where, v2, (IList)SyntheticGenerated.GenDT(conn, width));
			CompareGenerated(report, "Ctl_T vs V2", where, v2, (IList)SyntheticGenerated.CtlT(conn, width));
			CompareGenerated(report, "CtlH_T vs V2", where, v2, (IList)SyntheticGenerated.CtlHT(conn, width));
			CompareGenerated(report, "V7a_T vs V2", where, v2, (IList)SyntheticDapperAot.T(conn, width));
			Type twin = width == 10 ? typeof(GenRowT10) : typeof(GenRowT20);
			report.Check(HasDapperAotReader(twin), $"V7a_T: no Dapper.AOT row reader for {twin.Name}: the rung would be plain Dapper");
		}

		// The control and the decomposition (GenParity.cs) read the 20 catalog columns at fixed ordinals: width 20 only.
		if (width != 20) return;

		CompareGenerated(report, "Ctl vs V2", where, v2, (IList)SyntheticGenerated.Ctl(conn));
		CompareGenerated(report, "CtlS vs V2", where, v2, (IList)SyntheticGenerated.CtlS(conn));
		CompareGenerated(report, "CtlB vs V2", where, v2, SyntheticGenerated.CtlB(conn));
		KeyValuePair<string, Func<List<SynRow>>>[] parity =
		[
			new("V2L vs V2", () => SyntheticVariants.V2(conn, SyntheticVariants.Hand20L)),
			new("V2I vs V2", () => SyntheticVariants.V2(conn, SyntheticVariants.Hand20I)),
			new("V2n vs V2", () => SyntheticVariants.V2(conn, GenParity.V2n)),
			new("GP2 vs V2", () => SyntheticVariants.V2(conn, GenParity.GP2)),
			new("GP3 vs V2", () => SyntheticVariants.V2(conn, GenParity.GP3)),
			new("GP4 vs V2", () => SyntheticVariants.V2(conn, GenParity.GP4())),
			new("GP5 vs V2", () => SyntheticVariants.V2(conn, GenParity.GP5)),
			new("GP6 vs V2", () => SyntheticVariants.V2(conn, GenParity.GP6)),
			new("GP6r vs V2", () => SyntheticVariants.V2(conn, GenParity.GP6r)),
			new("GP7 vs V2", () => GenParity.GP7(conn)),
			new("GP7c vs V2", () => GenParity.GP7c(conn)),
		];
		foreach (var variant in parity)
			Compare(report, variant.Key, where, v2, variant.Value());
	}

	// The benchmark methods that read the 20 catalog columns at fixed ordinals (GenParity.cs, GeneratedControl.cs): they run at width 20 only.
	static bool WidthTwentyOnly(string method)
		=> method is "Ctl_Sync" or "CtlB_Sync" or "CtlS_Sync" or "V2b_Sync" or "V2L_Sync" or "V2I_Sync" or "V2n_Sync" or "V2_Throw_Sync" or "V2_Default_Sync" || method.StartsWith("GP", StringComparison.Ordinal);

	// Dapper.AOT's interceptor brings a Dapper.RowFactory<T> of its own for each type it reads.
	static bool HasDapperAotReader(Type row)
		=> typeof(SyntheticChecks).Assembly.GetTypes().Any(t => t.BaseType is { IsGenericType: true, Namespace: "Dapper" } b
			&& b.Name.StartsWith("RowFactory", StringComparison.Ordinal) && b.GetGenericArguments()[0] == row);

	static bool HasTypedTwin(int width) => width is 10 or 20;

	// Gen_T, its controls and Dapper.AOT on the same twin: widths 10 and 20.
	static bool TypedTwinOnly(string method) => method is "Gen_T_Sync" or "GenD_T_Sync" or "Ctl_T_Sync" or "CtlH_T_Sync" or "V7a_T_Sync";

	// The NULL policy twins (SynRowPolicy.cs) against V1, member by member. A narrower table has no column for some members: SynRow leaves a reference-typed
	// one null, a twin keeps its initializer ("" or an empty array). That tolerance holds ONLY for a member whose column is missing from the table (not in
	// table.Names) while V1 has null and the twin has exactly its fresh initializer. A member whose column is present is compared strictly at every width:
	// at width 20 (every column present) nothing is tolerated.
	static void ComparePolicyTwin(Report report, string name, string where, SyntheticTable table, List<SynRow> expected, IList actual)
	{
		if (actual.Count != expected.Count)
		{
			report.Fail($"{name} {where}: {actual.Count} rows, expected {expected.Count}");
			return;
		}

		for (int i = 0; i < expected.Count; i++)
		{
			object row = actual[i]!;
			object fresh = Activator.CreateInstance(row.GetType())!;
			foreach (PropertyInfo p in row.GetType().GetProperties(BindingFlags.Public | BindingFlags.Instance))
			{
				object? want = typeof(SynRow).GetProperty(p.Name)!.GetValue(expected[i]);
				object? got = p.GetValue(row);
				bool absent = !table.Names.Contains(p.Name, StringComparer.OrdinalIgnoreCase);
				if (SynRow.Same(want, got) || absent && want is null && SynRow.Same(p.GetValue(fresh), got)) continue;
				report.Fail($"{name} {where} row {i}, {p.Name}: expected {want ?? "null"}, actual {got ?? "null"}");
				return;
			}
		}

		report.Check(true, name);
	}

	static void CompareGenerated(Report report, string name, string where, List<SynRow> expected, IList actual)
	{
		if (actual.Count != expected.Count)
		{
			report.Fail($"{name} {where}: {actual.Count} rows, expected {expected.Count}");
			return;
		}

		for (int i = 0; i < expected.Count; i++)
		{
			object row = actual[i]!;
			foreach (PropertyInfo p in row.GetType().GetProperties(BindingFlags.Public | BindingFlags.Instance))
			{
				object? want = typeof(SynRow).GetProperty(p.Name)!.GetValue(expected[i]);
				object? got = p.GetValue(row);
				if (SynRow.Same(want, got)) continue;
				report.Fail($"{name} {where} row {i}, {p.Name}: expected {want ?? "null"}, actual {got ?? "null"}");
				return;
			}
		}

		report.Check(true, name);
	}
}
