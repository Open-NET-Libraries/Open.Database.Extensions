using System.Text.RegularExpressions;

namespace Open.Database.Extensions.Generator.Tests;

/// <summary>
/// The default generated reader reads a non-nullable member unchecked (its typed getter alone) and tests only a nullable member for NULL. Proved on the
/// generated file of this build (EmitCompilerGeneratedFiles), the text of what a consumer compiles: a text scan, because the claim is about which calls
/// the generator writes, whatever a compiler or a JIT then makes of them.
/// </summary>
public partial class GeneratedSourceTests
{
	[GeneratedRegex(@"NoInlining\)\]\s+public ")]
	private static partial Regex LayoutReader();

	static string GeneratedSource()
	{
		// bin/{Configuration}/{tfm}/ -> the project's obj/{Configuration}/{tfm}/generated/...
		var output = new DirectoryInfo(AppContext.BaseDirectory.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar));
		string tfm = output.Name;
		string configuration = output.Parent!.Name;
		string project = output.Parent.Parent!.Parent!.FullName;
		string path = Path.Combine(
			project, "obj", configuration, tfm, "generated",
			"Open.Database.Extensions.Generator", "Open.Database.Extensions.Generator.MapGenerator", "OdxMaps.g.cs");

		return File.ReadAllText(path);
	}

	// The text of one model's binder class (its row readers included), up to the next top-level class of the file.
	static string Binder(string source, string model)
	{
		var start = Regex.Match(source, $@"file sealed class M\d+_{model}\b");
		Assert.True(start.Success, $"No binder for {model} in the generated file.");
		int end = source.IndexOf("\n\tfile ", start.Index + 1, StringComparison.Ordinal);
		return end < 0 ? source[start.Index..] : source[start.Index..end];
	}

	// Every statement that stores the member in a row reader (item.Name = ... in each of the read modes).
	static List<string> Stores(string binder, string member)
		=> [.. binder.Split('\n').Where(line => line.Contains($"item.{member} = ", StringComparison.Ordinal))];

	[Fact]
	public void The_generator_writes_no_NULL_check_helper_for_a_non_nullable_member()
	{
		string source = GeneratedSource();

		// The helper and its call sites are gone, and no generated line tests a cell in the old form (if (b.Reader.IsDBNull(...)).
		// This pins those texts only; which members ARE tested is pinned by the test further down.
		Assert.DoesNotContain("NotNull(", source, StringComparison.Ordinal);
		Assert.DoesNotContain("NullRead(", source, StringComparison.Ordinal);
		Assert.DoesNotContain("Conditional(\"DEBUG\")", source, StringComparison.Ordinal);
		Assert.DoesNotContain("Debug.Assert", source, StringComparison.Ordinal);
		Assert.DoesNotContain("if (b.Reader.IsDBNull(", source, StringComparison.Ordinal);
	}

	// Only Core's NullPolicy and NullValue, by full name, make the generator decline a model.
	[Fact]
	public void A_model_with_look_alike_attributes_from_another_namespace_gets_a_binder()
		=> Assert.Matches(@"file sealed class M\d+_LookAlikeAttributes\b", GeneratedSource());

	[Theory]
	[InlineData("PolicyOnType")]
	[InlineData("PolicyOnMember")]
	[InlineData("PolicyDerived")]
	[InlineData("ValueOnMember")]
	[InlineData("PolicyOnParameter")]
	[InlineData("PolicyRecord")]
	public void A_model_with_a_NULL_policy_gets_no_binder(string model)
	{
		// Declined at generation time: no row reader is written for it, so nothing could bypass its policy.
		string source = GeneratedSource();
		Assert.Matches(@"file sealed class M\d+_UnmarkedPost\b", source);
		Assert.DoesNotMatch($@"file sealed class M\d+_{model}\b", source);
	}

	[Theory]
	[InlineData("GenRowT20", new[] { "Id", "Created", "Title", "Price", "IsActive", "Key", "Score", "Blob", "Big", "Body", "Tag", "Ratio", "Count" }, new[] { "Qty", "Note", "Amount", "Stamp", "Flag", "Link", "Summary" })]
	[InlineData("PlainPost", new[] { "Id", "Created", "Title", "Price", "IsActive", "Key", "Score", "Big", "State" }, new[] { "Qty", "Note", "Blob", "Label" })]
	public void A_row_reader_tests_for_NULL_in_the_nullable_members_only(string model, string[] nonNullable, string[] nullable)
	{
		string binder = Binder(GeneratedSource(), model);

		// A non-nullable member's typed read has no NULL test; its general read (GetValue: an enum column of the enum type) makes the runtime's
		// ConvertRequired check, which throws the NULL-read exception and never gives null.
		const string NullRead = "throw new global::System.Data.SqlTypes.SqlNullValueException()";
		foreach (string member in nonNullable)
		{
			var stores = Stores(binder, member);
			Assert.NotEmpty(stores);
			Assert.Contains(stores, store => !store.Contains("DBNull", StringComparison.Ordinal));
			foreach (string store in stores)
				Assert.True(!store.Contains("DBNull", StringComparison.Ordinal) || store.Contains("GetValue(", StringComparison.Ordinal) && store.Contains(NullRead, StringComparison.Ordinal), store);
		}

		// A nullable member's read tests the cell: IsDBNull for a typed read, a DBNull compare on the value for a general one (byte[]?).
		foreach (string member in nullable)
		{
			var stores = Stores(binder, member);
			Assert.NotEmpty(stores);
			foreach (string store in stores)
			{
				Assert.Contains("DBNull", store, StringComparison.Ordinal);
				Assert.DoesNotContain(NullRead, store, StringComparison.Ordinal);
			}
		}
	}

	// The row readers of one model: from the literal reader (a static lambda) to the end of the class (the layout and its instance readers).
	static string RowReaders(string binder)
	{
		int start = binder.IndexOf("ReadLiteral =", StringComparison.Ordinal);
		Assert.True(start >= 0, "No literal row reader.");
		return binder[start..];
	}

	public static TheoryData<string> Models() => ["GenRowT20", "GenRow20", "GenRowD20", "PlainPost", "DecoratedPost", "PlainRecord", "PlainInit", "CheckedInit", "PlainStruct"];

	[Theory]
	[MemberData(nameof(Models))]
	public void A_row_reader_is_the_reads_and_nothing_else(string model)
	{
		// Core's loop owns the try region, the row count and the per-result-set binding (GeneratedRowMap): no row reader has a try region, a counter,
		// a binding check or a mode switch. The words are matched whole, in the code of the row readers only (Bind and Resolve are per result set).
		string readers = RowReaders(Binder(GeneratedSource(), model));
		foreach (string word in new[] { "try", "catch", "finally", "Rows", "Bound", "Mode", "Interlocked", "OdxGeneratedCounters", "FieldCount", "ReferenceEquals" })
			Assert.DoesNotMatch($@"\b{word}\b", readers);

		// The literal reader is a static lambda (nothing captured: a closed delegate with no thunk); every row reader is NoInlining, so its frame is on
		// the stack trace of what it throws (how Core's loop tells it from its own Read).
		Assert.Matches(@"ReadLiteral = \[global::System\.Runtime\.CompilerServices\.MethodImpl\(global::System\.Runtime\.CompilerServices\.MethodImplOptions\.NoInlining\)\] static \(", readers);
		Assert.Equal(3, LayoutReader().Count(readers));
	}

	[Theory]
	[InlineData("NullStartPlain", "Note", true)]
	[InlineData("NullStartPlain", "Qty", true)]
	[InlineData("NullStartInitialized", "Note", false)]
	[InlineData("NullStartConstructedNull", "Note", false)]
	[InlineData("GenRowT20", "Qty", false)]
	public void A_NULL_stores_nothing_only_where_the_source_proves_the_member_starts_null(string model, string member, bool proved)
	{
		// Proved from source (no initializer, no declared constructor, the type chain in source): if (!r.IsDBNull(o)) item.M = ... in every reader.
		// Anything the generator cannot see (an initializer, a declared constructor, a model from another assembly) stores the null, so a NULL
		// gives null over whatever the created model holds. No model is created or read to decide it.
		string binder = Binder(GeneratedSource(), model);
		var stores = Stores(binder, member);
		Assert.NotEmpty(stores);
		Assert.All(stores, store => Assert.Equal(proved, store.Contains("if (!r.IsDBNull(", StringComparison.Ordinal)));
		Assert.All(stores, store => Assert.Equal(!proved, store.Contains("? default(", StringComparison.Ordinal)));
		Assert.DoesNotContain("StartsNull", binder, StringComparison.Ordinal);
	}

	[Fact]
	public void A_non_nullable_reference_a_cast_of_DBNull_does_not_fit_is_read_by_a_plain_cast()
	{
		// GenRowT20.Blob (byte[]): V2's own read, the cast of GetValue alone; a NULL fails the cast.
		foreach (string store in Stores(Binder(GeneratedSource(), "GenRowT20"), "Blob"))
		{
			Assert.Contains("item.Blob = (byte[])r.GetValue(", store, StringComparison.Ordinal);
			Assert.DoesNotContain("DBNull", store, StringComparison.Ordinal);
		}

		// InterfacePost: IComparable (DBNull does not implement it) is cast plainly; IConvertible (DBNull implements it, so the cast would pass a NULL
		// as a value) keeps the runtime's check.
		string binder = Binder(GeneratedSource(), "InterfacePost");
		var value = Stores(binder, "Value");
		var other = Stores(binder, "Other");
		Assert.NotEmpty(value);
		Assert.NotEmpty(other);
		Assert.All(value, store => Assert.DoesNotContain("DBNull", store, StringComparison.Ordinal));
		Assert.All(other, store => Assert.Contains("throw new global::System.Data.SqlTypes.SqlNullValueException()", store, StringComparison.Ordinal));
	}

	// The if-form belongs to the readers of a set-only model. A model with an init-only or required member has every cell read into a local before it is
	// created, so each nullable local takes null on a NULL and every member, a plain settable one too, is given its local.
	[Theory]
	[InlineData("NullStartAllInit", new[] { "Id", "Note", "Qty" }, new string[0])]
	[InlineData("NullStartRequired", new[] { "Id", "Note" }, new[] { "Qty" })]
	[InlineData("NullStartMixed", new[] { "Id", "Qty" }, new[] { "Note" })]
	public void A_model_with_an_init_only_or_required_member_stores_every_NULL(string model, string[] initialized, string[] set)
	{
		string binder = Binder(GeneratedSource(), model);

		Assert.DoesNotContain("if (!r.IsDBNull(", binder, StringComparison.Ordinal);
		// Note and Qty are the second and third slots of each of these models.
		Assert.Matches(@"\bv1 = r\.IsDBNull\([^\n]*\? default\(", binder);
		Assert.Matches(@"\bv2 = r\.IsDBNull\([^\n]*\? default\(", binder);

		foreach (string member in initialized)
		{
			Assert.Matches($@"{model}\(\) \{{[^\n]* {member} = v\d", binder);
			Assert.Empty(Stores(binder, member));
		}

		foreach (string member in set)
		{
			var stores = Stores(binder, member);
			Assert.NotEmpty(stores);
			Assert.All(stores, store => Assert.Matches($@"item\.{member} = v\d;", store));
		}
	}
}
