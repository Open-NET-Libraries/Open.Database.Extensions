using System.ComponentModel.DataAnnotations.Schema;

namespace Open.Database.Extensions.Generator.Tests;

// Model shapes a generated reader could not be written for as it stands. The generator describes them correctly or leaves them to
// the runtime map; either way this file compiling is half of each test.

internal sealed class DynamicPost
{
	public int Id { get; set; }
	public dynamic Value { get; set; } = "";
	public dynamic? Maybe { get; set; }
	public List<dynamic>? Items { get; set; }
	public dynamic[]? Parts { get; set; }
}

internal sealed record DynamicRecord(int Id, dynamic Value, dynamic? Maybe = null);

internal sealed class DynamicConstructor
{
	public DynamicConstructor(dynamic value) => Via = "public: " + (object)value;

	internal DynamicConstructor(string value) => Via = "internal: " + value;

	public string Via { get; }
}

internal sealed class HiddenRequiredProperty
{
	public int Id { get; set; }
	internal required string Tag { get; set; } = "kept";
}

internal sealed class HiddenRequiredSetter
{
	public int Id { get; set; }
	public required string Tag { get; internal set; } = "kept";
}

internal class HiddenRequiredFieldBase
{
	internal required int _count = 7;
}

internal sealed class HiddenRequiredField : HiddenRequiredFieldBase
{
	public int Id { get; set; }
}

internal sealed record HiddenRequiredRecord(int Id)
{
	internal required string Tag { get; init; } = "kept";
}

internal sealed class SpanPost
{
	byte[] _data = [];

	public int Id { get; set; }

	public ReadOnlySpan<byte> Data
	{
		get => _data;
		set => _data = value.ToArray();
	}
}

internal sealed class SpanViewPost
{
	byte[] _scratch = [];

	public int Id { get; set; }
	public string Name { get; set; } = "";

	public ReadOnlySpan<char> NameView => Name;

	[NotMapped]
	public ReadOnlySpan<byte> Scratch
	{
		get => _scratch;
		set => _scratch = value.ToArray();
	}
}

internal sealed class RetiredMemberPost
{
	public int Id { get; set; }

	[Obsolete("Retired.", true)]
	public string? Old { get; set; }
}

internal sealed class RetiredSetterPost
{
	public int Id { get; set; }

	public string? Old
	{
		get;
		[Obsolete("Retired.", true)]
		set;
	}
}

[Obsolete("Retired.", true)]
internal enum RetiredState
{
	None,
}

internal sealed class RetiredTypePost
{
	public int Id { get; set; }

	// A warning-level context: the one way a retired type is still declared.
	[Obsolete("Retired.")]
	public RetiredState State { get; set; }
}

[method: Obsolete("Retired.", true)]
internal sealed class RetiredConstructorPost()
{
	public int Id { get; set; }
}

internal sealed class GenericHolder<T>
{
	public int Id { get; set; }
}

file sealed class HiddenArgument
{
}

file static class HiddenOuter
{
	internal sealed class Row
	{
		public int Id { get; set; }
	}
}

public partial class ParityTests
{
	[Fact]
	public void A_dynamic_member_is_read_as_the_runtime_reads_an_object_member()
	{
		var q = new TableQuery([Col.Of<int>("Id"), Col.Of<object>("Value"), Col.Of<object>("Maybe")], [1, "text", 5], [2, 3.5, null]);

		var start = Counts.Now();
		var generated = q.Map<DynamicPost>().ToList();
		var records = q.Map<DynamicRecord>().ToList();
		Served(Counts.Now().Since(start), sets: 2);

		Parity.SameRows(q.Map(RowMap<DynamicPost>.Default).ToList(), generated);
		Parity.SameRows(q.Map(RowMap<DynamicRecord>.Default).ToList(), records);
	}

	[Fact]
	public void A_dynamic_constructor_parameter_reaches_the_constructor_the_runtime_calls()
	{
		var q = new TableQuery([Col.Of<object>("value")], ["text"]);

		var start = Counts.Now();
		Assert.Equal("public: text", q.Map<DynamicConstructor>().Single().Via);
		Served(Counts.Now().Since(start));
	}

	[Fact]
	public void A_required_member_the_generated_code_cannot_set_leaves_the_model_to_the_runtime()
	{
		var q = new TableQuery([Col.Of<int>("Id")], [1]);

		var start = Counts.Now();
		Assert.Equal("kept", q.Map<HiddenRequiredProperty>().Single().Tag);
		Assert.Equal(1, q.Map<HiddenRequiredSetter>().Single().Id);
		Assert.Equal(7, q.Map<HiddenRequiredField>().Single()._count);
		Assert.Equal(1, q.Map<HiddenRequiredRecord>().Single().Id);
		Assert.Equal(0, Counts.Now().Since(start).Intercepted);
	}

	[Fact]
	public void A_settable_ref_struct_member_leaves_the_model_to_the_runtime()
	{
		var q = new TableQuery([Col.Of<int>("Id")], [1]);

		var start = Counts.Now();
		SameOutcome(
			() => q.Map(RowMap<SpanPost>.Default).ToList().ConvertAll(p => p.Id),
			() => q.Map<SpanPost>().ToList().ConvertAll(p => p.Id));
		Assert.Equal(0, Counts.Now().Since(start).Intercepted);
	}

	[Fact]
	public void A_ref_struct_member_no_column_feeds_does_not_stop_generation()
	{
		var q = new TableQuery([Col.Of<int>("Id"), Col.Of<string>("Name")], [1, "one"]);

		var start = Counts.Now();
		SpanViewPost post = q.Map<SpanViewPost>().Single();
		Served(Counts.Now().Since(start));

		Assert.Equal("one", post.NameView.ToString());
	}

	[Fact]
	public void A_member_the_compiler_refuses_to_name_leaves_the_model_to_the_runtime()
	{
		var q = new TableQuery([Col.Of<int>("Id")], [1]);

		var start = Counts.Now();
		Assert.Equal(1, q.Map<RetiredMemberPost>().Single().Id);
		Assert.Equal(1, q.Map<RetiredSetterPost>().Single().Id);
		Assert.Equal(1, q.Map<RetiredTypePost>().Single().Id);
		Assert.Equal(1, q.Map<RetiredConstructorPost>().Single().Id);
		Assert.Equal(0, Counts.Now().Since(start).Intercepted);
	}

	[Fact]
	public void A_type_only_its_own_file_can_name_leaves_the_model_to_the_runtime()
	{
		var q = new TableQuery([Col.Of<int>("Id")], [1]);

		var start = Counts.Now();
		Assert.Equal(1, q.Map<GenericHolder<HiddenArgument>>().Single().Id);
		Assert.Equal(1, q.Map<HiddenOuter.Row>().Single().Id);
		Assert.Equal(0, Counts.Now().Since(start).Intercepted);
	}
}
