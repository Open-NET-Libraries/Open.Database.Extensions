using System.ComponentModel.DataAnnotations.Schema;
using System.Data.SqlTypes;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

#pragma warning disable IDE0290 // Explicit constructors are the shapes under test.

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

internal sealed class SpanConstructorPost
{
	public SpanConstructorPost(int id, ReadOnlySpan<byte> data = default)
	{
		Id = id;
		Length = data.Length;
	}

	public int Id { get; }
	public int Length { get; }
}

internal sealed class PriorityPost
{
	public PriorityPost()
	{
	}

	[OverloadResolutionPriority(1)]
	internal PriorityPost(int unused = 0) => Id = unused;

	public int Id { get; set; }
}

internal sealed class SecondConstructorPost
{
	public SecondConstructorPost()
	{
	}

	internal SecondConstructorPost(int id) => Id = id;

	public int Id { get; set; }
}

internal sealed class SetsRequiredPost
{
	[SetsRequiredMembers]
	public SetsRequiredPost() => Tag = "kept";

	public int Id { get; set; }
	internal required string Tag { get; set; }
}

internal sealed class PublicRequiredPost
{
	public required int Id { get; set; }
}

internal sealed class RetiredArrayPost
{
	public int Id { get; set; }

	[Obsolete("Retired.")]
	public RetiredState[]? States { get; set; }
}

internal sealed class RetiredListPost
{
	public int Id { get; set; }

	[Obsolete("Retired.")]
	public List<RetiredState>? States { get; set; }
}

internal sealed class RetiredParameterPost
{
	[Obsolete("Retired.")]
#pragma warning disable RCS1163 // Unused parameter: the retired parameter is the case under test.
	public RetiredParameterPost(int id, RetiredState state = default) => Id = id;
#pragma warning restore RCS1163

	public int Id { get; }
}

internal sealed class ParamsPost
{
	public ParamsPost(int id, params string[] tags)
	{
		Id = id;
		Tags = tags;
	}

	public int Id { get; }
	public string[]? Tags { get; }
}

internal sealed class TuplePost
{
	public int Id { get; set; }
	public (int Left, string Right)? Pair { get; set; }
}

internal class HiddenSetterPost
{
	public int Id { get; set; }
	public string Internal { get; internal set; } = "kept";
	public string Protected { get; protected set; } = "kept";
}

internal sealed class DynamicDefaultPost(int id, [Optional, DefaultParameterValue("none")] dynamic tag)
{
	public int Id { get; } = id;
	public object Tag { get; } = tag;
}

#pragma warning disable ODXEXP001
[Experimental("ODXEXP001")]
internal enum ExperimentalState
{
	None,
}

internal sealed class ExperimentalTypePost
{
	public int Id { get; set; }
	public ExperimentalState State { get; set; }
}
#pragma warning restore ODXEXP001

file sealed class HiddenArgument;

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
		var q = new TableQuery([Col.Of<int>("Id"), Col.Of<byte[]>("Data")], [1, new byte[] { 2 }]);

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
	public void A_NULL_or_another_column_type_for_a_dynamic_member_gives_what_the_runtime_gives()
	{
		var nulls = new TableQuery([Col.Of<int>("Id"), Col.Of<object>("Value")], [1, null]);
		SameRowError<SqlNullValueException>(
			() => nulls.Map(RowMap<DynamicPost>.Default).ToList(),
			() => nulls.Map<DynamicPost>().ToList(),
			typeof(DynamicPost), 0);

		// An int column: the member's read is a cast of GetValue, which takes any value.
		var numbers = new TableQuery([Col.Of<int>("Id"), Col.Of<int>("Value")], [1, 5]);
		var start = Counts.Now();
		var generated = numbers.Map<DynamicRecord>().ToList();
		Served(Counts.Now().Since(start));
		Parity.SameRows(numbers.Map(RowMap<DynamicRecord>.Default).ToList(), generated);
	}

	[Fact]
	public void A_ref_struct_parameter_a_priority_or_a_retired_type_inside_another_leaves_the_model_to_the_runtime()
	{
		var q = new TableQuery([Col.Of<int>("Id")], [1]);

		var start = Counts.Now();
		_ = Catch(() => q.Map<SpanConstructorPost>().ToList());
		Assert.Equal(1, q.Map<PriorityPost>().Single().Id);
		Assert.Equal(1, q.Map<RetiredArrayPost>().Single().Id);
		Assert.Equal(1, q.Map<RetiredListPost>().Single().Id);
		Assert.Equal(1, q.Map<RetiredParameterPost>().Single().Id);

		Assert.Equal(0, Counts.Now().Since(start).Intercepted);
	}

	[Fact]
	public void Shapes_near_the_declined_ones_are_still_served()
	{
		var q = new TableQuery([Col.Of<int>("Id")], [1]);

		var start = Counts.Now();
		var second = q.Map<SecondConstructorPost>().ToList();
		var setsRequired = q.Map<SetsRequiredPost>().ToList();
		var publicRequired = q.Map<PublicRequiredPost>().ToList();
		var parameters = q.Map<ParamsPost>().ToList();
		var tuple = q.Map<TuplePost>().ToList();
		var experimental = q.Map<ExperimentalTypePost>().ToList();
		Served(Counts.Now().Since(start), sets: 6);

		Parity.SameRows(q.Map(RowMap<SecondConstructorPost>.Default).ToList(), second);
		Parity.SameRows(q.Map(RowMap<SetsRequiredPost>.Default).ToList(), setsRequired);
		Parity.SameRows(q.Map(RowMap<PublicRequiredPost>.Default).ToList(), publicRequired);
		Parity.SameRows(q.Map(RowMap<ParamsPost>.Default).ToList(), parameters);
		Parity.SameRows(q.Map(RowMap<TuplePost>.Default).ToList(), tuple);
		Parity.SameRows(q.Map(RowMap<ExperimentalTypePost>.Default).ToList(), experimental);
		// Not public, so not compared above.
		Assert.Equal("kept", setsRequired.Single().Tag);
	}

	[Fact]
	public void A_setter_that_is_not_public_is_left_alone_as_the_runtime_leaves_it()
	{
		var q = new TableQuery([Col.Of<int>("Id"), Col.Of<string>("Internal"), Col.Of<string>("Protected")], [1, "a", "b"]);

		var start = Counts.Now();
		var generated = q.Map<HiddenSetterPost>().ToList();
		Served(Counts.Now().Since(start));

		Parity.SameRows(q.Map(RowMap<HiddenSetterPost>.Default).ToList(), generated);
		Assert.Equal(("kept", "kept"), (generated.Single().Internal, generated.Single().Protected));
	}

	[Fact]
	public void A_dynamic_constructor_parameter_with_a_default_takes_it_as_in_the_runtime_map()
	{
		var absent = new TableQuery([Col.Of<int>("Id")], [1]);
		var fed = new TableQuery([Col.Of<int>("Id"), Col.Of<string>("Tag")], [1, "fed"]);

		var start = Counts.Now();
		var defaulted = absent.Map<DynamicDefaultPost>().ToList();
		var read = fed.Map<DynamicDefaultPost>().ToList();
		Served(Counts.Now().Since(start), sets: 2);

		Parity.SameRows(absent.Map(RowMap<DynamicDefaultPost>.Default).ToList(), defaulted);
		Parity.SameRows(fed.Map(RowMap<DynamicDefaultPost>.Default).ToList(), read);
		Assert.Equal(("none", "fed"), (defaulted.Single().Tag, read.Single().Tag));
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
