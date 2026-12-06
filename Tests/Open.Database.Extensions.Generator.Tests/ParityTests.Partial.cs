using CommunityToolkit.Mvvm.ComponentModel;
using System.ComponentModel.DataAnnotations.Schema;

namespace Open.Database.Extensions.Generator.Tests;

// Partial models. Another source generator (here the MVVM toolkit's) adds members that the ODX generator cannot see; the built type is
// checked once, and a model that differs is read by the runtime map, so no column is left unset.
//
// These models use the toolkit's field form on purpose (it is the form most existing code has), so MVVMTK0042, which asks for a partial property, is not followed.
#pragma warning disable MVVMTK0042

internal sealed partial class ToolkitPost : ObservableObject
{
	public int Id { get; set; }

	[ObservableProperty]
	private string? _name;
}

internal sealed partial class TrustedToolkitPost : ObservableObject
{
	[Column(Order = 0)]
	public int Id { get; set; }

	[ObservableProperty]
	[property: Column(Order = 1)]
	private string? _name;
}

internal partial class ToolkitBase : ObservableObject
{
	[ObservableProperty]
	private string? _name;
}

internal sealed class ToolkitDerived : ToolkitBase
{
	public int Id { get; set; }
}

internal sealed partial class PlainPartialPost
{
	public int Id { get; set; }
}

internal sealed partial class PlainPartialPost
{
	public string? Name { get; set; }
}

internal sealed partial class TrustedPartialPost
{
	[Column(Order = 0)]
	public int Id { get; set; }

	[Column(Order = 1)]
	public string? Name { get; set; }
}

// Nothing settable: built through its constructor alone, so the list of settable names the built type is checked against is empty.
internal sealed partial class PartialConstructorPost(int id)
{
	public int Id { get; } = id;
}

// No member to map: a model with no slot at all.
internal sealed class MemberlessPost;

public partial class ParityTests
{
	static TableQuery Named() => new([Col.Of<int>("Id"), Col.Of<string>("Name")], [1, "one"]);

	[Fact]
	public void A_partial_model_another_generator_added_to_is_read_by_the_runtime_map()
	{
		var start = Counts.Now();

		Assert.Equal("one", Named().Map<ToolkitPost>().Single().Name);
		Declined(Counts.Now().Since(start));

		start = Counts.Now();
		Assert.Equal("one", Named().Map<TrustedToolkitPost>().Single().Name);
		Declined(Counts.Now().Since(start));

		start = Counts.Now();
		Assert.Equal("one", Named().Map<ToolkitDerived>().Single().Name);
		Declined(Counts.Now().Since(start));
	}

	[Fact]
	public void A_partial_model_with_only_what_was_seen_is_served_by_generated_code()
	{
		var start = Counts.Now();

		Assert.Equal("one", Named().Map<PlainPartialPost>().Single().Name);
		Served(Counts.Now().Since(start));

		start = Counts.Now();
		Assert.Equal("one", Named().Map<TrustedPartialPost>().Single().Name);
		Served(Counts.Now().Since(start));

		start = Counts.Now();
		Assert.Equal(1, Named().Map<PartialConstructorPost>().Single().Id);
		Served(Counts.Now().Since(start));
	}

	[Fact]
	public void A_model_with_no_member_to_map_is_read_as_the_runtime_map_reads_it()
	{
		var start = Counts.Now();

		Assert.NotNull(Named().Map<MemberlessPost>().Single());
		Served(Counts.Now().Since(start));
	}
}
