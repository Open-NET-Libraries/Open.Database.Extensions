using System.Data;
using Open.Database.Extensions.Generator.Models;
using Open.Database.Extensions.Synchronous;

namespace Open.Database.Extensions.Generator.Tests;

public partial class ParityTests
{
	// ---- trusted models: every ordinal declared, every member read by its own type, the result not looked at ----

	// The columns swapped under their members: the runtime throws, a trusted reader reads the positions.
	static TableQuery Misnamed(params object?[][] rows) => new([Col.Of<int>("other"), Col.Of<string>("names")], rows);

	[Fact]
	public void A_trusted_struct_and_a_reordered_model_read_positions_whatever_the_names()
	{
		var start = Counts.Now();
		OrderedStruct s = Assert.Single(Misnamed([1, "one"]).Map<OrderedStruct>().ToList());
		OrderOnlyPost o = Assert.Single(Misnamed([2, "two"]).Map<OrderOnlyPost>().ToList());
		ReorderedPost r = Assert.Single(Misnamed([3, "three"]).Map<ReorderedPost>().ToList());
		Counts c = Counts.Now().Since(start);

		Assert.Equal((1, "one"), (s.Id, s.Title));
		Assert.Equal((2, "two"), (o.Id, o.Title));
		Assert.Equal((3, "three"), (r.Id, r.Title));
		Assert.Equal(3, c.Literal);
		Assert.Equal(0, c.Declined);
	}

	[Fact]
	public void A_trusted_model_with_a_gap_skips_the_column_between_and_leaves_what_is_not_mapped()
	{
		var q = new TableQuery([Col.Of<int>("a"), Col.Of<Guid>("unused"), Col.Of<int>("b"), Col.Of<double>("c")], [7, Guid.NewGuid(), 2, 1.5]);

		var start = Counts.Now();
		OrderedGapPost post = Assert.Single(q.Map<OrderedGapPost>().ToList());
		Assert.Equal(1, Counts.Now().Since(start).Literal);

		Assert.Equal((7, "kept", PostState.Archived, (object)1.5), (post.Id, post.Display, post.State, post.Extra));
	}

	[Fact]
	public async Task A_trusted_model_is_read_the_same_by_an_async_terminal()
	{
		var q = new TableQuery([Col.Of<int>("x"), Col.Of<string>("y")], [1, "one"], [2, null]);

		List<OrderOnlyPost> rows = await q.Map<OrderOnlyPost>().ToListAsync(TestContext.Current.CancellationToken);

		Assert.Equal([(1, "one"), (2, null)], rows.Select(p => (p.Id, p.Title)));
	}

	[Fact]
	public void A_trusted_model_reads_the_next_result_set_at_the_same_ordinals()
	{
		var set = new DataSet();
		set.Tables.Add(TableQuery.Table([Col.Of<int>("Id"), Col.Of<string>("Title")], [1, "one"]));
		set.Tables.Add(TableQuery.Table([Col.Of<int>("other"), Col.Of<string>("names")], [2, "two"]));
		using DataTableReader reader = set.CreateDataReader();
		MappedReader<OrderOnlyPost> view = reader.Map<OrderOnlyPost>();

		Assert.Equal("one", Assert.Single(view.ToList()).Title);
		Assert.True(reader.NextResult());
		Assert.Equal("two", Assert.Single(view.ToList()).Title);
	}

	[Fact]
	public void A_trusted_member_with_no_getter_of_its_own_is_read_as_its_type()
	{
		var day = new DateOnly(2026, 11, 30);
		var dates = new TableQuery([Col.Of<int>("a"), Col.Of<DateOnly>("b")], [1, day]);
		var others = new TableQuery([Col.Of<uint>("a"), Col.Of<char>("b")], [7u, 'A']);

		var start = Counts.Now();
		Assert.Equal(day, Assert.Single(dates.Map<OrderedDatePost>().ToList()).Day);
		OrderedUnsignedPost post = Assert.Single(others.Map<OrderedUnsignedPost>().ToList());
		Counts c = Counts.Now().Since(start);

		Assert.Equal((7u, 'A'), (post.Id, post.Grade));
		Assert.Equal(2, c.Literal);
		Assert.Equal(0, c.Declined);
	}

	// What the runtime map converts, the member's getter refuses: the row fails, named as any mapping failure.
	[Fact]
	public void A_trusted_member_over_a_column_its_getter_refuses_fails_as_a_mapping_failure()
	{
		var wider = new TableQuery([Col.Of<long>("Id"), Col.Of<string>("Title")], [1L, "one"]);
		var date = new TableQuery([Col.Of<int>("Id"), Col.Of<DateTime>("Day")], [1, new DateTime(2026, 11, 30)]);
		var narrower = new TableQuery([Col.Of<int>("a"), Col.Of<Guid>("unused"), Col.Of<byte>("b"), Col.Of<double>("c")], [7, Guid.NewGuid(), (byte)2, 1.5]);

		Assert.Equal(1, Assert.Single(wider.Map(RowMap<OrderedStruct>.Default).ToList()).Id);
		Assert.Throws<ValueMappingException>(() => wider.Map<OrderedStruct>().ToList());
		Assert.Throws<ValueMappingException>(() => date.Map<OrderedDatePost>().ToList());
		Assert.Throws<ValueMappingException>(() => narrower.Map<OrderedGapPost>().ToList());
	}

	[Fact]
	public void A_NULL_in_a_trusted_non_nullable_member_with_no_getter_fails_as_a_mapping_failure()
	{
		var q = new TableQuery([Col.Of<int>("Id"), Col.Of<DateOnly>("Day")], [1, null]);

		Assert.Throws<ValueMappingException>(() => q.Map<OrderedDatePost>().ToList());
	}
}
