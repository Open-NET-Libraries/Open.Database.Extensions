using System.ComponentModel.DataAnnotations.Schema;
using System.Data;
using System.Data.SqlTypes;
using Open.Database.Extensions.Generator.Models;
using Open.Database.Extensions.Synchronous;

namespace Open.Database.Extensions.Generator.Tests;

public partial class ParityTests
{
	// ---- trusted models: every ordinal declared, every member read by its own type, the result not looked at ----

	// The columns renamed under their members: the runtime throws, a trusted reader reads the positions.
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
		var others = new TableQuery([Col.Of<uint>("a"), Col.Of<ushort>("b")], [7u, (ushort)3]);

		var start = Counts.Now();
		Assert.Equal(day, Assert.Single(dates.Map<OrderedDatePost>().ToList()).Day);
		OrderedUnsignedPost post = Assert.Single(others.Map<OrderedUnsignedPost>().ToList());
		Counts c = Counts.Now().Since(start);

		Assert.Equal((7u, (ushort)3), (post.Id, post.Rank));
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
		RowError<InvalidCastException>(Catch(() => wider.Map<OrderedStruct>().ToList()), typeof(OrderedStruct), 0);
		RowError<InvalidCastException>(Catch(() => date.Map<OrderedDatePost>().ToList()), typeof(OrderedDatePost), 0);
		RowError<InvalidCastException>(Catch(() => narrower.Map<OrderedGapPost>().ToList()), typeof(OrderedGapPost), 0);

		// The runtime map converts these too (under column names it can match).
		var named = new TableQuery([Col.Of<int>("Id"), Col.Of<Guid>("unused"), Col.Of<byte>("State"), Col.Of<double>("Extra")], [7, Guid.NewGuid(), (byte)2, 1.5]);
		Assert.Equal(new DateOnly(2026, 11, 30), Assert.Single(date.Map(RowMap<OrderedDatePost>.Default).ToList()).Day);
		Assert.Equal(PostState.Archived, Assert.Single(named.Map(RowMap<OrderedGapPost>.Default).ToList()).State);
	}

	[Fact]
	public void A_NULL_in_a_trusted_non_nullable_member_with_no_getter_fails_as_a_mapping_failure()
	{
		var q = new TableQuery([Col.Of<int>("Id"), Col.Of<DateOnly>("Day")], [1, null]);

		// The documented difference: the exception of the read, where the runtime map reports the NULL.
		RowError<InvalidCastException>(Catch(() => q.Map<OrderedDatePost>().ToList()), typeof(OrderedDatePost), 0);
		RowError<SqlNullValueException>(Catch(() => q.Map(RowMap<OrderedDatePost>.Default).ToList()), typeof(OrderedDatePost), 0);
	}

	[Fact]
	public void A_NULL_in_a_trusted_records_non_nullable_member_fails_as_a_mapping_failure()
	{
		Col[] columns = [Col.Of<int>("post_id"), Col.Of<string>("title"), Col.Of<int>("qty"), Col.Of<int>("state")];

		var start = Counts.Now();
		// Id, Title and the enum State.
		foreach (int column in new[] { 0, 1, 3 })
		{
			object?[] row = [2, "two", 3, (int)PostState.Active];
			row[column] = null;
			var q = new TableQuery(columns, [1, "one", null, (int)PostState.Draft], row);
			SameRowError<InvalidCastException>(
				() => q.Map(RowMap<DecoratedRecord>.Default).ToList(),
				() => q.Map<DecoratedRecord>().ToList(),
				typeof(DecoratedRecord), 1);
		}

		Assert.Equal(3, Counts.Now().Since(start).Literal);
	}

	[Fact]
	public void A_trusted_model_ignores_columns_past_its_ordinals()
	{
		var q = new TableQuery([Col.Of<int>("a"), Col.Of<string>("b"), Col.Of<int>("c")], [1, "one", 2]);

		var start = Counts.Now();
		OrderedStruct s = Assert.Single(q.Map<OrderedStruct>().ToList());

		Assert.Equal((1, "one"), (s.Id, s.Title));
		Assert.Equal(1, Counts.Now().Since(start).Literal);
	}

	[Fact]
	public void A_NULL_in_a_trusted_non_nullable_member_fails_as_a_mapping_failure()
	{
		var q = new TableQuery([Col.Of<int>("Id"), Col.Of<string>("Title")], [null, "one"]);

		SameRowError<InvalidCastException>(
			() => q.Map(RowMap<OrderedStruct>.Default).ToList(),
			() => q.Map<OrderedStruct>().ToList(),
			typeof(OrderedStruct), 0);
	}

	[Fact]
	public void A_model_with_a_char_member_is_left_to_the_runtime_map()
	{
		var q = new TableQuery([Col.Of<int>("Id"), Col.Of<char>("Grade")], [1, 'A']);

		var start = Counts.Now();
		OrderedCharPost post = Assert.Single(q.Map<OrderedCharPost>().ToList());

		Assert.Equal((1, 'A'), (post.Id, post.Grade));
		Assert.Equal(0, Counts.Now().Since(start).Intercepted);
	}

	[Fact]
	public void A_trusted_model_reads_every_kind_of_member()
	{
		var key = Guid.NewGuid();
		var q = new TableQuery(
			[Col.Of<bool>("a"), Col.Of<long>("b"), Col.Of<float>("c"), Col.Of<decimal>("d"), Col.Of<Guid>("e"), Col.Of<byte[]>("f"), Col.Of<string>("g"), Col.Of<TimeSpan>("h"), Col.Of<byte>("i"), Col.Of<long>("j"), Col.Of<int>("k")],
			[true, 2L, 1.5f, 3m, key, new byte[] { 4 }, "any", TimeSpan.FromHours(1), (byte)1, 1L, null]);

		var start = Counts.Now();
		OrderedKindsPost post = Assert.Single(q.Map<OrderedKindsPost>().ToList());

		Assert.Equal((true, 2L, 1.5f, 3m, key), (post.Flag, post.Big, post.Ratio, post.Amount, post.Key));
		Assert.Equal((4, (object)"any", TimeSpan.FromHours(1)), (post.Blob[0], post.Any, post.Span));
		Assert.Equal((ByteState.On, LongState.On, null), (post.Small, post.Wide, post.Maybe));
		Assert.Equal(1, Counts.Now().Since(start).Literal);
	}

	[Fact]
	public void A_model_with_one_member_without_an_ordinal_is_still_matched_by_name()
	{
		var q = new TableQuery([Col.Of<int>("Id"), Col.Of<string>("other"), Col.Of<string>("Title")], [1, "no", "yes"]);

		Assert.Equal("yes", Assert.Single(q.Map<PartlyOrderedPost>().ToList()).Title);
	}

	[Fact]
	public void A_trusted_record_is_built_through_its_constructor_from_the_positions()
	{
		var q = Misnamed4([1, "one", 3, (int)PostState.Active], [2, "two", null, (int)PostState.Draft]);

		var start = Counts.Now();
		List<DecoratedRecord> rows = q.Map<DecoratedRecord>().ToList();
		Assert.Equal(1, Counts.Now().Since(start).Literal);

		Assert.Equal([(1, "one", 3, PostState.Active, "kept"), (2, "two", null, PostState.Draft, "kept")], rows.Select(p => (p.Id, p.Title, p.Qty, p.State, p.Note)));

		// Under the declared names, the runtime map reads the same rows.
		var named = new TableQuery(
			[Col.Of<int>("post_id"), Col.Of<string>("title"), Col.Of<int>("qty"), Col.Of<int>("state")],
			[1, "one", 3, (int)PostState.Active], [2, "two", null, (int)PostState.Draft]);
		Parity.SameRows(named.Map(RowMap<DecoratedRecord>.Default).ToList(), named.Map<DecoratedRecord>().ToList());

		static TableQuery Misnamed4(params object?[][] rows)
			=> new([Col.Of<int>("a"), Col.Of<string>("b"), Col.Of<int>("c"), Col.Of<int>("d")], rows);
	}

	[Fact]
	public void A_trusted_nullable_enum_and_Guid_take_their_value_or_null()
	{
		var key = Guid.NewGuid();
		var q = new TableQuery([Col.Of<int>("State"), Col.Of<Guid>("Key")], [(int)PostState.Archived, key], [null, null]);

		var start = Counts.Now();
		List<TrustedNullables> rows = q.Map<TrustedNullables>().ToList();
		Assert.Equal(1, Counts.Now().Since(start).Literal);

		Assert.Equal([(PostState.Archived, key), (null, null)], rows.Select(p => (p.State, p.Key)));
		Parity.SameRows(q.Map(RowMap<TrustedNullables>.Default).ToList(), rows);
	}

	[Fact]
	public void A_NULL_in_a_trusted_non_nullable_byte_array_or_object_fails_as_a_mapping_failure()
	{
		Col[] columns = [Col.Of<byte[]>("Blob"), Col.Of<object>("Any")];
		var blob = new TableQuery(columns, [new byte[] { 1 }, "x"], [null, "y"]);
		var any = new TableQuery(columns, [new byte[] { 1 }, "x"], [new byte[] { 2 }, null]);

		// A NULL byte[] is the documented difference: the generated read is a plain cast.
		RowError<InvalidCastException>(Catch(() => blob.Map<TrustedReferences>().ToList()), typeof(TrustedReferences), 1);
		RowError<SqlNullValueException>(Catch(() => blob.Map(RowMap<TrustedReferences>.Default).ToList()), typeof(TrustedReferences), 1);
		SameRowError<SqlNullValueException>(
			() => any.Map(RowMap<TrustedReferences>.Default).ToList(),
			() => any.Map<TrustedReferences>().ToList(),
			typeof(TrustedReferences), 1);
	}

	[Fact]
	public void A_model_with_a_nullable_char_or_a_char_constructor_parameter_is_left_to_the_runtime_map()
	{
		var q = new TableQuery([Col.Of<int>("Id"), Col.Of<char>("Grade")], [1, 'A']);

		var start = Counts.Now();
		Assert.Equal('A', Assert.Single(q.Map<NullableCharPost>().ToList()).Grade);
		Assert.Equal('A', Assert.Single(q.Map<CharRecord>().ToList()).Grade);

		Assert.Equal(0, Counts.Now().Since(start).Intercepted);
	}
}

internal sealed class TrustedNullables
{
	[Column(Order = 0)]
	public PostState? State { get; set; }

	[Column(Order = 1)]
	public Guid? Key { get; set; }
}

internal sealed class TrustedReferences
{
	[Column(Order = 0)]
	public byte[] Blob { get; set; } = [];

	[Column(Order = 1)]
	public object Any { get; set; } = "";
}

internal sealed class NullableCharPost
{
	public int Id { get; set; }

	public char? Grade { get; set; }
}

internal sealed record CharRecord(int Id, char Grade);
