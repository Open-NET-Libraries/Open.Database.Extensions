using Open.Database.Extensions.Generator.Models;

namespace Open.Database.Extensions.Generator.Tests;

// A NULL in a nullable member gives null, also over an initializer. A row reader stores nothing on a NULL (if (!r.IsDBNull(o)) item.M = ...) only
// where the source proves the created model holds null (no initializer, no declared constructor, the type chain in source). Every other model
// stores the null (IsDBNull ? default : value), so a NULL gives null over an initializer or a constructor's value. These models are in source here;
// InitializedNullableTwin is the same case compiled in another assembly, where nothing can be proved.

/// <summary>Nullable members with no initializer, no declared constructor: proved to start null.</summary>
public sealed class NullStartPlain
{
	public int Id { get; set; }

	public string? Note { get; set; }

	public int? Qty { get; set; }
}

/// <summary>Nullable members with initializers: a NULL must still give null.</summary>
public sealed class NullStartInitialized
{
	public int Id { get; set; }

	public string? Note { get; set; } = "none";

	public int? Qty { get; set; } = 5;
}

/// <summary>A declared constructor that gives a nullable member a value: not provable, so the null is stored.</summary>
public sealed class NullStartConstructed
{
	public NullStartConstructed() => Note = "none";

	public int Id { get; set; }

	public string? Note { get; set; }

	public int? Qty { get; set; }
}

/// <summary>A declared constructor that leaves the nullable members null: still not provable from source, so the null is stored.</summary>
public sealed class NullStartConstructedNull
{
	public NullStartConstructedNull() => Id = -1;

	public int Id { get; set; }

	public string? Note { get; set; }

	public int? Qty { get; set; }
}

public partial class ParityTests
{
	static readonly Col[] NullStartColumns = [Col.Of<int>("Id"), Col.Of<string>("Note"), Col.Of<int>("Qty")];

	static TableQuery NullStartQuery() => new(NullStartColumns, [1, "one", 2], [2, null, null], [3, "three", null]);

	[Fact]
	public void A_NULL_in_a_nullable_member_that_starts_null_gives_null_and_is_served()
	{
		var q = NullStartQuery();

		var start = Counts.Now();
		var plain = q.Map<NullStartPlain>().ToList();
		var constructedNull = q.Map<NullStartConstructedNull>().ToList();
		Counts c = Counts.Now().Since(start);

		Parity.SameRows(q.Map(RowMap<NullStartPlain>.Default).ToList(), plain);
		Parity.SameRows(q.Map(RowMap<NullStartConstructedNull>.Default).ToList(), constructedNull);
		Assert.Null(plain[1].Note);
		Assert.Null(plain[1].Qty);
		Served(c, sets: 2);
	}

	[Fact]
	public void A_NULL_in_a_nullable_member_with_an_initializer_gives_null()
	{
		var q = NullStartQuery();

		// An initializer in source: not proved, so the readers store the null over "none" and 5.
		var start = Counts.Now();
		var initialized = q.Map<NullStartInitialized>().ToList();
		Counts c = Counts.Now().Since(start);
		Parity.SameRows(q.Map(RowMap<NullStartInitialized>.Default).ToList(), initialized);
		Assert.Null(initialized[1].Note);
		Assert.Null(initialized[1].Qty);
		Served(c);

		// A declared constructor that sets one of them.
		start = Counts.Now();
		var constructed = q.Map<NullStartConstructed>().ToList();
		c = Counts.Now().Since(start);
		Parity.SameRows(q.Map(RowMap<NullStartConstructed>.Default).ToList(), constructed);
		Assert.Null(constructed[1].Note);
		Served(c);

		// The same model compiled in another assembly (metadata: nothing visible), read the same way.
		start = Counts.Now();
		var twin = q.Map<InitializedNullableTwin>().ToList();
		c = Counts.Now().Since(start);
		Parity.SameRows(q.Map(RowMap<InitializedNullableTwin>.Default).ToList(), twin);
		Assert.Null(twin[1].Note);
		Assert.Null(twin[1].Qty);
		Served(c);
	}
}
