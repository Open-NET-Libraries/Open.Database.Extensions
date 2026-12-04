using Open.Database.Extensions.Generator.Models;

namespace Open.Database.Extensions.Generator.Tests;

// A NULL in a nullable member gives null, also over an initializer, and a fed property's setter is called with it, as the runtime map calls it: a row
// reader stores the null (IsDBNull ? default : value) whatever the new model holds. InitializedNullableTwin is the same case compiled in another assembly.

/// <summary>Nullable members with no initializer and no declared constructor.</summary>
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

/// <summary>A declared constructor that gives a nullable member a value: a NULL must still give null.</summary>
public sealed class NullStartConstructed
{
	public NullStartConstructed() => Note = "none";

	public int Id { get; set; }

	public string? Note { get; set; }

	public int? Qty { get; set; }
}

/// <summary>A declared constructor that leaves the nullable members null.</summary>
public sealed class NullStartConstructedNull
{
	public NullStartConstructedNull() => Id = -1;

	public int Id { get; set; }

	public string? Note { get; set; }

	public int? Qty { get; set; }
}

/// <summary>Every member init-only: all are set in the object initializer, so the null is stored.</summary>
public sealed class NullStartAllInit
{
	public int Id { get; init; }

	public string? Note { get; init; }

	public int? Qty { get; init; }
}

/// <summary>Required members, one of them nullable: also set in the object initializer.</summary>
public sealed class NullStartRequired
{
	public required int Id { get; set; }

	public required string? Note { get; set; }

	public int? Qty { get; set; }
}

/// <summary>Init-only members beside a plain settable one: the readers read every cell into a local first, so the settable one stores a NULL too.</summary>
public sealed class NullStartMixed
{
	public int Id { get; init; }

	public string? Note { get; set; }

	public int? Qty { get; init; }
}

/// <summary>A property over an initialized backing field: no initializer on the property, yet it does not start null.</summary>
public sealed class NullStartBackingField
{
#pragma warning disable IDE0032 // Use auto property: the initialized backing field is the case under test.
	int? _qty = 5;

	public int Id { get; set; }

	public string? Note { get; set; }

#pragma warning disable RCS1085 // Use auto-implemented property
	public int? Qty { get => _qty; set => _qty = value; }
#pragma warning restore RCS1085 // Use auto-implemented property
#pragma warning restore IDE0032
}

/// <summary>A setter with a side effect: a NULL must reach it, as the runtime map calls it.</summary>
public sealed class NullStartSideEffect
{
	public int Id { get; set; }

	public string? Note { get; set; }

	public int? Qty
	{
		get;
		set
		{
			field = value;
			Sets++;
		}
	}

	public int Sets { get; private set; }
}

/// <summary>A partial property: its declaring part reads as an auto-property, its implementing part is over an initialized field.</summary>
public sealed partial class NullStartPartial
{
	public int Id { get; set; }

	public string? Note { get; set; }

	public partial int? Qty { get; set; }
}

public sealed partial class NullStartPartial
{
#pragma warning disable IDE0032, RCS1085 // IDE0032 and RCS1085 ask for an auto-property: the initialized backing field is the case under test.
	int? _qty = 5;

	public partial int? Qty { get => _qty; set => _qty = value; }
#pragma warning restore IDE0032, RCS1085
}

/// <summary>A struct with no declared constructor and a setter with a body: a NULL must reach the setter.</summary>
public struct NullStartStruct
{
	public int Id { get; set; }

	public string? Note
	{
		readonly get;
		set
		{
			field = value ?? "none";
			Sets++;
		}
	}

	public int? Qty { get; set; }

	public int Sets { get; private set; }
}

/// <summary>An earlier column's setter writes a later auto-property: that column's NULL must still overwrite it.</summary>
public sealed class NullStartCrossWrite
{
	public int Id
	{
		get;
		set
		{
			field = value;
			Note = "#" + value;
		}
	}

	public string? Note { get; set; }

	public int? Qty { get; set; }
}

public partial class ParityTests
{
	[Fact]
	public void A_NULL_reaches_the_setter_of_a_struct_without_a_constructor()
	{
		var q = NullStartQuery();

		var start = Counts.Now();
		var generated = q.Map<NullStartStruct>().ToList();
		Counts c = Counts.Now().Since(start);

		Parity.SameRows(q.Map(RowMap<NullStartStruct>.Default).ToList(), generated);
		Assert.Equal("none", generated[1].Note);
		Assert.Equal(1, generated[1].Sets);
		Served(c);
	}

	[Fact]
	public void A_NULL_overwrites_what_an_earlier_setter_wrote()
	{
		var q = NullStartQuery();

		var start = Counts.Now();
		var generated = q.Map<NullStartCrossWrite>().ToList();
		Counts c = Counts.Now().Since(start);

		Parity.SameRows(q.Map(RowMap<NullStartCrossWrite>.Default).ToList(), generated);
		Assert.Null(generated[1].Note);
		Served(c);
	}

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

		// An initializer in source: the readers store the null over "none" and 5.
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

	[Fact]
	public void A_NULL_in_an_init_or_required_member_gives_null_and_is_served()
	{
		var q = NullStartQuery();

		var start = Counts.Now();
		var allInit = q.Map<NullStartAllInit>().ToList();
		var required = q.Map<NullStartRequired>().ToList();
		var mixed = q.Map<NullStartMixed>().ToList();
		Counts c = Counts.Now().Since(start);

		Parity.SameRows(q.Map(RowMap<NullStartAllInit>.Default).ToList(), allInit);
		Parity.SameRows(q.Map(RowMap<NullStartRequired>.Default).ToList(), required);
		Parity.SameRows(q.Map(RowMap<NullStartMixed>.Default).ToList(), mixed);
		Assert.Null(allInit[1].Note);
		Assert.Null(allInit[1].Qty);
		Assert.Null(required[1].Note);
		Assert.Null(required[1].Qty);
		Assert.Null(mixed[1].Note);
		Assert.Null(mixed[1].Qty);
		Assert.Equal(3, mixed[2].Id);
		Served(c, sets: 3);
	}

	[Fact]
	public void A_NULL_reaches_the_setter_of_a_property_over_an_initialized_field()
	{
		var q = NullStartQuery();

		var start = Counts.Now();
		var generated = q.Map<NullStartBackingField>().ToList();
		Counts c = Counts.Now().Since(start);

		Parity.SameRows(q.Map(RowMap<NullStartBackingField>.Default).ToList(), generated);
		Assert.Null(generated[1].Qty);
		Served(c);
	}

	[Fact]
	public void A_NULL_reaches_a_setter_with_a_side_effect()
	{
		var q = NullStartQuery();

		var start = Counts.Now();
		var generated = q.Map<NullStartSideEffect>().ToList();
		Counts c = Counts.Now().Since(start);

		Parity.SameRows(q.Map(RowMap<NullStartSideEffect>.Default).ToList(), generated);
		Assert.Equal(1, generated[1].Sets);
		Served(c);
	}

	[Fact]
	public void A_NULL_reaches_the_setter_of_a_partial_property()
	{
		var q = NullStartQuery();

		var start = Counts.Now();
		var generated = q.Map<NullStartPartial>().ToList();
		Counts c = Counts.Now().Since(start);

		Parity.SameRows(q.Map(RowMap<NullStartPartial>.Default).ToList(), generated);
		Assert.Null(generated[1].Qty);
		Served(c);
	}
}
