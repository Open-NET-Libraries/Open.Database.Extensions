using System.ComponentModel.DataAnnotations.Schema;
using System.Diagnostics.CodeAnalysis;

namespace Open.Database.Extensions.Generator.Models;

/// <summary>An enum read from an integer column.</summary>
public enum PostState
{
	Draft,
	Active,
	Archived,
}

// ---- created then set: a public parameterless constructor and settable properties ----

/// <summary>The undecorated twin: every member read by name (the three tiers).</summary>
public sealed class PlainPost
{
	public int Id { get; set; }

	public DateTime Created { get; set; }

	// Non-nullable: read as a hand-written selector reads it; a NULL throws, on the runtime map and the generated reader alike.
	public string Title { get; set; } = "untitled";

	public decimal Price { get; set; }

	public int? Qty { get; set; }

	public bool IsActive { get; set; }

	public Guid Key { get; set; }

	public double Score { get; set; }

	public string? Note { get; set; }

	public byte[]? Blob { get; set; }

	public long Big { get; set; }

	public PostState State { get; set; } = PostState.Active;

	// [AllowNull] makes a non-nullable reference nullable to the map: a NULL is assigned.
	[AllowNull]
	public string Label { get; set; } = "label";
}

/// <summary>The decorated twin: every member declares its column and its ordinal; one member is not mapped.</summary>
public sealed class DecoratedPost
{
	[Column("post_id", Order = 0)]
	public int Id { get; set; }

	[Column("created_on", Order = 1)]
	public DateTime Created { get; set; }

	[Column("title", Order = 2)]
	public string Title { get; set; } = "untitled";

	[Column("price", Order = 3)]
	public decimal Price { get; set; }

	[Column("qty", Order = 4)]
	public int? Qty { get; set; }

	[Column("is_active", Order = 5)]
	public bool IsActive { get; set; }

	[Column("post_key", Order = 6)]
	public Guid Key { get; set; }

	[Column("score", Order = 7)]
	public double Score { get; set; }

	[Column("note", Order = 8)]
	public string? Note { get; set; }

	[Column("blob", Order = 9)]
	public byte[]? Blob { get; set; }

	[Column("big", Order = 10)]
	public long Big { get; set; }

	[Column("state", Order = 11)]
	public PostState State { get; set; } = PostState.Active;

	[Column("label", Order = 12)]
	[AllowNull]
	public string Label { get; set; } = "label";

	// Not a column, whatever the result holds: keeps its initializer.
	[NotMapped]
	public string Display { get; set; } = "kept";
}

/// <summary>A decorated twin that names its columns but declares no ordinals: matched by the declared name (exactly or ignoring case).</summary>
public sealed class NamedPost
{
	[Column("post_id")]
	public int Id { get; set; }

	[Column("title")]
	public string Title { get; set; } = "untitled";

	// Undecorated: still read by name, all three tiers.
	public string? Note { get; set; }
}

// ---- built through the one public constructor ----

/// <summary>The undecorated positional record: each parameter is fed like a property; one more property is set after.</summary>
public sealed record PlainRecord(int Id, string Title, int? Qty, PostState State = PostState.Archived, string Tag = "none")
{
	public string? Note { get; set; }
}

/// <summary>The decorated positional record.</summary>
public sealed record DecoratedRecord(
	[property: Column("post_id", Order = 0)] int Id,
	[property: Column("title", Order = 1)] string Title,
	[property: Column("qty", Order = 2)] int? Qty,
	[property: Column("state", Order = 3)] PostState State = PostState.Archived)
{
	[NotMapped]
	public string? Note { get; set; } = "kept";
}

// ---- init-only and required members: an object initializer ----

/// <summary>The undecorated init model: required members need a column.</summary>
public sealed class PlainInit
{
	public required int Id { get; init; }

	public required string Title { get; init; }

	public string? Note { get; init; }

	public decimal Price { get; set; }
}

/// <summary>The decorated init model.</summary>
public sealed class DecoratedInit
{
	[Column("post_id", Order = 0)]
	public required int Id { get; init; }

	[Column("title", Order = 1)]
	public required string Title { get; init; }

	[Column("note", Order = 2)]
	public string? Note { get; init; }

	[Column("price", Order = 3)]
	public decimal Price { get; set; }
}

// ---- other shapes ----

/// <summary>A struct created as its default value, then set.</summary>
public struct PlainStruct
{
	public int Id { get; set; }

	public string? Title { get; set; }
}

/// <summary>A base type whose public properties a derived model inherits.</summary>
public class PostBase
{
	public int Id { get; set; }

	public string? Title { get; set; }
}

/// <summary>A derived model: its own properties come first, then the base type's (reflection's order).</summary>
public sealed class DerivedPost : PostBase
{
	public string? Note { get; set; }
}

/// <summary>A declaration that is not valid (a negative ordinal): the runtime refuses the type, so the generator leaves the call to it.</summary>
public sealed class InvalidOrderPost
{
	[Column(Order = -1)]
	public int Id { get; set; }
}

/// <summary>Two members declaring one ordinal: a type error in the runtime, so the generator leaves the call to it.</summary>
public sealed class DuplicateOrderPost
{
	[Column(Order = 0)]
	public int Id { get; set; }

	[Column(Order = 0)]
	public string? Title { get; set; }
}

/// <summary>A member both [NotMapped] and [Column]: a type error in the runtime, so the generator leaves the call to it.</summary>
public sealed class NotMappedColumnPost
{
	public int Id { get; set; }

	[NotMapped, Column("title")]
	public string? Title { get; set; }
}

/// <summary>Member names that are C# keywords: the generated code must escape them (@event).</summary>
public sealed class KeywordPost
{
#pragma warning disable IDE1006 // Naming: keyword-named members on purpose.
	public int @event { get; set; }

	public string? @class { get; set; }
#pragma warning restore IDE1006
}

/// <summary>[Column(Order = n)] without a name: the member's own name is the declared column.</summary>
public sealed class OrderOnlyPost
{
	[Column(Order = 0)]
	public int Id { get; set; }

	[Column(Order = 1)]
	public string? Title { get; set; }
}

/// <summary>An undecorated model with a member not mapped between two mapped ones: its identity layout is Id at 0, Title at 1.</summary>
public sealed class SkippedPost
{
	public int Id { get; set; }

	[NotMapped]
	public string Display { get; set; } = "kept";

	public string? Title { get; set; }
}

/// <summary>Members declared in another order than their Order: still read at constant ordinals, in column order.</summary>
public sealed class ReorderedPost
{
	[Column("title", Order = 1)]
	public string? Title { get; set; }

	[Column("post_id", Order = 0)]
	public int Id { get; set; }
}

/// <summary>Two public constructors and no parameterless one: not intercepted (the runtime decides).</summary>
public sealed class TwoConstructorsPost
{
	public TwoConstructorsPost(int id) => Id = id;

	public TwoConstructorsPost(int id, string title)
	{
		Id = id;
		Title = title;
	}

	public int Id { get; }

	public string? Title { get; }
}

/// <summary>A base with a virtual member.</summary>
public class VirtualPost
{
	public virtual int Id { get; set; }
}

/// <summary>An overridden member: not intercepted (the runtime decides).</summary>
public sealed class OverridePost : VirtualPost
{
	public override int Id { get; set; }

	public string? Title { get; set; }
}

/// <summary>A generic model closed over a marker type: a message names it as the runtime does, by Type.Name ("TaggedPost`1").</summary>
public sealed class TaggedPost<TMarker>
{
	public int Id { get; set; }

	public string Title { get; set; } = "untitled";
}

/// <summary>Holds a nested model: a message names it as the runtime does, by Type.Name ("Inner").</summary>
public sealed class PostHolder
{
	public sealed class Inner
	{
		public int Id { get; set; }

		public string Title { get; set; } = "untitled";
	}
}

/// <summary>
/// Non-nullable interface members, read by GetValue: a NULL in either is the runtime's NULL report (SqlNullValueException inside), the one in
/// Other too, although DBNull implements IConvertible and its cast would succeed.
/// </summary>
public sealed class InterfacePost
{
	public int Id { get; set; }

	public IComparable Value { get; set; } = "";

	public IConvertible Other { get; set; } = "";
}
#nullable disable

/// <summary>A model in code with nullable annotations off: its string is oblivious, nullable to the map and to the generator (tested, a NULL gives null).</summary>
public sealed class ObliviousPost
{
	public int Id { get; set; }

	public string Title { get; set; }
}

#nullable restore

/// <summary>Nullable members with initializers, compiled here (metadata to the generator): a NULL must give null, and the generator, seeing no source, stores it.</summary>
public sealed class InitializedNullableTwin
{
	public int Id { get; set; }

	public string? Note { get; set; } = "none";

	public int? Qty { get; set; } = 5;
}

// ---- every ordinal declared: trusted, each member read by its own type ----

/// <summary>Trusted: a struct.</summary>
public struct OrderedStruct
{
	[Column(Order = 0)]
	public int Id { get; set; }

	[Column(Order = 1)]
	public string? Title { get; set; }
}

/// <summary>Trusted: a gap in the ordinals, a member not mapped between them, and enum and unannotated-object members.</summary>
public sealed class OrderedGapPost
{
	[Column(Order = 0)]
	public int Id { get; set; }

	[NotMapped]
	public string Display { get; set; } = "kept";

	[Column(Order = 2)]
	public PostState State { get; set; }

	[Column(Order = 3)]
	public object? Extra { get; set; }
}

/// <summary>Trusted: a member type with no getter of its own, read with GetFieldValue.</summary>
public sealed class OrderedDatePost
{
	[Column(Order = 0)]
	public int Id { get; set; }

	[Column(Order = 1)]
	public DateOnly Day { get; set; }
}

/// <summary>Trusted: unsigned members, read with GetFieldValue.</summary>
public sealed class OrderedUnsignedPost
{
	[Column(Order = 0)]
	public uint Id { get; set; }

	[Column(Order = 1)]
	public ushort Rank { get; set; }
}

public enum ByteState : byte { None, On }

public enum LongState : long { None, On }

/// <summary>Trusted: one member of each kind of read.</summary>
public sealed class OrderedKindsPost
{
	[Column(Order = 0)]
	public bool Flag { get; set; }

	[Column(Order = 1)]
	public long Big { get; set; }

	[Column(Order = 2)]
	public float Ratio { get; set; }

	[Column(Order = 3)]
	public decimal Amount { get; set; }

	[Column(Order = 4)]
	public Guid Key { get; set; }

	[Column(Order = 5)]
	public byte[] Blob { get; set; } = [];

	[Column(Order = 6)]
	public IComparable? Any { get; set; }

	[Column(Order = 7)]
	public TimeSpan Span { get; set; }

	[Column(Order = 8)]
	public ByteState Small { get; set; }

	[Column(Order = 9)]
	public LongState Wide { get; set; }

	[Column(Order = 10)]
	public int? Maybe { get; set; }
}

/// <summary>Not trusted: one member declares no ordinal.</summary>
public sealed class PartlyOrderedPost
{
	[Column(Order = 0)]
	public int Id { get; set; }

	public string? Title { get; set; }
}

/// <summary>Not intercepted: a char member.</summary>
public sealed class OrderedCharPost
{
	[Column(Order = 0)]
	public int Id { get; set; }

	[Column(Order = 1)]
	public char Grade { get; set; }
}
