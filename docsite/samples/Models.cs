using Open.Database.Extensions;
using System.ComponentModel.DataAnnotations.Schema;

namespace Samples;

// Maps from "select * from posts": the extra "views" column has no property and is ignored.
#region post_model
public class Post
{
	public required int Id { get; init; }
	public int Author { get; init; }
	public string Title { get; init; } = "";
	public string? Body { get; init; }
}
#endregion

// A model that declares where its columns are: the result must say the same, or reading it throws.
#region decorated_model
public class DecoratedPost
{
	[Column("id", Order = 0)]
	public required int Id { get; init; }

	[Column("title", Order = 2)]
	public string Title { get; init; } = "";

	// Not mapped: no column is ever read into it, whatever the result has.
	[NotMapped]
	public string Slug { get; init; } = "unset";
}
#endregion

// Columns are matched to properties exactly, else ignoring case, else ignoring case and underscores: first_name and last_name feed FirstName and LastName,
// but person_id matches no property, so Id needs a pair in a RowMap<Person>.
public class Person
{
	public int Id { get; set; }
	public string FirstName { get; set; } = "";
	public string LastName { get; set; } = "";
}

// draft_no is a number, scheduled_at a timestamp: the model keeps the first as text and shows the second as "HH:mm" (see the converters in DraftMaps).
#region draft_model
public class Draft
{
	public required int Id { get; init; }
	public string DraftNo { get; init; } = "";
	public string? ScheduledAt { get; init; }
	public string? Reviewer { get; init; }

	// Computed from the converted members: never mapped.
	public string Summary => $"{DraftNo} at {ScheduledAt}";
}
#endregion

#region post_counts_model
public class PostCounts
{
	[NullPolicy(NullAction.Default)]
	public int Views { get; init; } = 1;      // NULL keeps 1: the policy keeps the initializer

	[NullValue(0)]
	public int Likes { get; init; } = -1;     // NULL gives 0: the null value, not the initializer

	public int? Rating { get; init; }         // NULL gives null
	public string? Note { get; init; }        // NULL gives null

	[NullPolicy(NullAction.Default)]
	public string Title { get; init; } = "";  // NULL keeps ""
}
#endregion

// Dapper and Map<T>() both bind the constructor of a positional record.
// (SQLite reports INTEGER columns as long, and Dapper matches constructor parameters by type, so the record uses long; Map<T>() converts integers, so int works there too.)
#region record_post_model
public record PostRecord(long Id, long Author, string Title, string? Body);
#endregion

// The constructor runs first, then the other settable and init properties are set from their own columns.
#region record_extra_model
public record PostSummary(int Id, string Title)
{
	public int Views { get; init; }                   // an init property: set from the views column
	public string Section { get; init; } = "general"; // no section column, so it keeps its initializer
}
#endregion

// A required member must be fed by a column in every result shape.
#region required_model
public class PostInput
{
	public required string Title { get; init; }
	public string? Body { get; init; }
}
#endregion

// A parameter no column feeds takes its declared default; with NullAction.Default, a NULL does too; a NULL into a nullable parameter is null.
#region review_model
public record Review(
	int Id,
	[NullPolicy(NullAction.Default)] string Title = "untitled",
	[NullPolicy(NullAction.Default)] int Stars = 3,
	int? Rating = 4);
#endregion

// Two public constructors and none without parameters: Map<T>() cannot choose, and says so at the call.
#region ambiguous_constructor_model
public class PostCard
{
	public PostCard(string title) => Title = title;
	public PostCard(string title, string? body) => (Title, Body) = (title, body);
	public string Title { get; }
	public string? Body { get; }
}
#endregion

// A search model: parameters can be named from its properties and fields.
public sealed class PostSearch
{
	public int Author { get; set; } = 7;
	public string? TitleContains; // a field works the same as a property
}
