using System.Collections.Immutable;
using System.Data;
using System.Globalization;
using Microsoft.Data.Sqlite;
using Open.Database.Extensions;
using Open.Database.Extensions.Synchronous;

namespace Samples;

public static class Mapping
{
	public static async Task<Post[]> MapDefaultAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_default
		// Columns are matched to public settable properties by name,
		// ignoring case and underscores.
		// The extra "views" column has no property, so it is ignored.
		Post[] posts = await connection
			.Command("select * from posts order by id")
			.Map<Post>()
			.ToArrayAsync(cancellationToken);
		#endregion

		return posts;
	}

	public static async Task<Person[]> MapDeclaredAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_declared_use
		// Recommended: pass the declared map. It is built once and reused.
		// Measured (one row, one column, synchronous terminal): a call
		// allocates 0.547 KB, against 15.637 KB when a map is built on every call.
		Person[] people = await connection
			.Command("""
				select person_id, first_name, last_name
				from people
				order by person_id
				""")
			.Map<Person>(PersonMaps.PersonMap)
			.ToArrayAsync(cancellationToken);
		#endregion

		return people;
	}

	public static ValueTask<Person[]> MapNamesOnlyAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
		// LastName is not read at all, so it keeps its initial value
		// although the result set has a last_name column.
		=> connection
			.Command("""
				select person_id, first_name, last_name
				from people
				order by person_id
				""")
			.Map<Person>(PersonMaps.PersonNamesOnlyMap)
			.ToArrayAsync(cancellationToken);

	public static async Task<DecoratedPost[]> MapDecoratedAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_decorated
		// The model declares id at 0 and title at 2, so the result must
		// have them there; author (at 1) is not declared and is ignored.
		DecoratedPost[] posts = await connection
			.Command("select id, author, title from posts order by id")
			.Map<DecoratedPost>()
			.ToArrayAsync(cancellationToken);
		#endregion

		return posts;
	}

	public static async Task<string> MapDecoratedMismatchAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_decorated_mismatch
		try
		{
			// title is where id is declared: a hard instruction that is not
			// true throws, naming the member, the ordinal and what is there.
			// The check runs when the row reader is built, so the first row
			// is enough to see it.
			DecoratedPost? first = await connection
				.Command("select title, id, author from posts order by id")
				.Map<DecoratedPost>()
				.FirstOrDefaultAsync(cancellationToken);

			return $"no exception (first id: {first?.Id})";
		}
		catch (ValueMappingException ex)
		{
			return ex.Message;
		}
		#endregion
	}

	public static string MapUnknownProperty()
	{
		try
		{
			#region map_declared_unknown
			// "Headline" is deliberately not a property of Post,
			// so creating the map throws ArgumentException.
			RowMap<Post> map = new([
				new("Headline", "title"),
			]);
			#endregion

			return "no exception: " + map.GetType().Name;
		}
		catch (ArgumentException ex)
		{
			return ex.Message;
		}
	}

	public static async Task<Person[]> MapCallSiteAsync(SqliteConnection connection, CancellationToken cancellationToken)
	{
		#region map_call_site
		// Alternative, for a one-off: the pairs are written at the call site,
		// so a new map is built, and the row reader compiled, on every call.
		// Measured (one row, one column, synchronous terminal): 15.637 KB
		// and 192 us a call, against 0.547 KB and 0.166 us with a declared map.
		Person[] people = await connection
			.Command("""
				select person_id, first_name, last_name
				from people
				order by person_id
				""")
			.Map(new RowMap<Person>([
				new(nameof(Person.Id), "person_id"),
				new(nameof(Person.FirstName), "first_name"),
				new(nameof(Person.LastName), "last_name"),
			]))
			.ToArrayAsync(cancellationToken);
		#endregion

		return people;
	}

	public static async Task<Person[]> MapPairsAsync(SqliteConnection connection, CancellationToken cancellationToken)
	{
		#region map_pairs
		// The pairs in a new RowMap<T> at the call:
		// the same one-off, a new map built,
		// and the row reader compiled, on every call.
		Person[] people = await connection
			.Command("""
				select person_id, first_name, last_name
				from people
				order by person_id
				""")
			.Map(new RowMap<Person>(
				new(nameof(Person.Id), "person_id"),
				new(nameof(Person.FirstName), "first_name"),
				new(nameof(Person.LastName), "last_name")
			))
			.ToArrayAsync(cancellationToken);
		#endregion

		return people;
	}

	public static RowMap<Person>[] DeclarationForms()
	{
		#region map_declaration_forms
		// The collection syntax: one pair or several.
		// The other properties still match by name
		// (first_name feeds FirstName).
		RowMap<Person> collection = [
			new(nameof(Person.Id), "person_id"),
			new(nameof(Person.FirstName), "first_name"),
		];
		RowMap<Person> onePair = [
			new(nameof(Person.Id), "person_id"),
		];

		// The constructor: one pair needs no brackets.
		var singlePair = new RowMap<Person>(
			new(nameof(Person.Id), "person_id")
		);
		var severalPairs = new RowMap<Person>(
			new(nameof(Person.Id), "person_id"),
			new(nameof(Person.FirstName), "first_name")
		);

		// An ImmutableArray of pairs, or any IEnumerable of pairs.
		ImmutableArray<KeyValuePair<string, string?>> array = [
			new(nameof(Person.Id), "person_id"),
		];
		var fromArray = new RowMap<Person>(array);

		// A map enumerates the pairs it was declared with,
		// so it is itself an IEnumerable of pairs:
		// this copy maps like the original.
		var copy = new RowMap<Person>(collection);
		#endregion

		return [collection, onePair, singlePair, severalPairs, fromArray, copy];
	}

	public static async Task<Person[]> MapSnakeCaseAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_snake_case
		// No RowMap<T>: first_name feeds FirstName
		// and last_name feeds LastName (case and underscores ignored).
		// person_id matches no property, so Id keeps its default.
		Person[] people = await connection
			.Command("""
				select person_id, first_name, last_name
				from people
				order by person_id
				""")
			.Map<Person>()
			.ToArrayAsync(cancellationToken);
		#endregion

		return people;
	}

	public static ValueTask<PostCounts?> MapNullsAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
		=> connection
			.Command("select null as views, null as likes, null as rating, null as note, null as title")
			.Map<PostCounts>()
			.FirstOrDefaultAsync(cancellationToken);

	public static async Task<PostRecord[]> MapRecordAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_record
		// PostRecord is a positional record:
		// Map<T>() builds it through its constructor,
		// each column feeding the parameter of the same name.
		PostRecord[] posts = await connection
			.Command("select id, author, title, body from posts order by id")
			.Map<PostRecord>()
			.ToArrayAsync(cancellationToken);
		#endregion

		return posts;
	}

	public static async Task<PostSummary[]> MapRecordExtraAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_record_extra
		// Id and Title feed the constructor;
		// views feeds the init property Views, set after the constructor ran.
		// author and body match nothing and are ignored;
		// no column is called section, so Section keeps "general".
		PostSummary[] posts = await connection
			.Command("select * from posts order by id")
			.Map<PostSummary>()
			.ToArrayAsync(cancellationToken);
		#endregion

		return posts;
	}

	public static async Task<PostRecord[]> MapRecordDeclaredAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_record_declared_use
		// The pair names the property Title;
		// it feeds the constructor parameter Title,
		// from the column post_title.
		PostRecord[] posts = await connection
			.Command("""
				select id, author, title as post_title, body
				from posts
				order by id
				""")
			.Map<PostRecord>(RecordMaps.PostRecordMap)
			.ToArrayAsync(cancellationToken);
		#endregion

		return posts;
	}

	public static async Task<(PostInput[] Posts, ValueMappingException? Missing)> MapRequiredAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_required
		// Title is required: a column must feed it.
		// Here the title column does.
		PostInput[] posts = await connection
			.Command("select title, body from posts order by id")
			.Map<PostInput>()
			.ToArrayAsync(cancellationToken);

		ValueMappingException? missing = null;
		try
		{
			// No column feeds Title, so the first row throws ValueMappingException.
			// The message: No column feeds the required property
			// 'Title' (String) of 'PostInput';
			// expected a column named 'Title'.
			_ = await connection
				.Command("select body from posts order by id")
				.Map<PostInput>()
				.ToArrayAsync(cancellationToken);
		}
		catch (ValueMappingException ex)
		{
			missing = ex;
		}
		#endregion

		return (posts, missing);
	}

	public static async Task<(Review? WithNulls, Review? WithoutColumns)> MapCtorNullColumnAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_ctor_null_column
		// Title and Stars are NullAction.Default:
		// a NULL takes their declared defaults ("untitled", 3);
		// a NULL into the nullable rating is null.
		Review? withNulls = await connection
			.Command("select 7 as id, null as title, null as stars, null as rating")
			.Map<Review>()
			.FirstOrDefaultAsync(cancellationToken);

		// No column feeds title, stars or rating:
		// each takes its declared default, so rating is 4 here.
		Review? withoutColumns = await connection
			.Command("select 7 as id")
			.Map<Review>()
			.FirstOrDefaultAsync(cancellationToken);
		#endregion

		return (withNulls, withoutColumns);
	}

	public static string MapUnmappable(SqliteConnection connection)
	{
		try
		{
			#region map_unmappable
			// PostCard has two public constructors
			// and none without parameters.
			// Map<PostCard>() throws InvalidOperationException right here,
			// at the call and before the query runs, whatever the data:
			// 'PostCard' cannot be mapped: it has 2 public constructors, ...
			_ = connection
				.Command("select title from posts")
				.Map<PostCard>();
			#endregion

			return "no exception";
		}
		catch (InvalidOperationException ex)
		{
			return ex.Message;
		}
	}

	public static async Task<ValueMappingException?> MapValueErrorAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_value_error
		try
		{
			// 3000000000 does not fit the int property Post.Id.
			_ = await connection
				.Command("select 3000000000 as id")
				.Map<Post>()
				.ToArrayAsync(cancellationToken);
			return null;
		}
		catch (ValueMappingException ex)
		{
			// The message names the model and the row:
			// Unable to map row 0 to 'Post'.
			// ex.TargetType is typeof(Post);
			// the overflow is ex.InnerException.
			return ex;
		}
		#endregion
	}

	public static async Task<ValueMappingException?> MapNullErrorAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_null_error
		try
		{
			// PostRecord.Title is a non-nullable string.
			_ = await connection
				.Command("select 1 as id, 42 as author, null as title, null as body")
				.Map<PostRecord>()
				.ToArrayAsync(cancellationToken);
			return null;
		}
		catch (ValueMappingException ex)
		{
			// A NULL was read into a non-nullable member of PostRecord
			// at row 0. Declare the member nullable (int?, string?).
			return ex;
		}
		#endregion
	}

	public static async Task<Post[]> MapPagingAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_paging
		// Skipped rows are advanced without being mapped,
		// and reading stops once the take is satisfied.
		Post[] page = await connection
			.Command("select * from posts order by id")
			.Map<Post>()
			.Skip(1)
			.Take(2)
			.ToArrayAsync(cancellationToken);
		#endregion

		return page;
	}

	public static async Task<(Post? First, Post? Single)> FirstAndSingleAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_first_single
		Post? first = await connection
			.Command("select * from posts order by id")
			.Map<Post>()
			.FirstOrDefaultAsync(cancellationToken);

		// SingleOrDefaultAsync returns null for no rows
		// and throws if there is more than one row.
		Post? single = await connection
			.Command("select * from posts where id = @id")
			.AddParam("id", 2)
			.Map<Post>()
			.SingleOrDefaultAsync(cancellationToken);
		#endregion

		return (first, single);
	}

	public static async Task<long> InsertReturningIdAsync(
		IDbConnectionFactory<SqliteConnection> connectionFactory,
		CancellationToken cancellationToken)
	{
		#region map_single_insert
		// The insert and a select of the new id in one command
		// (SQLite: last_insert_rowid()).
		// SingleAsync throws unless exactly one row comes back,
		// so there is no handler and no check.
		long newId = await connectionFactory
			.Command("""
				insert into posts (author, title, body, views)
				values (@author, 'Draft', null, 0);
				select last_insert_rowid()
				""")
			.AddParam("author", 42)
			.Map<long>()
			.SingleAsync(cancellationToken);
		#endregion

		return newId;
	}

	public static async Task<Post[]> MapReaderView(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_reader_view
		// The reader is yours: Map never closes or disposes it,
		// and never moves it to the next result set.
		await using SqliteCommand command = connection.CreateCommand();
		command.CommandText = "select * from posts order by id";
		await using SqliteDataReader reader = await command
			.ExecuteReaderAsync(cancellationToken);

		Post[] posts = await reader
			.Map<Post>()
			.ToArrayAsync(cancellationToken);
		#endregion

		return posts;
	}

	public static async Task<Post[]> MapCommandView(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_command_view
		// The connection is opened if it is closed,
		// and closed again only if this call opened it.
		// The command is yours: Map never disposes it; the await using does.
		await using SqliteCommand command = connection.CreateCommand();
		command.CommandText = "select * from posts where author = 42 order by id";

		Post[] posts = await command
			.Map<Post>()
			.ToArrayAsync(cancellationToken);
		#endregion

		return posts;
	}

	public static async Task<Post[]> MapTableView(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_table_view
		// The table is yours and is left as it is:
		// each terminal reads it through its own DataTableReader.
		// ToDataTable has no async form: it fills the table in memory.
		await using SqliteCommand command = connection.CreateCommand();
		command.CommandText = "select * from posts order by id";
		await using SqliteDataReader reader = await command
			.ExecuteReaderAsync(cancellationToken);
		using DataTable table = reader.ToDataTable();

		Post[] posts = await table
			.Map<Post>()
			.ToArrayAsync(cancellationToken);
		#endregion

		return posts;
	}

	public static async Task<string[]> MapSelectorAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_selector
		// Map(selector) is the escape hatch: you read the columns yourself.
		string[] titles = await connection
			.Command("select title, views from posts order by id")
			.Map(static record
				=> $"{record.GetString(0)} ({record.GetInt64(1)} views)")
			.ToArrayAsync(cancellationToken);
		#endregion

		return titles;
	}

	public static async Task<(List<PostSummary> All, PostSummary? Newest)> QueryFactoryCallers(
		IDbConnectionFactory<SqliteConnection> factory,
		CancellationToken cancellationToken)
	{
		#region map_query_factory_use
		// Each caller picks the terminal.
		// Building the query ran nothing;
		// each terminal runs the command once.
		List<PostSummary> all = await PostQueries
			.ByAuthor(factory, 42)
			.ToListAsync(cancellationToken);

		PostSummary? newest = await PostQueries
			.ByAuthor(factory, 42)
			.FirstOrDefaultAsync(cancellationToken);
		#endregion

		return (all, newest);
	}

	public static async Task<int[]> MapSingleValueAsync(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_single_value
		// One column of every row as an int.
		// A SQLite integer is a long; it converts to int with a range check,
		// as a property would.
		int[] ids = await connection
			.Command("select id from posts order by id")
			.Map<int>()
			.ToArrayAsync(cancellationToken);
		#endregion

		return ids;
	}

	public static async Task<int> StreamRowsAsync(SqliteConnection connection, CancellationToken cancellationToken)
	{
		#region map_stream
		// Only to stop early: Stream holds the connection open while each row is read.
		// The timeout is the longest you may go without pulling the next row.
		// To read all the rows, use ToArrayAsync, the buffered way.
		int stoppedAt = 0;
		await foreach (Post post in connection
			.Command("select * from posts order by id")
			.Map<Post>()
			.Stream(TimeSpan.FromSeconds(30), cancellationToken))
		{
			stoppedAt = post.Id;
			if (post.Title == "Post 3")
			{
				break;
			}
		}
		#endregion

		return stoppedAt;
	}

	public static async Task<Dictionary<int, Post>> ByIdAsync(SqliteConnection connection, CancellationToken cancellationToken)
	{
		#region map_dictionary_async
		Dictionary<int, Post> byId = await connection
			.Command("select * from posts")
			.Map<Post>()
			.ToDictionaryAsync(
				static post => post.Id,
				cancellationToken: cancellationToken);
		#endregion

		return byId;
	}

	public static async Task<Dictionary<int, string>> BodiesByIdAsync(SqliteConnection connection, CancellationToken cancellationToken)
	{
		#region map_dictionary_values
		// A key selector and a value selector build the lookup in one pass:
		// no Post is kept, only the text.
		Dictionary<int, string> bodies = await connection
			.Command("select * from posts")
			.Map<Post>()
			.ToDictionaryAsync(
				static post => post.Id,
				static post
					=> post.Body ?? "",
				cancellationToken: cancellationToken);
		#endregion

		return bodies;
	}

	public static async Task<Draft[]> MapConverted(
		SqliteConnection connection,
		CancellationToken cancellationToken)
	{
		#region map_converted_use
		// draft_no (an integer column) becomes text,
		// scheduled_at (a timestamp) becomes "HH:mm"
		// and reviewer is trimmed:
		// the rows map straight into Draft, with no row type to copy from.
		Draft[] drafts = await connection
			.Command("""
				select id, draft_no, scheduled_at, reviewer
				from drafts
				order by id
				""")
			.Map<Draft>(DraftMaps.DraftMap)
			.ToArrayAsync(cancellationToken);
		#endregion

		return drafts;
	}

	public static ValueTask<Draft[]> MapConvertedNull(
		SqliteConnection connection,
		CancellationToken cancellationToken)
		=> connection
			.Command("""
				select id, draft_no, scheduled_at, reviewer
				from drafts
				order by id
				""")
			.Map<Draft>(DraftMaps.NullAwareDraftMap)
			.ToArrayAsync(cancellationToken);
}

// Declared once and built on first use: a large application only ever builds the maps it actually uses.
// The property name is written with nameof, so a rename is caught by the compiler; only the column is a string.
public static class PersonMaps
{
	#region map_declared
	public static RowMap<Person> PersonMap
		=> field ??= [
			new(nameof(Person.Id), "person_id"),
			new(nameof(Person.FirstName), "first_name"),
			new(nameof(Person.LastName), "last_name"),
		];
	#endregion

	#region map_declared_ignore
	// A null column means "do not map this property":
	// LastName is not read at all, not even by name,
	// so it keeps its initial value
	// even if the result set has a column called LastName.
	public static RowMap<Person> PersonNamesOnlyMap
		=> field ??= [
			new(nameof(Person.Id), "person_id"),
			new(nameof(Person.FirstName), "first_name"),
			new(nameof(Person.LastName), null),
		];
	#endregion
}

public static class DraftMaps
{
	#region map_converted
	// Convert<TColumn, TMember>(member, convert):
	// the column is the one the member matches by name
	// (draft_no feeds DraftNo, ignoring underscores).
	// Convert<TColumn, TMember>(member, column, convert)
	// names the column too, here scheduled_at
	// (which the name match would also find).
	// The delegate runs inside the compiled row reader, once per row,
	// and is never called for a NULL cell:
	// ScheduledAt and Reviewer are string?, so a NULL gives null.
	public static RowMap<Draft> DraftMap
		=> field ??= RowMap<Draft>.Default
			.Convert<long, string>(
				nameof(Draft.DraftNo),
				static number
					=> number.ToString("D6", CultureInfo.InvariantCulture))
			.Convert<DateTime, string>(
				nameof(Draft.ScheduledAt),
				"scheduled_at",
				static loaded
					=> loaded.ToString("HH:mm", CultureInfo.InvariantCulture))
			.Convert<string, string>(
				nameof(Draft.Reviewer),
				static reviewer => reviewer.Trim());
	#endregion

	#region map_converted_null
	// A converter that must see NULL asks for a nullable TColumn:
	// it is called with null,
	// and what it returns is the value of the property.
	public static RowMap<Draft> NullAwareDraftMap
		=> field ??= RowMap<Draft>.Default
			.Convert<DateTime?, string>(
				nameof(Draft.ScheduledAt),
				"scheduled_at",
				static loaded
					=> loaded?.ToString("HH:mm", CultureInfo.InvariantCulture)
						?? "--:--");
	#endregion
}

public static class RecordMaps
{
	#region map_record_declared
	// A positional record's property and its constructor parameter
	// are one member: the pair names it by the property,
	// and it feeds the parameter.
	public static RowMap<PostRecord> PostRecordMap
		=> field ??= [
			new(nameof(PostRecord.Title), "post_title"),
		];
	#endregion
}

// A map held without the C# 14 field keyword.
public static class HoldingAMap
{
	#region map_declared_backing
	// Before C# 14 there is no field keyword: write the backing field yourself.
	internal static RowMap<Person>? _backingMap;

	public static RowMap<Person> BackingMap
		=> _backingMap ??= [
			new(nameof(Person.Id), "person_id"),
			new(nameof(Person.FirstName), "first_name"),
			new(nameof(Person.LastName), "last_name"),
		];
	#endregion
}

// A data class that returns the query and lets the caller pick the terminal.
public static class PostQueries
{
	#region map_query_factory
	// The factory map shapes each row
	// straight into the result type.
	// Nothing runs here: the command runs once
	// for each terminal the caller picks.
	static readonly RowMap<PostSummary> Summary = RowMap<PostSummary>.From(
		static (int id, string title)
			=> new PostSummary(id, title));

	public static MappedQuery<PostSummary> ByAuthor(
		IDbConnectionFactory<SqliteConnection> factory,
		int author)
		=> factory
			.Command("select * from posts where author = @author order by id desc")
			.AddParam("author", author)
			.Map(Summary);
	#endregion
}
