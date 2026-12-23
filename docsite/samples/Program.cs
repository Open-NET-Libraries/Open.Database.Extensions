using System.Data;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Open.Database.Extensions;
using Open.Database.Extensions.Synchronous;
using Samples;

// Runs every sample against a shared in-memory SQLite database and checks what the documentation says about it.
// A failed check throws, so the process exits with a non-zero code.
int checks = 0;

void Check(bool condition, string what)
{
	checks++;
	if (!condition) throw new InvalidOperationException("Sample check failed: " + what);
	Console.WriteLine("ok - " + what);
}

using SqliteConnection keeper = Db.OpenKeeper();
Db.Seed();

IDbConnectionFactory<SqliteConnection> factory = Db.Factory;
using SqliteConnection connection = factory.Create();
connection.Open();

// Expressive commands: factory form and connection form.
Post[] fromFactory = await ExpressiveCommands.FactoryForm(factory, CancellationToken.None);
Check(fromFactory.Select(p => p.Id).SequenceEqual([1, 2, 3]), "factory form returns posts 1-3");
Check(fromFactory[0].Title == "Post 1" && fromFactory[0].Body == "Body 1" && fromFactory[1].Body is null, "factory form maps strings and NULL");

Post[] fromConnection = await ExpressiveCommands.ConnectionFormAsync(connection, CancellationToken.None);
Check(fromConnection.Select(p => p.Id).SequenceEqual([1, 2, 3]), "connection form returns posts 1-3");
Check(connection.State == ConnectionState.Open, "connection form leaves an open connection open");

Check((await ExpressiveCommands.FirstPostAsync(factory, CancellationToken.None))?.Title == "Post 3", "FirstOrDefault by id");
Check((await ExpressiveCommands.ConditionalParamAsync(factory, null, CancellationToken.None)).Length == 5, "AddParamIf skipped: all rows");
Check((await ExpressiveCommands.ConditionalParamAsync(factory, 7, CancellationToken.None)).Length == 2, "AddParamIf applied: author 7 has 2 posts");
Check((await ExpressiveCommands.ParamNamedFromTheArgumentAsync(factory, CancellationToken.None)).Length == 2, "AddParam(search.Author) names the parameter from the argument");

(ConnectionState closedBefore, ConnectionState closedAfter, ConnectionState openBefore, ConnectionState openAfter) = await ExpressiveCommands.OwnershipAsync(connection, CancellationToken.None);
Check(closedBefore == ConnectionState.Closed && closedAfter == ConnectionState.Closed, "a closed connection is closed again after the call");
Check(openBefore == ConnectionState.Open && openAfter == ConnectionState.Open, "an open connection stays open");

using (var copy = new MemoryStream())
{
	long copied = await ExpressiveCommands.CopyBodyAsync(factory, 1, copy, CancellationToken.None);
	Check(copied == 6 && System.Text.Encoding.UTF8.GetString(copy.ToArray()) == "Body 1", "a value read as a stream with SequentialAccess()");
}

(long count, int updated) = await ExpressiveCommands.ScalarAndNonQueryAsync(factory, CancellationToken.None);
Check(count == 3 && updated == 3, "scalar and non-query");
WrappedPostQueries wrapped = new(factory);
Check((await wrapped.ByAuthorAsync(42, CancellationToken.None)).Select(static p => p.Id).SequenceEqual([1, 2, 3]), "a method that hands the ValueTask on returns the posts");
Check(await wrapped.TitlesAsync(42, CancellationToken.None) == "Post 1, Post 2, Post 3", "a pooled async method of your own works on the result");
Check(await ExpressiveCommands.ConvertedScalarAsync(factory, CancellationToken.None) == 5, "ExecuteScalar with a conversion");
Check(await ExpressiveCommands.ScalarReadAsInt(factory, CancellationToken.None) == 5, "ExecuteScalarAsync<int> reads a SQLite bigint as int");
Check(factory.Command("select count(*) from posts").ExecuteScalar<int>() == 5, "ExecuteScalar<int> over a SQLite integer converts, as Map<int>() does");
Check(Throws<ValueMappingException>(() => factory.Command("select 5000000000").ExecuteScalar<int>()), "ExecuteScalar<int> over a value that does not fit throws ValueMappingException");
Check(Throws<ValueMappingException>(() => factory.Command("select max(id) from posts where id > 1000").ExecuteScalar<long>()), "ExecuteScalar<long> over NULL throws ValueMappingException");
Check(Throws<ValueMappingException>(() => factory.Command("select id from posts where id > 1000").ExecuteScalar<long>()), "ExecuteScalar<long> over no rows throws ValueMappingException");
Check(factory.Command("select id from posts where id > 1000").ExecuteScalar<long?>() is null, "ExecuteScalar<long?> over no rows is null");
Check(factory.Command("select max(id) from posts where id > 1000").ExecuteScalar<long?>() is null, "ExecuteScalar<long?> over NULL is null");
Check(factory.Command("select max(id) from posts where id <= 3").ExecuteScalar<long?>() == 3, "ExecuteScalar<long?> reads a value");
Check(await ThrowsAsync<ValueMappingException>(async () => await factory.Command("select id from posts where id > 1000").ExecuteScalarAsync<long>()), "ExecuteScalarAsync<long> over no rows throws ValueMappingException");
Check(await factory.Command("select id from posts where id > 1000").ExecuteScalarAsync<long?>() is null, "ExecuteScalarAsync<long?> over no rows is null");
Check(factory.Command(Sql.CountSql).AddParam("author", 42).ExecuteScalar<long>() == 3 && factory.Command(Sql.CountSql).AddParam("@author", 42).ExecuteScalar<long>() == 3, "a parameter name is sent as written: SQLite accepts it with or without the @");

// The definition path (DbQuery...Scalar<T>(), DbNonQuery) reads what the same call on a command reads: the same conversion, the same null and the same errors.
Check(await factory.Command("select count(*) from posts").ExecuteScalarAsync<int>() == 5 && await DbQuery.Text("select count(*) from posts").Scalar<int>().Using(factory).ExecuteScalarAsync() == 5, "Scalar<int>() converts a SQLite bigint as ExecuteScalarAsync<int> does");
Check(await factory.Command(Sql.CountSql).AddParam("author", 42).ExecuteScalarAsync<long>() == 3 && await DbQuery.Text(Sql.CountSql).Scalar<long>().Using(factory).AddParam("author", 42).ExecuteScalarAsync() == 3, "Scalar<long>() equals ExecuteScalarAsync<long>");
Check(await ThrowsAsync<ValueMappingException>(async () => await DbQuery.Text("select 5000000000").Scalar<int>().Using(factory).ExecuteScalarAsync()), "Scalar<int>() over a value that does not fit throws ValueMappingException, as ExecuteScalarAsync<int> does");
Check(await ThrowsAsync<ValueMappingException>(async () => await DbQuery.Text("select id from posts where id > 1000").Scalar<long>().Using(factory).ExecuteScalarAsync()), "Scalar<long>() over no rows throws ValueMappingException, as ExecuteScalarAsync<long> does");
Check(await ThrowsAsync<ValueMappingException>(async () => await DbQuery.Text("select max(id) from posts where id > 1000").Scalar<long>().Using(factory).ExecuteScalarAsync()), "Scalar<long>() over NULL throws ValueMappingException, as ExecuteScalarAsync<long> does");
Check(await DbQuery.Text("select id from posts where id > 1000").Scalar<long?>().Using(factory).ExecuteScalarAsync() is null && await factory.Command("select id from posts where id > 1000").ExecuteScalarAsync<long?>() is null, "Scalar<long?>() over no rows is null, as ExecuteScalarAsync<long?> is");
Check(await DbQuery.Text("select max(id) from posts where id > 1000").Scalar<long?>().Using(factory).ExecuteScalarAsync() is null && await factory.Command("select max(id) from posts where id > 1000").ExecuteScalarAsync<long?>() is null, "Scalar<long?>() over NULL is null, as ExecuteScalarAsync<long?> is");
Check(await DbQuery.Text("select title from posts where id = 1").Scalar<string>().Using(factory).ExecuteScalarAsync() == "Post 1" && await factory.Command("select title from posts where id = 1").ExecuteScalarAsync<string>() == "Post 1", "Scalar<string>() equals ExecuteScalarAsync<string>");
Check(await DbQuery.Text("select body from posts where id = 2").Scalar<string?>().Using(factory).ExecuteScalarAsync() is null && await factory.Command("select body from posts where id = 2").ExecuteScalarAsync<string?>() is null, "Scalar<string?>() over a NULL is null, as ExecuteScalarAsync<string?> is");
Check(await DbNonQuery.Text(Sql.TouchSql).Using(factory).AddParam("author", 42).ExecuteNonQueryAsync() == 3 && await factory.Command(Sql.TouchSql).AddParam("author", 42).ExecuteNonQueryAsync() == 3, "DbNonQuery returns the rows affected, as ExecuteNonQueryAsync does");

// Mapping.
Db.Seed();
Post[] all = await Mapping.MapDefaultAsync(connection, CancellationToken.None);
Check(all.Length == 5 && all[0].Title == "Post 1" && all[0].Author == 42 && all[4].Author == 7, "default mapping, long to int");
Person[] declared = await Mapping.MapDeclaredAsync(connection, CancellationToken.None);
Check(declared.Length == 2 && declared[0].Id == 1 && declared[0].FirstName == "Ada" && declared[1].LastName == "Turing", "a declared RowMap maps the renamed columns");
Person[] namesOnly = await Mapping.MapNamesOnlyAsync(connection, CancellationToken.None);
Check(namesOnly[0].FirstName == "Ada" && namesOnly[0].LastName is "", "a null column in a RowMap means do not map the property, even by name");
DecoratedPost[] decorated = await Mapping.MapDecoratedAsync(connection, CancellationToken.None);
Check(decorated.Length == 5 && decorated[0].Id == 1 && decorated[0].Title == "Post 1" && decorated[0].Slug == "unset", "a decorated model reads its declared columns and leaves a [NotMapped] member alone");
string decoratedMismatch = await Mapping.MapDecoratedMismatchAsync(connection, CancellationToken.None);
Check(decoratedMismatch.Contains("column 0 must be 'id'") && decoratedMismatch.Contains("column 0 is 'title'"), "a column that is not where the model declares it throws, naming the ordinal and what is there");
Person[] callSite = await Mapping.MapCallSiteAsync(connection, CancellationToken.None);
Check(callSite.Length == 2 && callSite[1].FirstName == "Alan" && callSite[1].LastName == "Turing", "a new RowMap at the call site maps the renamed columns");
Person[] pairs = await Mapping.MapPairsAsync(connection, CancellationToken.None);
Check(pairs.Length == 2 && pairs[1].FirstName == "Alan" && pairs[1].LastName == "Turing", "Map<T> with pairs maps the renamed columns");
RowMap<Person>[] declarationForms = Mapping.DeclarationForms();
Check(declarationForms.All(form => connection.Command("select person_id, first_name, last_name from people order by person_id").Map<Person>(form).ToArray() is [{ Id: 1, FirstName: "Ada", LastName: "Lovelace" }, { Id: 2, FirstName: "Alan" }]), "a RowMap declared with the collection syntax (one pair or several), the constructor (one pair or several), an ImmutableArray or a copy maps that pair and matches the rest by name");
Check(declarationForms[0].Select(pair => pair.Key).SequenceEqual([nameof(Person.Id), nameof(Person.FirstName)]) && declarationForms[0].SequenceEqual(declarationForms[^1]), "a map enumerates the pairs it was declared with, and a copy built from them declares the same pairs");
Check(PersonMaps.PersonNamesOnlyMap.Count() == 3 && PersonMaps.PersonNamesOnlyMap.Single(pair => pair.Value is null).Key == nameof(Person.LastName), "an ignored property is enumerated with a null column");
Draft[] converted = await Mapping.MapConverted(connection, CancellationToken.None);
Check(converted is [{ Id: 1, DraftNo: "000042", ScheduledAt: "14:05", Reviewer: "Ada" }, { Id: 2, DraftNo: "000007", ScheduledAt: null, Reviewer: null }] && converted[0].Summary == "000042 at 14:05", "converters turn draft_no into text, the timestamp into HH:mm and trim the reviewer, a NULL cell is not converted and a nullable property gets null, and the rest maps by name");
Draft[] convertedNull = await Mapping.MapConvertedNull(connection, CancellationToken.None);
Check(convertedNull is [{ DraftNo: "42", ScheduledAt: "14:05", Reviewer: "  Ada  " }, { DraftNo: "7", ScheduledAt: "--:--" }], "a converter whose TColumn is nullable is called with null and what it returns is the value of the property; the other columns map without a converter");
Person[] snake = await Mapping.MapSnakeCaseAsync(connection, CancellationToken.None);
Check(snake[0] is { Id: 0, FirstName: "Ada", LastName: "Lovelace" }, "snake_case columns feed PascalCase properties with no map");
Post[] readerView = await Mapping.MapReaderView(connection, CancellationToken.None);
Check(readerView.Length == 5 && readerView[0].Title == "Post 1", "reader.Map<T>() maps the rows of the caller's reader");
Post[] tableView = await Mapping.MapTableView(connection, CancellationToken.None);
Check(tableView.Length == 5 && tableView[0].Title == "Post 1", "table.Map<T>() maps the rows of a DataTable");
Post[] commandView = await Mapping.MapCommandView(connection, CancellationToken.None);
Check(commandView.Length == 3 && connection.State == ConnectionState.Open, "command.Map<T>() on an open connection leaves it open");
using (SqliteConnection closedConnection = factory.Create())
{
	Check(closedConnection.State == ConnectionState.Closed, "a new connection is closed");
	Post[] viaClosed = await Mapping.MapCommandView(closedConnection, CancellationToken.None);
	Check(viaClosed.Length == 3 && closedConnection.State == ConnectionState.Closed, "command.Map<T>() opens a closed connection and closes it again");
}
Person? exactFirst = connection.Command("select 'Alan' as first_name, 'Ada' as FirstName").Map<Person>().FirstOrDefault();
Person? exactSecond = connection.Command("select 'Ada' as FirstName, 'Alan' as first_name").Map<Person>().FirstOrDefault();
Check(exactFirst?.FirstName == "Ada" && exactSecond?.FirstName == "Ada", "an exact column beats an underscore match, in either column order");
RowMap<Person> nullPair = new([new(nameof(Person.FirstName), null)]);
Check(connection.Command("select 'Alan' as first_name").Map<Person>(nullPair).FirstOrDefault()?.FirstName is "", "a null pair stops the underscore match");
RowMap<Person> otherPair = new([new(nameof(Person.FirstName), "given_name")]);
Check(connection.Command("select 'Alan' as first_name").Map<Person>(otherPair).FirstOrDefault()?.FirstName is "", "a property named by a pair is not matched by an underscore column");
Check((await Mapping.MapNullsAsync(connection, CancellationToken.None)) is { Views: 1, Likes: 0, Rating: null, Note: null, Title: "" }, "NullAction.Default keeps the initializer, [NullValue(0)] sets 0 over the initializer, and a nullable property gets null");
ValueMappingException? nullDebug = await NullDebug.RunAsync(connection, CancellationToken.None);
#if DEBUG
Check(nullDebug is { PropertyName: "Likes", ColumnName: "likes", Message: "A NULL was read from column 'likes' into 'Likes' of PostStats at row 0, whose null policy is Throw." }, "a NULL into a non-nullable member names the member and the column in a Debug build, where the model carries [NullPolicy(NullAction.Throw)] under #if DEBUG");
#else
Check(nullDebug is { PropertyName: "", TargetType: { Name: "PostStats" } }, "a NULL into a non-nullable member names only the model and the row in a Release build, where the policy is compiled out");
#endif
ValueMappingException? nullError = await Mapping.MapNullErrorAsync(connection, CancellationToken.None);
Check(nullError is { Message: "A NULL was read into a non-nullable member of PostRecord at row 0. Declare the member nullable (int?, string?).", InnerException: System.Data.SqlTypes.SqlNullValueException } && nullError.TargetType == typeof(PostRecord), "a NULL into a non-nullable member throws ValueMappingException naming the model and the row");
Check(Throws<ValueMappingException>(() => connection.Command("select null").Map<int>().Single()) && connection.Command("select null").Map<int?>().Single() is null && connection.Command("select null").Map<string>().Single() is null, "a single value: NULL into int throws, into int? and string is null");
Check(Throws<Exception>(() => Dapper.SqlMapper.QuerySingle<int>(connection, "select null")), "Dapper QuerySingle<int> over NULL throws");
Check(connection.Command("select 1 as Id, 'Ada' as FirstName, 'Lovelace' as LastName").Map<Person>(new RowMap<Person>([new(nameof(Person.LastName), null)])).Single() is { Id: 1, FirstName: "Ada", LastName: "" }
	&& connection.Command("select 1 as Id, 'Ada' as FirstName, 'Lovelace' as LastName").Map<Person>().Single() is { LastName: "Lovelace" }, "new(nameof(Person.LastName), null) needs no null!: the member stays unmapped although a column of that name exists, and the other members still map");
Check(Throws<InvalidOperationException>(() => connection.Command("select 1 as Id, 'Ada' as Name").Map<PairRecord>()) && Throws<InvalidOperationException>(() => connection.Command("select 1 as Id, 'Ada' as Name").Map<AllOptional>()), "a record with a second public constructor, and a constructor with only optional parameters next to another one, are the two-or-more-public-constructors case");
Check(connection.Command("select 1 as Id, 'Ada' as Name").Map<ParameterlessRecord>().Single() is { Id: 1, Name: "Ada" }, "a record with a second, parameterless public constructor is built with new(), then its properties are set");
PostRecord[] records = await Mapping.MapRecordAsync(connection, CancellationToken.None);
Check(records.Length == 5 && records[0] == new PostRecord(1, 42, "Post 1", "Body 1") && records[1] == new PostRecord(2, 42, "Post 2", null), "a positional record is built through its constructor, NULL included");
Check((await Mapping.MapRecordExtraAsync(connection, CancellationToken.None))[0] == new PostSummary(1, "Post 1") { Views = 10 }, "a record with an init property: the constructor, then the init property from its column, unmatched columns ignored, an init property with no column keeps its initializer");
Check((await Mapping.MapRecordDeclaredAsync(connection, CancellationToken.None)) is [{ Title: "Post 1" }, ..], "a pair that names a positional property feeds its constructor parameter from the column");
(PostInput[] inputs, ValueMappingException? missingTitle) = await Mapping.MapRequiredAsync(connection, CancellationToken.None);
Check(inputs is [{ Title: "Post 1", Body: "Body 1" }, { Title: "Post 2", Body: null }, ..] && inputs.Length == 5, "a required property is mapped when a column feeds it");
Check(missingTitle is { PropertyName: "Title", ColumnName: "Title", InnerException: null }, "a result shape with no column for a required property throws ValueMappingException at its first row");
Check(missingTitle?.Message == "No column feeds the required property 'Title' (String) of 'PostInput'; expected a column named 'Title'.", "the missing required column message names the property, its type, the model and the column looked for");
Check(connection.Command("select body from posts where id = 999").Map<PostInput>().ToArray().Length == 0, "an empty result does not report a missing required column");
Check(Throws<ValueMappingException>(() => connection.Command("select null as Title, 'x' as Body").Map<PostInput>().FirstOrDefault()), "a NULL in the column that feeds a required non-nullable property follows the NULL rules: it throws");
(Review? withNulls, Review? withoutColumns) = await Mapping.MapCtorNullColumnAsync(connection, CancellationToken.None);
Check(withNulls == new Review(7, "untitled", 3, null), "with NullAction.Default a NULL into a parameter takes its declared default, and a NULL into a nullable one is null");
Check(withoutColumns == new Review(7), "a parameter with no column takes its declared default, a nullable one included");
Check(Mapping.MapUnmappable(connection) == "'PostCard' cannot be mapped: it has 2 public constructors, PostCard(String title) and PostCard(String title, String body), and none without parameters. Make one of them non-public, or use Map(selector).", "a type with two public constructors and none without parameters throws at the call");
ValueMappingException? bad = await Mapping.MapValueErrorAsync(connection, CancellationToken.None);
Check(bad is { PropertyName: "", ColumnName: "" } && bad.TargetType == typeof(Post) && bad.InnerException is not null, "an overflow throws ValueMappingException with the model as the target type and the overflow inside");
Check(bad?.Message == "Unable to map row 0 to 'Post'.", "the ValueMappingException message names the model and the row");
Exception? badException = bad;
#pragma warning disable IDE0078 // The pattern form is an error: after "is DataException" the type cannot be an InvalidOperationException (CS8121).
Check(badException is DataException && badException is not InvalidOperationException, "ValueMappingException is a DataException, not an InvalidOperationException");
#pragma warning restore IDE0078
Check(ReferenceEquals(PersonMaps.PersonMap, PersonMaps.PersonMap), "a map held with field ??= is built once and shared");
Check(ReferenceEquals(HoldingAMap.BackingMap, HoldingAMap.BackingMap), "a map held in a backing field is built once and shared");
Check(Mapping.MapUnknownProperty().Contains("'Headline'", StringComparison.Ordinal), "a RowMap with an unknown property throws when it is created");
Check((await Mapping.MapPagingAsync(connection, CancellationToken.None)).Select(p => p.Id).SequenceEqual([2, 3]), "Skip(1).Take(2)");
(Post? first, Post? single) = await Mapping.FirstAndSingleAsync(connection, CancellationToken.None);
Check(first?.Id == 1 && single?.Id == 2, "first and single");
Check(Throws<InvalidOperationException>(() => connection.Command("select * from posts").Map<Post>().SingleOrDefault()), "SingleOrDefault throws for more than one row");
Check((await Mapping.MapSelectorAsync(connection, CancellationToken.None))[0] == "Post 1 (10 views)", "Map(selector)");
Check(
	(await Mapping.MapSingleValueAsync(connection, CancellationToken.None)).SequenceEqual(
		connection
			.Command("select id from posts order by id")
			.Map(static r => (int)r.GetInt64(0))
			.ToList())
	&& (await Mapping.MapSingleValueAsync(connection, CancellationToken.None)).Length == 5,
	"Map<int>() reads the first column, a SQLite long converted to int");
Check(
	(await ExpressiveCommands.ColumnOfIds(factory, CancellationToken.None))
		.SequenceEqual([1, 2, 3, 4, 5]),
	"Map<int>().ToArrayAsync(token) on a command");
Check(await Mapping.StreamRowsAsync(connection, CancellationToken.None) == 3, "Stream hands the rows over one at a time and the loop can stop early");
Check((await Mapping.ByIdAsync(connection, CancellationToken.None)).Count == 5, "ToDictionaryAsync");
Check((await connection.Command("select * from posts").Map<Post>().ToDictionaryAsync(static post => post.Id, CancellationToken.None)).Count == 5, "the token goes straight after the key selector");
Check((await connection.Command("select * from posts").Map<Post>().ToHashSetAsync(CancellationToken.None)).Count == 5, "the token goes first when there is no comparer");
(List<PostSummary> summaries, PostSummary? newest) = await Mapping.QueryFactoryCallers(factory, CancellationToken.None);
Check(summaries.Select(s => s.Id).SequenceEqual([3, 2, 1]) && newest == new PostSummary(3, "Post 3"), "a query factory returns a MappedQuery<PostSummary> (a factory map) and each caller picks the terminal");
int projected = 0;
var lazyIds = connection.Command("select * from posts order by id").Map(record =>
{
	projected++;
	return record.GetInt32(0);
});
Check(projected == 0, "Map(selector) runs nothing until a terminal runs");
Check((await lazyIds.ToListAsync(CancellationToken.None)).Count == 5 && projected == 5, "the selector runs once per row");
Check(await lazyIds.FirstOrDefaultAsync(CancellationToken.None) == 1 && projected == 6, "a terminal that stops early maps only the rows it reads, and runs the command again");
Dictionary<int, string> bodiesById = await Mapping.BodiesByIdAsync(connection, CancellationToken.None);
Check(bodiesById.Count == 5 && bodiesById[1] == "Body 1" && bodiesById[2] is { Length: 0 }, "ToDictionaryAsync with a value selector keeps only the value (NULL as empty text)");
Check(connection.Command("select * from posts order by id").Map<Post>().First().Id == 1, "First returns the first of several rows");
Check(Throws<InvalidOperationException>(() => connection.Command("select * from posts").Map<Post>().Single()), "Single throws for more than one row");
Check(Throws<InvalidOperationException>(() => connection.Command("select * from posts where id = 999").Map<Post>().First()), "First throws for no rows");
Check(Throws<InvalidOperationException>(() => connection.Command("select * from posts where id = 999").Map<Post>().Single()), "Single throws for no rows");

// Channels and Dataflow.
List<Post> viaChannel = await ChannelsAndDataflow.ToChannelSample(factory, CancellationToken.None);
Check(viaChannel.Select(p => p.Id).SequenceEqual([1, 2, 3, 4, 5]), "ToChannel delivers every row in order");
(long ownedWritten, List<Post> viaOwned) = await ChannelsAndDataflow.ToChannelOwnedSample(factory, CancellationToken.None);
Check(ownedWritten == 5 && viaOwned.Select(p => p.Id).SequenceEqual([1, 2, 3, 4, 5]), "ToChannel into a channel you own writes both passes and completes it");
(long heldWritten, List<Post> viaHeld) = await ChannelsAndDataflow.ToChannelHoldingConnectionSample(factory, CancellationToken.None);
Check(heldWritten == 5 && viaHeld.Select(p => p.Id).SequenceEqual([1, 2, 3, 4, 5]), "ToChannelHoldingConnection delivers every row in order");
(long delivered, List<Post> viaBlock) = await ChannelsAndDataflow.ToTargetBlockSample(factory, CancellationToken.None);
Check(delivered == 5 && viaBlock.Count == 5, "ToTargetBlock delivers every row");
List<Post> viaSource = await ChannelsAndDataflow.AsSourceBlockSample(factory, CancellationToken.None);
Check(viaSource.Select(p => p.Id).SequenceEqual([1, 2, 3, 4, 5]), "AsSourceBlock delivers every row in order");

// Streaming from a mapped query: the query is the producer, and the
// consumers do the slow work while it is still being read.
List<string> expectedLines =
[
	.. Enumerable
		.Range(1, 5)
		.Select(static i => $"#{i} Post {i}"),
];

List<string> pcLines = await ChannelsAndDataflow
	.ProducerConsumerSample(connection, CancellationToken.None);
Check(
	pcLines.SequenceEqual(expectedLines),
	"a producer/consumer over ToPooledStream() handles every row, in order");

List<string> pipelineLines = await ChannelsAndDataflow
	.PipelineSample(connection, CancellationToken.None);
Check(
	pipelineLines.SequenceEqual(expectedLines),
	"query -> ToPooledStream() -> transform -> channel -> final consumer delivers every row in order");

List<string> bufferLines = await ChannelsAndDataflow
	.BufferSample(connection, CancellationToken.None);
Check(
	bufferLines.SequenceEqual(expectedLines),
	"buffering with ToListAsync returns the same rows as the stream");

// Pooled buffers and streams.
string rendered = await AsyncBuffers
	.RenderPostsAsync(factory, CancellationToken.None);
Check(
	rendered.StartsWith("[{\"Id\":1,", StringComparison.Ordinal)
		&& rendered.Contains("\"Title\":\"Post 5\"", StringComparison.Ordinal)
		&& rendered.EndsWith("}]", StringComparison.Ordinal),
	"a buffer made by a data layer is awaited and serialized by the layer above");

AsyncBuffers.ItemsFacts facts = await AsyncBuffers
	.ItemsViewAsync(factory, CancellationToken.None);
Check(
	facts is { Count: 5, ThirdId: 3, IdSum: 15, CopyLength: 5 },
	"the Items view has a count, an indexer, an enumerator and a LINQ copy");

Check(
	(await AsyncBuffers.FinishQueryAsync(factory, CancellationToken.None))
		.SequenceEqual(["1: Post 1", "2: Post 2", "3: Post 3", "4: Post 4", "5: Post 5"]),
	"a LINQ query finished with ToList() before the dispose holds its rows");

Check(
	await AsyncBuffers.LazyAfterDisposeAsync(factory, CancellationToken.None),
	"a lazy LINQ query enumerated after the dispose throws ObjectDisposedException");

Check(
	(await AsyncBuffers.SkipTakeAsync(factory, CancellationToken.None))
		.SequenceEqual([2, 3]),
	"ToPooledBuffer after Skip(1).Take(2) holds posts 2 and 3");

(List<int> loopIds, int keptRows) = await AsyncBuffers
	.LoopWhileReadingAsync(factory, CancellationToken.None);
Check(
	loopIds.SequenceEqual([1, 2, 3, 4, 5]) && keptRows == 5,
	"a loop over the buffer gives every row in order, and the buffer keeps them");

Check(
	(await AsyncBuffers.ChunkStreamAsync(factory, CancellationToken.None))
		.SequenceEqual([1, 2, 3, 4, 5]),
	"ToPooledBufferStream yields every row in order");

(List<int> elementIds, bool secondThrew) = await AsyncBuffers
	.ElementStreamAsync(factory, CancellationToken.None);
Check(
	elementIds.SequenceEqual([1, 2, 3, 4, 5]) && secondThrew,
	"ToPooledStream yields every row in order and is single-use");

Check(
	(await AsyncBuffers
		.PostLabelsAsync(factory, 42, CancellationToken.None)
		.ToListAsync())
		.SequenceEqual(["1: Post 1", "2: Post 2", "3: Post 3"]),
	"System.Linq over ToPooledStream, returned with no await, projects the filtered rows");

Check(
	(await AsyncBuffers.PostsToKeepAsync(factory, CancellationToken.None))
		.Length == 5,
	"ToArrayAsync returns the rows to keep");

CountingPool<Post> overloadPool = new();
Check(
	(await AsyncBuffers.OverloadsAsync(
		factory,
		overloadPool,
		CancellationToken.None)).All(static n => n == 5),
	"the shared pool, a pool of your own and a pool of your own with clearOnReturn: true each hold the five rows");
await AsyncBuffers.SettleAsync(overloadPool);
Check(
	overloadPool.Rented == overloadPool.Returned && overloadPool.Rented > 0,
	"disposing the buffers returns every array to the pool");

CountingPool<int> keepPool = new();
await AsyncBuffers.ClearingAsync(
	factory,
	keepPool,
	clearOnReturn: false,
	CancellationToken.None);
await AsyncBuffers.SettleAsync(keepPool);
Check(
	keepPool.Dirty == keepPool.Returned && keepPool.Returned > 0,
	"rows with no references are not cleared unless asked: the arrays go back with their rows");

CountingPool<int> clearPool = new();
await AsyncBuffers.ClearingAsync(
	factory,
	clearPool,
	clearOnReturn: true,
	CancellationToken.None);
await AsyncBuffers.SettleAsync(clearPool);
Check(
	clearPool.Dirty == 0 && clearPool.Returned > 0,
	"clearOnReturn: true clears the rows before the arrays go back");

Check(
	await AsyncBuffers.ClearingSharedAsync(factory, CancellationToken.None) == 5,
	"UsePool(ArrayPool<int>.Shared, clearOnReturn: true) reads the five rows");

CountingPool<Post> referencePool = new();
await AsyncBuffers.ReferenceRowsAsync(
	factory,
	referencePool,
	CancellationToken.None);
await AsyncBuffers.SettleAsync(referencePool);
Check(
	referencePool.Dirty == 0 && referencePool.Returned > 0,
	"rows that hold references are cleared even with clearOnReturn: false");

Check(
	AsyncBuffers.NullPoolThrows(factory),
	"a null pool throws ArgumentNullException at the call");

Check(
	await AsyncBuffers.CallerCancelAsync(factory),
	"the caller's own cancel reaches Items");
Check(
	await AsyncBuffers.StreamCancelAsync(factory),
	"the caller's own cancel reaches a stream");

CountingPool<Post> earlyPool = new();
Check(
	await AsyncBuffers.DisposeEarlyAsync(
		factory,
		earlyPool,
		CancellationToken.None)
		&& earlyPool.Rented == earlyPool.Returned,
	"DisposeAsync returns the arrays and a disposed buffer has no Items");

// Transactions.
Check((await Transactions.ConditionalAsync(factory, true, CancellationToken.None)) is (true, 1), "returning true commits");
Check((await Transactions.ConditionalAsync(factory, false, CancellationToken.None)) is (false, 0), "returning false rolls back");

// Dapper side by side.
Check((await DapperComparison.DapperListAsync(connection)).Select(p => p.Id).SequenceEqual((await DapperComparison.OdeListAsync(connection, CancellationToken.None)).Select(p => p.Id)), "same list");
Check((await DapperComparison.DapperFirstAsync(connection))?.Title == (await DapperComparison.OdeFirstAsync(connection, CancellationToken.None))?.Title, "same first");
Check(await DapperComparison.DapperScalarAsync(connection) == await DapperComparison.OdeScalarAsync(connection, CancellationToken.None), "same scalar");
Check(await DapperComparison.DapperExecuteAsync(connection) == await DapperComparison.OdeExecuteAsync(connection, CancellationToken.None), "same execute");
Check((await DapperComparison.DapperRecordsAsync(connection)).Count == 5, "Dapper binds a positional record");
Check((await DapperComparison.OdeRecordsAsync(connection, CancellationToken.None)).SequenceEqual(await DapperComparison.DapperRecordsAsync(connection)), "Map<PostRecord>() builds the same positional records as Dapper");

// Before and after: plain ADO.NET and the extensions return the same data.
Db.Seed();
List<Post> plainList = await BeforeAfter.PlainListAsync(Db.ConnectionString, CancellationToken.None);
Post[] odeList = await BeforeAfter.OdeList(factory, CancellationToken.None);
Check(plainList.Count == 3 && plainList.Select(p => (p.Id, p.Author, p.Title, p.Body)).SequenceEqual(odeList.Select(p => (p.Id, p.Author, p.Title, p.Body))), "plain ADO.NET list equals the extension list");
Post? plainFirst = await BeforeAfter.PlainFirstAsync(Db.ConnectionString, CancellationToken.None);
Post? odeFirst = await BeforeAfter.OdeFirstAsync(factory, CancellationToken.None);
Check(plainFirst is not null && odeFirst is not null && (plainFirst.Id, plainFirst.Title, plainFirst.Body) == (odeFirst.Id, odeFirst.Title, odeFirst.Body), "plain ADO.NET first row equals the extension first row");
Check(await BeforeAfter.PlainScalarAsync(Db.ConnectionString, CancellationToken.None) == 3 && await BeforeAfter.OdeScalarAsync(factory, CancellationToken.None) == 3, "plain and extension scalar agree");
Check(await BeforeAfter.PlainNonQueryAsync(Db.ConnectionString, CancellationToken.None) == 3 && await BeforeAfter.OdeNonQueryAsync(factory, CancellationToken.None) == 3, "plain and extension non-query agree");
// The comparisons in the docs: both sides return the same data.
Db.Seed();
string connectionString = Db.ConnectionString;
Check((await ConnectionPattern.DapperList(connectionString)).Select(p => p.Id).SequenceEqual((await ConnectionPattern.OdeList(factory, CancellationToken.None)).Select(p => p.Id)), "Dapper and factory list agree");
Check((await ConnectionPattern.OdeListOwn(connectionString, CancellationToken.None)).Select(p => p.Id).SequenceEqual([1, 2, 3]), "own-connection list");
Check((await ConnectionPattern.PlainListAligned(connectionString, CancellationToken.None)).Select(p => p.Id).SequenceEqual((await ConnectionPattern.OdeListAligned(factory, CancellationToken.None)).Select(p => p.Id)), "plain ADO.NET and factory aligned list agree");
Check((await ConnectionPattern.DapperFirstAsync(connectionString))?.Title == (await ConnectionPattern.OdeFirstAsync(factory, CancellationToken.None))?.Title, "Dapper and factory first row agree");
Check(await ConnectionPattern.DapperScalarAsync(connectionString) == 3 && await ConnectionPattern.OdeScalarAsync(factory, CancellationToken.None) == 3, "Dapper and factory scalar agree");
Check(await ConnectionPattern.DapperNonQueryAsync(connectionString) == 3 && await ConnectionPattern.OdeNonQueryAsync(factory, CancellationToken.None) == 3, "Dapper and factory non-query agree");
Check((await DependencyInjectionSample.ResolveAndUseAsync(CancellationToken.None)).Count == 3, "a factory registered once is injected");
// Map-first: a query declared once, mapped, gives the rows of the command built on every call.
MappedDbQuery<Post> mapFirstByAuthor = DbQuery.Text(Sql.ListSql).Map<Post>();
List<Post> mapFirstBefore = await new PostQueriesBefore(factory).ByAuthorAsync(42, CancellationToken.None);
List<Post> mapFirstAfter = await new PostQueriesAfter(factory).ByAuthorAsync(42, CancellationToken.None);
Check(mapFirstBefore.Count == 3 && mapFirstBefore.Select(p => p.Id).SequenceEqual(mapFirstAfter.Select(p => p.Id)), "a mapped definition and the command built on every call return the same rows");
Check((await new PostQueriesBefore(factory).FirstByAuthorAsync(42, CancellationToken.None))?.Id == (await new PostQueriesAfter(factory).FirstByAuthorAsync(42, CancellationToken.None))?.Id, "a mapped definition and the command built on every call return the same first row");
Check((await MapFirstSamples.ValuesFirstAsync(factory, 42, CancellationToken.None)).Select(p => p.Id).SequenceEqual([1, 2, 3]), "the values can come before the source");
Check((await MapFirstSamples.PagedAsync(factory, mapFirstByAuthor, 42, CancellationToken.None)).Select(p => p.Id).SequenceEqual([2]), "Skip and Take are chosen where the definition runs");
int[][] ways =
[
	[.. (await WaysHelpers.ByAuthorAsync(factory, 42, CancellationToken.None)).Select(static p => p.Id)],
	[.. (await WaysCommand.ByAuthorAsync(factory, 42, CancellationToken.None)).Select(static p => p.Id)],
	[.. (await WaysDefinition.ByAuthorAsync(factory, 42, CancellationToken.None)).Select(static p => p.Id)],
	[.. (await WaysMapped.ByAuthorAsync(factory, 42, CancellationToken.None)).Select(static p => p.Id)],
	[.. (await WaysTyped.ByAuthorAsync(factory, 42, CancellationToken.None)).Select(static p => p.Id)],
];
Check(ways.All(static ids => ids.SequenceEqual([1, 2, 3])), "every way to run the query returns posts 1-3");
Check(
	(await WaysRuntime.ByIdsAsync(factory, [4, 2], CancellationToken.None)).Select(static p => p.Id).SequenceEqual([2, 4])
	&& (await WaysRuntime.ByIdsAsync(factory, [], CancellationToken.None)).Count == 0,
	"SQL text built at run time returns the posts asked for");

// Several calls on one connection: one is made, opened once, and disposed with the scope.
int made = 0, opened = 0, disposed = 0;
var counting = new DbConnectionFactory<SqliteConnection>(() =>
{
	made++;
	var created = new SqliteConnection(Db.ConnectionString);
	created.StateChange += (_, e) => { if (e.CurrentState == ConnectionState.Open) opened++; };
	created.Disposed += (_, _) => disposed++;
	return created;
});
(List<Post> scopedPosts, int scopedTotal) = await SeveralCalls.ByAuthorAsync(counting, 42, CancellationToken.None);
Check(
	scopedPosts.Count == 3 && scopedTotal == 5 && made == 1 && opened == 1 && disposed == 1,
	"two calls inside a connection scope share one connection, which the scope disposes");
Check((await AllocationSelector.ByAuthorAsync(factory, 42, CancellationToken.None)).Select(static p => p.Id).SequenceEqual([1, 2, 3]), "a selector definition reads the same posts");
// A database that cannot be opened: SQLite refuses a read-only file that is not there.
DbConnectionFactory<SqliteConnection> unopenable = new(static () => new SqliteConnection("Data Source=no-such-folder/none.db;Mode=ReadOnly"));
Check((await OpenFailures.ByAuthorAsync(factory, 42, CancellationToken.None))?.Count == 3 && await OpenFailures.ByAuthorAsync(unopenable, 42, CancellationToken.None) is null, "an open failure is told apart by opening the connection yourself");
Check(await ThrowsAsync<SqliteException>(async () => await OpenFailures.LeftToTheCallAsync(unopenable, CancellationToken.None)), "a call that opens the connection throws the provider's own exception");
// A definition without SetTimeout leaves SqlClient's own timeout on the command it builds. No server is needed.
await using (CommandRecorder unset = new(string.Empty))
await using (CommandRecorder fromString = new("Command Timeout=5"))
{
	Check((await unset.DefinitionTimeoutsAsync(7, CancellationToken.None)).SequenceEqual([30, 7]), "a definition's command times out after 30 seconds, or what SetTimeout says");
	Check((await fromString.DefinitionTimeoutsAsync(7, CancellationToken.None)).SequenceEqual([5, 7]), "a definition's command takes the connection string's Command Timeout");
}
// Writes and scalars, declared once.
PostWrites postWrites = new(factory);
Check(await postWrites.CountAsync(42, CancellationToken.None) == 3 && await postWrites.LastIdAsync(42, CancellationToken.None) == 3, "a scalar definition reads one value");
Check(await postWrites.LastIdAsync(99, CancellationToken.None) is null, "a scalar of a nullable type is null for a NULL");
Check(await postWrites.SetTitleAsync(1, "Renamed", CancellationToken.None) == 1 && factory.Command("select title from posts where id = 1").ExecuteScalar<string>() == "Renamed", "a write returns the rows affected");
Check(await postWrites.AddAsync(99, "Added", CancellationToken.None) == 6 && await postWrites.CountAsync(99, CancellationToken.None) == 1, "an insert reads its new id as a scalar");
Db.Seed();
Check((await ConnectionPattern.RenamedColumnsAsync(connection, CancellationToken.None)) is [{ FirstName: "Ada" }, { FirstName: "Alan" }], "renamed columns with nameof");
Check(Throws<InvalidOperationException>(() => connection.Command("select * from posts").Map<Post>().SingleOrDefault()), "SingleOrDefault throws for more than one row (again)");
Check(factory.Command("select * from posts where id = 999").Map<Post>().FirstOrDefault() is null, "FirstOrDefault is null for no rows");
// Transactions: ADO.NET needs an open connection to begin one; Dapper begins nothing itself.
long RowsFrom100() => factory.Command("select count(*) from posts where id >= 100").ExecuteScalar<long>();
void ClearFrom100() => factory.Command("delete from posts where id >= 100").ExecuteNonQuery();
await ConnectionPattern.DapperTransactionAsync(connectionString);
Check(RowsFrom100() == 2, "the Dapper transaction committed two rows");
ClearFrom100();
await ConnectionPattern.OdeTransactionAsync(factory, CancellationToken.None);
Check(RowsFrom100() == 2, "ExecuteTransaction committed two rows");
ClearFrom100();
Check(Throws<InvalidOperationException>(() => factory.Using(c => c.ExecuteTransaction(tx =>
{
	tx.Command(Sql.InsertSql).AddParam("id", 100).ExecuteNonQuery();
	throw new InvalidOperationException("boom");
}))), "ExecuteTransaction propagates the exception");
Check(RowsFrom100() == 0, "ExecuteTransaction rolled back when the action threw");
using (var closedConnection = new SqliteConnection(connectionString))
{
	closedConnection.ExecuteTransaction(tx => tx.Command("select 1").ExecuteScalar());
	Check(closedConnection.State == ConnectionState.Closed, "ExecuteTransaction closes a connection it opened");
}

connection.ExecuteTransaction(tx => tx.Command("select 1").ExecuteScalar());
Check(connection.State == ConnectionState.Open, "ExecuteTransaction leaves an open connection open");
Check(await Transactions.Async(factory, CancellationToken.None) == 1, "ExecuteTransactionAsync commits when the action returns");
await ManyRows.InsertAllAsync(factory, [new(200, "A", "x"), new(201, "B", null), new(202, "C", "z")], CancellationToken.None);
Check(
	factory.Command("select count(*) from posts where id between 200 and 202").ExecuteScalar<int>() == 3
	&& factory.Command("select count(*) from posts where id = 201 and body is null and title = 'B'").ExecuteScalar<int>() == 1,
	"one command writes many rows in one transaction, and a null is sent as NULL");
await factory.Command("delete from posts where id between 200 and 202").ExecuteNonQueryAsync(CancellationToken.None);
Check(await AdoHelpers.CountAsync(connection, 7, CancellationToken.None) == 2 && connection.State == ConnectionState.Open, "own command counts; an open connection stays open");
using (SqliteConnection closed = factory.Create())
	Check(await AdoHelpers.CountAsync(closed, 7, CancellationToken.None) == 2 && closed.State == ConnectionState.Closed, "own command: a closed connection is closed again");
Check(await AdoHelpers.CountWithOpenAsync(factory.AsPool(), 7, CancellationToken.None) == 2, "pool OpenAsync");
Check(await AdoHelpers.CountWithUsingAsync(factory.AsPool(), 7, CancellationToken.None) == 2, "pool UsingAsync");
using (System.Data.Common.DbCommand unnamed = connection.CreateTextCommand("select 1"))
{
	string? noText = null;
	int? maybe = 1;
	Check(unnamed.CommandTimeout == 60
		&& unnamed.AddParameter("@a", null).DbType == DbType.String
		&& unnamed.AddParameter("@b", noText).DbType == DbType.String
		&& unnamed.AddParameter("@c", 1L).DbType == DbType.Int64
		&& unnamed.AddParameter("@d", DateTime.UtcNow).DbType == DbType.DateTime
		&& unnamed.AddParameter("plain", (object?)maybe).ParameterName == "plain",
		"AddParameter: types by overload, name as given, 60 second timeout");
}
using (CancellationTokenSource cancelledInAction = new())
{
	bool cancelled = false;
	try
	{
		await factory.UsingAsync(c => c.ExecuteTransactionAsync(async tx =>
		{
			await tx.Command(Sql.InsertSql).AddParam("id", 100).ExecuteNonQueryAsync();
			cancelledInAction.Cancel();
		}, cancelledInAction.Token));
	}
	catch (OperationCanceledException) { cancelled = true; }

	Check(cancelled && RowsFrom100() == 0, "ExecuteTransactionAsync: a token cancelled by the time the action returns throws OperationCanceledException and nothing commits");
}

using (CancellationTokenSource liveToken = new())
using (CommitTokenConnection recording = new(connectionString))
{
	await recording.ExecuteTransactionAsync(_ => ValueTask.CompletedTask, liveToken.Token);
	Check(recording.CommitTokens is [{ CanBeCanceled: false }], "ExecuteTransactionAsync sends the commit without the caller's token (CancellationToken.None), though the token was passed and live");
}
long newId = await ExpressiveCommands.InsertAndReadIdAsync(factory, CancellationToken.None);
Check(newId == 6 && factory.Command("select title from posts where id = 6").ExecuteScalar<string>() == "New", "an insert and select last_insert_rowid() in one command return the generated id to ExecuteScalar<long>()");
factory.Command("delete from posts where id = 6").ExecuteNonQuery();
long draftId = await Mapping.InsertReturningIdAsync(factory, CancellationToken.None);
Check(draftId == 6 && factory.Command("select title from posts where id = 6").ExecuteScalar<string>() == "Draft", "an insert returns its new id, read with SingleAsync");
factory.Command("delete from posts where id = 6").ExecuteNonQuery();
// The calls of the migration guide give the expected rows.
Db.Seed();
string five = "1:Post 1,2:Post 2,3:Post 3,4:Post 4,5:Post 5";
Check(await Migration.Results(connection, CancellationToken.None) == five, "Map<T>().ToList() returns the five posts");
Check(await Migration.ResultsAsync(connection, CancellationToken.None) == five, "Map<T>().ToListAsync() returns the five posts");
Check(Migration.ResultsFromDataTable(connection) == five, "ToDataTable().Map(map).ToList() returns the five posts");
Check(await Migration.SelectorForms(connection, CancellationToken.None) == "1|1,2|4,5|2,3", "Map(selector) with First, Take, Skip and Skip then Take returns the expected rows");
Check(await Migration.TakeAsyncAndToListAsync(connection, CancellationToken.None) == "1,2|1,2,3,4,5", "Map(selector).Take(2).ToListAsync() and .ToListAsync() return what TakeAsync and ToListAsync did");
Check(await Migration.CollectionAsync(connection, CancellationToken.None) == 5, "a List<T> from Map holds the rows a QueryResultCollection held");
string dictAfter = await Migration.MappedDictionaries(connection, CancellationToken.None);
Check(dictAfter == "id=1;id=2;id=3;id=4;id=5", "AsDictionaryRows().ToListAsync() returns a dictionary for each row, with the column names");
Check(await Migration.ObjectArrays(connection, CancellationToken.None) == "1,42,Post 1,Body 1,10;2,42,Post 2,,20;3,42,Post 3,Body 3,30;4,7,Post 4,,40;5,7,Post 5,Body 5,50", "AsObjectArrays().ToListAsync() returns an array of values for each row, a NULL as null");
Check(await Migration.DequeueAs(connection, CancellationToken.None) == five, "Map<T>().ToListAsync() returns the five posts");

// AsyncReads(): the rows are the same as with the default.
// SQLite cannot show which read was used;
// AsyncReadsTests in the Core tests pins that.
Db.Seed();
string readDefault = Describe(
	await AsyncReads.DefaultAsync(connection, CancellationToken.None));
string readOptIn = Describe(
	await AsyncReads.OptInAsync(connection, CancellationToken.None));
Check(
	readDefault == "1:Post 1|2:Post 2|3:Post 3|4:Post 4|5:Post 5"
		&& readDefault == readOptIn,
	"the default and AsyncReads() return the same five posts");
Check(
	Describe(
		await AsyncReads.ViewAsync(connection, CancellationToken.None))
		== readOptIn,
	"AsyncReads() after Map<T>() returns the rows the command form does");
Check(
	Describe(
		await AsyncReads.DbCommandAsync(connection, CancellationToken.None))
		== readOptIn,
	"AsyncReads() on a plain IDbCommand's mapped view returns the same rows");
string titlesOptIn = string.Join(
	"|",
	await AsyncReads.FuncAsync(connection, CancellationToken.None));
string titlesDefault = string.Join(
	"|",
	await connection
		.Command("select title from posts order by id")
		.Map(static record
			=> record.GetString(0))
		.ToListAsync(CancellationToken.None));
Check(
	titlesDefault == "Post 1|Post 2|Post 3|Post 4|Post 5"
		&& titlesDefault == titlesOptIn,
	"Map(Func) with and without AsyncReads() return the same titles");
(List<Post> skipBefore, List<Post> skipAfter)
	= await AsyncReads.OrderAsync(connection, CancellationToken.None);
Check(
	Describe(skipBefore) == "2:Post 2|3:Post 3"
		&& Describe(skipAfter) == Describe(skipBefore),
	"AsyncReads() before or after Skip(1).Take(2) returns posts 2 and 3");
Check(
	Describe(
		connection
			.Command("select * from posts order by id")
			.AsyncReads()
			.Map<Post>()
			.ToList()) == readDefault,
	"a synchronous terminal after AsyncReads() returns the same rows");
// Reader cancellation: the token is checked before each read,
// and a cancel throws.
Db.Seed();
(int[] canceledSeen, bool canceledThrew)
	= await ReaderCancellation.SelectAsyncCanceled(connection);
Check(
	canceledThrew && canceledSeen.SequenceEqual([1, 2]),
	"a canceled SelectAsync throws OperationCanceledException, "
	+ "and the rows before the cancel were seen");

// How little code: the same tasks with ODX, Dapper, EF Core and plain ADO.NET give the same rows.
Db.Seed();
using CancellationTokenSource littleCodeSource = new(TimeSpan.FromMinutes(2));
CancellationToken littleCodeToken = littleCodeSource.Token;
string littleCodeConnectionString = Db.ConnectionString;
await using HowLittleCode.BlogContext ef = new(
	new DbContextOptionsBuilder<HowLittleCode.BlogContext>()
		.UseSqlite(littleCodeConnectionString)
		.Options);

string expectedRows = HowLittleCode.Fingerprint(
	await HowLittleCode.ListPostsAdoAsync(littleCodeConnectionString, littleCodeToken));
Check(
	expectedRows == "1:42:Post 1:Body 1|2:42:Post 2:<null>|3:42:Post 3:Body 3|4:7:Post 4:<null>|5:7:Post 5:Body 5",
	"how little code, task 1: plain ADO.NET reads all five rows, NULL included");
Check(
	HowLittleCode.Fingerprint(await HowLittleCode.ListPostsOdxAsync(factory, littleCodeToken)) == expectedRows
	&& HowLittleCode.Fingerprint(await HowLittleCode.ListPostsDapperAsync(littleCodeConnectionString, littleCodeToken)) == expectedRows
	&& HowLittleCode.Fingerprint(await HowLittleCode.ListPostsEfAsync(ef, littleCodeToken)) == expectedRows,
	"how little code, task 1: ODX, Dapper and EF Core return the same rows as plain ADO.NET");
Check(
	ef.ChangeTracker.Entries<Post>().Count() == 5,
	"how little code: EF Core tracks the entities it returns by default (the snippets do not call AsNoTracking)");

const int littleCodeAuthor = 42;
string[] expectedHeadlines = ["POST 1: Body 1", "POST 2: (no body)", "POST 3: Body 3"];
IAsyncEnumerable<string> odxStream = HowLittleCode.AuthorHeadlinesOdxAsync(factory, littleCodeAuthor, littleCodeToken);
Check(
	(await HowLittleCode.CollectAsync(odxStream, littleCodeToken)).SequenceEqual(expectedHeadlines),
	"how little code, task 2: the ODX stream filters in SQL and projects without async, await or using in the method");
Check(
	await ThrowsAsync<InvalidOperationException>(() => HowLittleCode.CollectAsync(odxStream, littleCodeToken)),
	"how little code, task 2: the ODX stream is single-use, a second enumeration throws");
Check(
	(await HowLittleCode.CollectAsync(HowLittleCode.AuthorHeadlinesDapperAsync(littleCodeConnectionString, littleCodeAuthor, littleCodeToken), littleCodeToken)).SequenceEqual(expectedHeadlines)
	&& (await HowLittleCode.CollectAsync(HowLittleCode.AuthorHeadlinesEfAsync(ef, littleCodeAuthor), littleCodeToken)).SequenceEqual(expectedHeadlines)
	&& (await HowLittleCode.CollectAsync(HowLittleCode.AuthorHeadlinesAdoAsync(littleCodeConnectionString, littleCodeAuthor, littleCodeToken), littleCodeToken)).SequenceEqual(expectedHeadlines),
	"how little code, task 2: Dapper, EF Core and plain ADO.NET stream the same headlines");

Check(
	(await HowLittleCode.AuthorHeadlinesBufferOdxAsync(factory, littleCodeAuthor, littleCodeToken)).SequenceEqual(expectedHeadlines)
	&& (await HowLittleCode.AuthorHeadlinesBufferDapperAsync(littleCodeConnectionString, littleCodeAuthor, littleCodeToken)).SequenceEqual(expectedHeadlines)
	&& (await HowLittleCode.AuthorHeadlinesBufferEfAsync(ef, littleCodeAuthor, littleCodeToken)).SequenceEqual(expectedHeadlines)
	&& (await HowLittleCode.AuthorHeadlinesBufferAdoAsync(littleCodeConnectionString, littleCodeAuthor, littleCodeToken)).SequenceEqual(expectedHeadlines),
	"how little code, task 3: one author's rows read, then sync LINQ over them, give the same headlines in all four");

// Task 4 needs SQL Server: it runs when LocalDB can be reached and is reported as skipped when it cannot.
await using (LittleCodeSqlServer? sqlServer = await LittleCodeSqlServer.TryStartAsync(littleCodeToken))
{
	if (sqlServer is not null)
	{
		const string serverConnectionString = LittleCodeSqlServer.ConnectionString;
		IDbConnectionFactory<SqlConnection> serverFactory = new SqlConnectionFactory(serverConnectionString);
		await using HowLittleCode.BlogContext serverEf = new(
			new DbContextOptionsBuilder<HowLittleCode.BlogContext>()
				.UseSqlServer(serverConnectionString)
				.Options);

		const int searchAuthor = 42;
		const string searchTitle = "2";
		const string expectedSearch = "2:42:Post 2:<null>";
		Check(
			HowLittleCode.Fingerprint(await HowLittleCode.SearchPostsOdxAsync(serverFactory, searchAuthor, searchTitle, littleCodeToken)) == expectedSearch
			&& HowLittleCode.Fingerprint(await HowLittleCode.SearchPostsDapperAsync(serverConnectionString, searchAuthor, searchTitle, littleCodeToken)) == expectedSearch
			&& HowLittleCode.Fingerprint(await HowLittleCode.SearchPostsEfAsync(serverEf, searchAuthor, searchTitle, littleCodeToken)) == expectedSearch
			&& HowLittleCode.Fingerprint(await HowLittleCode.SearchPostsAdoAsync(serverConnectionString, searchAuthor, searchTitle, littleCodeToken)) == expectedSearch,
			"how little code, task 4 (SQL Server): the stored procedure with two parameters returns the same row in all four");

		// A large JSON column: the helper, the UTF-8 route, and why FOR JSON is wrapped.
		await using (LargeJsonSqlServer jsonFunction = await LargeJsonSqlServer.StartAsync(littleCodeToken))
		{
			var jsonFactory = new SqlConnectionFactory(serverConnectionString);
			string expectedBody = string.Concat(Enumerable.Repeat(LargeJsonSqlServer.BodyPart, LargeJsonSqlServer.BodyRepeats));
			Post? fromJson = await JsonColumnUse.PostAsync(jsonFactory, 7, littleCodeToken);
			Check(
				fromJson is { Id: 7, Author: 42, Title: "Post 1" } && fromJson.Body == expectedBody,
				"a large JSON column is deserialized whole, past the first buffer");
			Check(
				await JsonColumnUse.PostAsync(jsonFactory, 0, littleCodeToken) is null
				&& await jsonFactory
					.Command("select 1 where 1 = 0")
					.ReadJsonAsync<Post>(JsonSerializerOptions.Web, littleCodeToken) is null,
				"a large JSON column: NULL and no row give default");
			Check(
				await ThrowsAsync<JsonException>(async () => await jsonFactory
					.Command("select cast(N'' as nvarchar(max))")
					.ReadJsonAsync<Post>(JsonSerializerOptions.Web, littleCodeToken)),
				"a large JSON column: an empty string is not JSON and throws JsonException");

			Post? fromUtf8 = await jsonFactory
				.Command("select cast(cast(dbo.PostJson(@id) collate Latin1_General_100_BIN2_UTF8 as varchar(max)) as varbinary(max))")
				.AddParam("id", 7)
				.ExecuteReaderAsync(
					async ValueTask<Post?> (reader) =>
					{
						if (!await reader.ReadAsync(littleCodeToken)) return null;
						await using Stream utf8 = reader.GetStream(0);
						return await JsonSerializer.DeserializeAsync<Post>(utf8, JsonSerializerOptions.Web, littleCodeToken);
					},
					CommandBehavior.SequentialAccess,
					littleCodeToken);
			Check(fromUtf8?.Body == expectedBody, "a large JSON column read asynchronously as UTF-8 bytes gives the same text");

			int forJsonRows = await jsonFactory
				.Command("select replicate(cast(N'x' as nvarchar(max)), 10000) as Body for json path")
				.ExecuteReaderAsync(
					async ValueTask<int> (reader) =>
					{
						int rows = 0;
						while (await reader.ReadAsync(littleCodeToken)) rows++;
						return rows;
					},
					cancellationToken: littleCodeToken);
			Check(forJsonRows > 1, "FOR JSON on its own comes back split over several rows");
			string? fromVariable = await jsonFactory
				.Command("declare @doc nvarchar(max) = (select replicate(cast(N'x' as nvarchar(max)), 10000) as Body for json path); select @doc")
				.ExecuteScalarAsync<string>(littleCodeToken);
			Check(fromVariable?.Length > 10000, "FOR JSON assigned to a variable comes back as one value");
		}

		// What a canceled query throws: SqlClient's own exception from Core, OperationCanceledException from .Try().
		// The query is still running when the token is canceled.
		MappedQuery<Post> slowPosts
			= DbQuery.Text("waitfor delay '00:00:30'; select 1 as Id, 42 as Author, N'Post 1' as Title")
				.Map<Post>()
				.Using(new SqlConnectionFactory(serverConnectionString));
		TimeSpan cancelAfter = TimeSpan.FromSeconds(2);
		using (CancellationTokenSource cancel = new(cancelAfter))
		{
			Check(
				await ThrowsAsync<SqlException>(async () => await slowPosts.ToListAsync(cancel.Token)),
				"Core on SqlClient: a cancel while the command runs is a SqlException");
		}

		using (CancellationTokenSource cancel = new(cancelAfter))
		{
			OperationCanceledException? canceled = null;
			try
			{
				await slowPosts.Try().ToListAsync(cancel.Token);
			}
			catch (OperationCanceledException ex)
			{
				canceled = ex;
			}

			Check(
				canceled?.InnerException is SqlException,
				".Try(): the same cancel is an OperationCanceledException that keeps the SqlException");
		}

		using (CancellationTokenSource cancel = new())
		{
			cancel.Cancel();
			Check(
				await ThrowsAsync<OperationCanceledException>(async () => await slowPosts.ToListAsync(cancel.Token)),
				"Core: a token already canceled is an OperationCanceledException");
		}

		// Output parameters: each sample runs against procedures created in tempdb.
		// Set before OutputParameters is first used: its Blog reads it once.
		Environment.SetEnvironmentVariable(
			OutputParameters.ConnectionVariable,
			serverConnectionString);
		await using OutputParametersSqlServer outputProcedures = await OutputParametersSqlServer.StartAsync(littleCodeToken);
		var createdAt = new DateTime(2026, 1, 2, 3, 4, 5);
		var addPostResult = new OutputParameters.AddPostResult(7, createdAt, 3);
		Check(
			await OutputParameters.Model("T", littleCodeToken) == addPostResult
			&& await OutputParameters.ModelAdHoc("T", littleCodeToken) == addPostResult
			&& await OutputParameters.Typed("T", littleCodeToken) == addPostResult,
			"output parameters: a stored definition, an ad hoc command and typed values read the same model");
		Check(
			await OutputParameters.Named("T", littleCodeToken) == (7, 12.5m, 12.5m)
			&& await OutputParameters.NamedAdHoc("T", littleCodeToken) == (7, 12.5m, 12.5m),
			"output parameters: one value, a decimal and a nullable decimal are read by name, on a definition and ad hoc");
		Check(
			await OutputParameters.Decimals(littleCodeToken) == new OutputParameters.Totals(3, 12.5m),
			"output parameters: a decimal member declares its type with Column");
		Check(
			await OutputParameters.Delete(1, littleCodeToken) == 1,
			"output parameters: a definition reads the return code with ExecuteReturnAsync");
		OutputParameters.PostPage definitionPage = await OutputParameters.Page(1, littleCodeToken);
		OutputParameters.PostPage adHocPage = await OutputParameters.PageAdHoc(1, littleCodeToken);
		Check(
			definitionPage.Total == 42 && adHocPage.Total == 42
			&& definitionPage.Rows.Select(static row => row.Id).SequenceEqual([1, 2])
			&& adHocPage.Rows.Select(static row => row.Id).SequenceEqual([1, 2]),
			"output parameters: a capture on a call of a stored definition and on an ad hoc command give the rows and the output");
		(List<OutputParameters.PostRow> infoRows, OutputParameters.PageInfo info)
			= await OutputParameters.PageWithInfo(1, littleCodeToken);
		Check(
			infoRows.Count == 2 && info == new OutputParameters.PageInfo(42, 5),
			"output parameters: a model capture reads several outputs beside the rows");
		Check(
			(await OutputParameters.Archive(createdAt, littleCodeToken)).Count == 1
			&& (await OutputParameters.ArchiveAdHoc(createdAt, littleCodeToken)).Count == 1,
			"output parameters: CaptureReturn reads the return code beside the rows, on a definition and ad hoc");
		Check(
			await OutputParameters.Insert("T", littleCodeToken) == (-1, 7),
			"output parameters: a captured write on a definition gives its rows affected and the output");
		Check(
			await OutputParameters.Count(littleCodeToken) == (3, 12.5m),
			"output parameters: a captured scalar on a definition gives its value and the output");
		Check(
			await OutputParameters.Names(1, littleCodeToken) == 126
			&& await new OutputParameters.PagePager().PageAsync(1, littleCodeToken) == 42,
			"output parameters: a capture is named by a declared local, an earlier local, a field or a name passed last");
		Check(
			await OutputParameters.Raw("T", littleCodeToken) == (7, 3),
			"output parameters: the raw command reads an output and the return code after it runs");
		using StringWriter exported = new();
		Check(
			await OutputParameters.Export(exported, littleCodeToken) == 2
			&& await OutputParameters.ExportAdHoc(exported, littleCodeToken) == 2
			&& exported.ToString()
				.Split(Environment.NewLine, StringSplitOptions.RemoveEmptyEntries)
				.SequenceEqual(["One", "Two", "One", "Two"]),
			"output parameters: a capture on a stream is filled when the loop ends, on a definition and ad hoc");
	}
}

// Shaping rows: the recipes of the article.
Db.Seed();
await ShapingRows.SeedAsync(connection, CancellationToken.None);
(Tag[] tagsInitializer, Tag[] tagsFactory) = await ShapingRows.NullToEmptyAsync(connection, CancellationToken.None);
Check(
	tagsInitializer is [{ Id: 1, Label: "NEWS", Description: "Weekly" }, { Id: 2, Label: "", Description: "" }],
	"a NULL keeps the initializer of a non-nullable member and the converter is not called for it");
Check(
	tagsFactory is [{ Id: 1, Label: "NEWS", Description: "Weekly" }, { Id: 2, Label: "", Description: "" }],
	"a factory parameter declared string? receives null for a NULL, so the function can write ?? \"\"");
(PostStamp[] stampsAfterClose, PostStampInit[] stampsInQuery) = await ShapingRows.ValueFromOutsideAsync(connection, CancellationToken.None);
Check(
	stampsAfterClose.Length == 5 && stampsAfterClose.All(static stamp => stamp.Serial == "S-100"),
	"a value from outside the row is set on the rows after the close");
Check(
	stampsInQuery.Length == 5 && stampsInQuery.All(static stamp => stamp.Serial == "S-100") && stampsInQuery[2] is { Id: 3, Title: "Post 3" },
	"a value from outside the row can come back from the query as a column");
(Author[] authorsIgnored, Author[] authorsListed, Author[] authorsNoEditorColumn) = await ShapingRows.ChooseWhatIsReadAsync(connection, CancellationToken.None);
Check(
	authorsIgnored is [{ Handle: "ada", City: "", Editor: "Kim" }, { Handle: "grace", City: "", Editor: "Lee" }],
	"a null column in the map leaves the member unmapped although a column of its name exists");
Check(
	authorsListed is [{ Handle: "ada", City: "", Editor: "Kim" }, { Handle: "grace", City: "", Editor: "Lee" }],
	"a factory map fills only what its function takes: the city column is read by nobody");
Check(
	authorsNoEditorColumn is [{ Handle: "ada", Editor: "unknown" }, { Handle: "grace", Editor: "unknown" }],
	"a factory parameter no column feeds is null (its default) and nothing throws");
(StrictAuthor[] strictFound, ValueMappingException? strictMissing) = await ShapingRows.StrictAsync(connection, CancellationToken.None);
Check(
	strictFound is [{ Handle: "ada", Editor: "Kim" }, { Handle: "grace", Editor: "Lee" }],
	"a required member is mapped when a column feeds it");
Check(
	strictMissing is { PropertyName: "Handle" },
	"a result with no column for a required member throws ValueMappingException at its first row");
(WideReading wide, WideEnds wideEnds) = await ShapingRows.WideAsync(connection, CancellationToken.None);
Check(
	wide.Channel01 == 1 && wide.Channel09 == 9 && wide.Channel17 == 17,
	"a record with 17 constructor parameters maps through Map<T>()");
Check(
	wideEnds == new WideEnds(1, 17),
	"a factory with 17 parameters maps too");
(Post[] filterInSql, Post[] filterAfterClose, Post[] filterBusy, Post[] filterWithNulls) = await ShapingRows.FilterAsync(connection, CancellationToken.None);
Check(
	filterInSql.Select(static post => post.Id).SequenceEqual([3, 4, 5]),
	"a filter in the query's WHERE returns only the wanted rows");
Check(
	filterAfterClose.Select(static post => post.Id).SequenceEqual([3, 4, 5]),
	"a filter over the array after the close returns the wanted rows");
Check(
	filterWithNulls.Length == 5 && filterWithNulls.Count(static post => post is null) == 2 && filterBusy.Select(static post => post.Id).SequenceEqual([3, 4, 5]),
	"a factory that returns null leaves a null in the result for each skipped row, and the list is filtered after the close");
(long? lastNone, long? lastSome) = await ShapingRows.OneNamedColumnAsync(connection, CancellationToken.None);
Check(
	lastNone is null && lastSome == 3,
	"Map<long?>() over one selected column gives null for a NULL and the value otherwise");
Check(
	ShapingRows.SingleValueFactoryIsRejected(),
	"a factory map for a single value is rejected: a single value is not a row model");

// No service layer: the controllers and the article's tests, on a test server.
Db.Seed();
await NoServiceLayerChecks.RunAsync(Check);
await NoServiceLayerLifetimeChecks.RunAsync(Check);
await ReturnedBufferChecks.RunAsync(Check);
await Samples.Unions.UnionsChecks.RunAsync(Check);

// Definition-first: the same queries declared once (Defined.cs).
Db.Seed();
Check((await new DefinedPostQueries(factory).ByAuthorAsync(42, CancellationToken.None)).Select(p => p.Id).SequenceEqual([1, 2, 3]), "a declared query returns the rows of the ad hoc one");
Check((await DefinedOwnConnection.ByAuthorAsync(Db.ConnectionString, 7, CancellationToken.None)).Select(p => p.Id).SequenceEqual([4, 5]), "a declared query runs on a connection you own");
await DefinedTransactions.InsertInTransactionAsync(factory, CancellationToken.None);
Check(await factory.Command("select count(*) from posts where id = 100").ExecuteScalarAsync<int>() == 1, "a declared write runs on a transaction and commits with it");
await factory.Command("delete from posts where id = 100").ExecuteNonQueryAsync();
(Post? definedFirst, Post? definedSingle) = await DefinedTerminals.FirstAndSingleAsync(factory, CancellationToken.None);
Check(definedFirst?.Id == 1 && definedSingle?.Id == 2, "a declared query: FirstOrDefaultAsync and SingleOrDefaultAsync");
long definedNewId = await DefinedTerminals.AddDraftAsync(factory, CancellationToken.None);
Check(definedNewId > 5 && await factory.Command("select count(*) from posts where id = @id").AddParam("id", definedNewId).ExecuteScalarAsync<int>() == 1, "a declared insert and select of the new id: SingleAsync");
await factory.Command("delete from posts where id = @id").AddParam("id", definedNewId).ExecuteNonQueryAsync();
Check((await DefinedTerminals.PageAsync(factory, 1, 2, CancellationToken.None)).Select(p => p.Id).SequenceEqual([2, 3]), "a declared query is paged where it runs");
Dictionary<int, string> definedBodies = await DefinedTerminals.BodiesAsync(factory, CancellationToken.None);
Check(definedBodies.Count == 5 && definedBodies[1] == "Body 1" && definedBodies[2].Length == 0, "a declared query builds a dictionary with a key and a value selector");
Check(await DefinedTerminals.StopAtAsync(factory, "Post 3", CancellationToken.None) == 3, "a declared query streams and stops early");
using (PooledBuffer<Post> definedBuffer = DefinedBuffers.LatestPosts(factory, CancellationToken.None))
{
	Check((await definedBuffer.Items).Count == 5, "a declared query into a pooled buffer");
}

Check((await DefinedBuffers.PageIdsAsync(factory, CancellationToken.None)).SequenceEqual([2, 3]), "a declared query into a pooled buffer, skipped and taken");
List<int> definedStreamIds = [];
await foreach (Post post in DefinedBuffers.LatestStream(factory, CancellationToken.None))
	definedStreamIds.Add(post.Id);

Check(definedStreamIds.SequenceEqual([1, 2, 3, 4, 5]), "a declared query into a pooled stream");
Check((await DefinedAsyncReads.LatestAsync(factory, CancellationToken.None)).Count == 5, "a declared query that opts in to AsyncReads");
Check((await DefinedShaping.AuthorsAsync(factory, CancellationToken.None)) is [{ Handle: "ada", City: "", Editor: "Kim" }, { Handle: "grace", City: "", Editor: "Lee" }], "a declared query with a declared RowMap leaves the member unmapped");
(int definedPosts, long definedByAuthor, int definedTouched) = await DefinedScalars.CountsAsync(factory, 42, CancellationToken.None);
Check(definedPosts == 5 && definedByAuthor == 3 && definedTouched == 3, "declared scalars and a declared write");

Console.WriteLine($"All {checks} sample checks passed.");
return 0;

static bool Throws<TException>(Action action) where TException : Exception
{
	try
	{
		action();
		return false;
	}
	catch (TException)
	{
		return true;
	}
}

static string Describe(IEnumerable<Post> posts)
	=> string.Join(
		"|",
		posts.Select(static p => $"{p.Id}:{p.Title}"));

static async Task<bool> ThrowsAsync<TException>(Func<Task> action) where TException : Exception
{
	try
	{
		await action();
		return false;
	}
	catch (TException)
	{
		return true;
	}
}
