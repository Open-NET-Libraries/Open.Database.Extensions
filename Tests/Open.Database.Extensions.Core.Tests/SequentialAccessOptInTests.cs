#nullable enable

using Open.Database.Extensions.Synchronous;
using System.Buffers;

namespace Open.Database.Extensions.Tests;

// The library reads with CommandBehavior.Default; SequentialAccess() is the one way to ask a reader for sequential access.
// It is on a command (every reader it opens) and on every mapped view and definition.
[ExcludeFromCodeCoverage]
public static class SequentialAccessOptInTests
{
	static CancellationToken Ct => TestContext.Current.CancellationToken;

	// A reader that reports its column types, as the DataTable terminals need.
	static DataTableReader OneRow()
	{
		var table = new DataTable();
		table.Columns.Add("Id", typeof(int));
		table.Rows.Add(1);
		return table.CreateDataReader();
	}

	// An expressive command whose readers record what they were asked for. The connection is open, so nothing adds CloseConnection.
	static ExpressiveDbCommand Expressive(out List<CommandBehavior> behaviors)
	{
		var command = new FakeDbCommand(null, OneRow);
		var connection = new DerivedParameterNameTests.OpenDbConnection(command);
		command.Connection = connection;
		behaviors = command.Behaviors;
		return connection.Command("select Id from t");
	}

	static FakeDbCommand Raw()
	{
		var connection = new FakeDbConnection();
		connection.SetState(ConnectionState.Open);
		return new FakeDbCommand(connection, static () => FakeReader.CreateDb(["Id"], [1]));
	}

	static bool Sequential(CommandBehavior behavior) => behavior.HasFlag(CommandBehavior.SequentialAccess);

	[Fact]
	public static async Task WithoutTheCall_NothingAsksForSequentialAccess()
	{
		ExpressiveDbCommand command = Expressive(out List<CommandBehavior> behaviors);

		command.Map<int>().ToList();
		command.Map(static r => r.GetInt32(0)).ToList();
		await command.Map<int>().ToListAsync(Ct);
		await command.Map<int>().AnyAsync(Ct);
		await command.Map<int>().CountAsync(Ct);
		command.ExecuteReader(static r => r.Read());
		await command.ExecuteReaderAsync(static r => r.Read(), cancellationToken: Ct);
		command.LoadTable();
		command.LoadTables();

		Assert.Equal(9, behaviors.Count);
		Assert.DoesNotContain(behaviors, Sequential);
	}

	[Fact]
	public static async Task OnTheCommand_EveryReaderItOpensIsSequential()
	{
		ExpressiveDbCommand command = Expressive(out List<CommandBehavior> behaviors);
		Assert.Same(command, command.SequentialAccess());

		command.Map<int>().ToList();
		command.Map(static r => r.GetInt32(0)).ToList();
		await command.Map<int>().ToListAsync(Ct);
		await command.Map<int>().AnyAsync(Ct);
		await command.Map<int>().CountAsync(Ct);
		command.ExecuteReader(static r => r.Read());
		await command.ExecuteReaderAsync(static r => r.Read(), cancellationToken: Ct);
		command.LoadTable();
		command.LoadTables();

		Assert.Equal(9, behaviors.Count);
		Assert.All(behaviors, static b => Assert.True(Sequential(b)));
	}

	[Fact]
	public static void OnTheCommand_TheCallersOwnFlagsStay()
	{
		ExpressiveDbCommand command = Expressive(out List<CommandBehavior> behaviors);

		command.SequentialAccess().ExecuteReader(static r => r.Read(), CommandBehavior.SingleResult);

		Assert.Equal(CommandBehavior.SingleResult | CommandBehavior.SequentialAccess, Assert.Single(behaviors));
	}

	[Fact]
	public static async Task OnEveryMappedView_InAnyOrder_ItReachesTheReader()
	{
		ExpressiveDbCommand command = Expressive(out List<CommandBehavior> behaviors);
		FakeDbCommand raw = Raw();
		IDbCommand plain = raw;

		command.Map<int>().SequentialAccess().ToList();
		command.Map<int>().Skip(0).SequentialAccess().ToList();
		command.Map<int>().Take(1).SequentialAccess().ToList();
		command.Map<int>().SequentialAccess().Skip(0).Take(1).ToList();
		command.Map<int>().SequentialAccess().SingleResult().FirstOrDefault();
		await command.Map<int>().SequentialAccess().AsyncReads().ToListAsync(Ct);
		await command.Map<int>().SequentialAccess().CountAsync(Ct);
		plain.Map<int>().SequentialAccess().ToList();
		plain.Map(static r => r.GetInt32(0)).SingleResult().SequentialAccess().ToList();

		Assert.Equal(7, behaviors.Count);
		Assert.Equal(2, raw.Behaviors.Count);
		Assert.All(behaviors.Concat(raw.Behaviors), static b => Assert.True(Sequential(b)));
		Assert.Equal(CommandBehavior.SingleResult | CommandBehavior.SingleRow | CommandBehavior.SequentialAccess, behaviors[4]);
	}

	[Fact]
	public static void OnAQuery_ItDoesNotChangeTheCommand()
	{
		ExpressiveDbCommand command = Expressive(out List<CommandBehavior> behaviors);

		command.Map<int>().SequentialAccess().ToList();
		command.Map<int>().ToList();

		Assert.True(Sequential(behaviors[0]));
		Assert.False(Sequential(behaviors[1]));
	}

	[Fact]
	public static void OnADefinition_ItReachesItsQueries()
	{
		var command = new FakeDbCommand(null, static () => FakeReader.CreateDb(["Id"], [1]));
		var connection = new DerivedParameterNameTests.OpenDbConnection(command);
		command.Connection = connection;
		MappedDbQuery<int> definition = DbQuery.Text("select Id from t").Map<int>();

		definition.SequentialAccess().Using(connection).ToList();
		definition.Using(connection).SequentialAccess().ToList();
		definition.SequentialAccess().SingleResult().Using(connection).ToList();
		definition.Using(connection).ToList();

		Assert.Equal([true, true, true, false], command.Behaviors.Select(Sequential));
	}

	[Fact]
	public static async Task TheViewsOtherChoices_DoNotDropIt()
	{
		ExpressiveDbCommand command = Expressive(out List<CommandBehavior> behaviors);
		FakeDbCommand raw = Raw();
		IDbCommand plain = raw;

		command.Map<int>().SequentialAccess().UsePool(ArrayPool<int>.Shared, false).ToList();
		await plain.Map<int>().SequentialAccess().ToListAsync(Ct);

		Assert.All(behaviors.Concat(raw.Behaviors), static b => Assert.True(Sequential(b)));
		Assert.Equal(2, behaviors.Count + raw.Behaviors.Count);

		// CancelOnEarlyStop() asks the command for its parameters, which this fake has none of: the queries are compared instead.
		MappedQuery<int> query = command.Map<int>();
		Assert.Equal(query.CancelOnEarlyStop().SequentialAccess(), query.SequentialAccess().CancelOnEarlyStop());
		Assert.NotEqual(query.CancelOnEarlyStop(), query.SequentialAccess().CancelOnEarlyStop());
	}

	// Unlike AsyncReads(), which Map() takes from the command, this is asked when the reader is opened.
	[Fact]
	public static void OnTheCommand_ItReachesAViewMadeBefore()
	{
		ExpressiveDbCommand command = Expressive(out List<CommandBehavior> behaviors);
		MappedQuery<int> view = command.Map<int>();

		command.SequentialAccess();
		view.ToList();

		Assert.True(Sequential(Assert.Single(behaviors)));
	}

	readonly record struct Key(int Id);

	[Fact]
	public static void OnATypedOrUnboundDefinition_ItIsTheSameAsOnTheQuery()
	{
		var connection = new FakeDbConnection();
		MappedDbQuery<int> definition = DbQuery.Text("select Id from t where Id = @Id").Map<int>();
		MappedDbQuery<Key, int> typed = definition.Params<Key>();

		Assert.Equal(
			typed.Using(connection).AddParams(new Key(1)).SequentialAccess(),
			typed.SequentialAccess().Using(connection).AddParams(new Key(1)));
		Assert.NotEqual(
			typed.Using(connection).AddParams(new Key(1)),
			typed.SequentialAccess().Using(connection).AddParams(new Key(1)));
		Assert.Equal(
			definition.AddParam("Id", 1).Using(connection).SequentialAccess(),
			definition.SequentialAccess().AddParam("Id", 1).Using(connection));
		Assert.NotEqual(
			definition.AddParam("Id", 1).Using(connection),
			definition.SequentialAccess().AddParam("Id", 1).Using(connection));
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public static void TheDataTableTerminalsOfARawCommand_DefaultToDefaultAccess(bool every)
	{
		var connection = new FakeDbConnection();
		connection.SetState(ConnectionState.Open);
		var command = new FakeDbCommand(connection, OneRow);
		IDbCommand raw = command;

		if (every) raw.ToDataTables();
		else raw.ToDataTable();

		Assert.Equal(CommandBehavior.Default, Assert.Single(command.Behaviors));
	}

	[Fact]
	public static void TwoQueriesThatDifferOnlyInIt_AreNotEqual()
	{
		ExpressiveDbCommand command = Expressive(out _);
		MappedQuery<int> query = command.Map<int>();

		Assert.NotEqual(query, query.SequentialAccess());
		Assert.Equal(query.SequentialAccess(), query.SequentialAccess());
	}
}
