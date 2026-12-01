using Microsoft.Data.Sqlite;
using System.ComponentModel.DataAnnotations.Schema;

namespace Open.Database.Extensions.Generator.Tests;

// The Map<T>() the query types declare themselves (DbQuery, DbQuery<TParams>, DbQueryUsing, DbQueryCall): intercepted as the extensions are,
// and equal to the same type's Map(RowMap<T>.Default).

/// <summary>No annotations: matched by name.</summary>
public sealed class QueryRow
{
	public int Id { get; set; }
	public string Name { get; set; } = "";
	public int? Rank { get; set; }
}

/// <summary>Every column's ordinal declared: read by position.</summary>
public sealed class OrderedQueryRow
{
	[Column(Order = 0)]
	public int Id { get; set; }

	[Column(Order = 1)]
	public string Name { get; set; } = "";

	[Column(Order = 2)]
	public int? Rank { get; set; }
}

public partial class ParityTests
{
	const string QueryRows = "select 1 as Id, 'a' as Name, 7 as Rank union all select 2, 'b', null order by Id";
	const string OneQueryRow = "select @id as Id, 'a' as Name, null as Rank";

	// A parameter type only this class can name, as a repository declares one.
	readonly record struct ById(int Id);

	static SqliteConnection Memory()
	{
		var connection = new SqliteConnection("Data Source=:memory:");
		connection.Open();
		return connection;
	}

	/// <summary>One intercepted call, one result set served by generated code, the rows of the runtime map.</summary>
	static void QueryParity<T>(Func<List<T>> runtime, Func<List<T>> generated, int rows)
	{
		List<T> expected = runtime();
		var start = Counts.Now();
		List<T> actual = generated();
		Served(Counts.Now().Since(start));
		Parity.SameRows(expected, actual);
		Assert.Equal(rows, actual.Count);
	}

	[Fact]
	public void DbQuery_definition_is_served()
	{
		using SqliteConnection connection = Memory();
		DbQuery query = DbQuery.Text(QueryRows);

		QueryParity(
			() => query.Map(RowMap<QueryRow>.Default).Using(connection).ToList(),
			() => query.Map<QueryRow>().Using(connection).ToList(),
			2);

		// On the value a factory returns, with no variable, and a model read by position.
		QueryParity(
			() => query.Map(RowMap<OrderedQueryRow>.Default).Using(connection).ToList(),
			() => DbQuery.Text(QueryRows).Map<OrderedQueryRow>().Using(connection).ToList(),
			2);
	}

	[Fact]
	public void A_definition_mapped_once_serves_every_call()
	{
		using SqliteConnection connection = Memory();
		var start = Counts.Now();
		MappedDbQuery<QueryRow> mapped = DbQuery.Text(QueryRows).Map<QueryRow>();
		Assert.Equal(2, mapped.Using(connection).ToList().Count);
		Assert.Equal(2, mapped.Using(connection).ToList().Count);
		Counts c = Counts.Now().Since(start);
		Assert.True(c.Intercepted == 1 && c.Served == 2 && c.Declined == 0, c.ToString());
	}

	[Fact]
	public void Typed_definition_with_a_private_parameter_type_is_served()
	{
		using SqliteConnection connection = Memory();
		DbQuery<ById> query = DbQuery.Text(OneQueryRow).Params<ById>();

		QueryParity(
			() => query.Map(RowMap<QueryRow>.Default).Using(connection).AddParams(new(3)).ToList(),
			() => query.Map<QueryRow>().Using(connection).AddParams(new(3)).ToList(),
			1);
	}

	[Fact]
	public void Typed_definition_inside_a_generic_method_is_served()
	{
		using SqliteConnection connection = Memory();

		QueryParity(
			() => DbQuery.Text(OneQueryRow).Params<ById>().Map(RowMap<QueryRow>.Default).Using(connection).AddParams(new(4)).ToList(),
			() => MapTyped(DbQuery.Text(OneQueryRow).Params<ById>()).Using(connection).AddParams(new(4)).ToList(),
			1);

		static MappedDbQuery<TValues, QueryRow> MapTyped<TValues>(DbQuery<TValues> query)
			where TValues : struct, IEquatable<TValues>
			=> query.Map<QueryRow>();
	}

	[Fact]
	public void DbQueryUsing_is_served_from_a_value_a_variable_and_an_in_parameter()
	{
		using SqliteConnection connection = Memory();
		DbQuery query = DbQuery.Text(QueryRows);
		DbQueryUsing bound = query.Using(connection);
		List<QueryRow> Runtime() => query.Using(connection).Map(RowMap<QueryRow>.Default).ToList();

		QueryParity(Runtime, () => query.Using(connection).Map<QueryRow>().ToList(), 2);
		QueryParity(Runtime, () => bound.Map<QueryRow>().ToList(), 2);
		QueryParity(Runtime, () => FromIn(bound), 2);

		static List<QueryRow> FromIn(in DbQueryUsing source) => source.Map<QueryRow>().ToList();
	}

	[Fact]
	public void DbQueryCall_is_served_from_a_value_and_a_variable()
	{
		using SqliteConnection connection = Memory();
		DbQuery query = DbQuery.Text(OneQueryRow);
		DbQueryCall call = query.Using(connection).AddParam("id", 5);
		List<QueryRow> Runtime() => query.Using(connection).AddParam("id", 5).Map(RowMap<QueryRow>.Default).ToList();

		QueryParity(Runtime, () => query.Using(connection).AddParam("id", 5).Map<QueryRow>().ToList(), 1);
		QueryParity(Runtime, () => call.Map<QueryRow>().ToList(), 1);
	}

	[Fact]
	public void A_default_bound_query_throws_as_the_runtime_map_does()
	{
		Parity.SameError(
			Catch(() => default(DbQueryUsing).Map(RowMap<QueryRow>.Default)),
			Catch(() => default(DbQueryUsing).Map<QueryRow>()));
		Parity.SameError(
			Catch(() => default(DbQueryCall).Map(RowMap<QueryRow>.Default)),
			Catch(() => default(DbQueryCall).Map<QueryRow>()));
	}

	[Fact]
	public void A_single_value_on_a_query_is_not_intercepted()
	{
		using SqliteConnection connection = Memory();
		var start = Counts.Now();
		Assert.Equal([1, 2], DbQuery.Text(QueryRows).Map<int>().Using(connection).ToList());
		Assert.Equal([1, 2], DbQuery.Text(QueryRows).Using(connection).Map<int>().ToList());
		Assert.Equal(0, Counts.Now().Since(start).Intercepted);
	}
}
