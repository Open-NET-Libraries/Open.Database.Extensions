using System;
using System.ComponentModel.DataAnnotations.Schema;
using System.Data;
using System.Data.Common;

namespace Open.Database.Extensions.Generator.Targets;

/// <summary>One Map&lt;T&gt;() call per receiver the generator serves, over the model shapes whose generated code differs.</summary>
public static class Calls
{
	static readonly DbQuery Query = DbQuery.Text("SELECT 1");

	/// <summary>The reader and command receivers.</summary>
	public static object[] OverAdoNet(IDataReader reader, IDbCommand command, IExecuteReader executor)
		=> [reader.Map<Plain>(), command.Map<Built>(), executor.Map<Declared>()];

	/// <summary>The query receivers.</summary>
	public static object[] OverQueries(DbConnection connection)
		=>
		[
			Query.Map<Plain>(),
			Query.Params<Args>().Map<Plain>(),
			Query.Using(connection).AddParam("a", 1).Map<Partly>(),
			Query.Using(connection).Map<Built>(),
		];
}

/// <summary>Settable properties, matched by name.</summary>
public sealed class Plain
{
	/// <summary>A value that is never NULL.</summary>
	public int Id { get; set; }

	/// <summary>A reference that may be NULL.</summary>
	public string? Name { get; set; }

	/// <summary>A value that may be NULL.</summary>
	public DateTime? Created { get; set; }

	/// <summary>An enum.</summary>
	public DayOfWeek Day { get; set; }

	/// <summary>A byte array.</summary>
	public byte[]? Data { get; set; }
}

/// <summary>Built by its constructor.</summary>
public sealed class Built(int id, string? name)
{
	/// <summary>The id.</summary>
	public int Id { get; } = id;

	/// <summary>The name.</summary>
	public string? Name { get; } = name;
}

/// <summary>Every column's ordinal declared.</summary>
public sealed class Declared
{
	/// <summary>The first column.</summary>
	[Column(Order = 0)]
	public int Id { get; set; }

	/// <summary>The second column.</summary>
	[Column(Order = 1)]
	public string? Name { get; set; }
}

/// <summary>A partial model, which another generator could add to.</summary>
public sealed partial class Partly
{
	/// <summary>The id.</summary>
	public int Id { get; set; }
}

/// <summary>The parameters of the typed query.</summary>
public readonly record struct Args
{
	/// <summary>The value.</summary>
	public int Value { get; }
}
