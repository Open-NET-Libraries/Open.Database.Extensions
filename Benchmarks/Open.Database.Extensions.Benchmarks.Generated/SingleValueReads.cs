using Open.Database.Extensions.Synchronous;

namespace Open.Database.Extensions.Benchmarks.Generated;

/// <summary>The ODX rungs of the single-value gate table: column 0 of every row.</summary>
public static class SingleValueReads
{
	/// <summary>The hand-written selector.</summary>
	public static List<int> Hand(IExecuteReader command)
		=> command.Map(static r => r.GetInt32(0)).ToList();

	/// <summary>The A/A control: the same selector, compiled as a method of its own.</summary>
	public static List<int> HandCopy(IExecuteReader command)
		=> command.Map(static r => r.GetInt32(0)).ToList();

	/// <summary><c>Map&lt;int&gt;()</c> as shipped: the generator declines a single value, so the runtime map reads it.</summary>
	public static List<int> Shipped(IExecuteReader command)
		=> command.Map<int>().ToList();
}
