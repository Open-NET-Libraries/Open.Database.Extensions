using System.Diagnostics;

namespace Open.Database.Extensions;

// Consumed by Open.Database.Extensions.MSSqlClient, which registers its command type here: a change to a member of
// either type is a change to it (CI's contract check follows both).

/// <summary>
/// What Core does differently from ADO.NET's default for the commands of one provider. Every switch is off until a provider package turns it on.
/// </summary>
[Flags]
enum CommandSwitches
{
	/// <summary>Nothing: the command is run as ADO.NET describes.</summary>
	None = 0,

	/// <summary>An asynchronous scalar is read through a reader, in the steps of the provider's own <c>ExecuteScalarAsync</c>.</summary>
	ScalarThroughReader = 1,

	/// <summary>The provider never writes into the object it was given as a parameter's <c>Value</c>, so one box may be given to every call.</summary>
	SharesBoxes = 2,

	/// <summary>The provider refuses an <c>sbyte</c>, a <c>ushort</c> and a <c>uint</c>: each is sent as the larger type that holds every value of it.</summary>
	WidensNumbers = 4,
}

/// <summary>
/// The switches that provider packages have turned on, for each command type.
/// </summary>
/// <remarks>
/// Core names no provider, and asks no command for its name or version. A provider package that knows its command is safe to treat
/// in a way ADO.NET does not promise registers the type, and only that exact type: a type that derives from it, such as a wrapper, is not registered.
/// </remarks>
static class ProviderCommands
{
	// One entry for each command type that is asked about, and none outlives its type.
	static readonly ConditionalWeakTable<Type, StrongBox<int>> Types = new();

	static readonly ConditionalWeakTable<Type, StrongBox<int>>.CreateValueCallback Create = static _ => new();

	/// <summary>Turns switches on for the commands of a type, keeping the ones already on.</summary>
	/// <param name="commandType">The exact type of the provider's command.</param>
	/// <param name="switches">The switches to turn on.</param>
	public static void Register(Type commandType, CommandSwitches switches)
	{
		Debug.Assert(typeof(DbCommand).IsAssignableFrom(commandType));
		StrongBox<int> entry = Types.GetValue(commandType, Create);
		int seen;
		do
		{
			seen = Volatile.Read(ref entry.Value);
		}
		while (Interlocked.CompareExchange(ref entry.Value, seen | (int)switches, seen) != seen);
	}

	/// <summary>Determines whether every switch asked about is on for the commands of a type.</summary>
	/// <param name="commandType">The exact type of the command.</param>
	/// <param name="switch">The switch, or the switches that must all be on. <see cref="CommandSwitches.None"/> is never on.</param>
	/// <returns><see langword="true"/> if a provider package turned them all on for this type; otherwise, <see langword="false"/>.</returns>
	public static bool Has(Type commandType, CommandSwitches @switch)
		=> @switch != CommandSwitches.None
		&& (Volatile.Read(ref Types.GetValue(commandType, Create).Value) & (int)@switch) == (int)@switch;
}
