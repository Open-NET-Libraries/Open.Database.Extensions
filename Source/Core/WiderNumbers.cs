using System.Globalization;

namespace Open.Database.Extensions;

/// <summary>
/// Sends a number whose type a provider refuses (<see cref="sbyte"/>, <see cref="ushort"/> or <see cref="uint"/>, or an enum of one)
/// as the larger type that holds every value of it: an <see cref="int"/> or a <see cref="long"/>, the same types that <c>AddParam(name, value)</c> on a command sends.
/// </summary>
/// <remarks>
/// Only for the commands of a provider package that turned on <see cref="CommandSwitches.WidensNumbers"/>.
/// A <see cref="ulong"/> is left as it is: no integer type holds every value of it, so the caller chooses.
/// </remarks>
static class WiderNumbers
{
	/// <summary>Gets the value to send: the same number in a larger type where the provider needs it; otherwise, the value itself.</summary>
	/// <param name="value">The value of the parameter.</param>
	/// <param name="commandType">The exact type of the provider's command.</param>
	/// <returns>The value to give the provider.</returns>
	public static object? Value(object? value, Type commandType)
	{
		if (value is null) return null;

		TypeCode code = Type.GetTypeCode(value.GetType());
		if (code is not (TypeCode.SByte or TypeCode.UInt16 or TypeCode.UInt32)
			|| !ProviderCommands.Has(commandType, CommandSwitches.WidensNumbers))
		{
			return value;
		}

		// The cast to object keeps each result its own type: without it the int would become a long.
		return code is TypeCode.UInt32
			? (object)Convert.ToInt64(value, CultureInfo.InvariantCulture)
			: Convert.ToInt32(value, CultureInfo.InvariantCulture);
	}

	/// <summary>Gets the database type to send, for a parameter whose value does not say it (a <c>NULL</c> or an output).</summary>
	/// <param name="type">The database type of the CLR type.</param>
	/// <param name="commandType">The exact type of the provider's command.</param>
	/// <returns>The database type to give the provider.</returns>
	public static DbType DbTypeOf(DbType type, Type commandType)
		=> type is DbType.SByte or DbType.UInt16 or DbType.UInt32
			&& ProviderCommands.Has(commandType, CommandSwitches.WidensNumbers)
				? type is DbType.UInt32 ? DbType.Int64 : DbType.Int32
				: type;
}
