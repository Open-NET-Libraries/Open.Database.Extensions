using System.Reflection;
using System.Reflection.Emit;

namespace Open.Database.Extensions.Tests;

#nullable enable

// The instructions of a compiled method, read one by one: an operand's bytes are never taken for an instruction.
[ExcludeFromCodeCoverage]
static class ParamTypeGateIl
{
	static readonly Dictionary<short, OpCode> Codes = typeof(OpCodes)
		.GetFields(BindingFlags.Public | BindingFlags.Static)
		.Select(f => (OpCode)f.GetValue(null)!)
		.ToDictionary(c => c.Value);

	/// <summary>Gets each instruction with its operand when that is a 4-byte token, else 0.</summary>
	public static IEnumerable<(OpCode Code, int Token)> Read(MethodBase method)
	{
		byte[] il = method.GetMethodBody()!.GetILAsByteArray()!;
		for (int at = 0; at < il.Length;)
		{
			short value = il[at++];
			if (value == 0xFE) value = unchecked((short)(0xFE00 | il[at++]));

			OpCode code = Codes[value];
			int operand = code.OperandType switch
			{
				OperandType.InlineNone => 0,
				OperandType.ShortInlineBrTarget or OperandType.ShortInlineI or OperandType.ShortInlineVar => 1,
				OperandType.InlineVar => 2,
				OperandType.InlineI8 or OperandType.InlineR => 8,
				OperandType.InlineSwitch => 4 + (4 * BitConverter.ToInt32(il, at)),
				_ => 4,
			};

			yield return (code, operand == 4 ? BitConverter.ToInt32(il, at) : 0);
			at += operand;
		}
	}
}
