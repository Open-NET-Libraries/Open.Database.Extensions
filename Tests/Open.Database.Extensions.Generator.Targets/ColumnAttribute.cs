#if !NET
// ODX and its generator know the attribute by its name. Declared here so that netstandard needs no package for a model that states its ordinals.
namespace System.ComponentModel.DataAnnotations.Schema;

[AttributeUsage(AttributeTargets.Property)]
sealed class ColumnAttribute : Attribute
{
	public int Order { get; set; } = -1;
}
#endif
