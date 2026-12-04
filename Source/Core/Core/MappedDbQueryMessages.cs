namespace Open.Database.Extensions;

/// <summary>
/// The messages of the checks on a query mapped from a definition: one text for each fact,
/// used by every place that makes the check.
/// </summary>
internal static class MappedDbQueryMessages
{
	/// <summary>A parameter is added after Map to a query that does not come from a definition.</summary>
	public const string NotFromADefinition
		= "AddParam after Map applies only to a query made from a DbQuery definition; "
		+ "for a command, call AddParam before Map.";
}