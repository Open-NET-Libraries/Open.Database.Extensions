namespace Open.Database.Extensions;

// Consumed by Open.Database.Extensions.MSSqlClient, which registers itself here, and by Core's source generator, which finds
// the packages to switch on by ParamTypeProviderAttribute: a change to either type is a change to those.

/// <summary>The one provider package that is switched on.</summary>
static class ProviderParamTypes
{
	static ProviderParamType? _current;

	/// <summary>Gets the provider: <see langword="null"/> until one registers, and that one ever after.</summary>
	public static ProviderParamType? Current => Volatile.Read(ref _current);

	/// <summary>Registers a provider; the first one stays.</summary>
	public static void Register(ProviderParamType provider)
		=> Interlocked.CompareExchange(ref _current, provider, null);

	/// <summary>For tests only: puts another provider in place, and returns the one that was there.</summary>
	public static ProviderParamType? Swap(ProviderParamType? provider)
		=> Interlocked.Exchange(ref _current, provider);
}

/// <summary>
/// Marks a provider package's assembly, so the source generator can switch the package on in a project that references it.
/// </summary>
/// <param name="switchOn">A public type of the package: running its module initializer registers the provider.</param>
[AttributeUsage(AttributeTargets.Assembly)]
sealed class ParamTypeProviderAttribute(Type switchOn) : Attribute
{
	public Type SwitchOn { get; } = switchOn;
}
