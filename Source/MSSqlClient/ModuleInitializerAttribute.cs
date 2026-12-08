#if !NET5_0_OR_GREATER
namespace System.Runtime.CompilerServices;

// .NET Framework has no such attribute; the compiler takes this one and the runtime runs the module initializer.
[AttributeUsage(AttributeTargets.Method, Inherited = false)]
sealed class ModuleInitializerAttribute : Attribute;
#endif
