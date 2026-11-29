using System.Linq.Expressions;

namespace Open.Database.Extensions;

/// <summary>The member scan for <c>AddParams(object)</c>.</summary>
static class ParamSource
{
	/// <summary>Finds the public instance properties and fields of a type and compiles a getter for each.</summary>
	/// <typeparam name="TSource">The type the getters take: <paramref name="type"/> itself, or a base of it, in which case each getter casts.</typeparam>
	/// <param name="type">The type whose members are read.</param>
	/// <returns>The names, getters and types of the members, in the same order.</returns>
	public static (string[] Names, Func<TSource, object?>[] Getters, Type[] Types) Scan<TSource>(Type type)
	{
		var names = new List<string>();
		var getters = new List<Func<TSource, object?>>();
		var types = new List<Type>();
		var seen = new HashSet<string>(StringComparer.Ordinal);
		ParameterExpression source = Expression.Parameter(typeof(TSource), "source");
		Expression instance = type == typeof(TSource) ? source : Expression.Convert(source, type);

		foreach (MemberInfo member in type.GetMembers(BindingFlags.Public | BindingFlags.Instance))
		{
			// Readable properties without index parameters, and fields; a member hidden by name keeps the first.
			bool usable = member is PropertyInfo { CanRead: true } property
				? property.GetIndexParameters().Length == 0 && property.GetGetMethod() is not null
				: member is FieldInfo;
			if (!usable || !seen.Add(member.Name)) continue;

			Expression value = Expression.Convert(Expression.MakeMemberAccess(instance, member), typeof(object));
			names.Add(member.Name);
			types.Add(member is PropertyInfo p ? p.PropertyType : ((FieldInfo)member).FieldType);
			getters.Add(Expression.Lambda<Func<TSource, object?>>(value, source).Compile());
		}

		return ([.. names], [.. getters], [.. types]);
	}
}

/// <summary>
/// The public instance properties and fields of <typeparamref name="T"/> and a compiled getter for each, built once per type, for <c>AddParams(object)</c>.
/// </summary>
/// <typeparam name="T">The type whose members are read.</typeparam>
static class ParamSource<T>
{
	/// <summary>The names of the members.</summary>
	internal static readonly string[] Names;
	/// <summary>The compiled getter of each member, in the order of <see cref="Names"/>.</summary>
	internal static readonly Func<T, object?>[] Getters;
	/// <summary>The type of each member, in the order of <see cref="Names"/>.</summary>
	internal static readonly Type[] Types;

	// One copy per type: every command gets the same getters, so nothing is keyed or expired.
	static ParamSource()
		=> (Names, Getters, Types) = ParamSource.Scan<T>(typeof(T));
}
