namespace Open.Database.Extensions;

public static partial class DbResultExtensions
{
	// ---- OrElse on a DbOption ----

	/// <summary>
	/// Continues from <see cref="None"/> with a value. No case but the value is left, so this gives the value itself.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Makes the value for no row.</param>
	/// <returns>The value.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static T OrElse<T>(
		this DbOption<T> result,
		Func<T> next)
	{
		Need(next, nameof(next));
		return DbResultOps.Or(DbResultOps.Assigned<DbOption<T>, T>(result.Core), next);
	}

	/// <summary>
	/// Continues from <see cref="None"/> with another step; what it throws leaves the chain.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Gets the other result.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbOption<T> OrElse<T>(
		this DbOption<T> result,
		Func<DbOption<T>> next)
	{
		Need(next, nameof(next));
		return new DbOption<T>(DbResultOps.OrElseNoneLeaving<T, DbOption<T>>(result.Core, next));
	}

	/// <summary>
	/// Continues from <see cref="None"/> with a step that gives a <see cref="DbTry{T}"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Gets the other result.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbTry<T> OrElse<T>(
		this DbOption<T> result,
		Func<DbTry<T>> next)
	{
		Need(next, nameof(next));
		return new DbTry<T>(DbResultOps.OrElseNone<T, DbTry<T>>(result.Core, next));
	}

	/// <summary>
	/// Continues from <see cref="None"/> with a step that gives a <see cref="DbResult{T}"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Gets the other result.</param>
	/// <returns>The result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</remarks>
	public static DbResult<T> OrElse<T>(
		this DbOption<T> result,
		Func<DbResult<T>> next)
	{
		Need(next, nameof(next));
		return DbResultOps.OrElseNone<T, DbResult<T>>(result.Core, next);
	}
}
