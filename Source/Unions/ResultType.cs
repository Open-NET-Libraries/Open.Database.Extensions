namespace Open.Database.Extensions;

// What a type is refused for.
enum Refusal : byte
{
	None,

	// object, None or an exception type: a result could not tell the value from its other cases.
	Opaque,

	// A task: nothing would await it.
	Task,

	// A result type: a result would hold a result.
	Result,
}

/// <summary>
/// Refuses a value type that a <see cref="DbResult{T}"/> could not use: <see cref="object"/>, <see cref="None"/> and an exception type, which it could not tell from its other cases; a task, which nothing would await; and another result.
/// </summary>
/// <typeparam name="T">The type of the value the result would hold.</typeparam>
// A static read-only field of a generic class is a constant to the optimizing JIT, so the check costs nothing once it is compiled.
static class ResultType<T>
{
	static readonly Refusal Kind = Classify(typeof(T));

	static Refusal Classify(Type type)
	{
		if (type == typeof(object)
			|| type == typeof(None)
			|| typeof(Exception).IsAssignableFrom(type))
		{
			return Refusal.Opaque;
		}

		if (TypeGuards.IsTask(type))
		{
			return Refusal.Task;
		}

		return TypeGuards.IsResult(type)
			? Refusal.Result
			: Refusal.None;
	}

	/// <summary>
	/// Throws when <typeparamref name="T"/> cannot be the value of a result.
	/// </summary>
	/// <param name="fix">What to do instead, which follows the first sentence of the message.</param>
	/// <exception cref="NotSupportedException"><typeparamref name="T"/> is <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>.</exception>
	public static void Check(string fix)
	{
		if (Kind != Refusal.None)
		{
			throw Refuse(fix);
		}
	}

	/// <summary>
	/// Throws when <typeparamref name="T"/> cannot be what a <c>Then</c> delegate returns; its message says what to write in <c>Then</c>.
	/// </summary>
	/// <exception cref="NotSupportedException"><typeparamref name="T"/> is <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>.</exception>
	public static void CheckThen()
	{
		if (Kind != Refusal.None)
		{
			throw Refuse(null);
		}
	}

	// A fix of null is a Then delegate: each kind has its own sentence, with its fix in it.
	static NotSupportedException Refuse(string? fix)
		=> Kind switch
		{
			Refusal.Task => new(fix is null
				? UnionMessages.ThenTask
				: $"{UnionMessages.HoldsTask} {fix}"),
			Refusal.Result => new(fix is null
				? UnionMessages.ThenResult
				: $"{UnionMessages.HoldsResult} {fix}"),
			_ => new($"A DbResult<{typeof(T).Name}> cannot tell a value from no row or a failure. {fix ?? UnionMessages.ThenFix}"),
		};
}

/// <summary>
/// Refuses a task as the type a <c>Match</c> handler returns: <c>Match</c> does not await what a handler returns, so an exception inside it would be lost.
/// </summary>
/// <typeparam name="TResult">The type the handlers return.</typeparam>
static class HandlerResult<TResult>
{
	static readonly bool IsTask = TypeGuards.IsTask(typeof(TResult));

	/// <summary>
	/// Throws when <typeparamref name="TResult"/> is a task.
	/// </summary>
	/// <exception cref="NotSupportedException"><typeparamref name="TResult"/> is a <see cref="Task"/>, a <see cref="ValueTask"/> or a <see cref="ValueTask{TResult}"/>.</exception>
	public static void Check()
	{
		if (IsTask)
		{
			throw new NotSupportedException(UnionMessages.MatchTask);
		}
	}
}

static class TypeGuards
{
	public static bool IsResult(Type type)
	{
		if (!type.IsGenericType)
		{
			return false;
		}

		Type definition = type.GetGenericTypeDefinition();
		return definition == typeof(DbResult<>)
			|| definition == typeof(DbTry<>)
			|| definition == typeof(DbOption<>);
	}

	// Task and what derives from it, ValueTask and ValueTask<>.
	public static bool IsTask(Type type)
		=> typeof(Task).IsAssignableFrom(type)
		|| type == typeof(ValueTask)
		|| type.IsGenericType && type.GetGenericTypeDefinition() == typeof(ValueTask<>);
}

// The name of a type as C# reads it, with no backtick: generic arguments in angle brackets, an array as Post[], a nested type by its own name.
static class TypeNames
{
	public static string Of(Type type)
	{
		if (type.IsArray)
		{
			int rank = type.GetArrayRank();
			return Of(type.GetElementType()!) + (rank == 1 ? "[]" : $"[{new string(',', rank - 1)}]");
		}

		if (!type.IsGenericType)
		{
			return type.Name;
		}

		string name = type.Name;
		int tick = name.IndexOf('`');
		return $"{(tick < 0 ? name : name[..tick])}<{string.Join(", ", type.GetGenericArguments().Select(Of))}>";
	}
}
