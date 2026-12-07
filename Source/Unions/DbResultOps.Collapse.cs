using System.Runtime.ExceptionServices;

namespace Open.Database.Extensions;

static partial class DbResultOps
{
	// ---- Collapse: these return plain values and throw a failure ----

	// Throws the failure with the stack it had.
	static void ThrowFailure<T>(DbResult<T> result)
		=> ExceptionDispatchInfo.Capture(result.Error!).Throw();

	public static T? OrNull<T>(DbResult<T> result)
		where T : struct
	{
		if (result.IsSuccess)
		{
			return result.GetValue();
		}

		if (!result.IsNone)
		{
			ThrowFailure(result);
		}

		return null;
	}

	public static T? OrDefault<T>(DbResult<T> result)
	{
		if (result.IsSuccess)
		{
			return result.GetValue();
		}

		if (!result.IsNone)
		{
			ThrowFailure(result);
		}

		return default;
	}

	public static T Or<T>(DbResult<T> result, T fallback)
	{
		if (result.IsSuccess)
		{
			return result.GetValue();
		}

		if (!result.IsNone)
		{
			ThrowFailure(result);
		}

		return fallback;
	}

	public static T Or<T>(DbResult<T> result, Func<T> fallback)
	{
		if (result.IsSuccess)
		{
			return result.GetValue();
		}

		if (!result.IsNone)
		{
			ThrowFailure(result);
		}

		return fallback();
	}

	public static T OrThrow<T>(DbResult<T> result)
	{
		if (result.IsSuccess)
		{
			return result.GetValue();
		}

		if (result.IsNone)
		{
			throw new InvalidOperationException(UnionMessages.None);
		}

		ThrowFailure(result);
		return default!;
	}

	public static T OrThrow<T>(
		DbResult<T> result,
		Func<Exception> none)
	{
		if (!result.IsNone)
		{
			return OrThrow(result);
		}

		throw none() ?? new InvalidOperationException(UnionMessages.NoneFunctionGaveNull);
	}

	public static T OrThrow<T, TState>(
		DbResult<T> result,
		TState state,
		Func<TState, Exception> none)
	{
		if (!result.IsNone)
		{
			return OrThrow(result);
		}

		throw none(state) ?? new InvalidOperationException(UnionMessages.NoneFunctionGaveNull);
	}

	public static TResult Match<T, TResult>(
		DbResult<T> result,
		Func<T, TResult> value,
		Func<TResult> none)
	{
		if (result.IsSuccess)
		{
			return value(result.GetValue());
		}

		if (result.IsNone)
		{
			return none();
		}

		ThrowFailure(result);
		return default!;
	}

	public static TResult Match<T, TResult>(
		DbResult<T> result,
		Func<T, TResult> value,
		Func<TResult> none,
		Func<Exception, TResult> failure)
	{
		if (result.IsSuccess)
		{
			return value(result.GetValue());
		}

		return result.IsNone
			? none()
			: failure(result.Error!);
	}

	// A result that was never assigned, where there is no case that can say so: the message is that of its own type.
	public static DbResult<T> Assigned<TShape, T>(DbResult<T> result)
		where TShape : struct, IResultShape<TShape, T>
		=> result.IsUnassigned
			? throw new InvalidOperationException(TShape.NeverAssignedMessage)
			: result;

	// The catch-all Catch of a DbTry: one case is left, so it gives the value.
	public static T CatchToValue<TShape, T>(
		DbResult<T> result,
		Func<Exception, T> recover)
		where TShape : struct, IResultShape<TShape, T>
	{
		result = Assigned<TShape, T>(result);

		return result.IsSuccess
			? result.GetValue()
			: recover(result.Error!);
	}

	// The two-handler Match of a DbTry. A never-assigned result goes to the failure handler, as in the three-handler Match.
	public static TResult MatchTry<TShape, T, TResult>(
		DbResult<T> result,
		Func<T, TResult> value,
		Func<Exception, TResult> failure)
		where TShape : struct, IResultShape<TShape, T>
		=> result.IsSuccess
			? value(result.GetValue())
			: failure(ErrorOf<TShape, T>(result));
}
