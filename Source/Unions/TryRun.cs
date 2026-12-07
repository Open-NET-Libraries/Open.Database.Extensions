using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;

namespace Open.Database.Extensions;

/// <summary>
/// What every terminal after <c>.Try()</c> does with what its call threw, and how it settles the call's task into a result.
/// </summary>
static class TryRun
{
	/// <summary>
	/// Turns what a terminal's call threw into the failure case, unless the terminal's own token is canceled: then it throws.
	/// </summary>
	/// <remarks>
	/// The token is the one the terminal was given, not the exception's.
	/// A canceled <see cref="OperationCanceledException"/> is thrown as it is (with its own stack); anything else is wrapped, with the provider's exception as the inner one.
	/// </remarks>
	/// <typeparam name="T">The type of the result's value.</typeparam>
	/// <param name="ex">The exception the call threw.</param>
	/// <param name="cancellationToken">The terminal's token.</param>
	/// <returns>The failure case holding <paramref name="ex"/>.</returns>
	/// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is canceled.</exception>
	public static DbResult<T> Fail<T>(
		Exception ex,
		CancellationToken cancellationToken)
	{
		if (!cancellationToken.IsCancellationRequested)
		{
			return new DbResult<T>(ex);
		}

		if (ex is OperationCanceledException
			{ CancellationToken.IsCancellationRequested: true })
		{
			ExceptionDispatchInfo.Capture(ex).Throw();
		}

		throw new OperationCanceledException(
			UnionMessages.Canceled, ex, cancellationToken);
	}

	// The same for a terminal that gives a DbTry.
	public static DbTry<T> FailTry<T>(
		Exception ex,
		CancellationToken cancellationToken)
		=> new(Fail<T>(ex, cancellationToken));

	/// <summary>
	/// Throws Core's own exception when a call is a <see langword="default"/> value, which is bound to nothing.
	/// </summary>
	/// <remarks>
	/// A terminal runs this before its <c>try</c>, so a misuse is thrown and not turned into a case.
	/// </remarks>
	/// <typeparam name="TKind">What the call does.</typeparam>
	/// <param name="call">The call.</param>
	/// <exception cref="InvalidOperationException"><paramref name="call"/> is a <see langword="default"/> value.</exception>
	public static void EnsureBound<TKind>(BoundCall<TKind> call)
		=> _ = call.Call.Definition;

	// The same refusal for a rows query: Core's own check, with this package's message (which says what to do) in its place.
	public static void EnsureBound<T>(MappedQueryCore<T> core)
	{
		try
		{
			core.EnsureCommand();
		}
		catch (InvalidOperationException ex)
		{
			throw new InvalidOperationException(UnionMessages.DefaultQuery, ex);
		}
	}

	/// <summary>
	/// Tells whether an operator turns this exception, thrown by its delegate, into the failure case.
	/// </summary>
	/// <remarks>
	/// An operator has no terminal's token to compare with, so it goes by the exception's own: an <see cref="OperationCanceledException"/> whose token is canceled is not a case.
	/// </remarks>
	/// <param name="ex">The exception.</param>
	/// <returns><see langword="false"/> for a canceled <see cref="OperationCanceledException"/>; otherwise, <see langword="true"/>.</returns>
	public static bool IsCase(Exception ex)
		=> ex is not OperationCanceledException
			{ CancellationToken.IsCancellationRequested: true };

	/// <summary>
	/// Converts what a call's task produced into a result.
	/// </summary>
	/// <typeparam name="TIn">What the call produces.</typeparam>
	/// <typeparam name="TOut">The type of the result's value.</typeparam>
	public interface IConvert<TIn, TOut>
	{
		/// <summary>Converts the output of a call.</summary>
		/// <param name="input">What the call produced.</param>
		/// <returns>The result.</returns>
		static abstract DbResult<TOut> Convert(TIn input);
	}

	/// <summary>The output says whether a row was found.</summary>
	/// <typeparam name="T">The type of the row.</typeparam>
	public readonly struct Found<T> : IConvert<(bool Found, T? Item), T>
	{
		public static DbResult<T> Convert((bool Found, T? Item) input)
			=> input.Found
				? new DbResult<T>(input.Item!)
				: new DbResult<T>(new None());
	}

	/// <summary>The output is already a result.</summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	public readonly struct Passthrough<T> : IConvert<DbResult<T>, T>
	{
		public static DbResult<T> Convert(DbResult<T> input) => input;
	}

	/// <summary>
	/// Settles the task of a call: a task that has completed is converted at once, and any other is awaited.
	/// </summary>
	/// <typeparam name="TIn">What the call produces.</typeparam>
	/// <typeparam name="TOut">The type of the result's value.</typeparam>
	/// <typeparam name="TConv">How to convert the output.</typeparam>
	/// <param name="task">The call's task.</param>
	/// <param name="cancellationToken">The terminal's token.</param>
	/// <returns>The task of the result.</returns>
	public static ValueTask<DbResult<TOut>> Settle<TIn, TOut, TConv>(
		ValueTask<TIn> task,
		CancellationToken cancellationToken)
		where TConv : IConvert<TIn, TOut>
		=> task.IsCompletedSuccessfully
			? new ValueTask<DbResult<TOut>>(TConv.Convert(task.Result))
			: Await<TIn, TOut, TConv>(task, cancellationToken);

	// The one suspending path of every terminal. The pooling builder keeps its state machine for the next call: a suspended read of five rows costs about 12 to 20 bytes more than Core's,
	// where an unpooled one costs about 200 (measured across threads on the synthetic provider, against an A/A run). The builder's cache is the runtime's, small and bounded, with no timer.
	// It relies on the ordinary rule that a ValueTask is awaited once.
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<TOut>> Await<TIn, TOut, TConv>(
		ValueTask<TIn> task,
		CancellationToken cancellationToken)
		where TConv : IConvert<TIn, TOut>
	{
		try
		{
			return TConv.Convert(await task.ConfigureAwait(false));
		}
		catch (Exception ex)
		{
			return Fail<TOut>(ex, cancellationToken);
		}
	}

	// Settle and Await for a terminal that gives a DbTry: the output of the call is the value.
	public static ValueTask<DbTry<T>> SettleTry<T>(
		ValueTask<T> task,
		CancellationToken cancellationToken)
		=> task.IsCompletedSuccessfully
			? new ValueTask<DbTry<T>>(new DbTry<T>(task.Result))
			: AwaitTry(task, cancellationToken);

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbTry<T>> AwaitTry<T>(
		ValueTask<T> task,
		CancellationToken cancellationToken)
	{
		try
		{
			return new DbTry<T>(await task.ConfigureAwait(false));
		}
		catch (Exception ex)
		{
			return FailTry<T>(ex, cancellationToken);
		}
	}
}
