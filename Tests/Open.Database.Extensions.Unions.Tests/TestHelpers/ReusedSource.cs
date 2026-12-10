using System.Threading.Tasks.Sources;

namespace Open.Database.Extensions.Unions.Tests;

/// <summary>
/// The source of a task whose result can be taken once: taking it resets the source, so a second read throws.
/// It counts the reads, so a test can say that the library reads each task it is given once.
/// </summary>
[ExcludeFromCodeCoverage]
public sealed class ReusedSource<T> : IValueTaskSource<T>, IValueTaskSource
{
	ManualResetValueTaskSourceCore<T> _core
		= new() { RunContinuationsAsynchronously = true };

	/// <summary>Set to <see langword="false"/>, what awaits the task runs on the thread that completes the source.</summary>
	public bool RunContinuationsAsynchronously
	{
		init => _core.RunContinuationsAsynchronously = value;
	}

	public int Reads { get; private set; }

	public ValueTask<T> Task => new(this, _core.Version);

	public ValueTask VoidTask => new(this, _core.Version);

	/// <summary>An <see cref="OperationCanceledException"/> makes the task canceled, any other makes it faulted.</summary>
	public void SetException(Exception error)
		=> _core.SetException(error);

	public void SetResult(T result)
		=> _core.SetResult(result);

	public T GetResult(short token)
	{
		// A stale token is refused before anything is changed.
		_ = _core.GetStatus(token);
		Reads++;

		// The core can only be reset after the result is taken, and it must be reset when taking it throws too.
		try
		{
			return _core.GetResult(token);
		}
		finally
		{
			_core.Reset();
		}
	}

	void IValueTaskSource.GetResult(short token)
		=> GetResult(token);

	public ValueTaskSourceStatus GetStatus(short token)
		=> _core.GetStatus(token);

	public void OnCompleted(
		Action<object?> continuation,
		object? state,
		short token,
		ValueTaskSourceOnCompletedFlags flags)
		=> _core.OnCompleted(continuation, state, token, flags);
}
