namespace Open.Database.Extensions;

// A readonly struct with one reference field: copies are the same capture. The
// awaiters are custom so that GetResult on a pending capture throws instead of
// blocking (the BCL TaskAwaiter blocks), and each member checks the source for
// null first, so a default value says it was never assigned.
/// <summary>
/// A value that a query's run fills after its rows: an output model, one output
/// parameter, or the return code.
/// It is the <see langword="out"/> argument of a capture call; await it after
/// the query's terminal.
/// </summary>
/// <remarks>
/// <include file="Output.docs.xml"
///          path="docs/members[@name='capture-await']/*" />
/// <include file="Output.docs.xml"
///          path="docs/members[@name='capture-completes']/*" />
/// </remarks>
/// <typeparam name="T">The type of the value.</typeparam>
public readonly struct DbCapture<T>
{
	internal DbCapture(CaptureSource<T> source)
		=> Source = source;

	// Null in a default value, which every member refuses.
	CaptureSource<T> Source
		=> field ?? throw Unassigned();

	CaptureSource<T> Started(bool awaiting)
	{
		CaptureSource<T> source = Source;
		_ = source.Started(awaiting);
		return source;
	}

	static InvalidOperationException Unassigned()
		=> new(CaptureMessages.Default(Shape.TypeName(typeof(T))));

	/// <summary>
	/// Gets the awaiter that <see langword="await"/> uses.
	/// </summary>
	/// <returns>The awaiter.</returns>
	/// <exception cref="InvalidOperationException">
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-default']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-before-terminal']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-stream-await']/*" />
	/// </exception>
	public Awaiter GetAwaiter()
		=> new(Started(awaiting: true));

	/// <summary>
	/// Configures how an <see langword="await"/> of the capture continues.
	/// </summary>
	/// <param name="continueOnCapturedContext"><see langword="true"/> to
	/// continue on the captured context; otherwise,
	/// <see langword="false"/>.</param>
	/// <returns>An awaitable for the capture.</returns>
	/// <exception cref="InvalidOperationException">
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-default']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-before-terminal']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-stream-await']/*" />
	/// </exception>
	public ConfiguredAwaitable ConfigureAwait(bool continueOnCapturedContext)
		=> new(Started(awaiting: true), continueOnCapturedContext);

	/// <summary>
	/// Gets the capture as a task, to hand on to code that awaits it later.
	/// </summary>
	/// <remarks>
	/// It is the capture's one task: every call returns the same instance.
	/// It is allowed while the capture's stream is still open, so the loop that
	/// reads the stream can hand it to code that runs after the loop.
	/// Await the task: its <see cref="Task{TResult}.Result"/> blocks until the
	/// capture completes.
	/// </remarks>
	/// <returns>The task, which completes with the capture.</returns>
	/// <exception cref="InvalidOperationException">
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-default']/*" />
	/// <include file="Output.docs.xml"
	///          path="docs/members[@name='capture-before-terminal']/*" />
	/// </exception>
	public Task<T> AsTask()
		=> Source.Started(awaiting: false);

	/// <summary>
	/// The awaiter of a capture.
	/// </summary>
	/// <remarks>
	/// <see cref="GetResult"/> throws while the capture is not complete,
	/// instead of blocking.
	/// </remarks>
	public readonly struct Awaiter : ICriticalNotifyCompletion
	{
		readonly CaptureSource<T>? _source;

		internal Awaiter(CaptureSource<T> source)
			=> _source = source;

		Task<T> Task
			=> (_source ?? throw Unassigned()).Task;

		/// <summary>
		/// Gets whether the capture is complete.
		/// </summary>
		/// <value><see langword="true"/> if the capture is complete; otherwise,
		/// <see langword="false"/>.</value>
		public bool IsCompleted
			=> Task.IsCompleted;

		/// <summary>
		/// Gets the value of the complete capture, or throws its exception.
		/// </summary>
		/// <returns>The value.</returns>
		/// <exception cref="InvalidOperationException">
		/// <include file="Output.docs.xml"
		///          path="docs/members[@name='capture-not-complete']/*" />
		/// </exception>
		public T GetResult()
			=> DbCapture<T>.GetResult(_source ?? throw Unassigned());

		/// <inheritdoc/>
		public void OnCompleted(Action continuation)
			=> Task.GetAwaiter().OnCompleted(continuation);

		/// <inheritdoc/>
		public void UnsafeOnCompleted(Action continuation)
			=> Task.GetAwaiter().UnsafeOnCompleted(continuation);
	}

	/// <summary>
	/// What <see cref="ConfigureAwait(bool)"/> returns: an awaitable for the
	/// capture.
	/// </summary>
	public readonly struct ConfiguredAwaitable
	{
		readonly CaptureSource<T>? _source;
		readonly bool _continueOnCapturedContext;

		internal ConfiguredAwaitable(
			CaptureSource<T> source,
			bool continueOnCapturedContext)
		{
			_source = source;
			_continueOnCapturedContext = continueOnCapturedContext;
		}

		/// <summary>
		/// Gets the awaiter that <see langword="await"/> uses.
		/// </summary>
		/// <returns>The awaiter.</returns>
		public ConfiguredAwaiter GetAwaiter()
			=> new(_source, _continueOnCapturedContext);
	}

	/// <summary>
	/// The awaiter of <see cref="ConfigureAwait(bool)"/>.
	/// </summary>
	/// <remarks>
	/// <see cref="GetResult"/> throws while the capture is not complete,
	/// instead of blocking.
	/// </remarks>
	public readonly struct ConfiguredAwaiter : ICriticalNotifyCompletion
	{
		readonly CaptureSource<T>? _source;
		readonly bool _continueOnCapturedContext;

		internal ConfiguredAwaiter(
			CaptureSource<T>? source,
			bool continueOnCapturedContext)
		{
			_source = source;
			_continueOnCapturedContext = continueOnCapturedContext;
		}

		Task<T> Task
			=> (_source ?? throw Unassigned()).Task;

		/// <inheritdoc cref="Awaiter.IsCompleted"/>
		public bool IsCompleted
			=> Task.IsCompleted;

		/// <inheritdoc cref="Awaiter.GetResult"/>
		public T GetResult()
			=> DbCapture<T>.GetResult(_source ?? throw Unassigned());

		/// <inheritdoc/>
		public void OnCompleted(Action continuation)
			=> Task.ConfigureAwait(_continueOnCapturedContext)
				.GetAwaiter()
				.OnCompleted(continuation);

		/// <inheritdoc/>
		public void UnsafeOnCompleted(Action continuation)
			=> Task.ConfigureAwait(_continueOnCapturedContext)
				.GetAwaiter()
				.UnsafeOnCompleted(continuation);
	}

	// Never blocks: a pending capture throws. A complete one returns its value
	// or rethrows its own exception.
	static T GetResult(CaptureSource<T> source)
	{
		Task<T> task = source.Task;
		if (!task.IsCompleted)
		{
			throw new InvalidOperationException(
				CaptureMessages.NotComplete(source.Display));
		}

		return task.GetAwaiter().GetResult();
	}
}
