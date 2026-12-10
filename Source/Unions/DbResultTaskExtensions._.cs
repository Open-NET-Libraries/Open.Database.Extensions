using System.Runtime.CompilerServices;

namespace Open.Database.Extensions;

/// <summary>
/// The operators of <see cref="DbResultExtensions"/> on the <see cref="ValueTask{TResult}"/> of a result, so a chain awaits once, at its end.
/// </summary>
/// <remarks>
/// <para>
/// Each operator is a pair: a method that checks its arguments at the call and works at once on a task that has completed (no closure, no state machine: 0 bytes with a <see langword="static"/> lambda), and a private one that awaits a task that has not.
/// </para>
/// <para>
/// Where an operator takes a delegate, its rules are those of the operator on the result itself: what the delegate throws becomes the failure case where there is one to return, and otherwise the <see langword="await"/> throws it.
/// An operator that gives a plain value returns a task that carries a failure it meets, so the <see langword="await"/> throws that too.
/// Await a task once, as with any <see cref="ValueTask{TResult}"/>.
/// </para>
/// <para>See <see href="https://open-net-libraries.github.io/Open.Database.Extensions/articles/unions.html">Unions</see>.</para>
/// </remarks>
/// <example>
/// <code language="csharp">
/// string? byline = await posts.ById(id)
///     .Try().SingleAsync(ct)
///     .Then(post => authors.ById(post.AuthorId)
///         .Try().SingleAsync(ct)
///         .Then(author => $"{post.Title}, by {author.Name}"))
///     .OrDefault();
/// </code>
/// </example>
/// <seealso cref="DbResultExtensions"/>
/// <seealso cref="DbResult{T}"/>
public static partial class DbResultTaskExtensions
{
	// ---- Then ----

	/// <summary>
	/// <see cref="DbResultExtensions.Then{T, U}(DbResult{T}, Func{T, U})"/> on the task of a result: maps the value to another value.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type the value is mapped to. It must not be <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="map">Maps the value; a found NULL is passed to it as <see langword="null"/>.</param>
	/// <returns>A task of the mapped value; or <see cref="None"/> or the failure of the result, or the failure of <paramref name="map"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <exception cref="NotSupportedException"><typeparamref name="U"/> is <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>. Return the value's own type from the delegate.</exception>
	/// <seealso cref="Then{T, U}(ValueTask{DbResult{T}}, Func{T, ValueTask{DbResult{U}}})"/>
	public static ValueTask<DbResult<U>> Then<T, U>(
		this ValueTask<DbResult<T>> task,
		Func<T, U> map)
	{
		DbResultExtensions.Need(map, nameof(map));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? new(DbResultOps.ThenMap(task.Result, map))
			: ThenAsync(task, map);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAsync<T, U>(
		ValueTask<DbResult<T>> task,
		Func<T, U> map)
		=> DbResultOps.ThenMap(
			await DbResultOps.Settled(task).ConfigureAwait(false), map);

	/// <summary>
	/// <see cref="DbResultExtensions.Then{T, U}(DbResult{T}, Func{T, DbResult{U}})"/> on the task of a result: continues with a step that has a result of its own. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next result's value. It must not be <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Gets the next result from the value; a found NULL is passed to it as <see langword="null"/>.</param>
	/// <returns>A task of what <paramref name="next"/> returns; or <see cref="None"/> or the failure of the result, or the failure of <paramref name="next"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <exception cref="NotSupportedException"><typeparamref name="U"/> is <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>. Return the value's own type from the delegate.</exception>
	/// <seealso cref="Then{T, U}(ValueTask{DbResult{T}}, Func{T, ValueTask{DbResult{U}}})"/>
	public static ValueTask<DbResult<U>> Then<T, U>(
		this ValueTask<DbResult<T>> task,
		Func<T, DbResult<U>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? new(DbResultOps.ThenNext<T, DbResult<U>, U>(task.Result, next))
			: ThenAsync(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAsync<T, U>(
		ValueTask<DbResult<T>> task,
		Func<T, DbResult<U>> next)
		=> DbResultOps.ThenNext<T, DbResult<U>, U>(
			await DbResultOps.Settled(task).ConfigureAwait(false), next);

	/// <summary>
	/// <see cref="DbResultExtensions.Then{T, U}(DbResult{T}, Func{T, DbResult{U}})"/> on the task of a result: continues with an async step, such as another query. The result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next result's value. It must not be <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Starts the next step from the value; a found NULL is passed to it as <see langword="null"/>. A task of it that throws is the failure case, except a cancellation.</param>
	/// <returns>A task of what the step produces; or <see cref="None"/> or the failure of the result, or the failure of <paramref name="next"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <exception cref="NotSupportedException"><typeparamref name="U"/> is <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>. Return the value's own type from the delegate.</exception>
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;string&gt; byline = await posts.ById(id)
	///     .Try().SingleAsync(ct)
	///     .Then(post => authors.ById(post.AuthorId)
	///         .Try().SingleAsync(ct)
	///         .Then(author => $"{post.Title}, by {author.Name}"));
	/// </code>
	/// </example>
	/// <seealso cref="Then{T, U}(ValueTask{DbResult{T}}, Func{T, U})"/>
	public static ValueTask<DbResult<U>> Then<T, U>(
		this ValueTask<DbResult<T>> task,
		Func<T, ValueTask<DbResult<U>>> next)
	{
		DbResultExtensions.Need(next, nameof(next));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? DbResultOps.ThenNextAsync<DbResult<U>, T, DbResult<U>, U>(task.Result, next)
			: ThenAsync(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAsync<T, U>(
		ValueTask<DbResult<T>> task,
		Func<T, ValueTask<DbResult<U>>> next)
		=> await DbResultOps
			.ThenNextAsync<DbResult<U>, T, DbResult<U>, U>(
				await DbResultOps.Settled(task).ConfigureAwait(false), next)
			.ConfigureAwait(false);

	/// <summary>
	/// <see cref="DbResultExtensions.Then{T, U}(DbResult{T}, Func{T, ValueTask{U}})"/> on the task of a result: continues with an async step that gives another value, which is awaited.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type the step gives. It must not be <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="map">Starts the step from the value; a found NULL is passed to it as <see langword="null"/>. An <see langword="async"/> lambda is awaited. A task of it that throws is the failure case, except a cancellation.</param>
	/// <returns>A task of the value the step gave; or <see cref="None"/> or the failure of the result, or the failure of <paramref name="map"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <exception cref="NotSupportedException"><typeparamref name="U"/> is <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>. The message says what to write instead.</exception>
	/// <seealso cref="Then{T, U}(ValueTask{DbResult{T}}, Func{T, ValueTask{DbResult{U}}})"/>
	public static ValueTask<DbResult<U>> Then<T, U>(
		this ValueTask<DbResult<T>> task,
		Func<T, ValueTask<U>> map)
	{
		DbResultExtensions.Need(map, nameof(map));
		ResultType<U>.CheckThen();

		return task.IsCompletedSuccessfully
			? DbResultOps.ThenMapAsync<DbResult<U>, T, U>(task.Result, map)
			: ThenAsync(task, map);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<U>> ThenAsync<T, U>(
		ValueTask<DbResult<T>> task,
		Func<T, ValueTask<U>> map)
		=> await DbResultOps
			.ThenMapAsync<DbResult<U>, T, U>(
				await DbResultOps.Settled(task).ConfigureAwait(false), map)
			.ConfigureAwait(false);

	/// <summary>
	/// <see cref="DbResultExtensions.OnlyIf{T}(DbResult{T}, Func{T, bool})"/> on the task of a result: keeps the value only when it passes the test.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="test">Tests the value; a found NULL is passed to it as <see langword="null"/>.</param>
	/// <returns>A task of the result when the test is true; <see cref="None"/> when it is false; or the failure of the result or of <paramref name="test"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;Post&gt; published = await posts.ById(id)
	///     .Try().SingleAsync(ct)
	///     .OnlyIf(static post => post.IsPublished);
	/// </code>
	/// </example>
	/// <seealso cref="DbResultExtensions.OnlyIf{T}(DbResult{T}, Func{T, bool})"/>
	/// <seealso cref="Then{T, U}(ValueTask{DbResult{T}}, Func{T, U})"/>
	public static ValueTask<DbResult<T>> OnlyIf<T>(
		this ValueTask<DbResult<T>> task,
		Func<T, bool> test)
	{
		DbResultExtensions.Need(test, nameof(test));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.OnlyIf(task.Result, test))
			: OnlyIfAsync(task, test);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnlyIfAsync<T>(
		ValueTask<DbResult<T>> task,
		Func<T, bool> test)
		=> DbResultOps.OnlyIf(
			await DbResultOps.Settled(task).ConfigureAwait(false), test);

	// ---- Catch ----

	/// <summary>
	/// <see cref="DbResultExtensions.Catch{T}(DbResult{T}, Func{Exception, T})"/> on the task of a result: turns every failure into a value.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="recover">Gets the value to use from the exception.</param>
	/// <returns>A task of the value <paramref name="recover"/> returns for a failure; otherwise of the value or <see cref="None"/> of the result.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// It catches every failure a result can hold, an <see cref="OperationCanceledException"/> the terminal's own token did not cancel included.
	/// What <paramref name="recover"/> itself throws is not caught: the <see langword="await"/> throws it.
	/// </remarks>
	/// <seealso cref="DbResultExtensions.Catch{T}(DbResult{T}, Func{Exception, T})"/>
	/// <seealso cref="Catch{T, TException}(ValueTask{DbResult{T}}, Func{TException, T})"/>
	public static ValueTask<DbOption<T>> Catch<T>(
		this ValueTask<DbResult<T>> task,
		Func<Exception, T> recover)
	{
		DbResultExtensions.Need(recover, nameof(recover));

		if (!task.IsCompletedSuccessfully)
		{
			return CatchAsync(task, recover);
		}

		try
		{
			return new(new DbOption<T>(DbResultOps.CatchAll(task.Result, recover)));
		}
		catch (Exception ex)
		{
			return ValueTask.FromException<DbOption<T>>(ex);
		}
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbOption<T>> CatchAsync<T>(
		ValueTask<DbResult<T>> task,
		Func<Exception, T> recover)
		=> new(DbResultOps.CatchAll(
			await DbResultOps.Settled(task).ConfigureAwait(false), recover));

	/// <summary>
	/// <see cref="DbResultExtensions.Catch{T, TException}(DbResult{T}, Func{TException, T})"/> on the task of a result: turns a failure of one exception type into a value.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TException">The type of exception to catch, which may be <see cref="OperationCanceledException"/>.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="recover">Gets the value to use from the exception.</param>
	/// <returns>A task of the value <paramref name="recover"/> returns; or of the result when it is not a failure of that type; or the failure of <paramref name="recover"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// Name both type parameters, or leave both out and type the lambda's parameter: <c>.Catch((DbException ex) =&gt; ...)</c>.
	/// </remarks>
	/// <seealso cref="DbResultExtensions.Catch{T, TException}(DbResult{T}, Func{TException, T})"/>
	/// <seealso cref="Catch{T}(ValueTask{DbResult{T}}, Func{Exception, T})"/>
	public static ValueTask<DbResult<T>> Catch<T, TException>(
		this ValueTask<DbResult<T>> task,
		Func<TException, T> recover)
		where TException : Exception
	{
		DbResultExtensions.Need(recover, nameof(recover));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.Catch(task.Result, recover))
			: CatchAsync(task, recover);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> CatchAsync<T, TException>(
		ValueTask<DbResult<T>> task,
		Func<TException, T> recover)
		where TException : Exception
		=> DbResultOps.Catch(
			await DbResultOps.Settled(task).ConfigureAwait(false), recover);

	// ---- OnSuccess, OnNone, OnFailure, OrElse ----

	/// <summary>
	/// <see cref="DbResultExtensions.OnSuccess{T}(DbResult{T}, Action{T})"/> on the task of a result: runs an action on the value and passes the result on unchanged.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect; a found NULL is passed to it as <see langword="null"/>. A capturing lambda is allocated at every call: use the overload that passes a state.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="OnSuccess{T, TState}(ValueTask{DbResult{T}}, TState, Action{TState, T})"/>
	public static ValueTask<DbResult<T>> OnSuccess<T>(
		this ValueTask<DbResult<T>> task,
		Action<T> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.OnSuccess(task.Result, action))
			: OnSuccessAsync(task, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnSuccessAsync<T>(
		ValueTask<DbResult<T>> task,
		Action<T> action)
		=> DbResultOps.OnSuccess(
			await DbResultOps.Settled(task).ConfigureAwait(false), action);

	/// <summary>
	/// <see cref="DbResultExtensions.OnSuccess{T, TState}(DbResult{T}, TState, Action{TState, T})"/> on the task of a result: runs an action on the value with a state, and passes the result on unchanged. With a <see langword="static"/> lambda a completed task costs 0 bytes.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state, such as a logger. A value type is not boxed.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What the action needs, handed to it as it is; <see langword="null"/> is allowed.</param>
	/// <param name="action">The side effect; it gets the state and the value.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="OnSuccess{T}(ValueTask{DbResult{T}}, Action{T})"/>
	public static ValueTask<DbResult<T>> OnSuccess<T, TState>(
		this ValueTask<DbResult<T>> task,
		TState state,
		Action<TState, T> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.OnSuccess(task.Result, state, action))
			: OnSuccessAsync(task, state, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnSuccessAsync<T, TState>(
		ValueTask<DbResult<T>> task,
		TState state,
		Action<TState, T> action)
		=> DbResultOps.OnSuccess(
			await DbResultOps.Settled(task).ConfigureAwait(false),
			state,
			action);

	/// <summary>
	/// <see cref="DbResultExtensions.OnNone{T}(DbResult{T}, Action)"/> on the task of a result: runs a side effect when there is no row.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="DbResultExtensions.OnNone{T}(DbResult{T}, Action)"/>
	public static ValueTask<DbResult<T>> OnNone<T>(
		this ValueTask<DbResult<T>> task,
		Action action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.OnNone(task.Result, action))
			: OnNoneAsync(task, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnNoneAsync<T>(
		ValueTask<DbResult<T>> task,
		Action action)
		=> DbResultOps.OnNone(
			await DbResultOps.Settled(task).ConfigureAwait(false), action);

	/// <summary>
	/// <see cref="DbResultExtensions.OnNone{T, TState}(DbResult{T}, TState, Action{TState})"/> on the task of a result.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What <paramref name="action"/> gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="DbResultExtensions.OnNone{T, TState}(DbResult{T}, TState, Action{TState})"/>
	public static ValueTask<DbResult<T>> OnNone<T, TState>(
		this ValueTask<DbResult<T>> task,
		TState state,
		Action<TState> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.OnNone(task.Result, state, action))
			: OnNoneAsync(task, state, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnNoneAsync<T, TState>(
		ValueTask<DbResult<T>> task,
		TState state,
		Action<TState> action)
		=> DbResultOps.OnNone(
			await DbResultOps.Settled(task).ConfigureAwait(false), state, action);

	/// <summary>
	/// <see cref="DbResultExtensions.OnFailure{T}(DbResult{T}, Action{Exception})"/> on the task of a result: runs an action on the exception of a failure and passes the result on unchanged.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect, typically a log call. A capturing lambda is allocated at every call, on the success path too: use the overload that passes a state.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>, in place of the original one.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="OnFailure{T, TState}(ValueTask{DbResult{T}}, TState, Action{TState, Exception})"/>
	public static ValueTask<DbResult<T>> OnFailure<T>(
		this ValueTask<DbResult<T>> task,
		Action<Exception> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.OnFailure<DbResult<T>, T>(task.Result, action))
			: OnFailureAsync(task, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnFailureAsync<T>(
		ValueTask<DbResult<T>> task,
		Action<Exception> action)
		=> DbResultOps.OnFailure<DbResult<T>, T>(
			await DbResultOps.Settled(task).ConfigureAwait(false), action);

	/// <summary>
	/// <see cref="DbResultExtensions.OnFailure{T, TState}(DbResult{T}, TState, Action{TState, Exception})"/> on the task of a result: runs an action on the exception of a failure with a state, and passes the result on unchanged. With a <see langword="static"/> lambda a completed task costs 0 bytes.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state, such as a logger. A value type is not boxed.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What the action needs, handed to it as it is; <see langword="null"/> is allowed.</param>
	/// <param name="action">The side effect, typically a log call; it gets the state and the exception.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>, in place of the original one.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;Post&gt; post = await posts.ById(id)
	///     .Try().SingleAsync(ct)
	///     .OnFailure(log, static (log, ex) => log.LogError(ex, "The post could not be read."));
	/// </code>
	/// </example>
	/// <seealso cref="OnFailure{T}(ValueTask{DbResult{T}}, Action{Exception})"/>
	public static ValueTask<DbResult<T>> OnFailure<T, TState>(
		this ValueTask<DbResult<T>> task,
		TState state,
		Action<TState, Exception> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.OnFailure<DbResult<T>, T, TState>(task.Result, state, action))
			: OnFailureAsync(task, state, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnFailureAsync<T, TState>(
		ValueTask<DbResult<T>> task,
		TState state,
		Action<TState, Exception> action)
		=> DbResultOps.OnFailure<DbResult<T>, T, TState>(
			await DbResultOps.Settled(task).ConfigureAwait(false),
			state,
			action);

	/// <summary>
	/// <see cref="DbResultExtensions.OnSuccess{T}(DbResult{T}, Func{T, ValueTask})"/> on the task of a result: runs an async action on the value, awaits it, and passes the result on unchanged.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect; a found NULL is passed to it as <see langword="null"/>. An <see langword="async"/> lambda is awaited; a lambda that returns a <see cref="Task"/> without awaiting it is not. A capturing lambda is allocated at every call: use the overload that passes a state.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="OnSuccess{T}(ValueTask{DbResult{T}}, Action{T})"/>
	public static ValueTask<DbResult<T>> OnSuccess<T>(
		this ValueTask<DbResult<T>> task,
		Func<T, ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? DbResultOps.OnSuccessAsync<DbResult<T>, T>(task.Result, action)
			: OnSuccessAsync(task, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnSuccessAsync<T>(
		ValueTask<DbResult<T>> task,
		Func<T, ValueTask> action)
		=> await DbResultOps
			.OnSuccessAsync<DbResult<T>, T>(
				await DbResultOps.Settled(task).ConfigureAwait(false), action)
			.ConfigureAwait(false);

	/// <summary>
	/// <see cref="DbResultExtensions.OnSuccess{T, TState}(DbResult{T}, TState, Func{TState, T, ValueTask})"/> on the task of a result: runs an async action on the value with a state, awaits it, and passes the result on unchanged. With a <see langword="static"/> lambda that completes at once a completed task costs 0 bytes.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state, such as a logger. A value type is not boxed.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What the action needs, handed to it as it is; <see langword="null"/> is allowed.</param>
	/// <param name="action">The side effect; it gets the state and the value. An <see langword="async"/> lambda is awaited.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="OnSuccess{T, TState}(ValueTask{DbResult{T}}, TState, Action{TState, T})"/>
	public static ValueTask<DbResult<T>> OnSuccess<T, TState>(
		this ValueTask<DbResult<T>> task,
		TState state,
		Func<TState, T, ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? DbResultOps.OnSuccessAsync<DbResult<T>, T, TState>(task.Result, state, action)
			: OnSuccessAsync(task, state, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnSuccessAsync<T, TState>(
		ValueTask<DbResult<T>> task,
		TState state,
		Func<TState, T, ValueTask> action)
		=> await DbResultOps
			.OnSuccessAsync<DbResult<T>, T, TState>(
				await DbResultOps.Settled(task).ConfigureAwait(false),
				state,
				action)
			.ConfigureAwait(false);

	/// <summary>
	/// <see cref="DbResultExtensions.OnNone{T}(DbResult{T}, Func{ValueTask})"/> on the task of a result.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect, which is awaited.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="DbResultExtensions.OnNone{T}(DbResult{T}, Func{ValueTask})"/>
	public static ValueTask<DbResult<T>> OnNone<T>(
		this ValueTask<DbResult<T>> task,
		Func<ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? DbResultOps.OnNoneAsync<DbResult<T>, T>(task.Result, action)
			: OnNoneAsync(task, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnNoneAsync<T>(
		ValueTask<DbResult<T>> task,
		Func<ValueTask> action)
		=> await DbResultOps
			.OnNoneAsync<DbResult<T>, T>(
				await DbResultOps.Settled(task).ConfigureAwait(false), action)
			.ConfigureAwait(false);

	/// <summary>
	/// <see cref="DbResultExtensions.OnNone{T, TState}(DbResult{T}, TState, Func{TState, ValueTask})"/> on the task of a result.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What <paramref name="action"/> gets.</param>
	/// <param name="action">The side effect, which is awaited.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="DbResultExtensions.OnNone{T, TState}(DbResult{T}, TState, Func{TState, ValueTask})"/>
	public static ValueTask<DbResult<T>> OnNone<T, TState>(
		this ValueTask<DbResult<T>> task,
		TState state,
		Func<TState, ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? DbResultOps.OnNoneAsync<DbResult<T>, T, TState>(task.Result, state, action)
			: OnNoneAsync(task, state, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnNoneAsync<T, TState>(
		ValueTask<DbResult<T>> task,
		TState state,
		Func<TState, ValueTask> action)
		=> await DbResultOps
			.OnNoneAsync<DbResult<T>, T, TState>(
				await DbResultOps.Settled(task).ConfigureAwait(false),
				state,
				action)
			.ConfigureAwait(false);

	/// <summary>
	/// <see cref="DbResultExtensions.OnFailure{T}(DbResult{T}, Func{Exception, ValueTask})"/> on the task of a result: runs an async action on the exception of a failure, awaits it, and passes the result on unchanged.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="action">The side effect, typically a log call. An <see langword="async"/> lambda is awaited; a lambda that returns a <see cref="Task"/> without awaiting it is not. A capturing lambda is allocated at every call: use the overload that passes a state.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>, in place of the original one.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="OnFailure{T}(ValueTask{DbResult{T}}, Action{Exception})"/>
	public static ValueTask<DbResult<T>> OnFailure<T>(
		this ValueTask<DbResult<T>> task,
		Func<Exception, ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? DbResultOps.OnFailureAsync<DbResult<T>, T>(task.Result, action)
			: OnFailureAsync(task, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnFailureAsync<T>(
		ValueTask<DbResult<T>> task,
		Func<Exception, ValueTask> action)
		=> await DbResultOps
			.OnFailureAsync<DbResult<T>, T>(
				await DbResultOps.Settled(task).ConfigureAwait(false), action)
			.ConfigureAwait(false);

	/// <summary>
	/// <see cref="DbResultExtensions.OnFailure{T, TState}(DbResult{T}, TState, Func{TState, Exception, ValueTask})"/> on the task of a result: runs an async action on the exception of a failure with a state, awaits it, and passes the result on unchanged. With a <see langword="static"/> lambda that completes at once a completed task costs 0 bytes.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state, such as a logger. A value type is not boxed.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="state">What the action needs, handed to it as it is; <see langword="null"/> is allowed.</param>
	/// <param name="action">The side effect, typically a log call; it gets the state and the exception. An <see langword="async"/> lambda is awaited.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>, in place of the original one.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="OnFailure{T, TState}(ValueTask{DbResult{T}}, TState, Action{TState, Exception})"/>
	public static ValueTask<DbResult<T>> OnFailure<T, TState>(
		this ValueTask<DbResult<T>> task,
		TState state,
		Func<TState, Exception, ValueTask> action)
	{
		DbResultExtensions.Need(action, nameof(action));

		return task.IsCompletedSuccessfully
			? DbResultOps.OnFailureAsync<DbResult<T>, T, TState>(task.Result, state, action)
			: OnFailureAsync(task, state, action);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OnFailureAsync<T, TState>(
		ValueTask<DbResult<T>> task,
		TState state,
		Func<TState, Exception, ValueTask> action)
		=> await DbResultOps
			.OnFailureAsync<DbResult<T>, T, TState>(
				await DbResultOps.Settled(task).ConfigureAwait(false),
				state,
				action)
			.ConfigureAwait(false);

	/// <summary>
	/// <see cref="DbResultExtensions.OrElse{T}(DbResult{T}, Func{DbResult{T}})"/> on the task of a result: when there is no row, takes the result of another step.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Gets the other result; it takes no argument, because <see cref="None"/> carries nothing.</param>
	/// <returns>A task of what <paramref name="next"/> returns when the result is <see cref="None"/>; otherwise of the result; or the failure of <paramref name="next"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="OrElse{T}(ValueTask{DbResult{T}}, Func{ValueTask{DbResult{T}}})"/>
	public static ValueTask<DbResult<T>> OrElse<T>(
		this ValueTask<DbResult<T>> task,
		Func<DbResult<T>> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.OrElseNone<T, DbResult<T>>(task.Result, next))
			: OrElseAsync(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OrElseAsync<T>(
		ValueTask<DbResult<T>> task,
		Func<DbResult<T>> next)
		=> DbResultOps.OrElseNone<T, DbResult<T>>(
			await DbResultOps.Settled(task).ConfigureAwait(false), next);

	/// <summary>
	/// <see cref="DbResultExtensions.OrElse{T}(DbResult{T}, Func{Exception, DbResult{T}})"/> on the task of a result: when it is a failure, takes the result of another step in its place.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Gets the other result from the exception: a value, <c>new None()</c>, the same exception or another one.</param>
	/// <returns>A task of what <paramref name="next"/> returns when the result is a failure; otherwise of the result; or the failure of <paramref name="next"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="DbResultExtensions.OrElse{T}(DbResult{T}, Func{Exception, DbResult{T}})"/>
	public static ValueTask<DbResult<T>> OrElse<T>(
		this ValueTask<DbResult<T>> task,
		Func<Exception, DbResult<T>> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		return task.IsCompletedSuccessfully
			? new(DbResultOps.OrElseError<T, DbResult<T>>(task.Result, next))
			: OrElseAsync(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OrElseAsync<T>(
		ValueTask<DbResult<T>> task,
		Func<Exception, DbResult<T>> next)
		=> DbResultOps.OrElseError<T, DbResult<T>>(
			await DbResultOps.Settled(task).ConfigureAwait(false), next);

	/// <summary>
	/// <see cref="DbResultExtensions.OrElse{T}(DbResult{T}, Func{DbResult{T}})"/> on the task of a result: when there is no row, runs another step, such as a second query. The second step runs only for no row, not after a failure.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="task">The task of the result.</param>
	/// <param name="next">Starts the other step; it takes no argument, because <see cref="None"/> carries nothing. A task of it that throws is the failure case, except a cancellation.</param>
	/// <returns>A task of what the step produces when the result is <see cref="None"/>; otherwise of the result; or the failure of <paramref name="next"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;Post&gt; post = await posts.BySlug(slug)
	///     .Try().SingleAsync(ct)
	///     .OrElse(() => posts.ByFormerSlug(slug)
	///         .Try().SingleAsync(ct));
	/// </code>
	/// </example>
	/// <seealso cref="OrElse{T}(ValueTask{DbResult{T}}, Func{DbResult{T}})"/>
	public static ValueTask<DbResult<T>> OrElse<T>(
		this ValueTask<DbResult<T>> task,
		Func<ValueTask<DbResult<T>>> next)
	{
		DbResultExtensions.Need(next, nameof(next));

		return task.IsCompletedSuccessfully
			? DbResultOps.OrElseNoneAsync<DbResult<T>, T>(task.Result, next)
			: OrElseAsync(task, next);
	}

	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
	static async ValueTask<DbResult<T>> OrElseAsync<T>(
		ValueTask<DbResult<T>> task,
		Func<ValueTask<DbResult<T>>> next)
		=> await DbResultOps
			.OrElseNoneAsync<DbResult<T>, T>(
				await DbResultOps.Settled(task).ConfigureAwait(false), next)
			.ConfigureAwait(false);
}
