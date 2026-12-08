namespace Open.Database.Extensions;

/// <summary>
/// The operators of a <see cref="DbResult{T}"/>, a <see cref="DbTry{T}"/> and a <see cref="DbOption{T}"/>: keep going from a value, handle a failure or a missing row, run a side effect, and collapse the result to a plain value.
/// </summary>
/// <remarks>
/// <para>
/// A result offers the operators for the cases it has, and an operator that removes a case returns the narrower type.
/// The same operators exist on the <see cref="ValueTask{TResult}"/> of a result in <see cref="DbResultTaskExtensions"/>, so a chain awaits once, at its end; the example below is that task chain.
/// </para>
/// <para>
/// The return type of an operator decides what happens to what its delegate throws.
/// Where it returns a <see cref="DbResult{T}"/> or a <see cref="DbTry{T}"/>, the exception becomes the failure case.
/// Where it returns a <see cref="DbOption{T}"/> or a plain value, which have no failure case, the exception leaves the chain.
/// An <see cref="OperationCanceledException"/> whose own token is canceled is thrown again in both, so a cancellation is never a case.
/// A delegate that is <see langword="null"/> is refused at the call with <see cref="ArgumentNullException"/>, and a type the package refuses with <see cref="NotSupportedException"/>.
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
/// <seealso cref="DbResult{T}"/>
/// <seealso cref="DbResultTaskExtensions"/>
public static partial class DbResultExtensions
{
	// Refuses a missing delegate at the call.
	internal static void Need<TDelegate>(TDelegate? value, string name)
		where TDelegate : class
	{
		if (value is null)
		{
			throw UnionMessages.Missing(name);
		}
	}

	// ---- Then ----

	/// <summary>
	/// Continues from the value: maps it to another value. <see cref="None"/> and a failure pass on unchanged.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type the value is mapped to. It must not be <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="map">Maps the value; a found NULL is passed to it as <see langword="null"/>.</param>
	/// <returns>The mapped value; or <see cref="None"/> or the failure of <paramref name="result"/>, or the failure of <paramref name="map"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <exception cref="NotSupportedException"><typeparamref name="U"/> is <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>, which a result could not tell from its other cases. Return the value's own type from the delegate.</exception>
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// A delegate that returns a <see cref="DbResult{T}"/> is the other overload, which does not nest the result.
	/// </remarks>
	/// <seealso cref="Then{T, U}(DbResult{T}, Func{T, DbResult{U}})"/>
	/// <seealso cref="OnlyIf{T}(DbResult{T}, Func{T, bool})"/>
	public static DbResult<U> Then<T, U>(
		this DbResult<T> result,
		Func<T, U> map)
	{
		Need(map, nameof(map));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenMap(result, map);
	}

	/// <summary>
	/// Continues from the value: runs a step that has a result of its own (another query, for example). <see cref="None"/> and a failure pass on unchanged, so the first <see cref="None"/> or failure wins and the result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next result's value. It must not be <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Gets the next result from the value; a found NULL is passed to it as <see langword="null"/>.</param>
	/// <returns>What <paramref name="next"/> returns; or <see cref="None"/> or the failure of <paramref name="result"/>, or the failure of <paramref name="next"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <exception cref="NotSupportedException"><typeparamref name="U"/> is <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>, which a result could not tell from its other cases. Return the value's own type from the delegate.</exception>
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <seealso cref="Then{T, U}(DbResult{T}, Func{T, U})"/>
	/// <seealso cref="OrElse{T}(DbResult{T}, Func{DbResult{T}})"/>
	public static DbResult<U> Then<T, U>(
		this DbResult<T> result,
		Func<T, DbResult<U>> next)
	{
		Need(next, nameof(next));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenNext<T, DbResult<U>, U>(result, next);
	}

	/// <summary>
	/// Continues from the value with an async step that gives another value, which is awaited. <see cref="None"/> and a failure pass on unchanged.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type the step gives. It must not be <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="map">Starts the step from the value; a found NULL is passed to it as <see langword="null"/>. An <see langword="async"/> lambda is awaited. To call a method that returns a <see cref="Task"/>, call it inside an <see langword="async"/> lambda and await it.</param>
	/// <returns>A task of the value the step gave; or <see cref="None"/> or the failure of <paramref name="result"/>, or the failure of <paramref name="map"/>. Await it: a step that is not awaited runs unobserved, and its failure is lost.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <exception cref="NotSupportedException"><typeparamref name="U"/> is <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>. The message says what to write instead.</exception>
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// A task of the step that throws is the failure case, except a cancellation.
	/// </remarks>
	/// <seealso cref="Then{T, U}(DbResult{T}, Func{T, U})"/>
	public static ValueTask<DbResult<U>> Then<T, U>(
		this DbResult<T> result,
		Func<T, ValueTask<U>> map)
	{
		Need(map, nameof(map));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenMapAsync<DbResult<U>, T, U>(result, map);
	}

	/// <summary>
	/// Continues from the value with an async step that has a result of its own (another query, for example), which is awaited. <see cref="None"/> and a failure pass on unchanged, so the first <see cref="None"/> or failure wins and the result is never nested.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="U">The type of the next result's value. It must not be <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Starts the next step from the value; a found NULL is passed to it as <see langword="null"/>.</param>
	/// <returns>A task of what <paramref name="next"/> produces; or <see cref="None"/> or the failure of <paramref name="result"/>, or the failure of <paramref name="next"/>. Await it: a step that is not awaited runs unobserved, and its failure is lost.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <exception cref="NotSupportedException"><typeparamref name="U"/> is <see cref="object"/>, <see cref="None"/>, an exception type, a task or a <see cref="DbResult{T}"/>. The message says what to write instead.</exception>
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <seealso cref="Then{T, U}(DbResult{T}, Func{T, DbResult{U}})"/>
	public static ValueTask<DbResult<U>> Then<T, U>(
		this DbResult<T> result,
		Func<T, ValueTask<DbResult<U>>> next)
	{
		Need(next, nameof(next));
		ResultType<U>.CheckThen();
		return DbResultOps.ThenNextAsync<DbResult<U>, T, DbResult<U>, U>(result, next);
	}

	/// <summary>
	/// Keeps the value only when it passes the test: otherwise the result is <see cref="None"/>. <see cref="None"/> and a failure pass on unchanged.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="test">Tests the value; a found NULL is passed to it as <see langword="null"/>.</param>
	/// <returns><paramref name="result"/> when the test is true; <see cref="None"/> when it is false; or the failure of <paramref name="result"/> or of <paramref name="test"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;Post&gt; published = await posts.ById(id)
	///     .Try().SingleAsync(ct)
	///     .OnlyIf(static post => post.IsPublished);
	/// </code>
	/// </example>
	/// <seealso cref="Then{T, U}(DbResult{T}, Func{T, U})"/>
	public static DbResult<T> OnlyIf<T>(
		this DbResult<T> result,
		Func<T, bool> test)
	{
		Need(test, nameof(test));
		return DbResultOps.OnlyIf(result, test);
	}

	// ---- Catch ----

	/// <summary>
	/// Turns every failure into a value, so what is returned has no failure case: a value or <see cref="None"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="recover">Gets the value to use from the exception. It does not run for a result that was never assigned.</param>
	/// <returns>The value <paramref name="recover"/> returns for a failure; otherwise the value or <see cref="None"/> of <paramref name="result"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// It catches every failure a result can hold, an <see cref="OperationCanceledException"/> the terminal's own token did not cancel included.
	/// What <paramref name="recover"/> itself throws leaves the chain, like a <see langword="throw"/> inside a <see langword="catch"/> block; the returned type has no failure case to hold it.
	/// A <c>Catch</c> that returns a fallback without logging hides bugs in the delegates before it: log first, with <see cref="OnFailure{T}(DbResult{T}, Action{Exception})"/>.
	/// A result that was never assigned (a <see langword="default"/> result) is a defect in the caller's code, not a failure of a call, so what is returned is a <see langword="default"/> <see cref="DbOption{T}"/> and the fallback does not hide it; <see cref="OnFailure{T}(DbResult{T}, Action{Exception})"/> before the <c>Catch</c> still sees it.
	/// </remarks>
	/// <example>
	/// <code language="csharp">
	/// DbOption&lt;int?&gt; count = await posts.CommentCount(id)
	///     .Try().ExecuteScalarAsync(ct)
	///     .OnFailure(log, static (log, ex) => log.LogError(ex, "The count could not be read."))
	///     .Catch(static _ => 0);
	/// </code>
	/// </example>
	/// <seealso cref="Catch{T, TException}(DbResult{T}, Func{TException, T})"/>
	public static DbOption<T> Catch<T>(
		this DbResult<T> result,
		Func<Exception, T> recover)
	{
		Need(recover, nameof(recover));
		return new DbOption<T>(DbResultOps.CatchAll(result, recover));
	}

	/// <summary>
	/// Turns a failure of one exception type into a value. Any other failure, a value, <see cref="None"/> and a result that was never assigned pass on unchanged.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TException">The type of exception to catch, which may be <see cref="OperationCanceledException"/>.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="recover">Gets the value to use from the exception.</param>
	/// <returns>The value <paramref name="recover"/> returns; or <paramref name="result"/> when it is not a failure of that type; or the failure of <paramref name="recover"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// Name both type parameters, or leave both out and type the lambda's parameter: <c>.Catch((DbException ex) =&gt; ...)</c>.
	/// </remarks>
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;int&gt; removed = await deletePost.Using(connectionFactory)
	///     .AddParam("id", id)
	///     .Try().ExecuteNonQueryAsync(ct)
	///     .Catch(static (DbException _) => -1);
	/// </code>
	/// </example>
	/// <seealso cref="Catch{T}(DbResult{T}, Func{Exception, T})"/>
	public static DbResult<T> Catch<T, TException>(
		this DbResult<T> result,
		Func<TException, T> recover)
		where TException : Exception
	{
		Need(recover, nameof(recover));
		return DbResultOps.Catch(result, recover);
	}

	// ---- OnSuccess, OnNone, OnFailure, OrElse ----

	/// <summary>
	/// Runs an action on the value, and passes the result on unchanged. It does not run on <see cref="None"/> or a failure.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect; a found NULL is passed to it as <see langword="null"/>. A capturing lambda is allocated at every call, even when it does not run: use the overload that passes a state with a <see langword="static"/> lambda.</param>
	/// <returns><paramref name="result"/>; or the failure of <paramref name="action"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// An action that must be awaited: pass an <see langword="async"/> lambda or a function that returns a <see cref="ValueTask"/>. A lambda that returns a <see cref="Task"/> without <see langword="async"/> binds this overload, and the task is dropped.
	/// </remarks>
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;List&lt;Post&gt;&gt; read = await posts.Drafts()
	///     .Try().ToListAsync(ct)
	///     .OnSuccess(log, static (log, drafts) => log.LogInformation("{Count} drafts to process.", drafts.Count));
	/// </code>
	/// </example>
	/// <seealso cref="OnSuccess{T, TState}(DbResult{T}, TState, Action{TState, T})"/>
	/// <seealso cref="OnFailure{T}(DbResult{T}, Action{Exception})"/>
	public static DbResult<T> OnSuccess<T>(
		this DbResult<T> result,
		Action<T> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnSuccess(result, action);
	}

	/// <summary>
	/// Runs an action on the value with a state, and passes the result on unchanged. With a <see langword="static"/> lambda it allocates nothing. It does not run on <see cref="None"/> or a failure.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state, such as a logger. A value type is not boxed.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What the action needs, handed to it as it is; <see langword="null"/> is allowed.</param>
	/// <param name="action">The side effect; it gets the state and the value (a found NULL is <see langword="null"/>).</param>
	/// <returns><paramref name="result"/>; or the failure of <paramref name="action"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;List&lt;Post&gt;&gt; read = await posts.Drafts()
	///     .Try().ToListAsync(ct)
	///     .OnSuccess(log, static (log, list) => log.LogInformation("{Count} drafts", list.Count));
	/// </code>
	/// </example>
	/// <seealso cref="OnSuccess{T}(DbResult{T}, Action{T})"/>
	/// <seealso cref="OnFailure{T, TState}(DbResult{T}, TState, Action{TState, Exception})"/>
	public static DbResult<T> OnSuccess<T, TState>(
		this DbResult<T> result,
		TState state,
		Action<TState, T> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnSuccess(result, state, action);
	}

	/// <summary>
	/// Runs a side effect when there is no row, and passes the result on as it is.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect, such as a log call. It takes no argument, because <see cref="None"/> carries nothing.</param>
	/// <returns><paramref name="result"/>; or the failure of <paramref name="action"/> when it throws.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// It runs for no row only: not for a value, a found NULL, a failure or a result that was never assigned.
	/// </remarks>
	/// <example>
	/// <code language="csharp">
	/// Post? post = await posts.BySlug(slug)
	///     .Try().SingleAsync(ct)
	///     .OnNone(static () => Console.WriteLine("No such post."))
	///     .OnFailure(static ex => Console.Error.WriteLine(ex.Message))
	///     .OrDefault();
	/// </code>
	/// </example>
	/// <seealso cref="OnNone{T, TState}(DbResult{T}, TState, Action{TState})"/>
	/// <seealso cref="OnFailure{T}(DbResult{T}, Action{Exception})"/>
	public static DbResult<T> OnNone<T>(
		this DbResult<T> result,
		Action action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnNone(result, action);
	}

	/// <summary>
	/// <see cref="OnNone{T}(DbResult{T}, Action)"/> with a state passed to the action, so a static lambda captures nothing.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What <paramref name="action"/> gets, such as the logger or the key that was looked for.</param>
	/// <param name="action">The side effect.</param>
	/// <returns><paramref name="result"/>; or the failure of <paramref name="action"/> when it throws.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;Post&gt; post = await posts.ById(id)
	///     .Try().SingleAsync(ct)
	///     .OnNone(log, static log => log.LogWarning("No such post."));
	/// </code>
	/// </example>
	/// <seealso cref="OnNone{T}(DbResult{T}, Action)"/>
	public static DbResult<T> OnNone<T, TState>(
		this DbResult<T> result,
		TState state,
		Action<TState> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnNone(result, state, action);
	}

	/// <summary>
	/// Runs an action on the exception of a failure, and passes the result on unchanged. It does not run on a value or <see cref="None"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect, typically a log call; a result that was never assigned gives it the "never assigned" exception. A capturing lambda is allocated at every call, on the success path too: use the overload that passes a state with a <see langword="static"/> lambda.</param>
	/// <returns><paramref name="result"/>; or, when <paramref name="action"/> throws, that exception as a failure in place of the original one.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// Keep the action to a log call: what it throws takes the place of the original failure.
	/// It never sees the cancellation of the terminal's token: the terminal threw it, so there is no result to pass on.
	/// </remarks>
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;Post&gt; post = await posts.ById(id)
	///     .Try().SingleAsync(ct)
	///     .OnFailure(static ex => Console.Error.WriteLine(ex.Message));
	/// </code>
	/// </example>
	/// <seealso cref="OnFailure{T, TState}(DbResult{T}, TState, Action{TState, Exception})"/>
	/// <seealso cref="Catch{T}(DbResult{T}, Func{Exception, T})"/>
	public static DbResult<T> OnFailure<T>(
		this DbResult<T> result,
		Action<Exception> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnFailure<DbResult<T>, T>(result, action);
	}

	/// <summary>
	/// Runs an action on the exception of a failure with a state, and passes the result on unchanged. With a <see langword="static"/> lambda it allocates nothing. It does not run on a value or <see cref="None"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state, such as a logger. A value type is not boxed.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What the action needs, handed to it as it is; <see langword="null"/> is allowed.</param>
	/// <param name="action">The side effect, typically a log call; it gets the state and the exception (the "never assigned" exception for a result that was never assigned).</param>
	/// <returns><paramref name="result"/>; or, when <paramref name="action"/> throws, that exception as a failure in place of the original one.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;Post&gt; post = await posts.ById(id)
	///     .Try().SingleAsync(ct)
	///     .OnFailure(log, static (log, ex) => log.LogError(ex, "The post could not be read."));
	/// </code>
	/// </example>
	/// <seealso cref="OnFailure{T}(DbResult{T}, Action{Exception})"/>
	/// <seealso cref="OnSuccess{T, TState}(DbResult{T}, TState, Action{TState, T})"/>
	public static DbResult<T> OnFailure<T, TState>(
		this DbResult<T> result,
		TState state,
		Action<TState, Exception> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnFailure<DbResult<T>, T, TState>(result, state, action);
	}

	/// <summary>
	/// Runs an async action on the value, awaits it, and passes the result on unchanged. It does not run on <see cref="None"/> or a failure.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect; a found NULL is passed to it as <see langword="null"/>. An <see langword="async"/> lambda is awaited; a lambda that returns a <see cref="Task"/> without awaiting it is not. A capturing lambda is allocated at every call: use the overload that passes a state.</param>
	/// <returns>A task of <paramref name="result"/>; or of the failure of <paramref name="action"/>. Await it: an action that is not awaited runs unobserved, and its failure is lost.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <seealso cref="OnSuccess{T}(DbResult{T}, Action{T})"/>
	public static ValueTask<DbResult<T>> OnSuccess<T>(
		this DbResult<T> result,
		Func<T, ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnSuccessAsync<DbResult<T>, T>(result, action);
	}

	/// <summary>
	/// Runs an async action on the value with a state, awaits it, and passes the result on unchanged. With a <see langword="static"/> lambda that completes at once it allocates nothing. It does not run on <see cref="None"/> or a failure.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state, such as a logger. A value type is not boxed.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What the action needs, handed to it as it is; <see langword="null"/> is allowed.</param>
	/// <param name="action">The side effect; it gets the state and the value (a found NULL is <see langword="null"/>). An <see langword="async"/> lambda is awaited.</param>
	/// <returns>A task of <paramref name="result"/>; or of the failure of <paramref name="action"/>. Await it: an action that is not awaited runs unobserved, and its failure is lost.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <seealso cref="OnSuccess{T, TState}(DbResult{T}, TState, Action{TState, T})"/>
	public static ValueTask<DbResult<T>> OnSuccess<T, TState>(
		this DbResult<T> result,
		TState state,
		Func<TState, T, ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnSuccessAsync<DbResult<T>, T, TState>(result, state, action);
	}

	/// <summary>
	/// <see cref="OnNone{T}(DbResult{T}, Action)"/> with a side effect that returns a <see cref="ValueTask"/>, which is awaited.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="OnNone{T}(DbResult{T}, Action)"/>
	public static ValueTask<DbResult<T>> OnNone<T>(
		this DbResult<T> result,
		Func<ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnNoneAsync<DbResult<T>, T>(result, action);
	}

	/// <summary>
	/// <see cref="OnNone{T}(DbResult{T}, Func{ValueTask})"/> with a state passed to the action.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What <paramref name="action"/> gets.</param>
	/// <param name="action">The side effect.</param>
	/// <returns>A task of the result; or of the failure of <paramref name="action"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <seealso cref="OnNone{T}(DbResult{T}, Func{ValueTask})"/>
	public static ValueTask<DbResult<T>> OnNone<T, TState>(
		this DbResult<T> result,
		TState state,
		Func<TState, ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnNoneAsync<DbResult<T>, T, TState>(result, state, action);
	}

	/// <summary>
	/// Runs an async action on the exception of a failure, awaits it, and passes the result on unchanged. It does not run on a value or <see cref="None"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="action">The side effect, typically a log call; a result that was never assigned gives it the "never assigned" exception. An <see langword="async"/> lambda is awaited; a lambda that returns a <see cref="Task"/> without awaiting it is not. A capturing lambda is allocated at every call: use the overload that passes a state.</param>
	/// <returns>A task of <paramref name="result"/>; or, when <paramref name="action"/> throws, that exception as a failure in place of the original one. Await it: an action that is not awaited runs unobserved, and its failure is lost.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// Keep the action to a log call: what it throws takes the place of the original failure, and a later <c>OnFailure</c> receives what it threw.
	/// It never sees the cancellation of the terminal's token: the terminal threw it, so there is no result to pass on.
	/// </remarks>
	/// <seealso cref="OnFailure{T}(DbResult{T}, Action{Exception})"/>
	public static ValueTask<DbResult<T>> OnFailure<T>(
		this DbResult<T> result,
		Func<Exception, ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnFailureAsync<DbResult<T>, T>(result, action);
	}

	/// <summary>
	/// Runs an async action on the exception of a failure with a state, awaits it, and passes the result on unchanged. With a <see langword="static"/> lambda that completes at once it allocates nothing. It does not run on a value or <see cref="None"/>.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <typeparam name="TState">The type of the state, such as a logger. A value type is not boxed.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="state">What the action needs, handed to it as it is; <see langword="null"/> is allowed.</param>
	/// <param name="action">The side effect, typically a log call; it gets the state and the exception (the "never assigned" exception for a result that was never assigned). An <see langword="async"/> lambda is awaited.</param>
	/// <returns>A task of <paramref name="result"/>; or, when <paramref name="action"/> throws, that exception as a failure in place of the original one. Await it: an action that is not awaited runs unobserved, and its failure is lost.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// </remarks>
	/// <seealso cref="OnFailure{T, TState}(DbResult{T}, TState, Action{TState, Exception})"/>
	public static ValueTask<DbResult<T>> OnFailure<T, TState>(
		this DbResult<T> result,
		TState state,
		Func<TState, Exception, ValueTask> action)
	{
		Need(action, nameof(action));
		return DbResultOps.OnFailureAsync<DbResult<T>, T, TState>(result, state, action);
	}

	/// <summary>
	/// Continues from <see cref="None"/>: when there is no row, takes the result of another step. A value and a failure pass on as they are.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Gets the other result. It takes no argument, because <see cref="None"/> carries nothing; a lambda that returns a plain <typeparamref name="T"/> or <c>new None()</c> fits through the union's own conversion.</param>
	/// <returns>What <paramref name="next"/> returns when <paramref name="result"/> is <see cref="None"/>; otherwise <paramref name="result"/>; or the failure of <paramref name="next"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// It is the counterpart of <see cref="Then{T, U}(DbResult{T}, Func{T, DbResult{U}})"/>, which continues from a value.
	/// </remarks>
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;Post&gt; post = await posts.BySlug(slug)
	///     .Try().SingleAsync(ct)
	///     .OrElse(() => fallbackPost);
	/// </code>
	/// </example>
	/// <seealso cref="Then{T, U}(DbResult{T}, Func{T, DbResult{U}})"/>
	public static DbResult<T> OrElse<T>(
		this DbResult<T> result,
		Func<DbResult<T>> next)
	{
		Need(next, nameof(next));
		return DbResultOps.OrElseNone<T, DbResult<T>>(result, next);
	}

	/// <summary>
	/// Continues from a failure: takes the result of another step in its place. A value and <see cref="None"/> pass on as they are.
	/// </summary>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="result">The result.</param>
	/// <param name="next">Gets the other result from the exception. Return a value to recover, <c>new None()</c> for no row, the same exception to keep the failure, or another exception to replace it.</param>
	/// <returns>What <paramref name="next"/> returns when <paramref name="result"/> is a failure; otherwise <paramref name="result"/>; or the failure of <paramref name="next"/>.</returns>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-guard']/*" />
	/// <remarks>
	/// <include file="Unions.docs.xml" path="docs/members[@name='delegate-case']/*" />
	/// A result that was never assigned is a defect in the code, not a failure of the database: it passes on as it is, and <paramref name="next"/> does not run.
	/// Where the answer to a failure is a value, <c>Catch</c> says the same with less.
	/// </remarks>
	/// <example>
	/// <code language="csharp">
	/// DbResult&lt;Post&gt; post = await posts.BySlug(slug)
	///     .Try().SingleAsync(ct)
	///     .OrElse(ex => ex is TimeoutException ? new None() : ex);
	/// </code>
	/// </example>
	/// <seealso cref="Catch{T}(DbResult{T}, Func{Exception, T})"/>
	/// <seealso cref="OrElse{T}(DbResult{T}, Func{DbResult{T}})"/>
	public static DbResult<T> OrElse<T>(
		this DbResult<T> result,
		Func<Exception, DbResult<T>> next)
	{
		Need(next, nameof(next));
		return DbResultOps.OrElseError<T, DbResult<T>>(result, next);
	}
}
