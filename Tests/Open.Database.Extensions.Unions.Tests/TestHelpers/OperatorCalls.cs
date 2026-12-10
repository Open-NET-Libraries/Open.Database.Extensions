using System.Collections;
using System.Linq.Expressions;
using System.Reflection;

namespace Open.Database.Extensions.Unions.Tests;

/// <summary>What an operator is given.</summary>
public enum Given
{
	Value,

	/// <summary>Another value, so a test of an <c>OnlyIf</c> or a <c>Where</c> goes the other way.</summary>
	OtherValue,
	None,
	Failure,

	/// <summary>A completed failure that holds the exception of <see cref="TimesOut"/>.</summary>
	FailureTimeout,
	Unassigned,

	/// <summary>A task that faulted.</summary>
	Faults,

	/// <summary>A task canceled by its own token.</summary>
	Cancels,

	/// <summary>A task that threw an <see cref="OperationCanceledException"/> whose token is not canceled.</summary>
	TimesOut,
}

/// <summary>When the task an operator is given completes.</summary>
public enum Input
{
	/// <summary>The operator is given a result, not a task.</summary>
	Plain,
	Completed,
	Suspended,
}

/// <summary>What the function given to an operator does. The last five need a function that gives a task.</summary>
public enum Step
{
	Completes,
	Throws,
	Cancels,
	TimesOut,
	Suspends,
	Faults,
	FaultsLater,
	CancelsLater,
	TimesOutLater,
}

/// <summary>What one call of an operator did.</summary>
/// <param name="ThrewAtCall">The call itself threw, before it gave a task.</param>
/// <param name="DoneAtCall">The task had completed when the call returned.</param>
/// <param name="Status">ok, faulted, canceled, or hang when the task did not complete in time.</param>
/// <param name="Result">The result, or the exception.</param>
/// <param name="Error">The exception that left the operator.</param>
/// <param name="Calls">What each call of the function was given.</param>
/// <param name="InputReads">How often the library took the result of the task it was given.</param>
[ExcludeFromCodeCoverage]
public sealed record Outcome(
	bool ThrewAtCall, bool DoneAtCall,
	string Status, string Result, Exception? Error,
	string Calls, int InputReads,
	OperatorCalls.Script Script)
{
	/// <summary>
	/// What must not depend on when anything completed.
	/// A cancellation leaves the task canceled or faulted: an operator given a completed task hands the exception over with <c>Task.FromException</c>, which faults, where an async method cancels.
	/// </summary>
	public string Observed
		=> $"{(Error is OperationCanceledException ? "canceled or faulted" : Status)} {Result} calls[{Calls}]";
}

/// <summary>
/// Every public operator of <see cref="DbResultExtensions"/> and <see cref="DbResultTaskExtensions"/> that gives a task, callable by name,
/// so a test states a rule once and it holds for each overload, one added later too.
/// </summary>
[ExcludeFromCodeCoverage]
public static class OperatorCalls
{
	public static readonly IReadOnlyDictionary<string, MethodInfo> All
		= new[] { typeof(DbResultExtensions), typeof(DbResultTaskExtensions) }
			.SelectMany(static t => t.GetMethods(BindingFlags.Public | BindingFlags.Static))
			.Where(static m => m.ReturnType.IsGenericType && m.ReturnType.GetGenericTypeDefinition() == typeof(ValueTask<>))
			.Select(static m => (Name: Signature(m), Method: Close(m)))
			.ToDictionary(static m => m.Name, static m => m.Method, StringComparer.Ordinal);

	public static string Signature(MethodInfo method)
		=> $"{method.DeclaringType!.Name}.{method.Name}`{method.GetGenericArguments().Length}({string.Join(", ", method.GetParameters().Select(static p => Name(p.ParameterType)))})";

	static string Name(Type type)
		=> type.IsArray
			? Name(type.GetElementType()!) + "[]"
			: !type.IsGenericType
				? type.Name
				: $"{type.Name[..type.Name.IndexOf('`')]}<{string.Join(",", type.GetGenericArguments().Select(Name))}>";

	static MethodInfo Close(MethodInfo method)
	{
		if (!method.IsGenericMethodDefinition)
		{
			return method;
		}

		Type[] open = method.GetGenericArguments();
		try
		{
			return method.MakeGenericMethod(
				[.. open.Select(static a => a.Name == "TException" ? typeof(InvalidOperationException) : typeof(int))]);
		}
		catch (ArgumentException)
		{
			// A constraint to a reference type.
			return method.MakeGenericMethod(
				[.. open.Select(static a => a.Name == "TException" ? typeof(InvalidOperationException) : typeof(string))]);
		}
	}

	public static bool TakesATask(MethodInfo method)
		=> Is(method.GetParameters()[0].ParameterType, typeof(ValueTask<>));

	/// <summary>The type of the result the operator is given: a DbResult, a DbTry or a DbOption.</summary>
	public static Type GivenType(MethodInfo method)
	{
		Type first = method.GetParameters()[0].ParameterType;
		return TakesATask(method) ? first.GetGenericArguments()[0] : first;
	}

	/// <summary>The type the operator's task gives.</summary>
	public static Type ResultType(MethodInfo method)
		=> method.ReturnType.GetGenericArguments()[0];

	public static bool Is(Type type, Type definition)
		=> type.IsGenericType && type.GetGenericTypeDefinition() == definition;

	public static bool HasAFunction(MethodInfo method)
		=> method.GetParameters().Any(static p => typeof(Delegate).IsAssignableFrom(p.ParameterType));

	/// <summary>The steps the functions of this operator can take.</summary>
	public static IEnumerable<Step> Steps(MethodInfo method)
	{
		if (!HasAFunction(method))
		{
			return [Step.Completes];
		}

		bool givesATask = method.GetParameters().Any(static p
			=> typeof(Delegate).IsAssignableFrom(p.ParameterType)
				&& p.ParameterType.GetMethod("Invoke")!.ReturnType is { } returned
				&& (returned == typeof(ValueTask) || Is(returned, typeof(ValueTask<>))));

		return Enum.GetValues<Step>().Where(s => givesATask || s < Step.Suspends);
	}

	/// <summary>The inputs that exist for this operator: a DbTry has no None, a DbOption no failure, and only a task can fault.</summary>
	public static IEnumerable<Given> Inputs(MethodInfo method)
	{
		Type given = GivenType(method);
		bool option = Is(given, typeof(DbOption<>));
		bool attempt = Is(given, typeof(DbTry<>));
		bool task = TakesATask(method);

		return Enum.GetValues<Given>().Where(g => g switch
		{
			Given.None => !attempt,
			Given.Failure or Given.FailureTimeout => !option,
			Given.Faults or Given.Cancels or Given.TimesOut => task,
			_ => true,
		});
	}

	public static IEnumerable<Input> Forms(MethodInfo method)
		=> TakesATask(method) ? [Input.Completed, Input.Suspended] : [Input.Plain];

	/// <summary>Calls the operator once and says what it did.</summary>
	/// <param name="completeOn">Where a suspended input is completed. What awaits it then runs on that thread; without it, on the thread pool.</param>
	public static async Task<Outcome> Run(
		MethodInfo method,
		Given given,
		Input form,
		Step step,
		Func<Action, Task>? completeOn = null)
	{
		Script script = new(step);
		ParameterInfo[] parameters = method.GetParameters();
		object?[] arguments = new object?[parameters.Length];

		for (int i = 1; i < parameters.Length; i++)
		{
			Type type = parameters[i].ParameterType;
			arguments[i] = typeof(Delegate).IsAssignableFrom(type)
				? script.Function(type)
				: Sample(type, 99);
		}

		Type givenType = GivenType(method);
		var source = (ISource?)null;
		if (form == Input.Plain)
		{
			arguments[0] = Make(givenType, given, script);
		}
		else
		{
			source = (ISource)Activator.CreateInstance(typeof(Source<>).MakeGenericType(givenType), [completeOn is null])!;
			arguments[0] = source.Task;
		}

		void Complete()
		{
			if (given == Given.Faults)
			{
				source!.Fail(script.InputError);
			}
			else if (given == Given.Cancels)
			{
				source!.Fail(script.InputCancellation);
			}
			else if (given == Given.TimesOut)
			{
				source!.Fail(script.InputTimeout);
			}
			else
			{
				source!.Succeed(Make(givenType, given, script)!);
			}
		}

		if (form == Input.Completed)
		{
			Complete();
		}

		bool done = true;
		Task task;
		bool threw = false;
		try
		{
			object returned = method.Invoke(null, BindingFlags.DoNotWrapExceptions, null, arguments, null)!;
			(done, task) = ((bool, Task))Consume
				.MakeGenericMethod(ResultType(method))
				.Invoke(null, [returned])!;
		}
		catch (Exception ex)
		{
			threw = true;
			task = System.Threading.Tasks.Task.FromException(ex);
		}

		if (form == Input.Suspended)
		{
			if (completeOn is null)
			{
				Complete();
			}
			else
			{
				await completeOn(Complete).ConfigureAwait(false);
			}
		}

		string status;
		string result;
		Exception? error = null;

		try
		{
			// The time limit makes an operator that never completes a failed test and not a hung run.
			await task
				.WaitAsync(TimeSpan.FromSeconds(10))
				.ConfigureAwait(false);
			status = "ok";
			result = script.Describe(task.GetType().GetProperty("Result")!.GetValue(task));
		}
		catch (Exception ex)
		{
			status = !task.IsCompleted ? "hang" : task.IsCanceled ? "canceled" : "faulted";
			result = script.Describe(ex);
			error = ex;
		}

		return new(threw, done, status, result, error, string.Join("; ", script.Calls), source?.Reads ?? 0, script);
	}

	static readonly MethodInfo Consume
		= typeof(OperatorCalls).GetMethod(nameof(ConsumeOnce), BindingFlags.NonPublic | BindingFlags.Static)!;

	static (bool, Task) ConsumeOnce<T>(ValueTask<T> task)
		=> (task.IsCompleted, task.AsTask());

	/// <summary>A value of <paramref name="type"/>, made from <paramref name="number"/>.</summary>
	static object? Sample(Type type, int number)
		=> type == typeof(int) ? number
			: type == typeof(string) ? "s" + number
			: type == typeof(bool) ? number % 2 == 0
			: type == typeof(int[]) ? new[] { number, number + 1, number + 2 }
			: type == typeof(List<int>) ? new List<int> { number, number + 1, number + 2 }
			: Is(type, typeof(DbResult<>)) || Is(type, typeof(DbTry<>)) || Is(type, typeof(DbOption<>))
				? Activator.CreateInstance(type, [Sample(type.GetGenericArguments()[0], number)])
				: throw new NotSupportedException($"No sample of {type}. Add one to {nameof(OperatorCalls)}.");

	static object? Make(Type type, Given given, Script script)
	{
		Type value = type.GetGenericArguments()[0];
		return given switch
		{
			Given.Value => Construct(value, Sample(value, 8)),
			Given.OtherValue => Construct(value, Sample(value, 7)),
			Given.None => Construct(typeof(None), default(None)),
			Given.Failure => Construct(typeof(Exception), script.InputError),
			Given.FailureTimeout => Construct(typeof(Exception), script.InputTimeout),
			Given.Unassigned => Activator.CreateInstance(type),
			_ => throw new NotSupportedException($"{given} is a task, not a result."),
		};

		object Construct(Type parameter, object? argument)
			=> type.GetConstructor([parameter])!.Invoke([argument]);
	}

	interface ISource
	{
		int Reads { get; }

		object Task { get; }

		void Succeed(object result);

		void Fail(Exception error);
	}

	sealed class Source<T>(bool runContinuationsAsynchronously) : ISource
	{
		readonly ReusedSource<T> _source = new() { RunContinuationsAsynchronously = runContinuationsAsynchronously };

		public int Reads => _source.Reads;

		public object Task => _source.Task;

		public void Succeed(object result)
			=> _source.SetResult((T)result);

		public void Fail(Exception error)
			=> _source.SetException(error);
	}

	/// <summary>The functions of one call: what they do, what they were given, and the exceptions of the call.</summary>
	public sealed class Script(Step step)
	{
		static readonly CancellationToken Canceled = new(canceled: true);

		public InvalidOperationException InputError { get; } = new("input failed");

		public OperationCanceledException InputCancellation { get; } = new("input canceled", Canceled);

		public OperationCanceledException InputTimeout { get; } = new("input timed out");

		public InvalidOperationException StepError { get; } = new("step failed");

		public OperationCanceledException StepCancellation { get; } = new("step canceled", Canceled);

		public OperationCanceledException StepTimeout { get; } = new("step timed out");

		public List<string> Calls { get; } = [];

		/// <summary>The exception a step of this call throws.</summary>
		public Exception StepException
			=> step switch
			{
				Step.Cancels or Step.CancelsLater => StepCancellation,
				Step.TimesOut or Step.TimesOutLater => StepTimeout,
				_ => StepError,
			};

		public Delegate Function(Type type)
		{
			MethodInfo invoke = type.GetMethod("Invoke")!;
			ParameterExpression[] parameters
				= [.. invoke.GetParameters().Select(static p => Expression.Parameter(p.ParameterType))];
			NewArrayExpression arguments = Expression.NewArrayInit(
				typeof(object),
				parameters.Select(static p => Expression.Convert(p, typeof(object))));

			MethodCallExpression body = invoke.ReturnType == typeof(void)
				? Expression.Call(Expression.Constant(this), nameof(Act), Type.EmptyTypes, arguments)
				: Expression.Call(Expression.Constant(this), nameof(Give), [invoke.ReturnType], arguments);

			return Expression.Lambda(type, body, parameters).Compile();
		}

		public void Act(object?[] arguments)
		{
			Record(arguments);
			if (step != Step.Completes)
			{
				throw StepException;
			}
		}

		public TReturn Give<TReturn>(object?[] arguments)
		{
			Record(arguments);
			Type type = typeof(TReturn);

			if (type == typeof(ValueTask))
			{
				return (TReturn)(object)Pending(true).VoidTask;
			}

			if (Is(type, typeof(ValueTask<>)))
			{
				return (TReturn)typeof(Script)
					.GetMethod(nameof(GiveTask), BindingFlags.NonPublic | BindingFlags.Instance)!
					.MakeGenericMethod(type.GetGenericArguments()[0])
					.Invoke(this, BindingFlags.DoNotWrapExceptions, null, [Last(arguments)], null)!;
			}

			if (step != Step.Completes)
			{
				throw StepException;
			}

			return type == typeof(Exception) || type.IsSubclassOf(typeof(Exception))
				? (TReturn)(object)StepError
				: (TReturn)Answer(type, Last(arguments));
		}

		ValueTask<T> GiveTask<T>(object? last)
			=> Pending((T)Answer(typeof(T), last)).Task;

		// A test is true for an even number, so it goes both ways; any other function gives 42.
		static object Answer(Type type, object? last)
			=> type == typeof(bool)
				? last is not int number || number % 2 == 0
				: Sample(type, 42)!;

		static object? Last(object?[] arguments)
			=> arguments.Length == 0 ? null : arguments[^1];

		// A task of a function, from a source that can be read once.
		ReusedSource<T> Pending<T>(T value)
		{
			if (step is Step.Throws or Step.Cancels or Step.TimesOut)
			{
				throw StepException;
			}

			var source = new ReusedSource<T>();
			Action complete = step is Step.Completes or Step.Suspends
				? () => source.SetResult(value)
				: () => source.SetException(StepException);

			if (step is Step.Completes or Step.Faults)
			{
				complete();
			}
			else
			{
				ThreadPool.QueueUserWorkItem(_ => complete());
			}

			return source;
		}

		void Record(object?[] arguments)
			=> Calls.Add($"({string.Join(",", arguments.Select(Describe))})");

		/// <summary>A result, an exception or a value as text, with an exception named by which it is.</summary>
		public string Describe(object? value)
			=> value switch
			{
				null => "null",
				Exception ex => ReferenceEquals(ex, InputError) ? "the input's error"
					: ReferenceEquals(ex, InputCancellation) ? "the input's cancellation"
					: ReferenceEquals(ex, InputTimeout) ? "the input's timeout"
					: ReferenceEquals(ex, StepError) ? "the step's error"
					: ReferenceEquals(ex, StepCancellation) ? "the step's cancellation"
					: ReferenceEquals(ex, StepTimeout) ? "the step's timeout"
					: $"{ex.GetType().Name}: {ex.Message}",
				string s => s,
				IEnumerable items => $"[{string.Join(",", items.Cast<object?>().Select(Describe))}]",
				_ when value.GetType() is var t
					&& (Is(t, typeof(DbResult<>)) || Is(t, typeof(DbTry<>)) || Is(t, typeof(DbOption<>)))
					=> $"{t.Name[..^2]}({Describe(t.GetProperty("Value")!.GetValue(value))})",
				_ => value.ToString()!,
			};
	}
}
