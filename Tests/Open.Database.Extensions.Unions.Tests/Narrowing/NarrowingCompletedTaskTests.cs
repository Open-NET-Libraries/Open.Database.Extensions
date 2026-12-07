using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace Open.Database.Extensions.Unions.Tests.Narrowing;

// Every operator on the task of a result that takes a function, read from the class itself so that a new overload cannot be missed,
// run on a task that has already completed, with a function that throws before it returns:
// - an ordinary exception is never thrown at the call: it becomes the failure case, or the await throws it;
// - a cancellation is thrown at the call by an operator that gives a DbResult or a DbTry, and by the await of one that gives a DbOption or the plain value.
[ExcludeFromCodeCoverage]
public static class NarrowingCompletedTaskTests
{
	sealed class Ran
	{
		public bool Yes { get; set; }
	}

	readonly record struct Outcome(Exception? AtTheCall, Exception? AtTheAwait, object? Value, bool CanHoldAFailure);

	static IEnumerable<MethodInfo> OperatorsThatTakeAFunction()
		=> typeof(DbResultTaskExtensions)
			.GetMethods(BindingFlags.Public | BindingFlags.Static)
			.Where(static m => m.GetParameters().Any(static p => typeof(Delegate).IsAssignableFrom(p.ParameterType)));

	static MethodInfo Close(MethodInfo method)
		=> method.IsGenericMethodDefinition
			? method.MakeGenericMethod([.. method.GetGenericArguments()
				.Select(static a => a.Name == "TException" ? typeof(InvalidOperationException) : typeof(int))])
			: method;

	// The completed tasks of every state the receiver can hold that has a case: a value, no row, a failure.
	static IEnumerable<object> Receivers(Type taskType)
	{
		Type shape = taskType.GetGenericArguments()[0];
		Type value = shape.GetGenericArguments()[0];
		object held = value == typeof(int) ? 5
			: value.IsArray ? new[] { 1, 2 }
			: new List<int> { 1, 2 };

		object[] states = [held, new None(), new InvalidOperationException("failed")];
		foreach (object state in states)
		{
			ConstructorInfo? constructor = shape.GetConstructors()
				.SingleOrDefault(c => c.GetParameters() is [{ } p] && p.ParameterType.IsInstanceOfType(state));

			if (constructor is not null)
			{
				yield return Activator.CreateInstance(taskType, constructor.Invoke([state]))!;
			}
		}
	}

	static Delegate Throwing(Type type, Exception exception, Ran ran)
	{
		MethodInfo invoke = type.GetMethod("Invoke")!;

		return Expression.Lambda(
			type,
			Expression.Block(
				Expression.Assign(Expression.Property(Expression.Constant(ran), nameof(Ran.Yes)), Expression.Constant(true)),
				Expression.Throw(Expression.Constant(exception, typeof(Exception)), invoke.ReturnType)),
			invoke.GetParameters().Select(static p => Expression.Parameter(p.ParameterType)))
			.Compile();
	}

	static async Task<Outcome> Call(MethodInfo method, object?[] arguments)
	{
		Type result = method.ReturnType.GetGenericArguments()[0];
		bool canHold = result.IsGenericType
			&& (result.GetGenericTypeDefinition() == typeof(DbResult<>) || result.GetGenericTypeDefinition() == typeof(DbTry<>));

		object returned;
		try
		{
			returned = method.Invoke(null, arguments)!;
		}
		catch (TargetInvocationException ex)
		{
			return new(ex.InnerException, null, null, canHold);
		}

		var task = (Task)returned.GetType().GetMethod(nameof(ValueTask<>.AsTask))!.Invoke(returned, null)!;
		try
		{
			await task;
		}
		catch (Exception ex)
		{
			return new(null, ex, null, canHold);
		}

		return new(null, null, task.GetType().GetProperty(nameof(Task<>.Result))!.GetValue(task), canHold);
	}

	static async Task Check(Exception thrown, Func<Outcome, bool> expected)
	{
		List<string> wrong = [];
		int operators = 0;

		foreach (MethodInfo definition in OperatorsThatTakeAFunction())
		{
			MethodInfo method = Close(definition);
			ParameterInfo[] parameters = method.GetParameters();
			bool ranOnce = false;
			operators++;

			foreach (object receiver in Receivers(parameters[0].ParameterType))
			{
				Ran ran = new();
				object?[] arguments = [receiver, .. parameters.Skip(1)
					.Select(p => typeof(Delegate).IsAssignableFrom(p.ParameterType) ? Throwing(p.ParameterType, thrown, ran) : (object)7)];

				Outcome outcome = await Call(method, arguments);
				if (!ran.Yes)
				{
					continue;
				}

				ranOnce = true;
				if (!expected(outcome))
				{
					wrong.Add($"{method}: at the call {outcome.AtTheCall?.GetType().Name ?? "nothing"}, at the await {outcome.AtTheAwait?.GetType().Name ?? "nothing"}.");
				}
			}

			if (!ranOnce)
			{
				wrong.Add($"{method}: no state ran its function, so nothing was checked.");
			}
		}

		Assert.True(wrong.Count == 0, string.Join(Environment.NewLine, wrong));
		// There were this many when the test was written; far fewer would mean the search above no longer finds them.
		Assert.True(operators >= 88, $"Only {operators} operators that take a function were found.");
	}

	[Fact]
	public static async Task AnOrdinaryException_IsNeverThrownAtTheCall()
	{
		KeyNotFoundException boom = new("thrown by the function");

		await Check(
			boom,
			outcome => outcome.AtTheCall is null
				&& (outcome.CanHoldAFailure
					? outcome.AtTheAwait is null && ReferenceEquals(boom, ((IUnion)outcome.Value!).Value)
					: ReferenceEquals(boom, outcome.AtTheAwait)));
	}

	[Fact]
	public static async Task ACancellation_IsThrownAtTheCall_OnlyByAnOperatorThatGivesADbResultOrADbTry()
	{
		using CancellationTokenSource source = new();
		await source.CancelAsync();
		OperationCanceledException canceled = new(source.Token);

		await Check(
			canceled,
			outcome => outcome.CanHoldAFailure
				? ReferenceEquals(canceled, outcome.AtTheCall)
				: outcome.AtTheCall is null && ReferenceEquals(canceled, outcome.AtTheAwait));
	}
}
