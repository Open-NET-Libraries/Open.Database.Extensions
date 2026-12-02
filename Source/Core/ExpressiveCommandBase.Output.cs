using System.Diagnostics;

namespace Open.Database.Extensions;

// A call that reads output parameters passes its OutputRun as the state of the run, and the run recognizes it by its type:
// the build step resolves the run's members with the names and PrepareCommand adds their parameters. A call without
// outputs pays one compare of its state's type (typeof, never 'state is', which boxes a value-type state in unoptimized
// code). The run is never kept on the command.
public abstract partial class ExpressiveCommandBase<TConnection, TCommand, TReader, TDbType, TThis>
		where TConnection : class, IDbConnection
		where TCommand : class, IDbCommand
		where TReader : class, IDataReader
		where TDbType : struct
		where TThis : ExpressiveCommandBase<TConnection, TCommand, TReader, TDbType, TThis>
{
	/// <summary>
	/// Asynchronously executes the command, as
	/// <see cref="DbCommand.ExecuteNonQueryAsync(System.Threading.CancellationToken)"/> does,
	/// and reads its output parameters and return code into a <typeparamref name="TOut"/>.
	/// </summary>
	/// <remarks>
	/// <para>
	/// Each member <c>Map&lt;TOut&gt;()</c> would read is an output parameter, built by the same rules (constructors, records,
	/// <c>required</c>, conversion, <c>[NullPolicy]</c>, <c>[NullValue]</c>, <c>[NotMapped]</c>).
	/// A member is matched to the parameter the way <c>AddParam(value)</c> is: when the names are known (a procedure's, or the
	/// <c>@name</c> markers of a text) by the same tiers (exact, ignoring case, ignoring case and underscores, then after a common prefix such as <c>p_</c> is removed from the parameter's name), and a member that matches none throws; otherwise it is sent under its own name.
	/// <c>[Column("name")]</c> names the parameter exactly.
	/// </para>
	/// <para>
	/// A member whose parameter was given a value (<c>AddParam</c>, <c>AddParams</c>) is sent as
	/// <see cref="ParameterDirection.InputOutput"/>, any other as <see cref="ParameterDirection.Output"/>, which sends NULL:
	/// a procedure's default for that parameter is not used.
	/// A parameter added with a null value is sent as InputOutput too, so a lost output cannot be told from a NULL: add no value for a pure output, only when the procedure reads it.
	/// A member named <c>ReturnValue</c> reads a stored procedure's return code. (In the named forms, <c>"ReturnValue"</c> names a declared parameter: the return code is <see cref="ExecuteReturnAsync{T}(CancellationToken)"/>.)
	/// </para>
	/// <para>
	/// A <see cref="DateTime"/> is sent as <see cref="DbType.DateTime2"/>; a <see cref="string"/> or <see cref="byte"/> array with size -1 (the whole value);
	/// a <see cref="decimal"/> needs <c>[Column(TypeName = "decimal(p,s)")]</c>; the declared scale also rounds a value sent in.
	/// A member of a <see cref="DateTime"/> read from a legacy <c>datetime</c> can differ from a row's in the last digits of its fraction (<c>.997</c> reads back as <c>.9966667</c>; see the article on expressive commands).
	/// </para>
	/// <para>
	/// To read one value instead of a model, name it: <see cref="ExecuteOutputAsync{T}(string, CancellationToken)"/>.
	/// A <see cref="decimal"/> of a given precision and scale is read with <see cref="ExecuteOutputAsync{T}(string, byte, byte, CancellationToken)"/>
	/// or <see cref="ExecuteOutputDecimalAsync(string, byte, byte, CancellationToken)"/>.
	/// </para>
	/// </remarks>
	/// <typeparam name="TOut">The model the output parameters are read into.</typeparam>
	/// <include file="Commands.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>
	/// A task that completes when the command has executed and its output parameters have arrived; its result is the model.
	/// </returns>
	/// <exception cref="InvalidOperationException">
	/// Before anything runs: <typeparamref name="TOut"/> has no member to read, is a single value, has a <see cref="decimal"/> member without its type name or a member of a type
	/// that has no database type, or reads the return code of a command that is not a stored procedure.
	/// Before the command executes: a member matches no parameter, two match one, or the procedure declares a parameter a <c>ReturnValue</c> member would also match.
	/// After: the output parameters were not delivered (the response did not complete).
	/// </exception>
	/// <exception cref="ValueMappingException">After the command has run, so its effects have happened: a value does not convert to its member, or is NULL and the member does not take it.</exception>
	/// <exception cref="OperationCanceledException">
	/// The command's token or <paramref name="cancellationToken"/> is canceled; one already canceled throws before a task is returned.
	/// </exception>
	public ValueTask<TOut> ExecuteOutputAsync<TOut>(
		CancellationToken cancellationToken = default)
	{
		OutputLayout layout = OutputLayout<TOut>.Get();
		if (layout.HasReturnValue) ThrowUnlessProcedure(layout);

		// Thrown synchronously, not through the returned task.
		CancellationToken.ThrowIfCancellationRequested();
		cancellationToken.ThrowIfCancellationRequested();

		return RunOutputAsync(
			new OutputRun(layout),
			static async (cmd, _, run) =>
			{
				if (cmd is DbCommand dbCommand)
					await dbCommand.ExecuteNonQueryAsync(run.Token).ConfigureAwait(false);
				else
					cmd.ExecuteNonQuery();

				return run.Map<TOut>();
			},
			cancellationToken);
	}

	/// <summary>
	/// Asynchronously executes the command, as
	/// <see cref="DbCommand.ExecuteNonQueryAsync(System.Threading.CancellationToken)"/> does,
	/// and reads one output parameter, converted to <typeparamref name="T"/>.
	/// </summary>
	/// <remarks>
	/// <para>
	/// <paramref name="name"/> names the parameter exactly, with or without its <c>@</c> and in any case; <c>"ReturnValue"</c> names a declared parameter,
	/// not the return code (that is <see cref="ExecuteReturnAsync{T}(CancellationToken)"/>).
	/// A value added under the same name makes it <see cref="ParameterDirection.InputOutput"/> (a null value too: then a lost output cannot be told from a NULL, so add no value for a pure output, only when the procedure reads it).
	/// </para>
	/// <para>
	/// The value converts as <c>Map&lt;T&gt;()</c> converts a single column; NULL is <see langword="null"/> only when <typeparamref name="T"/> takes it.
	/// A <see cref="decimal"/> needs its precision and scale, or the server rounds it to a whole number, so this form refuses it: use
	/// <see cref="ExecuteOutputAsync{T}(string, byte, byte, CancellationToken)"/> or <see cref="ExecuteOutputDecimalAsync(string, byte, byte, CancellationToken)"/>.
	/// </para>
	/// </remarks>
	/// <typeparam name="T">The type of the value.</typeparam>
	/// <param name="name">The name of the output parameter.</param>
	/// <include file="Commands.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>
	/// A task that completes when the command has executed and its output parameters are read; its result is the value.
	/// </returns>
	/// <exception cref="ArgumentNullException"><paramref name="name"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException"><paramref name="name"/> is empty, white space or a bare <c>@</c>.</exception>
	/// <exception cref="InvalidOperationException">
	/// Before anything runs: <typeparamref name="T"/> is not a single value, is a <see cref="decimal"/>, or has no database type.
	/// Before the command executes: the names are known and none is <paramref name="name"/>.
	/// After: the output parameter was not delivered (the response did not complete).
	/// </exception>
	/// <exception cref="ValueMappingException">After the command has run, so its effects have happened: the value does not convert to <typeparamref name="T"/>, or is NULL and <typeparamref name="T"/> is a non-nullable value type.</exception>
	/// <exception cref="OperationCanceledException">
	/// The command's token or <paramref name="cancellationToken"/> is canceled; one already canceled throws before a task is returned.
	/// </exception>
	public ValueTask<T> ExecuteOutputAsync<T>(
		string name,
		CancellationToken cancellationToken = default)
	{
		ThrowIfNoName(name);
		Contract.EndContractBlock();

		return RunNamedAsync<T>(OutputValue<T>.Get(name), cancellationToken);
	}

	/// <summary>
	/// Asynchronously executes the command, as
	/// <see cref="DbCommand.ExecuteNonQueryAsync(System.Threading.CancellationToken)"/> does,
	/// and reads one <see cref="decimal"/> output parameter of the given precision and scale, converted to <typeparamref name="T"/>.
	/// </summary>
	/// <remarks>
	/// <para>
	/// The parameter is sent as <see cref="DbType.Decimal"/> with <paramref name="precision"/> and <paramref name="scale"/>, as its SQL type
	/// declares them (<c>decimal(19,4)</c>: 19 and 4); without them the server rounds the value to a whole number.
	/// The scale also rounds a value sent in.
	/// </para>
	/// <para>
	/// Otherwise as <see cref="ExecuteOutputAsync{T}(string, CancellationToken)"/>: <paramref name="name"/> names the parameter exactly,
	/// and a value added under the same name makes it <see cref="ParameterDirection.InputOutput"/> (a null value too: then a lost output cannot be told from a NULL, so add no value for a pure output, only when the procedure reads it). <c>"ReturnValue"</c> names a declared parameter, not the return code (that is <see cref="ExecuteReturnAsync{T}(CancellationToken)"/>).
	/// NULL is <see langword="null"/> in a <see cref="Nullable{T}"/> of <see cref="decimal"/> and an error in a <see cref="decimal"/>.
	/// </para>
	/// <para>
	/// This form lets <typeparamref name="T"/> decide how NULL is handled and is checked when it is called: any other <typeparamref name="T"/> throws.
	/// <see cref="ExecuteOutputDecimalAsync(string, byte, byte, CancellationToken)"/> always returns a <see cref="Nullable{T}"/> of
	/// <see cref="decimal"/> and is checked by the compiler. A model member declares the same with <c>[Column(TypeName = "decimal(p,s)")]</c>
	/// (<see cref="ExecuteOutputAsync{TOut}(CancellationToken)"/>).
	/// </para>
	/// </remarks>
	/// <example>
	/// <code>
	/// decimal total = await connection
	///     .StoredProcedure("dbo.OrderTotal")
	///     .AddParam(orderId)
	///     .ExecuteOutputAsync&lt;decimal&gt;("total", 19, 4);
	/// </code>
	/// </example>
	/// <typeparam name="T"><see cref="decimal"/>, or a <see cref="Nullable{T}"/> of it.</typeparam>
	/// <param name="name">The name of the output parameter.</param>
	/// <param name="precision">The number of digits its SQL type declares, from 1 to 38.</param>
	/// <param name="scale">The number of those digits after the decimal point, from 0 to <paramref name="precision"/>.</param>
	/// <include file="Commands.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>
	/// A task that completes when the command has executed and its output parameters are read; its result is the value.
	/// </returns>
	/// <exception cref="ArgumentNullException"><paramref name="name"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException"><paramref name="name"/> is empty, white space or a bare <c>@</c>.</exception>
	/// <exception cref="ArgumentOutOfRangeException">
	/// Before anything runs: <paramref name="precision"/> is 0 or more than 38, or <paramref name="scale"/> is more than <paramref name="precision"/>.
	/// </exception>
	/// <exception cref="InvalidOperationException">
	/// Before anything runs: <typeparamref name="T"/> is not a <see cref="decimal"/> (only a decimal takes a precision and scale).
	/// Before the command executes: the names are known and none is <paramref name="name"/>.
	/// After: the output parameter was not delivered (the response did not complete).
	/// </exception>
	/// <exception cref="ValueMappingException">After the command has run, so its effects have happened: the value does not convert to <typeparamref name="T"/>, or is NULL and <typeparamref name="T"/> is <see cref="decimal"/>.</exception>
	/// <exception cref="OperationCanceledException">
	/// The command's token or <paramref name="cancellationToken"/> is canceled; one already canceled throws before a task is returned.
	/// </exception>
	public ValueTask<T> ExecuteOutputAsync<T>(
		string name,
		byte precision,
		byte scale,
		CancellationToken cancellationToken = default)
	{
		ThrowIfNoName(name);
		OutputValue<T>.ThrowUnlessDecimal(name);
		ThrowIfBadShape(name, precision, scale);
		Contract.EndContractBlock();

		// T is decimal? or decimal, and the arguments are checked: the run is the one ExecuteOutputDecimalAsync makes after its own guard.
		// Each cast goes through object to the same type, which the JIT removes in optimized code.
		if (typeof(T) == typeof(decimal?))
		{
			return Same<T>(RunNamedAsync<decimal?>(OutputValue<decimal?>.Shaped(name, precision, scale), cancellationToken));
		}

		return Same<T>(NotNullAsync(name, RunNamedAsync<decimal?>(OutputValue<decimal?>.Shaped(name, precision, scale), cancellationToken)));
	}

	/// <summary>
	/// Casts a task of a <see cref="Nullable{T}"/> of <see cref="decimal"/> to a task of <typeparamref name="T"/>, which the caller has checked is that type.
	/// </summary>
	/// <typeparam name="T">The type: a <see cref="Nullable{T}"/> of <see cref="decimal"/>.</typeparam>
	/// <param name="value">The task.</param>
	/// <returns>The same task.</returns>
	static ValueTask<T> Same<T>(ValueTask<decimal?> value)
		=> (ValueTask<T>)(object)value;

	/// <summary>
	/// Casts a task of a <see cref="decimal"/> to a task of <typeparamref name="T"/>, which the caller has checked is that type.
	/// </summary>
	/// <typeparam name="T">The type: <see cref="decimal"/>.</typeparam>
	/// <param name="value">The task.</param>
	/// <returns>The same task.</returns>
	static ValueTask<T> Same<T>(ValueTask<decimal> value)
		=> (ValueTask<T>)(object)value;

	/// <summary>
	/// Awaits a decimal output parameter that a <see cref="decimal"/> reads: NULL is an error.
	/// </summary>
	/// <param name="name">The parameter's name.</param>
	/// <param name="value">The value, as <see cref="ExecuteOutputDecimalAsync(string, byte, byte, CancellationToken)"/> reads it.</param>
	/// <returns>The value.</returns>
	/// <exception cref="ValueMappingException">The value is NULL.</exception>
	static async ValueTask<decimal> NotNullAsync(string name, ValueTask<decimal?> value)
		=> await value.ConfigureAwait(false)
			?? throw new ValueMappingException(
				$"The decimal output parameter '{name}' is NULL, which a decimal cannot hold. "
				+ $"Read it as decimal? (ExecuteOutputAsync<decimal?>(\"{name}\", precision, scale)) or with ExecuteOutputDecimalAsync(\"{name}\", precision, scale), which return null for NULL.",
				name,
				name,
				typeof(decimal));

	/// <summary>
	/// Asynchronously executes the command, as
	/// <see cref="DbCommand.ExecuteNonQueryAsync(System.Threading.CancellationToken)"/> does,
	/// and reads one <see cref="decimal"/> output parameter of the given precision and scale.
	/// </summary>
	/// <remarks>
	/// <para>
	/// The parameter is sent with <paramref name="precision"/> and <paramref name="scale"/>, as its SQL type declares them
	/// (<c>decimal(19,4)</c>: 19 and 4); without them the server rounds the value to a whole number.
	/// </para>
	/// <para>
	/// This form always returns a <see cref="Nullable{T}"/> of <see cref="decimal"/> (NULL is <see langword="null"/>) and is checked by the compiler.
	/// <see cref="ExecuteOutputAsync{T}(string, byte, byte, CancellationToken)"/> lets its type decide how NULL is handled and is checked when it is called.
	/// Otherwise the two are the same, and as <see cref="ExecuteOutputAsync{T}(string, CancellationToken)"/>.
	/// </para>
	/// </remarks>
	/// <example>
	/// <code>
	/// decimal? total = await connection
	///     .StoredProcedure("dbo.OrderTotal")
	///     .AddParam(orderId)
	///     .ExecuteOutputDecimalAsync("total", 19, 4);
	/// </code>
	/// </example>
	/// <param name="name">The name of the output parameter.</param>
	/// <param name="precision">The number of digits its SQL type declares, from 1 to 38.</param>
	/// <param name="scale">The number of those digits after the decimal point, from 0 to <paramref name="precision"/>.</param>
	/// <include file="Commands.docs.xml" path="docs/members[@name='token']/*" />
	/// <returns>
	/// A task that completes when the command has executed and its output parameters are read; its result is the value, or <see langword="null"/> for NULL.
	/// </returns>
	/// <exception cref="ArgumentNullException"><paramref name="name"/> is <see langword="null"/>.</exception>
	/// <exception cref="ArgumentException"><paramref name="name"/> is empty, white space or a bare <c>@</c>.</exception>
	/// <exception cref="ArgumentOutOfRangeException">
	/// Before anything runs: <paramref name="precision"/> is 0 or more than 38, or <paramref name="scale"/> is more than <paramref name="precision"/>.
	/// </exception>
	/// <exception cref="InvalidOperationException">
	/// Before the command executes: the names are known and none is <paramref name="name"/>.
	/// After: the output parameter was not delivered (the response did not complete).
	/// </exception>
	/// <exception cref="ValueMappingException">After the command has run, so its effects have happened: the value does not convert to a <see cref="decimal"/>.</exception>
	/// <exception cref="OperationCanceledException">
	/// The command's token or <paramref name="cancellationToken"/> is canceled; one already canceled throws before a task is returned.
	/// </exception>
	public ValueTask<decimal?> ExecuteOutputDecimalAsync(
		string name,
		byte precision,
		byte scale,
		CancellationToken cancellationToken = default)
	{
		ThrowIfNoName(name);
		ThrowIfBadShape(name, precision, scale);
		Contract.EndContractBlock();

		return RunNamedAsync<decimal?>(OutputValue<decimal?>.Shaped(name, precision, scale), cancellationToken);
	}

	// One rule with [Column(TypeName = "decimal(p,s)")]: OutputWire.IsDecimalShape.
	static void ThrowIfBadShape(string name, byte precision, byte scale)
	{
		if (OutputWire.IsDecimalShape(precision, scale)) return;

		if (precision is 0 or > 38)
		{
			throw new ArgumentOutOfRangeException(
				nameof(precision),
				precision,
				$"The precision of the decimal output parameter '{name}' is {precision}, but it must be from 1 to 38: the number of digits its SQL type declares. "
				+ $"For decimal(19,4), pass ExecuteOutputAsync<decimal>(\"{name}\", 19, 4).");
		}

		throw new ArgumentOutOfRangeException(
			nameof(scale),
			scale,
			$"The scale of the decimal output parameter '{name}' is {scale}, more than its precision of {precision}: the scale counts the digits after the decimal point, out of the precision. "
			+ $"For decimal(19,4), pass ExecuteOutputAsync<decimal>(\"{name}\", 19, 4).");
	}

	const string NameRequired = "A parameter name is required, for example ExecuteOutputAsync<int>(\"total\").";

	// First in each named form: a model type with a null name binds here (ExecuteOutputAsync<Model>(null) compiles).
	static void ThrowIfNoName(string name)
	{
		if (name is null) throw new ArgumentNullException(nameof(name), NameRequired);
		if (string.IsNullOrWhiteSpace(name) || name.Trim() == "@") throw new ArgumentException(NameRequired, nameof(name));
	}

	ValueTask<T> RunNamedAsync<T>(OutputLayout layout, CancellationToken cancellationToken)
	{
		// Thrown synchronously, not through the returned task.
		CancellationToken.ThrowIfCancellationRequested();
		cancellationToken.ThrowIfCancellationRequested();

		return RunOutputAsync(
			new OutputRun(layout),
			static async (cmd, _, run) =>
			{
				if (cmd is DbCommand dbCommand)
					await dbCommand.ExecuteNonQueryAsync(run.Token).ConfigureAwait(false);
				else
					cmd.ExecuteNonQuery();

				return run.Single<T>();
			},
			cancellationToken);
	}

	/// <summary>
	/// Runs a call that reads output parameters, under the one token that governs it.
	/// </summary>
	/// <typeparam name="TResult">The type of the result.</typeparam>
	/// <param name="run">The call's output parameters: the state of the run, which is how the build step knows them.</param>
	/// <param name="func">The function that executes the command and reads the values.</param>
	/// <param name="callToken">The token passed to the terminal.</param>
	/// <returns>A task that represents the asynchronous operation; its result is the result of <paramref name="func"/>.</returns>
	ValueTask<TResult> RunOutputAsync<TResult>(
		OutputRun run,
		Func<TCommand, ConnectionState, OutputRun, ValueTask<TResult>> func,
		CancellationToken callToken)
		=> CancellationTokens.RunAsync(
			CancellationToken,
			callToken,
			(self: this, run, func),
			static (s, token) =>
			{
				s.run.Token = token;
				return s.self.ExecuteCoreAsync(s.run, s.func, token);
			});

	/// <summary>
	/// Gets the output parameters of a call whose state is its <see cref="OutputRun"/>, or <see langword="null"/>.
	/// </summary>
	/// <typeparam name="TState">The type of the state of the run.</typeparam>
	/// <param name="state">The state of the run.</param>
	/// <returns>The run, when <typeparamref name="TState"/> is <see cref="OutputRun"/>; otherwise, <see langword="null"/>.</returns>
	static OutputRun? OutputOf<TState>(TState state)
		=> typeof(TState) == typeof(OutputRun)
			? (OutputRun)(object)state!
			: null;

	/// <summary>
	/// Throws when a model reads the return code of a command that is not a stored procedure.
	/// </summary>
	/// <param name="layout">The model's layout.</param>
	/// <exception cref="InvalidOperationException">The command is not a stored procedure.</exception>
	void ThrowUnlessProcedure(OutputLayout layout)
	{
		if (Type == CommandType.StoredProcedure) return;

		string display = OutputLayout.ReturnValue;
		foreach (OutputMember member in layout.Members)
		{
			if (member.IsReturnValue) display = member.Display;
		}

		throw new InvalidOperationException(
			$"{display} reads a stored procedure's return code, but the command is not a stored procedure (it is {Type}), and a command of another type has no return code to read: the provider reports 0. "
			+ "Set CommandType.StoredProcedure to call a procedure, or read an output parameter (declared @name OUTPUT in the text) into a member of another name.");
	}

	/// <summary>
	/// Names the command for the messages: a procedure's name, or <c>the command text</c>.
	/// </summary>
	/// <returns>The name.</returns>
	string Where()
		=> Type == CommandType.StoredProcedure
			? Command
			: "the command text";

	/// <summary>
	/// Resolves the parameter each output member stands for, while the call is built.
	/// </summary>
	/// <remarks>
	/// It runs inside the build step, so a failure here forgets a procedure's kept names as any failure to build does.
	/// An output member merges with an input of the same name (see <see cref="AddOutputs"/>); only two outputs can collide.
	/// </remarks>
	/// <param name="run">The call's output parameters.</param>
	/// <param name="names">The names of the procedure or of the text's markers, or <see langword="null"/> when they are not known.</param>
	/// <exception cref="InvalidOperationException">
	/// A member matches no parameter, two match one, or a declared parameter matches a <c>ReturnValue</c> member.
	/// </exception>
	void ResolveOutputs(OutputRun run, NameSet? names)
	{
		OutputLayout layout = run.Layout;

		// A text that is not interned has no remembered set: its markers are read for this call.
		NameSet? real = names ?? (Type == CommandType.Text ? new NameSet(SqlTextParameters.Parse(Command)) : null);
		bool known = real is { Names.Length: > 0 };
		string where = Where();
		run.Where = where;

		var resolved = new string?[layout.Members.Length];
		for (int i = 0; i < resolved.Length; i++)
		{
			OutputMember member = layout.Members[i];
			if (member.IsReturnValue)
			{
				// Only a stored procedure gets here (checked at the call): no declared parameter may also answer to the name.
				if (known && real!.Match(OutputLayout.ReturnValue, Command, member.Display) is { } declared)
				{
					throw new InvalidOperationException(
						$"{member.Display} reads the return code, but {where} also declares the parameter '{declared}', which the name {OutputLayout.ReturnValue} matches, so it is unclear which one to read. "
						+ $"To read that parameter, give the member [Column(\"{declared}\")]; to read the return code, rename the procedure's parameter.");
				}

				continue;
			}

			if (!known)
			{
				resolved[i] = member.Name;
				continue;
			}

			resolved[i] = (member.Exact ? real!.Find(member.Name)?.Real : real!.Match(member.Name, Command, member.Display))
				?? throw NoOutputMatch(member, layout, real.Names, where);
		}

		// Two members that resolve to one parameter would read the same value under two meanings.
		for (int i = 0; i < resolved.Length; i++)
		{
			if (resolved[i] is not { } first) continue;
			for (int j = i + 1; j < resolved.Length; j++)
			{
				if (resolved[j] is not { } second || !DbQueryBinding.SameName(first, second)) continue;

				throw new InvalidOperationException(
					$"{layout.Members[i].Display} and {layout.Members[j].Display} both resolve to the output parameter '{first}' of {where}, so one value would be read under two meanings. "
					+ "Name each member's parameter with [Column(\"name\")], or remove one of them.");
			}
		}

		run.Names = resolved;
	}

	static InvalidOperationException NoOutputMatch(OutputMember member, OutputLayout layout, ImmutableArray<string> real, string where)
	{
		string declared = string.Join(", ", real);
		if (layout.IsNamed)
		{
			// A decimal reaches here through the form that takes a precision and scale; any other type through the plain named form.
			string call = member.Wire!.Type == DbType.Decimal
				? "Pass one of those names to ExecuteOutputAsync<decimal>(name, precision, scale) or ExecuteOutputDecimalAsync(name, precision, scale)"
				: "Pass one of those names to ExecuteOutputAsync<T>(name)";

			return new(
				$"{member.Display} is not a parameter of {where}, which declares: {declared}. "
				+ call + ", or add the parameter to the procedure (or its @name marker to the text).");
		}

		if (member.Exact)
		{
			return new(
				$"{member.Display} names its parameter '{member.Name}' with [Column], but {where} declares no parameter of that name (it declares: {declared}). "
				+ "Change the [Column] name to one it declares, or add the parameter.");
		}

		return new(
			$"{member.Display} has no matching parameter on {where} (tried {string.Join(", ", ParameterNames.Candidates(member.Name))}; it declares: {declared}). "
			+ $"Add a parameter named {member.Name} to {where}, or name the member's parameter with [Column(\"name\")].");
	}

	// The provider's parameters are already on the command. An output member whose parameter was given a value turns that
	// parameter into InputOutput (keeping a type the caller gave), so one name never yields two parameters.
	/// <summary>
	/// Adds the call's output parameters to the command, or turns the matching input into one.
	/// </summary>
	/// <param name="command">The command, with the provider's parameters.</param>
	/// <param name="run">The call's output parameters, resolved.</param>
	/// <exception cref="InvalidOperationException">The provider did not add a parameter that was sent.</exception>
	void AddOutputs(TCommand command, OutputRun run)
	{
		Debug.Assert(run.Names is not null, "The build step resolves the names first.");
		OutputLayout layout = run.Layout;
		List<Param>? send = ActiveSendList;
		var parameters = new IDbDataParameter?[layout.Members.Length];
		bool[] pure = new bool[parameters.Length];
		for (int i = 0; i < parameters.Length; i++)
		{
			OutputMember member = layout.Members[i];
			if (member.IsReturnValue)
			{
				parameters[i] = command.AddReturnParameter();
				pure[i] = true;
				continue;
			}

			string name = run.Names![i]!;
			OutputWire wire = member.Wire!;
			if (Sent(send, name) is { } input)
			{
				IDbDataParameter parameter = Find(command, input.Name)
					?? throw new InvalidOperationException(
						$"{member.Display} reads back the parameter '{input.Name}', which was given a value, but the command's provider did not add it to the command under that name, so there is nothing to read. "
						+ "Give the value under the name the provider keeps (AddParam(\"name\", value)), or do not give it a value so it is sent as an output only.");
				parameter.Direction = ParameterDirection.InputOutput;
				if (!input.Type.HasValue) parameter.DbType = wire.Type;
				wire.Apply(parameter);
				parameters[i] = parameter;
				continue;
			}

			IDbDataParameter output = command.CreateParameter();
			output.ParameterName = name;
			output.Direction = ParameterDirection.Output;
			output.DbType = wire.Type;
			wire.Apply(output);
			command.Parameters.Add(output);
			parameters[i] = output;
			pure[i] = true;
		}

		run.Parameters = parameters;
		run.Pure = pure;
	}

	/// <summary>
	/// Finds what is sent under a name, compared without the <c>@</c> and ignoring case.
	/// </summary>
	/// <param name="send">What the call sends, or <see langword="null"/>.</param>
	/// <param name="name">The name.</param>
	/// <returns>The parameter sent under it, or <see langword="null"/>.</returns>
	static Param? Sent(List<Param>? send, string name)
	{
		if (send is null) return null;

		foreach (Param p in send)
		{
			if (DbQueryBinding.SameName(p.Name, name)) return p;
		}

		return null;
	}

	/// <summary>
	/// Finds the provider's parameter of a name, compared without the <c>@</c> and ignoring case.
	/// </summary>
	/// <param name="command">The command.</param>
	/// <param name="name">The name it was sent under.</param>
	/// <returns>The parameter, or <see langword="null"/>.</returns>
	static IDbDataParameter? Find(TCommand command, string name)
	{
		foreach (object? p in command.Parameters)
		{
			if (p is IDbDataParameter parameter && DbQueryBinding.SameName(parameter.ParameterName, name)) return parameter;
		}

		return null;
	}
}
