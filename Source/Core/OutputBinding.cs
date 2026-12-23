using System.Diagnostics;

namespace Open.Database.Extensions;

/// <summary>
/// Finds the parameter that an input already has under a name, for the call
/// that is adding its outputs.
/// </summary>
/// <remarks>
/// A command looks in the values it sends, a definition's call in the
/// parameters that were already put on the provider's command. A struct, so
/// the call that adds the outputs boxes nothing.
/// </remarks>
interface IInputLookup
{
	/// <summary>
	/// Finds the input sent under a name, compared without the <c>@</c> and
	/// ignoring case.
	/// </summary>
	/// <param name="name">The name.</param>
	/// <param name="inputName">The name it was sent under.</param>
	/// <param name="typed">Whether the caller gave it a database type.</param>
	/// <returns><see langword="true"/> when an input has the name.</returns>
	bool TryFind(string name, out string inputName, out bool typed);
}

/// <summary>
/// Matches the output members of a call to the command's parameters and adds
/// them: the one path of the commands and of the definitions' calls.
/// </summary>
static class OutputBinding
{

	/// <summary>
	/// How the messages name a command that is not a stored procedure.
	/// </summary>
	public const string TextCommandName
		= "the command text";

	const string PrecisionAndScale
		= "precision, scale";

	/// <summary>
	/// Names the command for the messages: a procedure's name, or <c>the command text</c>.
	/// </summary>
	/// <param name="type">The command's type.</param>
	/// <param name="commandText">The procedure's name or the text.</param>
	/// <returns>The name.</returns>
	public static string Where(CommandType type, string commandText)
		=> type == CommandType.StoredProcedure
			? commandText
			: TextCommandName;

	/// <summary>
	/// Resolves the parameter each output member stands for, while the call is
	/// built.
	/// </summary>
	/// <remarks>
	/// It runs inside the build step, so a failure here forgets a procedure's
	/// kept names as any failure to build does.
	/// An output member merges with an input of the same name (see
	/// <see cref="Add"/>); only two outputs can collide.
	/// </remarks>
	/// <param name="run">The call's output parameters.</param>
	/// <param name="names">The names of the procedure or of the text's markers,
	/// or <see langword="null"/> when they are not known.</param>
	/// <param name="type">The command's type.</param>
	/// <param name="commandText">The procedure's name or the text.</param>
	/// <exception cref="InvalidOperationException">
	/// A member matches no parameter, two match one, or a declared parameter
	/// matches a <c>ReturnValue</c> member; or, when the database said, a member
	/// reads a parameter of mode <c>IN</c> or declares a lower
	/// <see cref="decimal"/> scale than the procedure's.
	/// </exception>
	public static void Resolve(
		OutputRun run,
		NameSet? names,
		CommandType type,
		string commandText)
	{
		OutputLayout layout = run.Layout;

		// A text that is not interned has no remembered set: its markers are
		// read for this call.
		NameSet? real = names
			?? (type == CommandType.Text
				? new NameSet(SqlTextParameters.Parse(commandText))
				: null);
		bool known = real is { Names.Length: > 0 };
		string where = Where(type, commandText);
		run.Where = where;

		var resolved = new string?[layout.Members.Length];
		for (int i = 0; i < resolved.Length; i++)
		{
			OutputMember member = layout.Members[i];
			if (member.IsReturnValue)
			{
				// The return code is read, not a parameter: no declared
				// parameter (a procedure's, or a marker of a text) may also
				// answer to the name.
				// CaptureReturn asks for the return code itself, not by a
				// member's name, so nothing can be mistaken for it.
				if (!member.Named
					&& known
					&& real!.Match(
						OutputLayout.ReturnValue,
						commandText,
						member.Display) is { } declared)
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

			resolved[i] = Find(member, real!, type, commandText)
				?? throw NoOutputMatch(member, real!.Names, where);
		}

		// Two members that resolve to one parameter would read the same value
		// under two meanings.
		for (int i = 0; i < resolved.Length; i++)
		{
			if (resolved[i] is not { } first) continue;
			for (int j = i + 1; j < resolved.Length; j++)
			{
				if (resolved[j] is not { } second
					|| !DbQueryBinding.SameName(first, second))
				{
					continue;
				}

				if (layout.Members[i].Form == OutputForm.Capture
					&& layout.Members[i].Named
					&& layout.Members[j].Named)
				{
					throw new InvalidOperationException(
						$"{layout.Members[i].Display} and {layout.Members[j].Display} both resolve to the output parameter '{first}' of {where}, so two captures would read one value. "
						+ "Name one of them exactly as the parameter is declared, passing the name last (CaptureOutput(out DbCapture<int> x, \"name\")): a name that matches exactly wins over one that matches only ignoring case or underscores. "
						+ "Or capture the parameter once.");
				}

				throw new InvalidOperationException(
					$"{layout.Members[i].Display} and {layout.Members[j].Display} both resolve to the output parameter '{first}' of {where}, so one value would be read under two meanings. "
					+ (layout.Members[i].Named || layout.Members[j].Named
						? "Name one of them exactly as the parameter is declared (a name that matches exactly wins over one that matches only ignoring case or underscores), or drop one."
						: "Name each member's parameter with [Column(\"name\")], or remove one of them."));
			}
		}

		// Only a procedure's own set has metadata, and only once it was read.
		if (names is { Home: not null })
		{
			CheckMetadata(layout, resolved, names, where);
		}

		run.Names = resolved;
	}

	/// <summary>
	/// Checks the output members against what the database says about the parameters they resolved to, when it said.
	/// </summary>
	/// <remarks>
	/// Only the exact mode <c>IN</c> counts; a mode that is anything else, or missing, does not (the metadata has no third state, because "not known" and "not mode <c>IN</c>" never differ in what the call does). A scale is compared only when it is known.
	/// </remarks>
	/// <param name="layout">The call's members.</param>
	/// <param name="resolved">The parameter each member resolved to; <see langword="null"/> for the return code.</param>
	/// <param name="names">The procedure's set.</param>
	/// <param name="where">The procedure, for the messages.</param>
	/// <exception cref="InvalidOperationException">
	/// A member reads a parameter whose mode is <c>IN</c>, or declares a <see cref="decimal"/> scale lower than the procedure's.
	/// </exception>
	static void CheckMetadata(
		OutputLayout layout, string?[] resolved,
		NameSet names, string where)
	{
		if (names.Metadata is not { IsKnown: true } metadata) return;

		for (int i = 0; i < resolved.Length; i++)
		{
			OutputMember member = layout.Members[i];
			if (member.IsReturnValue
				|| resolved[i] is not { } name
				|| names.Find(name) is not { } entry)
			{
				continue;
			}

			if (metadata.IsModeIn(entry.Index))
			{
				throw new InvalidOperationException(
					$"{member.Display} reads '{entry.Real}' of {where} as an "
					+ "output parameter, but the database reports that "
					+ "parameter as an input parameter (mode IN), so the "
					+ "call would be refused. Declare the parameter OUTPUT in the "
					+ "procedure, or remove the member. If the procedure was "
					+ "changed since it was first called, call again.");
			}

			int declared = metadata.Scale(entry.Index);
			if (member.Wire is { Type: DbType.Decimal, HasPrecision: true } wire
				&& declared > wire.Scale)
			{
				string fix = member.Named
					? $"Pass a scale of {declared} or more"
					: "Declare the member as [Column(TypeName = "
					+ $"\"decimal({wire.Precision},{declared})\")] or higher";

				throw new InvalidOperationException(
					$"{member.Display} has the scale {wire.Scale}, but "
					+ $"'{entry.Real}' of {where} has the scale {declared}, "
					+ "so the value would be rounded to "
					+ $"{wire.Scale} decimal places. {fix}, or declare the "
					+ $"parameter in the procedure with the scale {wire.Scale}. "
					+ "If the procedure was changed since it was first "
					+ "called, call again.");
			}
		}
	}

	// An exact member ([Column]) names its parameter; the others go through
	// the tiers of AddParam's names: a named output over the name it was given
	// (or the candidates it carries), a model member over the member's name.
	static string? Find(
		OutputMember member,
		NameSet real,
		CommandType type,
		string commandText)
	{
		string declares = ParameterNameMessages.DeclaresWords(type);
		if (member.Exact) return real.Find(member.Name)?.Real;
		if (!member.Named)
		{
			return real.Match(
				member.Name, commandText, member.Display, declares);
		}

		string fix = OutputArguments.ExactNameFix(member.Form);

		// A named output or definition: one candidate, the name as given,
		// remembered by that name.
		if (member.Form != OutputForm.Capture)
		{
			return real.MatchName(
				member.Name, commandText, member.Display, fix, declares);
		}

		ImmutableArray<string> candidates = member.Candidates.IsDefault
			? [DbQueryBinding.Bare(member.Name).ToString()]
			: member.Candidates;

		// A capture: its own candidates. Not NameSet.Match: its memo is keyed by
		// the text of an argument expression, which AddParam shares, and its
		// candidates include chain names. Not MatchName either: its memo, keyed
		// by the name, answers for one candidate.
		return ParameterNames.MatchBareAs(
			candidates, real.Names, real.BareNames,
			member.Name, commandText, member.Display, fix, declares);
	}

	/// <summary>
	/// Makes the exception for a member that matches no parameter.
	/// </summary>
	/// <param name="member">The member.</param>
	/// <param name="real">The declared names.</param>
	/// <param name="where">The command for the messages.</param>
	/// <returns>The exception.</returns>
	static InvalidOperationException NoOutputMatch(
		OutputMember member,
		ImmutableArray<string> real,
		string where)
	{
		string declared = string.Join(", ", real);
		if (member.Named)
		{
			// A decimal reaches here through the form that takes a precision and
			// scale; any other type through the plain named form.
			string call = member.Wire!.Type == DbType.Decimal
				? (member.Form == OutputForm.Capture
					? "Pass one of those names last to "
					: "Pass one of those names to ")
				+ OutputArguments.ShapedCall(member.Form, "name", PrecisionAndScale)
				+ " or "
				+ OutputArguments.DecimalCall(member.Form, "name", PrecisionAndScale)
				: $"Pass one of those names to {OutputArguments.NamedCall(member.Form, "T", "name")}";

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

		string noMatch = $"{member.Display} has no matching parameter on {where} "
			+ $"(tried {string.Join(", ", ParameterNames.Candidates(member.Name))}; "
			+ $"it declares: {declared}). ";
		if (member.ReceivedName is { } received)
		{
			// A model capture maps by its members: the name it was given (typed,
			// or its variable's) is not used.
			return new(
				noMatch
				+ $"The name '{received}' was not used: a model is read by its members, not by a name. "
				+ $"To read one value into that name, use a single-value type (CaptureOutput(out DbCapture<int> x, \"{received}\")); "
				+ "otherwise give the model members named after the parameters, or [Column(\"name\")].");
		}

		return new(
			noMatch
			+ $"Add a parameter named {member.Name} to {where}, or name the member's parameter with [Column(\"name\")].");
	}

	/// <summary>
	/// Adds the call's output parameters to the command, or turns the matching
	/// input into one.
	/// </summary>
	/// <remarks>
	/// The provider's parameters are already on the command. An output member
	/// whose parameter was given a value turns that parameter into InputOutput
	/// (keeping a type the caller gave), so one name never yields two
	/// parameters.
	/// </remarks>
	/// <typeparam name="TLookup">How an input is found.</typeparam>
	/// <param name="command">The command, with the provider's parameters.</param>
	/// <param name="run">The call's output parameters, resolved.</param>
	/// <param name="inputs">Finds the inputs the call sent.</param>
	/// <exception cref="InvalidOperationException">The provider did not add a
	/// parameter that was sent.</exception>
	public static void Add<TLookup>(
		IDbCommand command,
		OutputRun run,
		TLookup inputs)
		where TLookup : struct, IInputLookup
	{
		Debug.Assert(
			run.Names is not null,
			"The build step resolves the names first.");
		OutputLayout layout = run.Layout;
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
			if (inputs.TryFind(name, out string inputName, out bool typed))
			{
				IDbDataParameter parameter = FindParameter(command, inputName)
					?? throw new InvalidOperationException(
						$"{member.Display} reads back the parameter '{inputName}', which was given a value, but the command's provider did not add it to the command under that name, so there is nothing to read. "
						+ $"Give the value under the name the provider keeps ({ParameterNameMessages.AddParamWithName}), "
						+ "or do not give it a value so it is sent as an output only.");
				parameter.Direction = ParameterDirection.InputOutput;
				if (!typed) parameter.DbType = WiderNumbers.DbTypeOf(wire.Type, command.GetType());
				wire.Apply(parameter);
				parameters[i] = parameter;
				continue;
			}

			IDbDataParameter output = command.CreateParameter();
			output.ParameterName = name;
			output.Direction = ParameterDirection.Output;
			output.DbType = WiderNumbers.DbTypeOf(wire.Type, command.GetType());
			wire.Apply(output);
			command.Parameters.Add(output);
			parameters[i] = output;
			pure[i] = true;
		}

		run.Parameters = parameters;
		run.Pure = pure;
	}

	/// <summary>
	/// Finds the provider's parameter of a name, compared without the
	/// <c>@</c> and ignoring case.
	/// </summary>
	/// <param name="command">The command.</param>
	/// <param name="name">The name it was sent under.</param>
	/// <returns>The parameter, or <see langword="null"/>.</returns>
	static IDbDataParameter? FindParameter(
		IDbCommand command,
		string name)
	{
		foreach (object? p in command.Parameters)
		{
			if (p is IDbDataParameter parameter
				&& DbQueryBinding.SameName(parameter.ParameterName, name))
			{
				return parameter;
			}
		}

		return null;
	}

	/// <summary>
	/// Finds an input among the parameters a definition's call put on the
	/// provider's command: a value given to the call is an input, which an
	/// output of the same name turns into InputOutput. It keeps a type that the
	/// call or the definition gave for the name.
	/// </summary>
	/// <param name="command">The command, built with the call's values.</param>
	/// <param name="definition">The definition, for the types it declares.</param>
	/// <param name="call">The call, for the types given on it.</param>
	public readonly struct CommandInputs(IDbCommand command, DbQuery definition, ParamList call) : IInputLookup
	{
		/// <inheritdoc />
		public bool TryFind(string name, out string inputName, out bool typed)
		{
			if (FindParameter(command, name) is { } found)
			{
				inputName = found.ParameterName;
				typed = call.Types(definition, inputName) || definition.DeclaredFor(inputName)?.Spec is not null;
				return true;
			}

			inputName = name;
			typed = false;
			return false;
		}
	}
}
