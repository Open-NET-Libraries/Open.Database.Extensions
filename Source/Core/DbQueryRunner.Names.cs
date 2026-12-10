namespace Open.Database.Extensions;

// What a procedure's parameters are: their names, read once and kept (ProcedureParameterNames), and, when a provider package
// is there to read them, their declared types. Nothing here runs for a command text.
static partial class DbQueryRunner
{
	/// <summary>
	/// Gets the object that remembered names belong to: the object
	/// connections come from.
	/// </summary>
	/// <remarks>
	/// That is the factory or pool, or the connection itself for a
	/// transaction. What a pool made around a factory stands for is found by
	/// <see cref="ProcedureParameterNames"/>.
	/// </remarks>
	/// <param name="source">The connection, transaction, pool or factory.</param>
	/// <param name="connection">The connection of the run.</param>
	/// <returns>The owner of the remembered names.</returns>
	static object NameCacheOwner(object source, DbConnection connection)
		=> source is DbTransaction ? connection : source;

	/// <summary>
	/// Makes the key a procedure's names are remembered under.
	/// </summary>
	/// <param name="connection">The connection of the run.</param>
	/// <param name="definition">The query definition.</param>
	/// <returns>The key.</returns>
	// The server and the database are part of the key: one connection can be
	// switched to another database, and one factory can hand out connections to
	// different servers. So is the kind of provider: two kinds can report the same
	// server and database.
	static ProcedureKey KeyOf(DbConnection connection, DbQuery definition)
		=> new(
			connection.DataSource, connection.Database,
			definition.CommandText, connection.GetType());

	// No extra read is made in a caller's transaction, where a failure of it could end the transaction. A local transaction
	// begun on a bare connection and not handed to this library cannot be seen through ADO.NET: there a read is tried, and
	// its own catch decides.
	static bool InCallerTransaction(object source)
		=> source is DbTransaction || System.Transactions.Transaction.Current is not null;

	/// <summary>
	/// Gets the names a call is built with, after the check of the declared names, which comes before the command.
	/// </summary>
	/// <param name="definition">The query definition.</param>
	/// <param name="source">The connection, transaction, pool or factory.</param>
	/// <param name="connection">The connection of the run.</param>
	/// <param name="needed">Whether the call has names to resolve.</param>
	/// <returns>The set of names, or <see langword="null"/> when the call needs none.</returns>
	/// <exception cref="ParamException">A declared name is not a parameter of the procedure.</exception>
	static NameSet? NamesFor(
		DbQuery definition,
		object source,
		DbConnection connection,
		bool needed)
	{
		NameSet? names = needed ? Resolve(definition, source, connection) : null;
		if (definition.ChecksNames)
		{
			if (names is null)
			{
				if (!definition.NamesAsked) CheckWrittenNames(definition, source, connection);
			}
			else if (definition.MissingName(names) is { } missing)
			{
				names = Confirm(names, missing, definition, source, connection);
			}
		}

		return names;
	}

	/// <summary>Asynchronously gets the names a call is built with. See <see cref="NamesFor"/>.</summary>
	// Not an async method itself: with nothing declared and the names remembered, there is no state machine.
	static ValueTask<NameSet?> NamesForAsync(
		DbQuery definition,
		object source,
		DbConnection connection,
		bool needed,
		CancellationToken cancellationToken)
	{
		if (definition.ChecksNames)
			return CheckedNamesAsync(definition, source, connection, needed, cancellationToken);

		return needed
			? ResolveAsync(definition, source, connection, cancellationToken)
			: default;
	}

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	static async ValueTask<NameSet?> CheckedNamesAsync(
		DbQuery definition,
		object source,
		DbConnection connection,
		bool needed,
		CancellationToken cancellationToken)
	{
		NameSet? names = needed
			? await ResolveAsync(definition, source, connection, cancellationToken)
				.ConfigureAwait(false)
			: null;

		if (names is null)
		{
			if (!definition.NamesAsked)
			{
				await CheckWrittenNamesAsync(definition, source, connection, cancellationToken)
					.ConfigureAwait(false);
			}
		}
		else if (definition.MissingName(names) is { } missing)
		{
			names = await ConfirmAsync(names, missing, definition, source, connection, cancellationToken)
				.ConfigureAwait(false);
		}

		return names;
	}

	/// <summary>
	/// Checks again a set that lacks a declared name: the procedure may have gained the parameter since the set was read.
	/// </summary>
	/// <param name="names">A set that lacks a declared name.</param>
	/// <param name="missing">That name.</param>
	/// <param name="definition">The query definition.</param>
	/// <param name="source">The connection, transaction, pool or factory.</param>
	/// <param name="connection">The connection of the run.</param>
	/// <returns>The set just read, or <paramref name="names"/> when the procedure could not be read, which refuses nothing.</returns>
	/// <exception cref="ParamException">The name is not in the procedure as just read, or as read for an earlier refusal.</exception>
	// A set that has refused the name was read for it: it refuses again without a read.
	static NameSet Confirm(
		NameSet names,
		string missing,
		DbQuery definition,
		object source,
		DbConnection connection)
	{
		NameSet? latest = names.Refused(missing) ? names : Reread(names, definition, source, connection);
		if (latest is null) return names;

		definition.CheckNames(latest);
		return latest;
	}

	/// <summary>Asynchronously checks again a set that lacks a declared name. See <see cref="Confirm"/>.</summary>
#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	static async ValueTask<NameSet> ConfirmAsync(
		NameSet names,
		string missing,
		DbQuery definition,
		object source,
		DbConnection connection,
		CancellationToken cancellationToken)
	{
		NameSet? latest = names.Refused(missing)
			? names
			: await RereadAsync(names, definition, source, connection, cancellationToken)
				.ConfigureAwait(false);
		if (latest is null) return names;

		definition.CheckNames(latest);
		return latest;
	}

	/// <summary>
	/// Finds the real names that the derived parameters are matched to.
	/// </summary>
	/// <remarks>
	/// A text definition has the <c>@name</c> markers it found when it was made;
	/// a procedure's names are read once and kept until a call that used them
	/// cannot be built or the database rejects it: once per server and database
	/// for a schema-qualified name on a connection that reports both, else once
	/// per source.
	/// </remarks>
	/// <param name="definition">The query definition.</param>
	/// <param name="source">The connection, transaction, pool or factory.</param>
	/// <param name="connection">The connection of the run.</param>
	/// <returns>The set of names, or <see langword="null"/> when they are not known.</returns>
	// The same rules as a command (ExpressiveCommandBase): a procedure's names are read once and kept (ProcedureParameterNames).
	static NameSet? Resolve(
		DbQuery definition,
		object source,
		DbConnection connection)
	{
		if (definition.Kind != CommandType.StoredProcedure)
			return definition.TextNames;

		object owner = NameCacheOwner(source, connection);
		ProcedureKey key = KeyOf(connection, definition);
		if (ProcedureParameterNames.FindShared(owner, key) is not { } kept)
		{
			return ProcedureParameterNames.RememberShared(
				owner,
				key,
				ProcedureSchemaNames.Read(connection, definition.CommandText));
		}

		return LacksTypes(kept, source)
			? ReadAgain(kept, definition, owner, connection) ?? kept
			: kept;
	}

	/// <summary>
	/// Asynchronously finds the real names that the derived parameters are
	/// matched to. See <see cref="Resolve"/>.
	/// </summary>
	/// <param name="definition">The query definition.</param>
	/// <param name="source">The connection, transaction, pool or factory.</param>
	/// <param name="connection">The connection of the run.</param>
	/// <include file="Mapped.docs.xml" path="docs/members[@name='token-call']/*" />
	/// <returns>A task that represents the asynchronous operation; its result is the set of names, or <see langword="null"/> when they are not known.</returns>
	// Not an async method itself: when the names are remembered (the usual
	// case) it finishes without a state machine; only reading them is
	// asynchronous.
	static ValueTask<NameSet?> ResolveAsync(
		DbQuery definition,
		object source,
		DbConnection connection,
		CancellationToken cancellationToken)
	{
		if (definition.Kind != CommandType.StoredProcedure)
			return new(definition.TextNames);

		object owner = NameCacheOwner(source, connection);
		ProcedureKey key = KeyOf(connection, definition);
		if (ProcedureParameterNames.FindShared(owner, key) is not { } kept)
			return ReadNamesAsync(owner, key, connection, definition, cancellationToken);

		return LacksTypes(kept, source)
			? ReadTypesAsync(kept, definition, owner, connection, cancellationToken)
			: new(kept);
	}

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	static async ValueTask<NameSet?> ReadNamesAsync(
		object owner,
		ProcedureKey key,
		DbConnection connection,
		DbQuery definition,
		CancellationToken cancellationToken)
		=> ProcedureParameterNames.RememberShared(
			owner,
			key,
			await ProcedureSchemaNames
				.ReadAsync(
					connection,
					definition.CommandText,
					cancellationToken)
				.ConfigureAwait(false));

	// A set read before any provider package registered holds names only: it is read once more when one has.
	static bool LacksTypes(NameSet set, object source)
		=> !set.TypesTried
		&& ProviderParamTypes.Current is not null
		&& !InCallerTransaction(source);

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	static async ValueTask<NameSet?> ReadTypesAsync(
		NameSet kept,
		DbQuery definition,
		object owner,
		DbConnection connection,
		CancellationToken cancellationToken)
	{
		NameSet? fresh = await ReadAgainAsync(kept, definition, owner, connection, cancellationToken)
			.ConfigureAwait(false);
		return fresh ?? kept;
	}

	// A read the call can do without: a failure, or an answer of no names, leaves the kept set as it is and the call goes on.
	// Only a cancellation is thrown, and a failure that closed the connection, as the call cannot run then.
	// An answer of no names marks the set as asked for its types: asking again would answer the same. A failure does not.
	static NameSet? ReadAgain(
		NameSet old,
		DbQuery definition,
		object owner,
		DbConnection connection)
	{
		try
		{
			ProcedureRead read = ProcedureSchemaNames.Read(connection, definition.CommandText);
			if (!read.Names.IsDefaultOrEmpty) return ProcedureParameterNames.Replace(old, owner, read);

			old.MarkTypesTried();
			return null;
		}
		catch (Exception ex) when (ex is not OperationCanceledException && connection.State == ConnectionState.Open)
		{
			return null;
		}
	}

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
#endif
	static async ValueTask<NameSet?> ReadAgainAsync(
		NameSet old,
		DbQuery definition,
		object owner,
		DbConnection connection,
		CancellationToken cancellationToken)
	{
		try
		{
			ProcedureRead read = await ProcedureSchemaNames
				.ReadAsync(connection, definition.CommandText, cancellationToken)
				.ConfigureAwait(false);
			if (!read.Names.IsDefaultOrEmpty) return ProcedureParameterNames.Replace(old, owner, read);

			old.MarkTypesTried();
			return null;
		}
		catch (Exception ex) when (
			ex is not OperationCanceledException
			&& !cancellationToken.IsCancellationRequested
			&& connection.State == ConnectionState.Open)
		{
			return null;
		}
	}

	// ---- the declared names of a call that wrote every name ----

	// Such a call has no set. The procedure's is looked for once per definition, only to check the declared names: the call
	// takes nothing from it.
	static void CheckWrittenNames(
		DbQuery definition,
		object source,
		DbConnection connection)
	{
		object owner = NameCacheOwner(source, connection);
		ProcedureKey key = KeyOf(connection, definition);
		NameSet? set = ProcedureParameterNames.FindShared(owner, key);
		if (set is null)
		{
			if (!MayReadNames(definition, source)) return;

			try
			{
				set = ProcedureParameterNames.RememberShared(
					owner,
					key,
					ProcedureSchemaNames.Read(connection, definition.CommandText));
			}
			catch (Exception ex) when (ex is not OperationCanceledException && connection.State == ConnectionState.Open)
			{
				definition.MarkNamesAsked();
				return;
			}
		}

		if (definition.MissingName(set) is { } missing)
		{
			// A set that may be stale cannot be read again in a caller's transaction: a later call checks.
			if (!set.Refused(missing) && InCallerTransaction(source)) return;

			Confirm(set, missing, definition, source, connection);
		}

		definition.MarkNamesAsked();
	}

#if NET6_0_OR_GREATER
	[AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
#endif
	static async ValueTask CheckWrittenNamesAsync(
		DbQuery definition,
		object source,
		DbConnection connection,
		CancellationToken cancellationToken)
	{
		object owner = NameCacheOwner(source, connection);
		ProcedureKey key = KeyOf(connection, definition);
		NameSet? set = ProcedureParameterNames.FindShared(owner, key);
		if (set is null)
		{
			if (!MayReadNames(definition, source)) return;

			try
			{
				set = await ReadNamesAsync(owner, key, connection, definition, cancellationToken)
					.ConfigureAwait(false);
			}
			catch (Exception ex) when (
				ex is not OperationCanceledException
				&& !cancellationToken.IsCancellationRequested
				&& connection.State == ConnectionState.Open)
			{
				definition.MarkNamesAsked();
				return;
			}
		}

		if (definition.MissingName(set!) is { } missing)
		{
			// As above.
			if (!set!.Refused(missing) && InCallerTransaction(source)) return;

			await ConfirmAsync(set!, missing, definition, source, connection, cancellationToken)
				.ConfigureAwait(false);
		}

		definition.MarkNamesAsked();
	}

	// Not in a caller's transaction, and not when the answer would serve this call only: a later call may do it.
	static bool MayReadNames(DbQuery definition, object source)
		=> !InCallerTransaction(source)
		&& (source is not DbConnection || definition.NamesASchema);

	// ---- reading a procedure again: a value longer than a size it gave, or a declared name it lacks ----

	// What was kept may be stale, so the procedure is read again, outside the block that builds the command: its failure forgets nothing.
	static NameSet? Reread(
		NameSet old,
		DbQuery definition,
		object source,
		DbConnection connection)
		=> InCallerTransaction(source)
			? null
			: ReadAgain(old, definition, NameCacheOwner(source, connection), connection);

	static ValueTask<NameSet?> RereadAsync(
		NameSet old,
		DbQuery definition,
		object source,
		DbConnection connection,
		CancellationToken cancellationToken)
		=> InCallerTransaction(source)
			? default
			: ReadAgainAsync(old, definition, NameCacheOwner(source, connection), connection, cancellationToken);

	/// <summary>
	/// Builds the command again: with the declarations just read, or with nothing from the procedure when they could not be read.
	/// </summary>
	/// <param name="fresh">The set just read, or <see langword="null"/>.</param>
	/// <param name="over">The value that was longer than the size held.</param>
	/// <param name="connection">The connection of the run.</param>
	/// <param name="transaction">The transaction of the run, or <see langword="null"/>.</param>
	/// <param name="definition">The query definition.</param>
	/// <param name="call">The bound parameters.</param>
	/// <param name="output">The outputs of the run, or <see langword="null"/>.</param>
	/// <param name="names">The set the call is built with; replaced by <paramref name="fresh"/>.</param>
	/// <returns>The command.</returns>
	/// <exception cref="ParamException">The value is longer than the size just read.</exception>
	static DbCommand BuildAgain(
		NameSet? fresh,
		OverLong over,
		DbConnection connection,
		DbTransaction? transaction,
		DbQuery definition,
		ParamList call,
		OutputRun? output,
		ref NameSet? names)
	{
		names = fresh ?? names;
		// The procedure may no longer declare a name the definition gives a type.
		if (fresh is not null && definition.ChecksNames) definition.CheckNames(fresh);

		BindState bind = default;
		bind.IgnoreProcedure = fresh is null || !GivesSize(fresh, over.Name);
		DbCommand command;
		try
		{
			command = output is null
				? Make(connection, transaction, definition, call, names, ref bind)
				: MakeWithOutput(connection, transaction, definition, call, names, output, ref bind);
		}
		catch (Exception ex) when (ProcedureParameterNames.ForgetAfter(names, ex))
		{
			throw; // Never reached: the filter answers false.
		}

		if (bind.OverLong is not { } still) return command;

		command.Dispose();
		throw new ParamException(
			ParamTypeMessages.LongerThanProcedureSize(
				still.Name, definition.CommandText,
				still.Length, still.Size, still.Binary,
				still.Declared.DeclaredAs,
				// A size is only taken from a text or binary declaration, and both have a DbType.
				still.Declared.Spec.Equivalent.GetValueOrDefault()),
			still.Name,
			still.Size,
			still.Length);
	}

	static bool GivesSize(NameSet set, string name)
		=> set.Find(name) is { } entry && set.DeclaredAt(entry) is { Spec.Size: not 0 };
}
