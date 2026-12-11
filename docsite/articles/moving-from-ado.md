# Moving from ADO.NET

The provider, the SQL and the connection stay yours. What you write once becomes a definition, and each call gives it a connection source and its values.

Hand-written ADO.NET:

[!code-csharp[](../samples/ConnectionPattern.cs#plain_list_aligned)]

The same query, defined and mapped once:

[!code-csharp[](../samples/WaysToRun.cs#ways_mapped)]

You can move one query at a time: the [reader and command helpers](reader-and-command-helpers.md) work on a command or reader you already have, and [Ways to run a query](ways-to-run-a-query.md) shows each step from there to a mapped definition.

## What to check as you move

- **Connections.** A call opens a closed connection and settles it according to where it came from: [Who owns the connection](who-owns-the-connection.md).
- **Open failures** reach you unwrapped. To classify them apart from query failures, see [When opening fails](who-owns-the-connection.md#when-opening-fails).
- **Timeouts.** A `DbQuery` or `DbNonQuery` keeps [the provider's default](expressive-commands.md#map-the-definition-too). A command, and the `CreateCommand` helpers on a connection, set 60 seconds unless you give another.
- **Stored-procedure parameter names.** A name derived from an argument is looked up in the procedure once and kept. Names you write yourself [skip the read](parameters.md#parameter-names-are-read-once).
- **Types and sizes.** [Give a parameter its type](parameters.md#give-a-parameter-its-type) on the definition. A value longer than a size you state throws, where ADO.NET cuts it.
- **Allocation.** [What a call allocates](memory-and-pooling.md#what-a-call-allocates) beyond hand-written ADO.NET, and which row reading allocates least.
- **A team's rule.** To have the compiler warn where new code opens a connection or builds a command by hand: [Enforcing ODX patterns in a team](enforcing-patterns.md).
