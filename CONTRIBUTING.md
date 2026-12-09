# Contributing

How code gets into Open.Database.Extensions (ODX): the code rules a reviewer checks, and the habits that keep a change small, correct and easy to review. Documentation has its own guide: [docsite/CONTRIBUTING-DOCS.md](docsite/CONTRIBUTING-DOCS.md).

## Code

### Layout

- **Chains.** The first call stays on the line of what it is called on; from the second call on, one call per line. A single call stays on one line. Never leave a bare receiver alone on a line.
- **Line width.** About 80 columns, a soft limit. An expression body's `=>` goes on the next line.
- **Wrapped initializers.** When an initializer or assignment wraps, its `=` starts the next indented line, as `=>` does, and a joined literal continues with `+` under it. A constant beside it takes the same shape even if it would fit on one line, and each constant has a blank line above it.
- **Arguments.** Keep a call on one line when it fits. When it does not, break the arguments into groups that belong together, one group per line. A long run of one-argument lines is a sign to regroup.
- **Braces.** A header that wraps over two or more lines always gets braces, even for one statement. A one-line header with one short statement may skip them (`csharp_prefer_braces = when_multiline`).
- **Partial types.** Every file of a partial type has a name part after the type's: `DbQueryRunner.Names.cs`, and `DbQueryRunner._.cs` for the main file, never a bare `DbQueryRunner.cs`. The files then sort together, the main one first.

### Resources and async

- **`using`, not `try`/`finally`.** A type that owns something to release is `IDisposable` (or `IAsyncDisposable`), and the call site is a `using` declaration. For an async disposal: `await using var _ = resource.ConfigureAwait(false);`. A `finally` is only for what a dispose cannot express, such as keeping the original exception when the dispose also fails, with a comment saying why.
- **`ConfigureAwait(false)`** on every await in library code.
- **No needless `async`.** A method that only hands a task on returns it.
- **`ValueTask`** where a call can complete synchronously on a realistic path; `Task` where it cannot.

### Errors

- **Every exception says what is wrong and what to do.** Name the object or parameter, the cause, and the fix ("Call the query's terminal first, then await the capture.").
- **Guard once, at the public entry point,** with the right parameter name. Internal code trusts it and uses `Debug.Assert`. Our code never throws `NullReferenceException`.
- **One text for each fact.** A message that says the same thing in more than one place is one `const` in Core (an `internal` class is visible to the provider packages), referenced everywhere, and a message passed as an argument is that named constant, not an inline concatenation. Messages that differ on purpose, because each names its own call site, stay separate. A name or message of production code is never copied, either: a test does not put one into a constant of its own, it references the `internal` constant (the test project sees the internals of Core).
- **A misuse the compiler can catch is a compile error,** not a runtime throw, when that costs little API.

### Performance

- **State the cost.** A change on a per-call or per-row path says what it adds (a type check per call, an allocation per row) in its pull request.
- **No allocating string work** (`Trim`, `Split`, `Substring`, regex on strings) on these paths: use `ReadOnlySpan<char>`.
- **Flags are read with a mask** (`(options & Flag) != 0`), never `HasFlag`.
- **Generated code is at least as fast as hand-written code.** Parity is the floor, not the goal.
- **Benchmarks consume what they measure** (return it, or keep it alive), so the compiler cannot remove the work. A small gap counts only when it repeats and is larger than an A/A run of the same code.

### Names

- **No new terms without the maintainer's OK.** Name types, members, comments and docs with the words .NET, ADO.NET and SQL already use, or with names already in this repository. A new word for a concept is proposed to the maintainer before it is used.
- **No `bool` parameter that switches what a method does.** Write two methods whose names say what each one does.

### Members and types

- Members of an `internal` type are `public` or private, not `internal`.
- Use the `field` keyword for a lazy or custom-accessor property instead of a private backing field.
- An overload that takes a `CancellationToken` lets the token be passed positionally at every level.
- **Published packages call Core's internals.** `MSSqlClient`, `Channel`, `Dataflow` and `Unions` ask for Core at their own version or later, so a newer Core must keep every member they use, with the same signature, and must not add an abstract member to a type they derive from. To change one, add the new member and keep the old. CI checks this against every published 11.x package (`.github/tools/check-core-contract.cs`).

## Pull requests

- **One topic, small enough to review.** Plan the split before building: one part of a feature per pull request. A pull request that keeps growing is split, not finished.
- **The description is the commit message.** Pull requests are squash-merged, so the description says what the change does now, its decisions, and the checks that ran, never "follow-up commits on this branch".
- **Checks before review:** a Release build with no warnings; tests in Release and Debug; the docs samples; `dotnet format` style and analyzers at `--severity info`; the docs build; a Visual Studio MSBuild build of `Open.Database.Extensions.slnx` (a solution in the XML format: Visual Studio 17.13 or later, or a .NET SDK from 9.0.200; the repository pins 11.0.100).
- **No local details** in code, commits or descriptions: no machine paths, user names or private notes.

## Habits

- **Measure or probe before you claim.** A statement about provider or runtime behavior ("SQL Server refuses this", "this name matches that parameter") is backed by a small test against a real database or the real runtime, not by reasoning alone.
- **Before calling something a regression, run the same test on the last release.** Timing-sensitive tests (GC, thread pool, stall timeouts) can pass by luck; force the condition (for example, collect explicitly) before trusting a pass or a fail.
- **Before fixing a bug, ask whether real code can reach it.** A failure that needs a setup no working application has (an unreferenced, stuck pipeline) is not worth a guard on the normal path.
- **Fix the cause.** Do not hide a failure by changing the test to avoid it.
- **Write down who decided.** A design note records each decision and its source: the maintainer, or a proposal still waiting for one.
- **Stay in scope.** Do not add requirements the release does not have (a platform, a check, a feature) without asking.
