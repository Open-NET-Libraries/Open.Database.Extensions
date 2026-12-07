using System.Diagnostics;

namespace Open.Database.Extensions.Unions.Tests;

// The allocation tests again, in a child process where tiered compilation never promotes anything past Tier 0 (A11.8: unoptimized code must not box a result either).
[Collection("Allocation")]
[ExcludeFromCodeCoverage]
public static class Tier0ChildProcessTests
{
	[Fact]
	public static async Task TheAllocationTests_AlsoPass_WhenNothingIsOptimized()
	{
		string dll = typeof(Tier0ChildProcessTests).Assembly.Location;
		string apphost = Path.ChangeExtension(dll, OperatingSystem.IsWindows() ? ".exe" : null);
		bool useHost = !File.Exists(apphost);

		ProcessStartInfo start = new()
		{
			FileName = useHost ? "dotnet" : apphost,
			RedirectStandardOutput = true,
			RedirectStandardError = true,
			UseShellExecute = false,
			CreateNoWindow = true,
		};

		if (useHost)
		{
			start.ArgumentList.Add(dll);
		}

		// Only the allocation tests: the class that runs this child is not one of them, so it cannot start another.
		foreach (Type tests in (Type[])[typeof(AllocationTests), typeof(AsyncAllocationTests), typeof(Narrowing.NarrowingAllocationTests)])
		{
			start.ArgumentList.Add("-class");
			start.ArgumentList.Add(tests.FullName!);
		}

		start.Environment["ODX_ALLOC_TIER0"] = "1";
		start.Environment["DOTNET_TieredPGO"] = "0";
		start.Environment["DOTNET_TC_QuickJitForLoops"] = "1";
		start.Environment["DOTNET_TieredCompilation"] = "1";
		start.Environment["DOTNET_TC_CallCountThreshold"] = "1000000";
		start.Environment["DOTNET_ReadyToRun"] = "0";
		start.Environment.Remove("ODX_ALLOC_REPORT");

		using Process process = Process.Start(start)!;
		Task<string> output = process.StandardOutput.ReadToEndAsync(TestContext.Current.CancellationToken);
		Task<string> error = process.StandardError.ReadToEndAsync(TestContext.Current.CancellationToken);

		using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
		timeout.CancelAfter(TimeSpan.FromMinutes(3));

		try
		{
			await process.WaitForExitAsync(timeout.Token);
		}
		catch (OperationCanceledException)
		{
			process.Kill(entireProcessTree: true);
			throw;
		}

		string text = await output + await error;

		Assert.True(process.ExitCode == 0, $"The Tier 0 run failed (exit {process.ExitCode}):{Environment.NewLine}{text}");
		Assert.Contains("Failed: 0", text);
		Assert.DoesNotContain("Total: 0,", text);
	}
}
