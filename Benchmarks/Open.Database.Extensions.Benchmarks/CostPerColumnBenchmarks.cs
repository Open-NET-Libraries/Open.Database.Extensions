using BenchmarkDotNet.Attributes;
using Dapper;
using Open.Database.Extensions.Benchmarks.Generated;
using Open.Database.Extensions.Generator.Models;
using Open.Database.Extensions.Synchronous;
using System.Collections;

namespace Open.Database.Extensions.Benchmarks;

/// <summary>
/// Cost per column: the same read at one column and at twenty, every method but the object arrays building the same row class
/// (<see cref="GenRowD1"/>, <see cref="GenRowD20"/>), over the synthetic reader in default access. The cost of one more cell is the time at
/// twenty columns less the time at one, over the cells added. The baseline is the hand-written selector, with its A/A copy.
/// </summary>
/// <remarks>
/// <c>ODX_GATE_SOURCES=synthetic ODX_GATE_ROWS=1000</c> are the published conditions; each timed process sets up and checks only its own rung.
/// </remarks>
[MemoryDiagnoser]
[Config(typeof(GateConfig))]
public class CostPerColumnBenchmarks : GateSource
{
	[Params(1, 20)]
	public int Width { get; set; }

	ReadModeConnection _mode = null!;
	List<SynRow> _expected = null!;

	void Prepare()
	{
		Connect(Width);
		_expected = Oracle(SyntheticVariants.Hand(Width));
		_mode = In(false);
	}

	void CheckRung(string rung, Func<object> read, bool generated = false)
	{
		_mode.Reset();
		// In a counters build the generated rung must be served by generated code, or it would time the runtime map.
		IList rows = generated ? RealParityBenchmarks.Generated(rung, read) : (IList)read();
		CheckMode(rung, _mode, sequential: false);
		if (rows is List<object[]> arrays)
		{
			if (arrays.Count != _expected.Count) throw new InvalidOperationException($"{rung}: {arrays.Count} rows, expected {_expected.Count}.");
			for (int i = 0; i < arrays.Count; i++)
			{
				if (!arrays[i].Zip(_expected[i].Boxed(Width)).All(static p => SynRow.Same(p.First, p.Second)))
					throw new InvalidOperationException($"{rung}: row {i} differs from plain ADO.NET.");
			}

			return;
		}

		RealParityBenchmarks.Same(rung, _expected, rows);
	}

	public override void VerifyAll()
	{
		Prepare();
		CheckRung(nameof(CtlH), CtlH);
		CheckRung(nameof(CtlH2), CtlH2);
		CheckRung(nameof(GenD), GenD, generated: true);
		CheckRung(nameof(ObjectArrays), ObjectArrays);
		CheckRung(nameof(Dapper), Dapper);
	}

	[GlobalSetup(Target = nameof(CtlH))]
	public void SetupCtlH() { Prepare(); CheckRung(nameof(CtlH), CtlH); }

	[GlobalSetup(Target = nameof(CtlH2))]
	public void SetupCtlH2() { Prepare(); CheckRung(nameof(CtlH2), CtlH2); }

	[GlobalSetup(Target = nameof(GenD))]
	public void SetupGenD() { Prepare(); CheckRung(nameof(GenD), GenD, generated: true); }

	[GlobalSetup(Target = nameof(ObjectArrays))]
	public void SetupObjectArrays() { Prepare(); CheckRung(nameof(ObjectArrays), ObjectArrays); }

	[GlobalSetup(Target = nameof(Dapper))]
	public void SetupDapper() { Prepare(); CheckRung(nameof(Dapper), Dapper); }

	[Benchmark(Baseline = true)]
	public object CtlH()
		=> Width == 1
			? CostPerColumnReads.Hand1(_mode.Command(SyntheticVariants.Sql))
			: CostPerColumnReads.Hand20(_mode.Command(SyntheticVariants.Sql));

	[Benchmark]
	public object CtlH2()
		=> Width == 1
			? CostPerColumnReads.HandCopy1(_mode.Command(SyntheticVariants.Sql))
			: CostPerColumnReads.HandCopy20(_mode.Command(SyntheticVariants.Sql));

	[Benchmark]
	public object GenD()
		=> Width == 1
			? CostPerColumnReads.Generated1(_mode.Command(SyntheticVariants.Sql))
			: CostPerColumnReads.Generated20(_mode.Command(SyntheticVariants.Sql));

	[Benchmark]
	public object ObjectArrays()
		=> _mode.Command(SyntheticVariants.Sql).ExecuteReader(static reader =>
		{
			var rows = new List<object[]>();
			while (reader.Read())
			{
				var row = new object[reader.FieldCount];
				reader.GetValues(row);
				rows.Add(row);
			}

			while (reader.NextResult()) { }
			return rows;
		});

	// Dapper matches these columns by name, and they are named as the members are: [Column(Order)] only places the generated reader.
	[Benchmark(Description = "Dapper (forced)")]
	public object Dapper()
		=> Width == 1
			? _mode.Query<GenRowD1>(SyntheticVariants.Sql).AsList()
			: _mode.Query<GenRowD20>(SyntheticVariants.Sql).AsList();
}
