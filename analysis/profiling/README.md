# fg-data-profiling (MCSVR, Windows native)

Installed in `D:\Apps\fg-data-profiling\.venv` using existing uv and Python 3.12. See [upstream usage](https://github.com/Data-Centric-AI-Community/fg-data-profiling#quickstart). Running the CLI is a one-off local process; Ctrl+C interrupts it and no server starts. Open the resulting `.html` locally. HTML/JSON and scope metadata may expose actual data or volume information; keep them outside Git.

From the repository root in PowerShell:

```powershell
$py = 'D:\Apps\fg-data-profiling\.venv\Scripts\python.exe'
$db = 'D:\Workspace\db\g2b-data\state\standard-only-pilot-20261210-13\corpus\g2b.sqlite'
$out = 'D:\Workspace\db\g2b-data\analysis\profiles\' + (Get-Date -Format 'yyyyMMdd-HHmmss')
& $py .\analysis\profiling\profile_sqlite.py --db $db --output $out --pilot
```

Use `--table <exact table or view name>` instead of `--pilot` to profile any other SQLite database or one full table. Substitute its absolute `--db` path and a new output directory. SQLite is opened with `mode=ro` and `query_only=ON`, without `immutable=1`; live/WAL databases may need an accessible journal or a separately prepared consistent backup. The CLI does not alter the selected DB. The output folder must not already exist, avoiding overwrite.

The pilot has empty dedicated `bids`, `awards`, and `contracts` tables; their business rows are represented in `standards`. The pilot switch separates complete bid/contract observations and complete/partial award observations through the collection ledger. The seven complete awards are not representative of the entire award population. The 277,722 stored partial awards are **not** a complete intake, irrespective of sampling. `contract_parties` here contains only normalized standard representatives, not all vendors or enterprise identities. A 10,001-row contract observation count is not a unique-contract count. `amount_numeric` is a diagnostic parse of source amounts, not currency normalization or investment-grade analysis. Full-row duplicates do not establish business-key uniqueness; notably source identifiers appear in profiled rows.

Default: minimal (univariate) mode for type, missingness, cardinality, frequency and distributions; use `--mode full` for more expensive interactions and correlations. A deterministic hash-ordered sample of at most 20,000 selected rows is used only where needed by default; `--max-rows` changes the cap and 0 reads all rows. Frequency and distribution results describe the selected sample. Per-slice `*.scope.json` records population vs sampled row counts, selection and timing. Peak working set is cumulative for that process, not attributable solely to one slice.


To recreate the isolated profiler environment on a machine with uv and available Windows Python 3.12:

```powershell
uv venv --python 3.12 'D:\Apps\fg-data-profiling\.venv'
uv pip sync --python 'D:\Apps\fg-data-profiling\.venv\Scripts\python.exe' .\analysis\profiling\requirements-windows-py312.txt
```

For report missingness, empty/whitespace-only source strings are treated as missing in memory. The DB is not changed. The JSON scope records how many such sentinels each text column contained. Text-valued amounts are retained alongside the diagnostic numeric parse where appropriate.
