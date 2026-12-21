# marimo: local SQLite exploration

On **MCSVR**, open PowerShell and run:

```powershell
Set-Location D:\Workspace\github\g2b-data\analysis\marimo
.\start.ps1
```

Open <http://127.0.0.1:2728> in the browser on MCSVR. Use the URL printed by the launcher if it includes a sign-in token. Stop the foreground server with **Ctrl+C** in the same PowerShell window. The server starts only when requested and binds only to IPv4 loopback.

To analyze a different SQLite file using the same installation:

```powershell
.\start.ps1 -Db 'D:\Workspace\db\another.sqlite'
```

Use `-Port 2730` if 2728 is occupied. For an app that cannot be found, check `D:\Apps\marimo\.venv\Scripts\python.exe -m marimo --version`. Do not open port 2728 in the firewall or use this app to serve a private database to remote clients.

## What to try

1. In **Tables and columns**, pick `standards`, `local_windows` or another table, inspect the schema, then change the preview size.
2. In **Read-only SQL**, submit a query. For example:
   ```sql
   SELECT day, stream, status, expected, observed
   FROM local_windows ORDER BY day, stream;
   ```
   This browser accepts a single SQLite SELECT (including CTEs), with at most 1,000 returned preview rows and a time limit. The Python connection uses SQLite `mode=ro`, query-only mode and an authorizer that denies writes, PRAGMAs and attachment.
3. In **Completed contract windows**, switch between 2026-12-10 and 2026-12-13, then filter by business category. The bar chart shows source-observation counts. The amount statistic is an exploratory statistic of parseable reported values only; currency is not harmonized. The row preview is capped at 100 and is not a statistical sample.
4. Coverage is shown separately from contract analysis. Incomplete award windows do not enter those contract statistics. The complete contract windows account for 10,001 observed source rows before filtering, not necessarily that many unique contracts. Generic tables, previews and SQL work even on a database that has no G2B pilot schema.

Local derived artifacts are kept under `D:\Workspace\db\g2b-data\analysis\marimo`. The notebook does not export source rows by itself. To run repeatable non-browser checks on the designated source and a temporary alternate database:

```powershell
& D:\Apps\marimo\.venv\Scripts\python.exe .\verify.py
```

Sources: [marimo app documentation](https://docs.marimo.io/guides/apps/), [CLI](https://docs.marimo.io/cli/), [SQLite URI permissions](https://www.sqlite.org/uri.html).

## Rebuild the isolated installation

If the environment needs to be rebuilt, use the tested native uv and the pinned
dependencies in this directory. The operational installation is Python 3.12.13,
marimo 0.26.1, pandas 3.1.2, and Altair 6.4.0.

```powershell
uv venv --python 3.12 D:\Apps\marimo\.venv
uv pip install --python D:\Apps\marimo\.venv\Scripts\python.exe -r .\requirements.txt
```