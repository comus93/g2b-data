param(
    [string]$Db = 'D:\Workspace\db\g2b-data\state\standard-only-pilot-20261210-13\corpus\g2b.sqlite',
    [ValidateRange(1,65535)][int]$Port = 2728
)
$ErrorActionPreference = 'Stop'
$python = 'D:\Apps\marimo\.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) { throw 'marimo venv not found under D:\Apps\marimo' }
$realDb = (Resolve-Path -LiteralPath $Db).ProviderPath
if (-not (Test-Path -LiteralPath $realDb -PathType Leaf)) { throw 'Expected a SQLite file' }
Push-Location -LiteralPath $PSScriptRoot
try {
    & $python -m marimo run (Join-Path $PSScriptRoot 'explore.py') --host 127.0.0.1 --port $Port --headless -- --db $realDb
    if ($LASTEXITCODE -ne 0) { throw "marimo exited with code $LASTEXITCODE" }
} finally {
    Pop-Location
}
