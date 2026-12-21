[CmdletBinding()]
param(
    [string] $DatabasePath = 'D:\Workspace\db\g2b-data\state\standard-only-pilot-20261210-13\corpus\g2b.sqlite',
    [ValidateRange(1, 65535)] [int] $Port = 8001,
    [string] $InstallPath = 'D:\Apps\datasette'
)
$ErrorActionPreference = 'Stop'
$db = Get-Item -LiteralPath $DatabasePath
if ($db.PSIsContainer) {
    throw "DatabasePath must specify a SQLite file, not a directory."
}
if ($db.FullName -match '[?#%]') {
    throw "Datasette 0.65 uses a SQLite URI internally. For a file containing ?, # or %, use a path without these characters."
}
$python = Join-Path $InstallPath '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw "Run Install-Datasette.ps1 before launching Datasette."
}
Write-Host "Open http://127.0.0.1:$Port/ in the MCSVR browser. Stop with Ctrl+C."
& $python -m datasette serve --host 127.0.0.1 --port $Port --setting sql_time_limit_ms 5000 -- $db.FullName
exit $LASTEXITCODE
