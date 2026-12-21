[CmdletBinding()]
param([string] $InstallPath = 'D:\Apps\datasette')
$ErrorActionPreference = 'Stop'
$venv = Join-Path $InstallPath '.venv'
$python = Join-Path $venv 'Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    uv venv --python 3.12 --no-python-downloads $venv
    if ($LASTEXITCODE) { throw "uv venv failed ($LASTEXITCODE)." }
}
uv pip install --python $python --link-mode copy 'datasette==0.65.7'
if ($LASTEXITCODE) { throw "uv pip install failed ($LASTEXITCODE)." }
& $python -m datasette --version
exit $LASTEXITCODE
