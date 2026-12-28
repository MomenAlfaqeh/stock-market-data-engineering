[CmdletBinding()]
param(
    [string]$Symbols,
    [switch]$Sample,
    [switch]$Airflow,
    [switch]$Replay,
    [switch]$Setup
)
$ErrorActionPreference = "Stop"
if ($Sample -and $Symbols) { throw "Choose Sample or Symbols, not both." }
Push-Location -LiteralPath $PSScriptRoot
try {
    function Invoke-StockCommand {
        param([string]$Program, [string[]]$Arguments)
        & $Program @Arguments
        if ($LASTEXITCODE -ne 0) { throw "$Program exited with status $LASTEXITCODE" }
    }
    $py = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
    if (!(Test-Path -LiteralPath $py)) {
        Invoke-StockCommand python @('-m','venv','.venv')
        $Setup = $true
    }
    if ($Setup) {
        Invoke-StockCommand $py @('-m','pip','install','--only-binary=:all:','-r','requirements.txt')
        Invoke-StockCommand $py @('-m','pip','check')
    }
    Invoke-StockCommand $py @('-B','init_local.py')
    if (!(Test-Path -LiteralPath 'runtime')) { New-Item -ItemType Directory -Path 'runtime' | Out-Null }
    try {
        Invoke-StockCommand docker @('info','--format','{{.ServerVersion}}')
    } catch {
        Invoke-StockCommand docker @('desktop','start','--timeout','120')
    }
    Invoke-StockCommand docker @('compose','up','-d','--wait','--wait-timeout','120','kafka','minio')
    $capture = @('-B','capture.py')
    if ($Sample) { $capture += '--sample' }
    if ($Symbols) { $capture += @('--symbols',$Symbols) }
    Invoke-StockCommand $py $capture
    $sink = @('-B','sink.py')
    if ($Replay) { $sink += '--replay' }
    Invoke-StockCommand $py $sink
    if ($Airflow) {
        $runId = [Guid]::NewGuid().ToString('N')
        $compose = @('compose','-f','compose.yaml','-f','compose.airflow.yaml')
        Invoke-StockCommand docker ($compose + @('run','--rm','--no-deps','--build','-e',"LAB_RUN_ID=$runId",'airflow'))
    } else {
        Invoke-StockCommand $py @('-B','-m','pipeline.batch','all')
    }
    Invoke-StockCommand $py @('-B','verify.py')
    if ($Airflow -and (Test-Path -LiteralPath '.local\powerbi.enabled')) {
        Invoke-StockCommand powershell.exe @('-NoProfile','-NonInteractive','-File',(Join-Path $PSScriptRoot 'powerbi\publish.ps1'),'-RunId',$runId)
    }
    Write-Output "Dashboard: $PSScriptRoot\runtime\dashboard.html"
} finally {
    Pop-Location
}
