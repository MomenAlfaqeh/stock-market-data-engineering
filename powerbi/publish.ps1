[CmdletBinding()]
param([Parameter(Mandatory)][ValidatePattern('^[0-9a-f]{32}$')][string]$RunId)
$ErrorActionPreference = 'Stop'
$runtime = Join-Path (Split-Path -Parent $PSScriptRoot) 'runtime'
$marker = Join-Path $runtime 'airflow.done'
if ((Get-Content -LiteralPath $marker -Raw).Trim() -ne $RunId) { throw 'Export ID mismatch' }
$latest = @(Import-Csv -LiteralPath (Join-Path $runtime 'gold_latest.csv') -Encoding UTF8)
$daily = @(Import-Csv -LiteralPath (Join-Path $runtime 'gold_daily.csv') -Encoding UTF8)
if (!$latest.Count -or !$daily.Count) { throw 'Empty Gold snapshot' }
$server = '(localdb)\StockLabBI'
$db = New-Object System.Data.SqlClient.SqlConnection "Data Source=$server;Initial Catalog=StockLabGold;Integrated Security=True;Connect Timeout=40;Application Name=StockLabPublisher;Pooling=False"
try {
    $db.Open()
    $cmd = $db.CreateCommand()
    $cmd.CommandText = Get-Content -LiteralPath (Join-Path $PSScriptRoot 'publish.sql') -Raw
    $cmd.Parameters.Add('@latest',[System.Data.SqlDbType]::NVarChar,-1).Value = ConvertTo-Json -InputObject $latest -Compress
    $cmd.Parameters.Add('@daily',[System.Data.SqlDbType]::NVarChar,-1).Value = ConvertTo-Json -InputObject $daily -Compress
    $cmd.Parameters.Add('@nLatest',[System.Data.SqlDbType]::Int).Value = $latest.Count
    $cmd.Parameters.Add('@nDaily',[System.Data.SqlDbType]::Int).Value = $daily.Count
    $cmd.Parameters.Add('@runId',[System.Data.SqlDbType]::VarChar,32).Value = $RunId
    if ((Get-Content -LiteralPath $marker -Raw).Trim() -ne $RunId) { throw 'Concurrent export' }
    $message = $cmd.ExecuteScalar()
    if (!$message -or !$message.Contains($RunId)) { throw 'Publication was not confirmed' }
    Write-Output $message
} finally {
    $db.Dispose()
}
