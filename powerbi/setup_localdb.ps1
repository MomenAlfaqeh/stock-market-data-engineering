[CmdletBinding()]
param()
$ErrorActionPreference = 'Stop'
$engine = Join-Path $env:ProgramFiles 'Microsoft SQL Server\160\Tools\Binn\SqlLocalDB.exe'
if (!(Test-Path -LiteralPath $engine)) { throw 'Install Microsoft SQL Server 2022 Express LocalDB first.' }
$instances = & $engine info
if ($LASTEXITCODE) { throw 'Cannot list LocalDB instances' }
if ($instances -notcontains 'StockLabBI') {
    & $engine create StockLabBI 16.0 -s
    if ($LASTEXITCODE) { throw 'LocalDB creation failed' }
} else {
    & $engine start StockLabBI
    if ($LASTEXITCODE) { throw 'LocalDB startup failed' }
}
$db = New-Object System.Data.SqlClient.SqlConnection 'Data Source=(localdb)\StockLabBI;Initial Catalog=master;Integrated Security=True;Connect Timeout=45;Pooling=False'
try {
    $db.Open()
    $cmd = $db.CreateCommand()
    $cmd.CommandText = "IF DB_ID(N'StockLabGold') IS NULL CREATE DATABASE [StockLabGold]"
    [void]$cmd.ExecuteNonQuery()
    $cmd.CommandText = "SELECT @@VERSION"
    Write-Output $cmd.ExecuteScalar()
} finally {
    $db.Dispose()
}
$settings = Join-Path (Split-Path -Parent $PSScriptRoot) '.local'
if (!(Test-Path -LiteralPath $settings)) { New-Item -ItemType Directory -Path $settings | Out-Null }
Set-Content -LiteralPath (Join-Path $settings 'powerbi.enabled') -Value 'StockLabBI' -Encoding ASCII
Write-Output 'StockLabGold ready. Run hourly.py --check to load it.'
