[CmdletBinding()]
param()
$ErrorActionPreference = "Stop"
$taskName = "StockLab-Airflow-Hourly"
$python = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
$launcher = Join-Path $PSScriptRoot ".venv\Scripts\pythonw.exe"
$script = Join-Path $PSScriptRoot "hourly.py"
foreach ($file in @($python,$launcher,$script)) {
    if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw "Missing $file" }
}
& $python -B (Join-Path $PSScriptRoot "stock_key.py") status
if ($LASTEXITCODE -ne 0) { throw "Run stock_key.py setup in your Windows account first." }
$previous = Get-ScheduledTask -TaskName $taskName -TaskPath '\' -ErrorAction SilentlyContinue
if ($previous -and ($previous.Actions.Execute -ne $launcher -or $previous.Actions.WorkingDirectory -ne $PSScriptRoot)) {
    throw "Task name already used by another project."
}
$userName = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$principal = New-ScheduledTaskPrincipal -UserId $userName -LogonType Interactive -RunLevel Limited
$action = New-ScheduledTaskAction -Execute $launcher -Argument ('-B "' + $script + '"') -WorkingDirectory $PSScriptRoot
# UTC union of the summer and winter sessions. Python checks the NYSE calendar at each trigger.
$triggers = foreach ($hour in 13..20) {
    $trigger = New-ScheduledTaskTrigger -Weekly -DaysOfWeek Monday,Tuesday,Wednesday,Thursday,Friday -At '13:30'
    $trigger.StartBoundary = "2025-01-06T$($hour):30:00Z"
    $trigger
}
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 30) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
Register-ScheduledTask -TaskName $taskName -TaskPath '\' -Action $action -Principal $principal -Trigger $triggers -Settings $settings -Description "Stock Lab: AAPL MSFT TSLA NVDA via Airflow during regular US market hours only. No catch-up." -Force | Select-Object TaskName,State
Get-ScheduledTaskInfo -TaskName $taskName -TaskPath '\' | Select-Object NextRunTime,LastTaskResult
