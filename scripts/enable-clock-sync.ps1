#Requires -Version 5
# Keeps the Windows clock in step with internet time. Run once as administrator.
# The Windows Time service on a home PC is often stopped, and the clock then
# drifts by a second or more a day. BybitFlow corrects for up to 30 seconds of
# drift on its own, so this is belt and braces, not a requirement.
$ErrorActionPreference = 'Stop'
$log = Join-Path $env:TEMP 'bybitflow-clock-sync.log'
try {
    Set-Service -Name w32time -StartupType Automatic
    Start-Service -Name w32time
    & w32tm /config /update | Out-Null
    & w32tm /resync /force | Out-Null
    $action = New-ScheduledTaskAction -Execute 'cmd.exe' -Argument '/c net start w32time >nul 2>&1 & w32tm /resync /force'
    $trigger = New-ScheduledTaskTrigger -Once -At (Get-Date).Date -RepetitionInterval (New-TimeSpan -Hours 6)
    $principal = New-ScheduledTaskPrincipal -UserId 'SYSTEM' -LogonType ServiceAccount -RunLevel Highest
    $settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Minutes 5)
    Register-ScheduledTask -TaskName 'BybitFlow-ClockSync' -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Force | Out-Null
    "OK $(Get-Date -Format s) service=$((Get-Service w32time).Status) task=registered" | Set-Content -LiteralPath $log
} catch {
    "FAILED $(Get-Date -Format s) $($_.Exception.Message)" | Set-Content -LiteralPath $log
    exit 1
}
