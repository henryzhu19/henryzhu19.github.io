# Register a daily Windows scheduled task that runs publish.ps1 (sync + commit + push).
# Usage: powershell -ExecutionPolicy Bypass -File scripts\install-task.ps1 [-Time 22:30]
# Remove with: schtasks /Delete /TN HugoBlogSync /F
param(
    [string]$Time = "22:30",
    [string]$TaskName = "HugoBlogSync"
)
$ErrorActionPreference = "Stop"
$publish = Join-Path $PSScriptRoot "publish.ps1"
$cmd = "powershell.exe -NoProfile -ExecutionPolicy Bypass -File `"$publish`""
schtasks /Create /F /SC DAILY /ST $Time /TN $TaskName /TR $cmd
if ($LASTEXITCODE -ne 0) {
    Write-Error "schtasks failed with exit code $LASTEXITCODE"
    exit 1
}
Write-Host "Scheduled task '$TaskName' registered: daily at $Time (runs publish.ps1)."
