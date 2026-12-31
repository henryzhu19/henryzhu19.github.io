# Sync workspace notes into the Hugo site, then commit and push if anything changed.
# Usage: powershell -ExecutionPolicy Bypass -File scripts\publish.ps1
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

$python = "python"
if (-not (Get-Command $python -ErrorAction SilentlyContinue)) { $python = "py" }

& $python "scripts\sync_docs.py"
if ($LASTEXITCODE -ne 0) {
    Write-Error "sync_docs.py failed with exit code $LASTEXITCODE"
    exit 1
}

git add -A content static/images
$status = git status --porcelain -- content static/images
if (-not $status) {
    Write-Host "No content changes to publish."
    exit 0
}

$stamp = Get-Date -Format "yyyy-MM-dd HH:mm"
git commit -m "docs: sync workspace notes ($stamp)"
if ($LASTEXITCODE -ne 0) {
    Write-Error "git commit failed"
    exit 1
}
git push origin master
if ($LASTEXITCODE -ne 0) {
    Write-Error "git push failed"
    exit 1
}
Write-Host "Published. GitHub Actions will deploy shortly."
