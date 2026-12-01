# Stops only the nodes started by cluster.ps1 (PIDs recorded in data\pids.txt).
Set-Location (Join-Path $PSScriptRoot "..")
if (Test-Path data\pids.txt) {
  Get-Content data\pids.txt | ForEach-Object { Stop-Process -Id $_ -ErrorAction SilentlyContinue }
  Remove-Item data\pids.txt
  Write-Host "cluster stopped"
}
