# Starts a local 3-node cluster with the dashboard and failure injection enabled.
#   .\scripts\cluster.ps1        then open http://localhost:9001
#   .\scripts\stop-cluster.ps1   stops exactly these nodes
Set-Location (Join-Path $PSScriptRoot "..")
if (-not (Test-Path target\raftkv.jar)) { & .\scripts\build.ps1 }
$peers = "n1=http://localhost:9001,n2=http://localhost:9002,n3=http://localhost:9003"
New-Item -ItemType Directory -Force data | Out-Null
$pids = @()
foreach ($i in 1..3) {
  $p = Start-Process -PassThru -NoNewWindow java -ArgumentList "-jar","target\raftkv.jar","node","--id","n$i","--port","900$i","--peers",$peers,"--data",".\data","--enable-admin","true" -RedirectStandardOutput "data\n$i.log" -RedirectStandardError "data\n$i.err.log"
  $pids += $p.Id
  Write-Host "started n$i (pid $($p.Id)) -> http://localhost:900$i"
}
$pids | Set-Content data\pids.txt
Write-Host "Dashboard: http://localhost:9001"
