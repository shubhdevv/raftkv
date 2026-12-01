# Builds target\raftkv.jar with nothing but a JDK. No Maven required.
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")
Remove-Item -Recurse -Force out, target -ErrorAction SilentlyContinue
New-Item -ItemType Directory -Force out, target | Out-Null
$sources = Get-ChildItem -Recurse -Filter *.java src\main\java | ForEach-Object { $_.FullName }
javac -d out --release 25 -Xlint:all @sources
if ($LASTEXITCODE -ne 0) { throw "javac failed" }
Copy-Item -Recurse src\main\resources\* out\
jar --create --file target\raftkv.jar --main-class com.raftkv.Main -C out .
Write-Host "Built target\raftkv.jar"
