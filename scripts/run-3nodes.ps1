$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $MyInvocation.MyCommand.Path | Split-Path -Parent
Set-Location $root

New-Item -ItemType Directory -Force "data\n1","data\n2","data\n3" | Out-Null
New-Item -ItemType Directory -Force "bin","logs" | Out-Null

$peers = "n1=127.0.0.1:9081,n2=127.0.0.1:9082,n3=127.0.0.1:9083"

Write-Host "Building node binary..."
go build -o .\bin\node.exe .\cmd\node

Write-Host "Starting n1..."
Start-Process -FilePath (Join-Path $root "bin\node.exe") `
  -ArgumentList @("--id","n1","--api","127.0.0.1:8081","--raft","127.0.0.1:9081","--peers",$peers,"--data",(Join-Path $root "data\n1")) `
  -WorkingDirectory $root `
  -RedirectStandardOutput (Join-Path $root "logs\n1.out.log") `
  -RedirectStandardError (Join-Path $root "logs\n1.err.log")

Write-Host "Starting n2..."
Start-Process -FilePath (Join-Path $root "bin\node.exe") `
  -ArgumentList @("--id","n2","--api","127.0.0.1:8082","--raft","127.0.0.1:9082","--peers",$peers,"--data",(Join-Path $root "data\n2")) `
  -WorkingDirectory $root `
  -RedirectStandardOutput (Join-Path $root "logs\n2.out.log") `
  -RedirectStandardError (Join-Path $root "logs\n2.err.log")

Write-Host "Starting n3..."
Start-Process -FilePath (Join-Path $root "bin\node.exe") `
  -ArgumentList @("--id","n3","--api","127.0.0.1:8083","--raft","127.0.0.1:9083","--peers",$peers,"--data",(Join-Path $root "data\n3")) `
  -WorkingDirectory $root `
  -RedirectStandardOutput (Join-Path $root "logs\n3.out.log") `
  -RedirectStandardError (Join-Path $root "logs\n3.err.log")

Write-Host ""
Write-Host "Nodes starting:"
Write-Host "  n1 status: http://127.0.0.1:8081/status"
Write-Host "  n2 status: http://127.0.0.1:8082/status"
Write-Host "  n3 status: http://127.0.0.1:8083/status"

