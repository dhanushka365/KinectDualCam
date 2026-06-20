# Start all services (run each in a separate terminal, or use this script)

Write-Host "1. Starting Kafka..." -ForegroundColor Cyan
Set-Location $PSScriptRoot
docker compose up -d

Write-Host "`n2. Build backend (first time may take several minutes)..." -ForegroundColor Cyan
Set-Location "$PSScriptRoot\backend"
dotnet build

Write-Host "`n3. Start API in new window..." -ForegroundColor Cyan
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PSScriptRoot\backend\KinectStream.Api'; dotnet run"

Start-Sleep -Seconds 3

Write-Host "4. Start Capture worker in new window..." -ForegroundColor Cyan
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PSScriptRoot\backend\KinectStream.Capture'; `$env:ASPNETCORE_ENVIRONMENT='Development'; dotnet run -p:Platform=x64"

Start-Sleep -Seconds 2

Write-Host "5. Start Next.js frontend in new window..." -ForegroundColor Cyan
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PSScriptRoot\frontend'; if (-not (Test-Path .env.local)) { Copy-Item .env.local.example .env.local }; npm install; npm run dev"

Write-Host "`nDone. Open http://localhost:3000" -ForegroundColor Green
Write-Host "For real Kinects: set Capture:UseMockMode=false in backend\KinectStream.Capture\appsettings.json" -ForegroundColor Yellow
