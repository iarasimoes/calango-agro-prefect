$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
docker compose up -d --build
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
docker compose exec worker-1 python scripts/secret.py
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
docker compose exec worker-1 python scripts/deploy.py
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
