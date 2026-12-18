param([switch]$Fix)

$ErrorActionPreference = "Stop"

function Step($name, [scriptblock]$body) {
    Write-Host "`n=== $name ===" -ForegroundColor Cyan
    & $body
    if ($LASTEXITCODE -ne 0) {
        Write-Host "FAILED: $name" -ForegroundColor Red
        exit $LASTEXITCODE
    }
}

Step "uv sync --frozen --all-extras" { uv sync --frozen --all-extras }

if ($Fix) {
    Step "ruff check --fix" { uv run ruff check . --fix }
    Step "ruff format"      { uv run ruff format . }
}

Step "ruff check"                 { uv run ruff check . }
Step "ruff format --check"        { uv run ruff format --check . }
Step "pyrefly check"              { uv run pyrefly check }
Step "pytest tests/unit"          { uv run pytest tests/unit -q }
Step "pytest tests/integration"   { uv run pytest tests/integration -q }
Step "docker compose build" {
    if (-not (Test-Path .env)) { Copy-Item .env.example .env }
    docker compose build
}