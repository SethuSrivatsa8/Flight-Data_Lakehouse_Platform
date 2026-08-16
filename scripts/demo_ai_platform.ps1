param(
    [switch]$SkipIndex,
    [switch]$SkipEval
)

$ErrorActionPreference = "Continue"

function Run-Step {
    param(
        [string]$Name,
        [string[]]$Command
    )
    Write-Host ""
    Write-Host "============================================================"
    Write-Host $Name
    Write-Host "============================================================"
    Write-Host ("> " + ($Command -join " "))
    & $Command[0] $Command[1..($Command.Length - 1)]
    if ($LASTEXITCODE -ne 0) {
        Write-Host "Step exited with code $LASTEXITCODE" -ForegroundColor Yellow
    }
}

Write-Host "Flight Lakehouse AI Platform Safe Demo"
Write-Host "This script does not run destructive SQL or pipeline writes."
Write-Host "It assumes dependencies are installed and MinIO/Silver/Gold data may already exist."

Run-Step "Project runbook status" @("python", "main.py", "--print-only")
Run-Step "AI status" @("python", "-m", "ai.cli.status")

if (-not $SkipIndex) {
    Run-Step "Index lakehouse docs and metadata" @("python", "-m", "ai.cli.index_lakehouse")
}

Run-Step "RAG architecture question" @("python", "-m", "ai.cli.ask", "Explain the Bronze Silver Gold architecture with citations")
Run-Step "SQL analytics question" @("python", "-m", "ai.cli.run_agent", "Which airport had highest activity?")
Run-Step "Data quality question" @("python", "-m", "ai.cli.run_agent", "Why did records go to rejects?")
Run-Step "Anomaly question" @("python", "-m", "ai.cli.run_agent", "Investigate unusual drops in daily flight counts")
Run-Step "Backfill planning question" @("python", "-m", "ai.cli.run_agent", "Plan backfill from 2026-05-01 to 2026-05-03 and check which partitions are already complete")

if (-not $SkipEval) {
    Run-Step "AI evaluation" @("python", "-m", "ai.cli.run_eval")
}

Write-Host ""
Write-Host "Artifacts:"
Write-Host "- Agent traces: logs\ai_agent_traces\"
Write-Host "- Evaluation reports: reports\ai_eval_results.json and reports\ai_eval_results.md"
Write-Host "- Operator console command: python -m uvicorn ai.api.operator_app:app --host 127.0.0.1 --port 8010"
Write-Host "- Operator console URL: http://127.0.0.1:8010/"
