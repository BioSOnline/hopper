<#
.SYNOPSIS
  Runs an interactive live demo of Hopper against the local Docker Compose stack
  with elapsed-time cues for watching/recording Grafana (http://localhost:3003).

.EXAMPLE
  .\ops\demo.ps1
  .\ops\demo.ps1 -StartDelaySeconds 5
  .\ops\demo.ps1 -ApiUrl http://localhost:3000
#>
param(
  [string]$ApiUrl = "",
  [int]$StartDelaySeconds = 0,
  [switch]$SkipCrashDemo
)

$ErrorActionPreference = "Stop"

function Resolve-ApiUrl {
  param([string]$Explicit)
  if ($Explicit) { return $Explicit.TrimEnd('/') }
  foreach ($candidate in @("http://localhost:3002", "http://localhost:3000")) {
    try {
      $h = Invoke-RestMethod -Uri "$candidate/healthz" -TimeoutSec 2
      if ($h.ok) { return $candidate }
    } catch {}
  }
  throw "Could not reach Hopper API on http://localhost:3002 or http://localhost:3000. Is Docker Compose running?"
}

$sw = [System.Diagnostics.Stopwatch]::StartNew()
function Stamp { "[+{0,2}s]" -f [int]$sw.Elapsed.TotalSeconds }

function Step([string]$Title) {
  Write-Host ""
  Write-Host ("{0} === {1} ===" -f (Stamp), $Title) -ForegroundColor Cyan
}

function Cue([string]$Msg) {
  Write-Host ("{0} [GRAFANA] {1}" -f (Stamp), $Msg) -ForegroundColor Magenta
}

function Post-Json([string]$Url, [object]$Body) {
  $json = if ($Body -is [string]) { $Body } else { $Body | ConvertTo-Json -Depth 6 -Compress }
  return Invoke-RestMethod -Method Post -Uri $Url -ContentType "application/json" -Body $json
}

$Api = Resolve-ApiUrl -Explicit $ApiUrl
$baseline = (Invoke-RestMethod "$Api/queues")
$baseSucceeded = (($baseline.queues | Measure-Object -Property succeeded -Sum).Sum)
if ($null -eq $baseSucceeded) { $baseSucceeded = 0 }

if ($StartDelaySeconds -gt 0) {
  Write-Host "Starting in $StartDelaySeconds seconds - switch to Grafana (http://localhost:3003) and start recording..." -ForegroundColor Yellow
  Start-Sleep -Seconds $StartDelaySeconds
  $sw.Restart()
}

Write-Host ""
Write-Host "Hopper Live Demo" -ForegroundColor Green
Write-Host "  API:     $Api"
Write-Host "  Grafana: http://localhost:3003  (auto-refreshes every 5s)"

# ---------------------------------------------------------------------------
# 1. Traffic burst -> lights up throughput, in-flight, latency & duration
# ---------------------------------------------------------------------------
Step "1/4 Traffic burst (120 mixed jobs across 3 workers)"
Cue "Stay at TOP -> watch 'Jobs/sec', 'In-flight', and 'Throughput by outcome'"
for ($round = 1; $round -le 4; $round++) {
  $batch = 1..30 | ForEach-Object {
    switch (Get-Random -Max 4) {
      0 { @{ name = "send-email"; queue = "emails"; payload = @{ to = "user$round-$_@example.com"; subject = "Welcome" } } }
      1 { @{ name = "sleep"; payload = @{ ms = (Get-Random -Min 80 -Max 450) } } }
      2 { @{ name = "flaky"; payload = @{ failRate = 0.25 }; maxAttempts = 4 } }
      3 { @{ name = "noop"; priority = 5 } }
    }
  }
  $res = Post-Json "$Api/jobs/batch" @{ jobs = $batch }
  Write-Host ("{0}   Batch {1}/4 enqueued ({2} jobs)" -f (Stamp), $round, $res.ids.Count)
  Start-Sleep -Seconds 3
}

# ---------------------------------------------------------------------------
# 2. Idempotency -> duplicate request returns the exact same job (HTTP 200)
# ---------------------------------------------------------------------------
Step "2/4 Idempotency key deduplication"
$key = "demo-order-$([DateTimeOffset]::UtcNow.ToUnixTimeSeconds())"
$payload = @{ name = "noop"; idempotencyKey = $key } | ConvertTo-Json -Compress
$r1 = Invoke-WebRequest -UseBasicParsing -Method Post -Uri "$Api/jobs" -ContentType "application/json" -Body $payload
$r2 = Invoke-WebRequest -UseBasicParsing -Method Post -Uri "$Api/jobs" -ContentType "application/json" -Body $payload
$j1 = $r1.Content | ConvertFrom-Json
$j2 = $r2.Content | ConvertFrom-Json
Write-Host ("{0}   1st POST -> HTTP {1} | job id={2}" -f (Stamp), $r1.StatusCode, $j1.id)
Write-Host ("{0}   2nd POST -> HTTP {1} | job id={2} | Idempotent-Replayed={3}" -f (Stamp), $r2.StatusCode, $j2.id, $r2.Headers["idempotent-replayed"])

# ---------------------------------------------------------------------------
# 3. Dead-lettering & replay -> turns Dead-lettered red, then replays queue
# ---------------------------------------------------------------------------
Step "3/4 Dead-letter queue & replay"
Cue "Stay at TOP -> watch 'Dead-lettered' turn RED"
$deadBatch = 1..6 | ForEach-Object {
  @{ name = "flaky"; queue = "emails"; payload = @{ failRate = 0.8 }; maxAttempts = 1 }
}
Post-Json "$Api/jobs/batch" @{ jobs = $deadBatch } | Out-Null
Write-Host ("{0}   Waiting 7s for failures to settle and Prometheus/Grafana to scrape..." -f (Stamp))
Start-Sleep -Seconds 7

$deadList = Invoke-RestMethod "$Api/jobs?queue=emails&status=dead"
Write-Host ("{0}   Dead jobs in 'emails': {1}" -f (Stamp), $deadList.jobs.Count) -ForegroundColor Yellow
if ($deadList.jobs.Count -gt 0) {
  Write-Host ("{0}   Sample lastError: {1}" -f (Stamp), $deadList.jobs[0].lastError)
  $replayed = Post-Json "$Api/queues/emails/dead/retry" "{}"
  Write-Host ("{0}   Replayed dead jobs: {1}" -f (Stamp), $replayed.requeued) -ForegroundColor Green
  Start-Sleep -Seconds 2
}

# ---------------------------------------------------------------------------
# 4. Crash recovery -> SIGKILL a worker mid-job, watch leases get reaped
# ---------------------------------------------------------------------------
if (-not $SkipCrashDemo) {
  Step "4/4 Crash recovery (SIGKILL worker-1 mid-flight)"
  docker start hopper-worker-1 2>$null | Out-Null
  $slowJobs = 1..27 | ForEach-Object { @{ name = "sleep"; queue = "default"; payload = @{ ms = 12000 } } }
  $defaultBefore = ((Invoke-RestMethod "$Api/queues").queues | Where-Object { $_.queue -eq "default" }).succeeded
  if ($null -eq $defaultBefore) { $defaultBefore = 0 }

  Post-Json "$Api/jobs/batch" @{ jobs = $slowJobs } | Out-Null
  Cue "Watch 'In-flight' jump to 27 at TOP, then scroll halfway DOWN for latency"
  Start-Sleep -Seconds 2

  $targetSucceeded = $defaultBefore + 27
  $workerKilled = $false
  $reapCueShown = $false
  try {
    Write-Host ("{0}   Sending SIGKILL to hopper-worker-1 mid-job!" -f (Stamp)) -ForegroundColor Red
    docker kill hopper-worker-1 | Out-Null
    $workerKilled = $true

    Write-Host ("{0}   Waiting for 30s lease expiry + automatic recovery by worker-2 & worker-3..." -f (Stamp))
    $deadline = (Get-Date).AddSeconds(85)
    while ((Get-Date) -lt $deadline) {
      if (-not $reapCueShown -and $sw.Elapsed.TotalSeconds -ge 42) {
        Cue "Scroll DOWN to bottom-right -> watch 'Crash recovery: leases reaped' spike!"
        $reapCueShown = $true
      }
      $qStats = (Invoke-RestMethod "$Api/queues").queues | Where-Object { $_.queue -eq "default" }
      $doneNow = if ($qStats) { $qStats.succeeded } else { 0 }
      $runningNow = if ($qStats) { $qStats.running } else { 0 }
      $readyNow = if ($qStats) { $qStats.ready } else { 0 }
      Write-Host ("{0}     default queue -> ready={1} running={2} succeeded={3}/{4}" -f (Stamp), $readyNow, $runningNow, $doneNow, $targetSucceeded)
      if ($doneNow -ge $targetSucceeded -and $runningNow -eq 0 -and $readyNow -eq 0) { break }
      Start-Sleep -Seconds 3
    }
  } finally {
    if ($workerKilled) {
      Write-Host ("{0}   Restarting hopper-worker-1..." -f (Stamp))
      docker start hopper-worker-1 | Out-Null
    }
  }
  Write-Host ("{0}   Waiting 6s so Grafana captures the 'Crash recovery: leases reaped' spike..." -f (Stamp))
  Start-Sleep -Seconds 6
}

$after = (Invoke-RestMethod "$Api/queues")
$afterSucceeded = (($after.queues | Measure-Object -Property succeeded -Sum).Sum)
Write-Host ""
Write-Host ("{0} Demo complete! Total jobs succeeded since start: {1}" -f (Stamp), ($afterSucceeded - $baseSucceeded)) -ForegroundColor Green
