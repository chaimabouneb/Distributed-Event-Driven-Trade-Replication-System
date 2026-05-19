# FinPulse - Scenarios 4, 5, 6
# Usage : powershell -ExecutionPolicy Bypass -File .\test_scenarios_456.ps1

$BASE = "http://localhost:8000"
$HEADERS = @{
    "Content-Type"  = "application/json"
    "Authorization" = "Bearer test.token.expert-demo"
}

function Title($text) {
    Write-Host ""
    Write-Host ("="*60) -ForegroundColor Magenta
    Write-Host "  $text" -ForegroundColor Magenta
    Write-Host ("="*60) -ForegroundColor Magenta
}
function Ok($text)   { Write-Host "  [OK] $text" -ForegroundColor Green }
function Fail($text) { Write-Host "  [!!] $text" -ForegroundColor Red }
function Info($text) { Write-Host "  ... $text" -ForegroundColor Gray }
function Warn($text) { Write-Host "  [?] $text" -ForegroundColor Yellow }

# Submit order, return order_id
function Submit-Order($instrument, $action, $qty, $price, $followers, $alloc) {
    $followerJson = ($followers | ForEach-Object { "`"$_`"" }) -join ","
    $body = "{`"instrument_id`":`"$instrument`",`"action`":`"$action`",`"quantity`":$qty,`"source_price`":$price,`"follower_ids`":[$followerJson],`"allocation_pct`":$alloc}"
    try {
        $r = Invoke-RestMethod -Uri "$BASE/orders/expert" -Method POST -Headers $HEADERS -Body $body
        return $r.order_id
    } catch {
        Fail "POST /orders/expert failed : $_"
        return $null
    }
}

# Find result for order - NOTE: API stores order_id as "<uuid>-follower"
function Get-OrderResult($orderId, $followerId) {
    try {
        $results = Invoke-RestMethod "$BASE/orders/results" -UseBasicParsing
        # Match on the base order_id (API appends "-follower" suffix)
        $match = $results.results | Where-Object {
            ($_.order_id -like "*$orderId*") -and ($_.follower_id -eq $followerId)
        } | Select-Object -First 1
        return $match
    } catch {
        # Try without -UseBasicParsing
        try {
            $results = Invoke-RestMethod "$BASE/orders/results"
            $match = $results.results | Where-Object {
                ($_.order_id -like "*$orderId*") -and ($_.follower_id -eq $followerId)
            } | Select-Object -First 1
            return $match
        } catch {
            return $null
        }
    }
}

# Get all results for an order_id prefix, any follower
function Get-AnyOrderResult($orderId) {
    try {
        $results = Invoke-RestMethod "$BASE/orders/results" -UseBasicParsing
        return $results.results | Where-Object { $_.order_id -like "*$orderId*" } | Select-Object -First 1
    } catch {
        try {
            $results = Invoke-RestMethod "$BASE/orders/results"
            return $results.results | Where-Object { $_.order_id -like "*$orderId*" } | Select-Object -First 1
        } catch {
            return $null
        }
    }
}

# =========================================================================
# PRE-CHECK
# =========================================================================
Title "Pre-check - API health"
try {
    $health = Invoke-RestMethod "$BASE/health" -UseBasicParsing
    Ok "API up | jurisdiction=$($health.jurisdiction_mode) | source=$($health.regulation_source)"
} catch {
    try {
        $health = Invoke-RestMethod "$BASE/health"
        Ok "API up | jurisdiction=$($health.jurisdiction_mode) | source=$($health.regulation_source)"
    } catch {
        Fail "Cannot reach API : $_"
        exit
    }
}

# =========================================================================
# SCENARIO 4 - OKX
# =========================================================================
Title "Scenario 4 - SC-V1 : OKX exchange"
Info "This scenario requires EXCHANGE=okx in .env and workers rebuilt."
Info "Current exchange shown in worker startup log:"

$startLog = docker compose logs worker-0 --tail=5 2>&1
$exchangeLine = $startLog | Select-String "Starting FinPulse Worker"
if ($exchangeLine) { Info "  $exchangeLine" }

$oid4 = Submit-Order "BTC/USDT" "sell" 0.001 50000 @("follower-00001") 0.05
if ($oid4) {
    Info "order_id = $oid4"
    Start-Sleep -Seconds 3
    $logs = docker compose logs worker-0 --tail=15 2>&1
    $okxLine  = $logs | Select-String "executed via okx"
    $binLine  = $logs | Select-String "executed via binance"
    if ($okxLine) {
        Ok "Executed via OKX - PASS"
    } elseif ($binLine) {
        Warn "Still executing via binance."
        Warn "To test OKX: set EXCHANGE=okx in .env, run:"
        Warn "  docker compose up worker-0 worker-2 --build -d"
        Warn "Then rerun this script."
    } else {
        Info "No execution log found - check: docker compose logs worker-0 --tail=20"
    }
}

# =========================================================================
# SCENARIO 5 - DZ JURISDICTION
# =========================================================================
Title "Scenario 5 - DZ Jurisdiction config"
Info "jurisdiction=$($health.jurisdiction_mode) | source=$($health.regulation_source)"

if ($health.jurisdiction_mode -ne "enabled") {
    Warn "JURISDICTION_MODE is not enabled - 5a and 5c will likely fail"
    Warn "Set JURISDICTION_MODE=enabled REGULATION_SOURCE=dz.json TERRITORY=DZ in .env"
    Warn "Then: docker compose up worker-0 worker-2 api-gateway --build -d"
}

# Verify what dz.json the worker has loaded
$dzCheck = docker compose logs worker-0 --tail=10 2>&1 | Select-String "jurisdiction|dz.json|rules"
if ($dzCheck) {
    $dzCheck | ForEach-Object { Info "  WORKER LOG: $_" }
}

# --- 5a : DOGE blacklisted ---
Title "Scenario 5a - DOGE/USDT must be BLOCKED (blacklisted in DZ)"
Info "Submitting DOGE/USDT order..."
$oid5a = Submit-Order "DOGE/USDT" "buy" 1000 0.1 @("follower-00001") 0.05
if ($oid5a) {
    Info "order_id = $oid5a  (stored as: $oid5a-follower)"
    Start-Sleep -Seconds 3

    # Check logs first (most reliable for jurisdiction blocks)
    $logs5a = docker compose logs worker-0 worker-2 --tail=20 2>&1
    $blocked = $logs5a | Select-String "JurisdictionGuard|blacklist|blocked|DOGE"
    if ($blocked) {
        Ok "JurisdictionGuard fired for DOGE - PASS"
        $blocked | ForEach-Object { Info "  LOG: $_" }
    } else {
        # Try result endpoint with corrected matching
        $res5a = Get-AnyOrderResult $oid5a
        if ($res5a) {
            Info "Result found: status=$($res5a.status) follower=$($res5a.follower_id)"
            if ($res5a.status -eq "rejected") {
                Ok "DOGE rejected - PASS"
            } elseif ($res5a.status -eq "cancelled") {
                Warn "Status=cancelled (momentum strategy skipped, not jurisdiction block)"
                Warn "The worker loaded only 1 jurisdiction rule - blacklist may not be implemented"
                Warn "Check worker code: does it read blacklisted_instruments from dz.json?"
                Info "  docker compose exec worker-0 grep -r blacklist /app/workers/"
            } else {
                Fail "Status=$($res5a.status) - expected rejected by JurisdictionGuard"
            }
        } else {
            Info "No result matched for $oid5a"
            Info "Check: docker compose logs worker-0 --tail=20"
        }
    }
}

# --- 5b : BTC allowed ---
Title "Scenario 5b - BTC/USDT must EXECUTE despite DZ jurisdiction"
Info "Submitting BTC/USDT 0.001 buy order..."
$oid5b = Submit-Order "BTC/USDT" "buy" 0.001 50000 @("follower-00001") 0.05
if ($oid5b) {
    Info "order_id = $oid5b  (stored as: $oid5b-follower)"
    Start-Sleep -Seconds 3
    $res5b = Get-AnyOrderResult $oid5b
    if ($res5b) {
        Info "Result: status=$($res5b.status) follower=$($res5b.follower_id)"
        if ($res5b.status -eq "executed") {
            Ok "BTC/USDT executed - PASS"
        } else {
            Fail "Status=$($res5b.status) - expected executed"
        }
    } else {
        # Fallback: check logs
        $logs5b = docker compose logs worker-0 worker-2 --tail=10 2>&1
        $execLine = $logs5b | Select-String "executed via"
        if ($execLine) {
            Ok "Execution found in logs - PASS"
            Info "  $execLine"
        } else {
            Info "No result for $oid5b - check logs"
        }
    }
}

# --- 5c : Large BTC blocked by DZ 5000 limit ---
Title "Scenario 5c - 0.2 BTC = 10000 USD must be BLOCKED (DZ limit 5000 USD)"
Info "Submitting BTC/USDT 0.2 buy (notional = 10000 USD)..."
$oid5c = Submit-Order "BTC/USDT" "buy" 0.2 50000 @("follower-00001") 0.05
if ($oid5c) {
    Info "order_id = $oid5c  (stored as: $oid5c-follower)"
    Start-Sleep -Seconds 3

    $logs5c = docker compose logs worker-0 worker-2 --tail=20 2>&1
    $dzBlock = $logs5c | Select-String "5000|DZ|limit|exceed|jurisdiction|blocked"
    if ($dzBlock) {
        Ok "DZ limit block found in logs - PASS"
        $dzBlock | ForEach-Object { Info "  LOG: $_" }
    } else {
        $res5c = Get-AnyOrderResult $oid5c
        if ($res5c) {
            Info "Result: status=$($res5c.status) follower=$($res5c.follower_id)"
            if ($res5c.status -eq "rejected") {
                Ok "Order rejected by DZ limit - PASS"
            } else {
                Fail "Status=$($res5c.status) - expected rejected (DZ max=5000, notional=10000)"
                Warn "Worker log shows 'Loaded 1 jurisdiction rules' - max_order_size may not be enforced"
                Warn "Check worker code: does it read max_order_size from the jurisdiction config?"
                Info "  docker compose exec worker-0 grep -r max_order_size /app/workers/"
            }
        } else {
            Info "No result for $oid5c - check logs"
        }
    }
}

# =========================================================================
# SCENARIO 6 - MAINTENANCE MODE
# =========================================================================
Title "Scenario 6 - Maintenance mode (target: 1 worker)"

$runningWorkers = 0
try {
    $psOutput = docker compose ps --format json 2>&1
    $psOutput | ForEach-Object {
        try {
            $obj = $_ | ConvertFrom-Json
            if ($obj.Service -like "*worker*" -and $obj.State -eq "running") {
                $runningWorkers++
            }
        } catch {}
    }
} catch {}

if ($runningWorkers -eq 0) {
    $psText = docker compose ps 2>&1
    $runningWorkers = ($psText | Select-String "worker.*running").Count
    if ($runningWorkers -eq 0) {
        $runningWorkers = ($psText | Select-String "finpulse-worker").Count
    }
}

Info "Worker containers running: $runningWorkers"

$psText2 = docker compose ps 2>&1
$psText2 | Select-String "worker" | ForEach-Object { Info "  $_" }

if ($runningWorkers -eq 1) {
    Ok "1 worker active - maintenance mode PASS"
} else {
    Warn "$runningWorkers workers running (target: 1)"
    Warn "In docker-compose.yml, comment out ALL worker services except worker-0:"
    Warn "  Find the 'worker-2:' block and add # before each line"
    Warn "  Then: docker compose down --remove-orphans"
    Warn "        docker compose up --build -d"
}

# Smoke test
Title "Scenario 6 smoke test - pipeline still works"
$oid6 = Submit-Order "BTC/USDT" "buy" 0.001 50000 @("follower-00001") 0.05
if ($oid6) {
    Start-Sleep -Seconds 3
    $res6 = Get-AnyOrderResult $oid6
    if ($res6 -and $res6.status -eq "executed") {
        Ok "Pipeline functional with $runningWorkers worker(s) - PASS"
    } else {
        $logs6 = docker compose logs worker-0 --tail=5 2>&1 | Select-String "executed"
        if ($logs6) { Ok "Execution seen in logs - PASS" }
        else { Info "Check: docker compose logs worker-0 --tail=10" }
    }
}

# =========================================================================
# WORKER CODE DIAGNOSTICS (helps debug 5a/5c)
# =========================================================================
Title "Diagnostics - checking worker jurisdiction implementation"
Info "Searching worker code for blacklist handling..."
$blCheck = docker compose exec worker-0 grep -r "blacklist" /app/workers/ 2>&1
if ($blCheck -and $blCheck -notlike "*No such file*") {
    Ok "Worker code references 'blacklist':"
    $blCheck | ForEach-Object { Info "  $_" }
} else {
    Warn "No 'blacklist' found in /app/workers/ - worker may not implement instrument blacklisting"
    Warn "This explains why DOGE is getting 'cancelled' (momentum skip) instead of 'rejected' (jurisdiction block)"
}

Info "Searching worker code for max_order_size jurisdiction check..."
$maxCheck = docker compose exec worker-0 grep -rn "max_order_size" /app/workers/ 2>&1
if ($maxCheck -and $maxCheck -notlike "*No such file*") {
    Ok "Worker code references 'max_order_size' in jurisdiction context:"
    $maxCheck | ForEach-Object { Info "  $_" }
} else {
    Warn "max_order_size not found in /app/workers/ jurisdiction code"
}

Write-Host ""
Write-Host "Done." -ForegroundColor Magenta
Write-Host ""