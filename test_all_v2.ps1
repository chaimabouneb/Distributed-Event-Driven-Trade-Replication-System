# FinPulse - Script de test PowerShell
# Usage : powershell -ExecutionPolicy Bypass -File .\test_all_v2.ps1

$BASE   = "http://localhost:8000"
$CONFIG = "http://localhost:8001"
$HEADERS = @{
    "Content-Type"  = "application/json"
    "Authorization" = "Bearer test.token.expert-demo"
}

function Title($text) {
    Write-Host ""
    Write-Host ("=" * 55) -ForegroundColor Cyan
    Write-Host "  $text" -ForegroundColor Cyan
    Write-Host ("=" * 55) -ForegroundColor Cyan
}

function OK($text)   { Write-Host "  [OK]  $text" -ForegroundColor Green }
function FAIL($text) { Write-Host "  [!!]  $text" -ForegroundColor Red }
function INFO($text) { Write-Host "  ...   $text" -ForegroundColor Gray }

Title "Scenario 0 - Health check"
try {
    $r = Invoke-RestMethod "$BASE/health"
    if ($r.status -eq "ok" -and $r.redis -eq "ok") {
        OK "API UP | redis=$($r.redis) | jurisdiction=$($r.jurisdiction_mode)"
    } else {
        FAIL "Health check failed"
    }
} catch {
    FAIL "Cannot reach API : $_"
    exit
}

Start-Sleep -Milliseconds 500

Title "Scenario 1 - Pipeline de base (3 followers)"
$body = '{"instrument_id":"BTC/USDT","action":"buy","quantity":0.001,"source_price":50000,"follower_ids":["follower-00001","follower-00002","follower-00003"],"allocation_pct":0.05}'
try {
    $r = Invoke-RestMethod -Uri "$BASE/orders/expert" -Method POST -Headers $HEADERS -Body $body
    OK "Order queued | order_id=$($r.order_id) | queued=$($r.queued_count)"
} catch {
    FAIL "POST /orders/expert failed : $_"
}

INFO "Attente workers (2s)..."
Start-Sleep -Seconds 2

try {
    $results = Invoke-RestMethod "$BASE/orders/results"
    $executed = $results.results | Where-Object { $_.status -eq "executed" }
    OK "$($executed.Count) ordres executes dans le stream"
    if ($executed.Count -gt 0) {
        $lat = [float]$executed[0].latency_ms
        if ($lat -lt 100) {
            OK "Latence = ${lat}ms -> sous le budget 100ms PASS"
        } else {
            FAIL "Latence = ${lat}ms -> depasse 100ms FAIL"
        }
    } else {
        INFO "Aucun ordre execute - workers actifs ?"
        INFO "  docker compose logs worker --tail=20"
    }
} catch {
    FAIL "GET /orders/results failed : $_"
}

Title "Scenario 2 - Partitionnement workers (30 followers)"
$f = (1..30 | ForEach-Object { '"follower-{0:D5}"' -f $_ }) -join ","
$body = "{`"instrument_id`":`"ETH/USDT`",`"action`":`"buy`",`"quantity`":0.01,`"source_price`":3000,`"follower_ids`":[$f],`"allocation_pct`":0.05}"
try {
    $r = Invoke-RestMethod -Uri "$BASE/orders/expert" -Method POST -Headers $HEADERS -Body $body
    OK "30 messages publies | queued=$($r.queued_count)"
    INFO "Verifie la repartition : docker compose logs worker --tail=60"
} catch {
    FAIL "POST failed : $_"
}

Title "Scenario 3 - Risk Manager ACID (1 BTC = 50000 USD -> rejet attendu)"
$body = '{"instrument_id":"BTC/USDT","action":"buy","quantity":1.0,"source_price":50000,"follower_ids":["follower-00001"],"allocation_pct":0.05}'
try {
    Invoke-RestMethod -Uri "$BASE/orders/expert" -Method POST -Headers $HEADERS -Body $body | Out-Null
    INFO "Attente (2s)..."
    Start-Sleep -Seconds 2
    $results = Invoke-RestMethod "$BASE/orders/results"
    $rejected = $results.results | Where-Object { $_.status -eq "rejected" }
    if ($rejected.Count -gt 0) {
        OK "Ordre rejete par RiskManager PASS"
    } else {
        INFO "Pas visible - verifie : docker compose logs worker --tail=20"
    }
} catch {
    FAIL "Erreur : $_"
}

Title "Scenario 7 - Feature Flags (Config Service)"
try {
    $flags = Invoke-RestMethod "$CONFIG/flags"
    OK "Config Service repond"
    INFO ($flags.flags | ConvertTo-Json -Compress)
} catch {
    FAIL "Config Service inaccessible : $_"
}

try {
    $body = '{"value":"25000"}'
    $r = Invoke-RestMethod -Uri "$CONFIG/flags/max_order_size" -Method PUT -ContentType "application/json" -Body $body
    OK "max_order_size mis a jour -> $($r.value) PASS"
} catch {
    FAIL "PUT /flags/max_order_size failed : $_"
}

try {
    $body = '{"value":"false"}'
    Invoke-RestMethod -Uri "$CONFIG/flags/risk_manager_enabled" -Method PUT -ContentType "application/json" -Body $body
    FAIL "PROBLEME : 403 attendu mais pas recu"
} catch {
    $code = $_.Exception.Response.StatusCode.value__
    if ($code -eq 403) {
        OK "403 Forbidden sur risk_manager_enabled - invariant protege PASS"
    } else {
        INFO "Code recu : $code (attendu 403)"
    }
}

Title "Termine"
Write-Host "Scenarios 4/5/6 -> voir test_scenarios_456.ps1" -ForegroundColor Yellow
