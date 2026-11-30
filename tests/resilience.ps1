param([ValidateSet('all', 'node', 'lag', 'health')][string]$Scenario = 'all')

$ErrorActionPreference = 'Stop'
$wmsPort = if ($env:WMS_PORT) { $env:WMS_PORT } else { '8000' }
$workerPort = if ($env:CONSUMER_PORT) { $env:CONSUMER_PORT } else { '8001' }
$promPort = if ($env:PROMETHEUS_PORT) { $env:PROMETHEUS_PORT } else { '9090' }
$api = "http://127.0.0.1:$wmsPort/events"
$healthUrl = "http://127.0.0.1:$workerPort/health"
$prom = "http://127.0.0.1:$promPort"

function Compose {
    & docker compose @args
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose failed: $args" }
}

function Await($description, [scriptblock]$test, [int]$timeout = 150) {
    $end = [DateTime]::UtcNow.AddSeconds($timeout)
    do {
        if (& $test) { Write-Host "OK  $description"; return }
        Start-Sleep -Seconds 2
    } while ([DateTime]::UtcNow -lt $end)
    throw "Timed out: $description"
}

function HttpStatus {
    try { return [int](Invoke-WebRequest -UseBasicParsing -Uri $healthUrl -TimeoutSec 8).StatusCode }
    catch { if ($_.Exception.Response) { return [int]$_.Exception.Response.StatusCode }; return 0 }
}

function Post([string]$sku, [string]$kind, [int]$amount) {
    $body = @{event_type=$kind; product_id=$sku; zone_id='ZONE-A'}
    if ($kind -eq 'INVENTORY_COUNTED') { $body.counted_quantity = $amount }
    else { $body.quantity = $amount }
    $record = Invoke-RestMethod -Method Post -Uri $api -ContentType 'application/json' -Body ($body | ConvertTo-Json)
    Write-Host "$kind $sku -> partition=$($record.partition), offset=$($record.offset)"
}

function NodeCount {
    $lines = & docker compose exec -T cassandra-1 nodetool status
    if ($LASTEXITCODE -ne 0) { return 0 }
    return @($lines | Where-Object { $_ -match '^UN\s' }).Count
}

function Lag {
    $expr = [Uri]::EscapeDataString('consumer_lag{job="warehouse-lag",partition="0"}')
    $samples = (Invoke-RestMethod -Uri "$prom/api/v1/query?query=$expr").data.result
    if ($samples.Count -eq 0) { return -1 }
    return [int]$samples[0].value[1]
}

function NodeScenario {
    $sku = 'HA-' + [Guid]::NewGuid().ToString('N').Substring(0,12)
    Await '3 Cassandra nodes UN' { (NodeCount) -eq 3 }
    Post $sku PRODUCT_RECEIVED 200
    Compose exec -T wms python -m tests.probe $sku 200
    try {
        Compose stop cassandra-2
        Await '2 Cassandra nodes UN' { (NodeCount) -eq 2 }
        Post $sku PRODUCT_SHIPPED 50
        Compose exec -T wms python -m tests.probe $sku 150 --one-down
        Await 'consumer /health = 200 with one node down' { (HttpStatus) -eq 200 }
    } finally {
        Compose start cassandra-2
        Await 'all 3 nodes are back' { (NodeCount) -eq 3 } 240
    }
    Compose exec -T wms python -m tests.probe $sku 150
}

function LagScenario {
    $sku = 'LAG-' + [Guid]::NewGuid().ToString('N').Substring(0,12)
    try {
        Compose stop consumer
        for ($i=0; $i -lt 8; $i++) { Post $sku PRODUCT_RECEIVED 1 }
        Post $sku PRODUCT_RESERVED 1
        Post $sku PRODUCT_RELEASED 1
        Post $sku PRODUCT_SHIPPED 2
        Post $sku INVENTORY_COUNTED 9
        Await 'lag >= 12 while consumer is stopped' { (Lag) -ge 12 }
        Await 'WarehouseConsumerLag firing' {
            $alerts = (Invoke-RestMethod -Uri "$prom/api/v1/alerts").data.alerts
            @($alerts | Where-Object { $_.labels.alertname -eq 'WarehouseConsumerLag' -and $_.state -eq 'firing' }).Count -gt 0
        }
    } finally { Compose start consumer }
    Await 'consumer /health = 200' { (HttpStatus) -eq 200 }
    Await 'lag returned to 0' { (Lag) -eq 0 }
    Compose exec -T wms python -m tests.probe $sku 9
}

function HealthScenario {
    $sku = 'HEALTH-' + [Guid]::NewGuid().ToString('N').Substring(0,12)
    try {
        Compose stop cassandra-2 cassandra-3
        Await '/health = 503 without Cassandra quorum' { (HttpStatus) -eq 503 }
        Post $sku PRODUCT_RECEIVED 7
    } finally {
        Compose start cassandra-2
        Compose start cassandra-3
        Await 'all 3 nodes are back' { (NodeCount) -eq 3 } 240
    }
    Await '/health recovered after Cassandra' { (HttpStatus) -eq 200 }
    Compose exec -T wms python -m tests.probe $sku 7
    try {
        Compose stop kafka
        Await '/health = 503 without Kafka' { (HttpStatus) -eq 503 }
    } finally { Compose start kafka }
    Await '/health recovered after Kafka' { (HttpStatus) -eq 200 }
}

Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    if ($Scenario -in 'all','node') { NodeScenario }
    if ($Scenario -in 'all','lag') { LagScenario }
    if ($Scenario -in 'all','health') { HealthScenario }
} finally { Pop-Location }
