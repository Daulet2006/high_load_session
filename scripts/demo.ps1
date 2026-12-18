#Requires -Version 5.1
<#
  OmniStock: guided demo for the defense.
    run.cmd demo   or   ./run.sh demo   # step by step (Enter between steps)
    run.cmd demo -NoPause                # everything at once
    run.cmd demo -From 5                 # start at step 5
  Failure scenarios live in scripts/chaos/*.ps1.
#>
param([switch]$NoPause, [int]$From = 1)
$Global:NoPause = $NoPause
. "$PSScriptRoot/lib.ps1"

function Want([int]$n) { return $n -ge $From }

# ---------------------------------------------------------------------------
if (Want 1) {
    Step '1. Topology: 24 containers, database per service'
    docker compose -f "$Root/docker-compose.yml" ps --format 'table {{.Name}}\t{{.Status}}'
    Note 'Kafka x3 (KRaft), etcd x3 (Raft), Mongo replica set x3, Postgres: orders primary+replica, inventory 2 shards, payments'
    & "$PSScriptRoot/seed.ps1" | Out-Null
    Note 'leader of inventory-service (etcd election):'
    Show (Api GET "$($Urls.Inv1)/admin/leader" -Quiet).election
    Wait-Demo
}

# ---------------------------------------------------------------------------
if (Want 2) {
    Step '2. Happy path: order -> reserve -> pay -> confirm (saga over Kafka)'
    Note 'POST /orders (REST/JSON). order-service calls inventory over gRPC for prices, then writes order + outbox in ONE transaction'
    Show-Stock 'IPHONE-15'; Show-Stock 'AIRPODS-PRO'
    $r = New-Order 'SITE' 'aigerim' @(@{ sku = 'IPHONE-15'; qty = 1 }, @{ sku = 'AIRPODS-PRO'; qty = 1 })
    Note "201 Created, status=$($r.order.status) (the rest happens asynchronously), writeLsn=$($r.writeLsn)"
    $o = Wait-OrderFinal $r.order.id
    Show-History $o.id
    Show-Stock 'IPHONE-15'; Show-Stock 'AIRPODS-PRO'
    Note 'payment (double-entry ledger):'
    Show (Api GET "$($Urls.Payment)/payments/$($o.id)" -Quiet)
    Start-Sleep -Seconds 1
    Note 'catalog read model in MongoDB (eventually consistent projection):'
    $c = Api GET "$($Urls.Catalog)/catalog/products/IPHONE-15" -Quiet
    Write-Host "    IPHONE-15 in Mongo: available=$($c.stock.available) version=$($c.stock.version) inStock=$($c.inStock)"
    Note 'stock pushed to marketplaces by channel-sync-service:'
    $k = Api GET "$($Urls.Market)/channels/kaspi/offers" -Quiet
    Write-Host "    Kaspi offer IPHONE-15: available=$($k.offers.'IPHONE-15'.available) version=$($k.offers.'IPHONE-15'.version)"
    Note 'event log of the flow:'
    docker logs order-service --since 20s 2>&1 | Select-String 'PRODUCED|SAGA' | Select-Object -Last 6 | ForEach-Object { '    ' + ($_ -replace '^\{"time":"[^"]+",', '{') }
    $Global:DemoOrder = $o.id
    Wait-Demo
}

# ---------------------------------------------------------------------------
if (Want 3) {
    Step '3. Idempotency: retries never create a second order'
    $key = "demo-" + [guid]::NewGuid()
    $a = New-Order 'SITE' 'bolat' @(@{ sku = 'JBL-FLIP-6'; qty = 1 }) $key
    $b = Api POST "$($Urls.Order)/orders" @{ channel = 'SITE'; customer = 'bolat'; items = @(@{ sku = 'JBL-FLIP-6'; qty = 1 }) } @{ 'Idempotency-Key' = $key }
    Note "same key again -> HTTP $LastStatus, Idempotent-Replayed=$($LastHeaders['Idempotent-Replayed']), same id: $($a.order.id -eq $b.id)"
    Api POST "$($Urls.Order)/orders" @{ channel = 'SITE'; customer = 'bolat'; items = @(@{ sku = 'JBL-FLIP-6'; qty = 5 }) } @{ 'Idempotency-Key' = $key } | Show
    Note 'Kaspi re-sends the same webhook 5 times in parallel:'
    $w = Api POST "$($Urls.Market)/simulate/kaspi-order" @{ customer = 'kaspi-buyer'; items = @(@{ sku = 'PS5-SLIM'; qty = 1 }); duplicates = 5 }
    $w.responses | ForEach-Object { "    HTTP {0}  order={1}  replayed={2}" -f $_.status, $_.orderId, $_.replayed } | Write-Host
    Note ("distinct orders created: {0}" -f (($w.responses.orderId | Sort-Object -Unique) | Measure-Object).Count)
    Wait-Demo
}

# ---------------------------------------------------------------------------
if (Want 4) {
    Step '4. Saga compensation: payment declined -> stock released'
    Api POST "$($Urls.Payment)/admin/chaos" @{ failRate = 1.0; delayMs = 0 } | Out-Null
    Show-Stock 'GALAXY-S24'
    $r = New-Order 'KASPI' 'nurlan' @(@{ sku = 'GALAXY-S24'; qty = 2 })
    $o = Wait-OrderFinal $r.order.id
    Show-History $o.id
    Show-Stock 'GALAXY-S24'
    Note 'reserved went back to 0, available restored: the compensating step (OrderCancelled -> release) ran'
    Api POST "$($Urls.Payment)/admin/chaos" @{ failRate = 0; delayMs = 0 } | Out-Null
    Wait-Demo
}

# ---------------------------------------------------------------------------
if (Want 5) {
    Step '5. Transactions: isolation levels and race conditions (POS sales, 100 concurrent buyers, stock 50)'
    Note 'naive = SELECT, check in Go, UPDATE with computed value (READ COMMITTED)'
    Run-K6 'pos-race.js' @('MODE=naive')
    Note 'atomic = UPDATE ... SET available = available - 1 WHERE available >= 1'
    Run-K6 'pos-race.js' @('MODE=atomic')
    Note 'serializable = same read-modify-write as naive, but SERIALIZABLE + retry on 40001'
    Run-K6 'pos-race.js' @('MODE=serializable')
    Wait-Demo
}

# ---------------------------------------------------------------------------
if (Want 6) {
    Step '6. Write skew on the ledger: 20 parallel withdrawals of 100 from a balance of 1000'
    $rc = Api POST "$($Urls.Payment)/admin/write-skew-demo?isolation=read_committed" -Quiet
    $sr = Api POST "$($Urls.Payment)/admin/write-skew-demo?isolation=serializable" -Quiet
    foreach ($x in $rc, $sr) {
        Write-Host ("    {0,-15} succeeded={1,2}  finalBalance={2,5}  retries={3,3}  anomaly={4}" -f $x.isolation, $x.succeeded, $x.finalBalance, $x.serializationRetries, $x.anomaly)
    }
    Note 'No row to lock (balance = SUM of entries): only SERIALIZABLE (SSI) prevents this'
    Note 'ledger invariants:'
    Show (Api GET "$($Urls.Payment)/ledger/audit" -Quiet)
    Wait-Demo
}

# ---------------------------------------------------------------------------
if (Want 7) {
    Step '7. Flash sale through the whole system: 1000 buyers, 50 units'
    Run-K6 'flash-sale.js'
    Note 'orders accepted by the API > 50 (the pre-check is optimistic), but exactly 50 are CONFIRMED:'
    Note 'inventory-service is the single source of truth and its conditional UPDATE serialises buyers per sku'
    Wait-Demo
}

# ---------------------------------------------------------------------------
if (Want 8) {
    Step '8. Replication: primary -> streaming replica, read-your-writes'
    Show (Api GET "$($Urls.Order)/admin/replication" -Quiet).primary.replicas
    Note 'reads (lists, stats) go to the replica:'
    (Api GET "$($Urls.Order)/orders/stats" -Quiet).rows | Where-Object { $_.status -ne 'ALL' } |
        ForEach-Object { "    {0,-6} {1,-10} {2,5} orders" -f $_.channel, $_.status, $_.orders } | Write-Host
    Note 'replica lag demo: scripts/chaos/replica-lag.ps1 ; synchronous replication: scripts/chaos/sync-replication.ps1'
    Wait-Demo
}

# ---------------------------------------------------------------------------
if (Want 9) {
    Step '9. Partitioning: inventory shards, table partitions, Kafka partitions'
    foreach ($sku in 'IPHONE-15', 'PS5-SLIM') {
        $s = Api GET "$($Urls.Inv1)/admin/shards?sku=$sku" -Quiet
        Write-Host ("    {0,-10} -> bucket {1,2} -> shard {2}" -f $sku, $s.bucket, $s.shard)
    }
    Note 'scatter/gather query on a JSONB attribute (not the shard key, both shards are asked, GIN index):'
    $q = Api GET "$($Urls.Inv1)/products?attr=brand:Apple" -Quiet
    $q.items | ForEach-Object { "    shard {0}: {1}" -f $_.shard, $_.sku } | Write-Host
    Note 'stock_movements is RANGE-partitioned by month:'
    (Api GET "$($Urls.Inv1)/products/IPHONE-15/movements?limit=3" -Quiet).movements |
        ForEach-Object { "    {0}  {1,-10} avail {2,3}  reserved {3,3}  sold {4,3}" -f $_.partition, $_.reason, $_.deltaAvailable, $_.deltaReserved, $_.deltaSold } | Write-Host
    Note 'partition pruning + index usage (EXPLAIN ANALYZE):'
    (Api GET "$($Urls.Inv1)/admin/explain/movements" -Quiet).plan | Select-Object -First 6 | ForEach-Object { "    $_" } | Write-Host
    Note 'Kafka: key = order_id -> partition; leaders spread over 3 brokers, every partition on 3 replicas:'
    docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic order.events 2>$null |
        Select-Object -Skip 1 | ForEach-Object { "    $_".Trim() } | Write-Host
    Wait-Demo
}

# ---------------------------------------------------------------------------
if (Want 10) {
    Step '10. Encoding: JSON vs Protobuf, schema evolution'
    if (Get-Command go -ErrorAction SilentlyContinue) { Push-Location $Root; go run ./tools/encbench; Pop-Location }
    else { docker run --rm -v "$($HostRoot):/src" -w /src golang:1.27-alpine go run ./tools/encbench }   # no Go installed
    Note 'Console http://localhost:8090 shows the decoded events; Kafka UI (docker compose --profile tools up -d kafka-ui, :8080) shows the raw protobuf bytes'
    Wait-Demo
}

Step 'Done. Failure scenarios: scripts/chaos/*.ps1'
Get-ChildItem "$PSScriptRoot/chaos" -Filter *.ps1 | ForEach-Object { Note $_.Name }
