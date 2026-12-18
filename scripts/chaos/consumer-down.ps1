#Requires -Version 5.1
# Asynchronous, durable messaging: a consumer is down, events pile up in Kafka
# (consumer lag), nothing is lost, and the consumer catches up from its last
# committed offset when it returns.
param([switch]$NoPause)
$Global:NoPause = $NoPause
. "$PSScriptRoot/../lib.ps1"

Step 'Stop catalog-service, keep changing stock'
docker stop catalog-service | Out-Null
1..5 | ForEach-Object { Api POST "$($Urls.Inv1)/products/NIKE-AIR-MAX-42/restock" @{ qty = 2 } -Quiet | Out-Null }
Show-Stock 'NIKE-AIR-MAX-42'
Note 'consumer group lag:'
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --describe --group catalog-service 2>$null |
    Select-String 'stock.changes' | ForEach-Object { "    $_".Trim() } | Select-Object -First 6
Wait-Demo

Step 'Start catalog-service again'
docker start catalog-service | Out-Null
Start-Sleep -Seconds 12
$c = Api GET "$($Urls.Catalog)/catalog/products/NIKE-AIR-MAX-42" -Quiet
Note "catalog NIKE-AIR-MAX-42: available=$($c.stock.available) version=$($c.stock.version)  (caught up)"
