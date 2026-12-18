#Requires -Version 5.1
# Kafka replication: RF=3, min.insync.replicas=2, producer acks=all.
#   1 broker down  -> partitions elect new leaders from the ISR, the system keeps working
#   2 brokers down -> writes refused (NOT_ENOUGH_REPLICAS): Kafka chooses consistency over
#                     availability. Orders are still accepted: their events wait in the outbox.
param([switch]$NoPause)
$Global:NoPause = $NoPause
. "$PSScriptRoot/../lib.ps1"
function Describe { docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic order.events 2>$null | Select-Object -Skip 1 | ForEach-Object { "    $_".Trim() } | Write-Host }

Step 'Before: every partition has 3 in-sync replicas'
Describe; Wait-Demo

Step 'Stop kafka-2'
docker stop kafka-2 | Out-Null
Start-Sleep -Seconds 3
Describe
$o = New-Order 'SITE' 'kafka-1-down' @(@{ sku = 'CASE-IP15-BLK'; qty = 1 })
Wait-OrderFinal $o.order.id 40 | Out-Null
Note 'new leaders were elected for the partitions led by kafka-2; acks=all needs 2 of 3 -> still OK'
Wait-Demo

Step 'Stop kafka-3 as well: only 1 broker left'
docker stop kafka-3 | Out-Null
Start-Sleep -Seconds 3
$o2 = New-Order 'SITE' 'kafka-2-down' @(@{ sku = 'CASE-IP15-BLK'; qty = 1 })
Start-Sleep -Seconds 6
Note "order accepted by the API (HTTP 201) but stuck in: $((Get-OrderStrong $o2.order.id).status)"
Note ("unpublished events in order-service outbox: " + (docker exec order-db-primary psql -U app -d orders -tAc "SELECT count(*) FROM outbox WHERE published_at IS NULL"))
docker logs order-service --since 10s 2>&1 | Select-String 'Not Enough Replicas' | Select-Object -Last 1 | ForEach-Object { '    ' + $_.ToString().Substring(0, [Math]::Min(220, $_.ToString().Length)) }
Wait-Demo

Step 'Bring both brokers back'
docker start kafka-2 kafka-3 | Out-Null
Wait-OrderFinal $o2.order.id 60 | Out-Null
Note ("unpublished events now: " + (docker exec order-db-primary psql -U app -d orders -tAc "SELECT count(*) FROM outbox WHERE published_at IS NULL"))
Start-Sleep -Seconds 5
Describe
