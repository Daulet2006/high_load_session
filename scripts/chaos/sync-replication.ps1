#Requires -Version 5.1
# Synchronous vs asynchronous replication (CAP in practice).
# In sync mode a COMMIT returns only after the replica confirmed the WAL: no
# data loss on primary failure, but if the replica is down, writes BLOCK.
param([switch]$NoPause)
$Global:NoPause = $NoPause
. "$PSScriptRoot/../lib.ps1"
function PrimarySql($sql) { docker exec order-db-primary psql -U app -d orders -tAc $sql }

Step 'Switch the primary to synchronous replication'
PrimarySql "ALTER SYSTEM SET synchronous_standby_names = 'replica_1'" | Out-Null
PrimarySql "SELECT pg_reload_conf()" | Out-Null
Start-Sleep -Seconds 1
Note ("sync_state: " + (PrimarySql "SELECT application_name || '=' || sync_state FROM pg_stat_replication"))
$sw = [Diagnostics.Stopwatch]::StartNew()
New-Order 'SITE' 'sync-ok' @(@{ sku = 'CASE-IP15-BLK'; qty = 1 }) | Out-Null
Note ("write with healthy replica: {0} ms" -f $sw.ElapsedMilliseconds)
Wait-Demo

Step 'Stop the replica and try to write'
docker stop order-db-replica | Out-Null
$key = "sync-" + [guid]::NewGuid()
$body = @{ channel = 'SITE'; customer = 'sync-blocked'; items = @(@{ sku = 'CASE-IP15-BLK'; qty = 1 }) } | ConvertTo-Json -Depth 5
try {
    Invoke-RestMethod -Method POST -Uri "$($Urls.Order)/orders" -Body $body -ContentType 'application/json' -Headers @{ 'Idempotency-Key' = $key } -TimeoutSec 5 | Out-Null
    Note 'unexpected: write returned'
} catch { Note "write did not complete within 5s: COMMIT waits for the synchronous standby ($($_.Exception.Message.Split([Environment]::NewLine)[0]))" }
Note 'the primary log explains it:'
docker logs order-db-primary --since 15s 2>&1 | Select-String 'synchronous' | Select-Object -Last 2 | ForEach-Object { "    $_" }
Wait-Demo

Step 'Restore: replica back, async mode'
docker start order-db-replica | Out-Null
Start-Sleep -Seconds 5
PrimarySql "ALTER SYSTEM RESET synchronous_standby_names" | Out-Null
PrimarySql "SELECT pg_reload_conf()" | Out-Null
Note ("sync_state: " + (PrimarySql "SELECT application_name || '=' || sync_state FROM pg_stat_replication"))
$again = Api POST "$($Urls.Order)/orders" ($body | ConvertFrom-Json) @{ 'Idempotency-Key' = $key }
Note "retry with the same Idempotency-Key -> HTTP $LastStatus (replayed=$($LastHeaders['Idempotent-Replayed'])): the blocked transaction had committed locally"
