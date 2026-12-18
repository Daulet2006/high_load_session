#Requires -Version 5.1
# Partial failure of an external dependency: Kaspi API is down.
# timeout -> retry with backoff+jitter -> circuit breaker OPEN -> dead-letter queue.
# Other channels are not affected. After recovery the DLQ is replayed.
param([switch]$NoPause)
$Global:NoPause = $NoPause
. "$PSScriptRoot/../lib.ps1"
function Offer($ch) { $o = (Api GET "$($Urls.Market)/channels/$ch/offers" -Quiet).offers.'REDMI-NOTE-13'; "    $ch REDMI-NOTE-13: available=$($o.available) version=$($o.version)" | Write-Host }

Step 'Kaspi goes down'
Api POST "$($Urls.Market)/admin/outage" @{ channel = 'kaspi'; down = $true } | Out-Null
1..8 | ForEach-Object { Api POST "$($Urls.Inv1)/products/REDMI-NOTE-13/restock" @{ qty = 1 } -Quiet | Out-Null; Start-Sleep -Milliseconds 400 }
Start-Sleep -Seconds 10
Note "breakers: $((Api GET "$($Urls.Sync)/admin/breakers" -Quiet) | ConvertTo-Json -Compress)"
Offer 'kaspi'; Offer 'site'
docker logs channel-sync-service --since 20s 2>&1 | Select-String 'BREAKER|DLQ' | Select-Object -First 3 | ForEach-Object { '    ' + ($_ -replace '^\{"time":"[^"]+",', '{') }
Wait-Demo

Step 'Kaspi recovers, replay the dead-letter queue'
Api POST "$($Urls.Market)/admin/outage" @{ channel = 'kaspi'; down = $false } | Out-Null
Start-Sleep -Seconds 11   # breaker cool-down
Show (Api POST "$($Urls.Sync)/admin/dlq/replay")
Note "breakers: $((Api GET "$($Urls.Sync)/admin/breakers" -Quiet) | ConvertTo-Json -Compress)"
Offer 'kaspi'; Offer 'site'
Note 'older versions replayed after newer ones are ignored by the marketplace (version check): idempotent'
