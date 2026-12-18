#Requires -Version 5.1
# Timeouts in a saga. payment-service is down, so the stock hold (TTL 30s)
# expires and the order is cancelled. When payment-service comes back it
# processes the queued command from Kafka and charges the customer; the saga
# sees a payment for a cancelled order and issues a refund (compensation).
param([switch]$NoPause)
$Global:NoPause = $NoPause
. "$PSScriptRoot/../lib.ps1"

Step 'Stop payment-service and place an order'
docker stop payment-service | Out-Null
$r = New-Order 'SITE' 'dana' @(@{ sku = 'SONY-WH1000XM5'; qty = 1 })
Start-Sleep -Seconds 2
Note "status: $((Get-OrderStrong $r.order.id).status)"; Show-Stock 'SONY-WH1000XM5'
Note 'waiting for the hold to expire (HOLD_TTL=30s, expirer runs on the elected leader)...'
Start-Sleep -Seconds 33
Note "status: $((Get-OrderStrong $r.order.id).status)"; Show-Stock 'SONY-WH1000XM5'
Wait-Demo

Step 'payment-service comes back'
docker start payment-service | Out-Null
Start-Sleep -Seconds 15
Show-History $r.order.id
$o = Get-OrderStrong $r.order.id
Note "final: status=$($o.status) reason=$($o.cancelReason) refund=$($o.refundStatus)"
Show (Api GET "$($Urls.Payment)/payments/$($r.order.id)" -Quiet)
