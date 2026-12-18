#Requires -Version 5.1
# Replication lag and read-your-writes. The replica is told to apply WAL 5 seconds
# late (recovery_min_apply_delay), which makes the normally ~1ms lag visible.
param([switch]$NoPause, [string]$Delay = '5s')
$Global:NoPause = $NoPause
. "$PSScriptRoot/../lib.ps1"
function ReplicaSql($sql) { docker exec order-db-replica psql -U app -d orders -tAc $sql }

Step "Delay the replica by $Delay"
ReplicaSql "ALTER SYSTEM SET recovery_min_apply_delay = '$Delay'" | Out-Null
ReplicaSql "SELECT pg_reload_conf()" | Out-Null
Start-Sleep -Seconds 1
$r = New-Order 'SITE' 'lag-demo' @(@{ sku = 'CASE-IP15-BLK'; qty = 1 })
$id = $r.order.id; $lsn = $r.writeLsn
Note "order $id written on the primary at WAL position $lsn"

Step 'Read it back three ways'
Api GET "$($Urls.Order)/orders/$($id)?consistency=eventual" | Out-Null
Note "eventual (replica only)   -> HTTP $LastStatus  <- the replica has not replayed our write yet"
$x = Api GET "$($Urls.Order)/orders/$($id)?consistency=ryw&minLsn=$lsn"
Note "read-your-writes (minLsn) -> HTTP $LastStatus served by: $($x.servedBy)"
$x = Api GET "$($Urls.Order)/orders/$($id)?consistency=strong"
Note "strong (primary)          -> HTTP $LastStatus served by: $($x.servedBy)"
Show (Api GET "$($Urls.Order)/admin/replication" -Quiet).replica
Wait-Demo

Step 'After the delay'
Start-Sleep -Seconds 6
Api GET "$($Urls.Order)/orders/$($id)?consistency=eventual" | Out-Null
Note "eventual -> HTTP $LastStatus (the replica caught up: eventual consistency)"
ReplicaSql "ALTER SYSTEM RESET recovery_min_apply_delay" | Out-Null
ReplicaSql "SELECT pg_reload_conf()" | Out-Null
Note 'delay removed'
