#Requires -Version 5.1
# Consensus + leader election (etcd/Raft) + fencing tokens.
#  Part A: the leader crashes -> its lease expires (5s) -> the other instance takes over.
#  Part B: the leader FREEZES (GC pause / VM stall) -> loses leadership without knowing it ->
#          wakes up and writes with its old token -> the database rejects it (fencing).
param([switch]$NoPause)
$Global:NoPause = $NoPause
. "$PSScriptRoot/../lib.ps1"
function Status($url) { (Api GET "$url/admin/leader" -Quiet) }

Step 'A. Crash of the leader'
$leader = Get-Leader
$other = if ($leader -eq 'inventory-1') { 'inventory-2' } else { 'inventory-1' }
$otherUrl = if ($other -eq 'inventory-1') { $Urls.Inv1 } else { $Urls.Inv2 }
Note "leader = $leader, follower = $other"
docker kill $leader | Out-Null
$sw = [Diagnostics.Stopwatch]::StartNew()
do { Start-Sleep -Milliseconds 250; $s = Status $otherUrl } until ($s.election.isLeader -or $sw.Elapsed.TotalSeconds -gt 20)
Note ("{0} became leader after {1:N1}s with fencing token {2}" -f $other, $sw.Elapsed.TotalSeconds, $s.election.fencingToken)
Note 'orders still work (order-service fails over to the other gRPC endpoint, Kafka rebalances partitions):'
$o = New-Order 'POS' 'failover' @(@{ sku = 'CASE-IP15-BLK'; qty = 1 })
Wait-OrderFinal $o.order.id 40 | Out-Null
docker start $leader | Out-Null
Note "$leader restarted: it is now a follower (campaigns and waits)"
Start-Sleep -Seconds 8
Wait-Demo

Step 'B. Zombie leader and fencing token'
$leader = Get-Leader
$leaderUrl = if ($leader -eq 'inventory-1') { $Urls.Inv1 } else { $Urls.Inv2 }
Note "leader = $leader; it will freeze for 12s without renewing its lease"
Api POST "$leaderUrl/admin/expirer/stall?seconds=12" | Out-Null
Start-Sleep -Seconds 8
$z = Status $leaderUrl
Note ("during the pause: {0} still thinks isLeader={1} (token {2}), etcd says leader = {3}" -f $leader, $z.election.isLeader, $z.election.fencingToken, $z.election.currentLeader)
Note ("fence table: " + (($z.fence | ForEach-Object { "shard$($_.shard)=token $($_.token) by $($_.holder)" }) -join ', '))
Start-Sleep -Seconds 7
docker logs $leader --since 20s 2>&1 | Select-String 'PAUSE|FENCED|LEADER' | ForEach-Object { '    ' + ($_ -replace '^\{"time":"[^"]+",', '{') }
