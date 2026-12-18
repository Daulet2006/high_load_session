#Requires -Version 5.1
# MongoDB replica set: the primary is killed, the two secondaries hold an election
# (majority 2 of 3) and one becomes primary. writeConcern=majority means no
# acknowledged write is lost.
param([switch]$NoPause)
$Global:NoPause = $NoPause
. "$PSScriptRoot/../lib.ps1"
function Members { $rs = Api GET "$($Urls.Catalog)/admin/replicaset" -Quiet; Write-Host ("    term {0}: {1}" -f $rs.electionTerm, (($rs.members | ForEach-Object { "$($_.name)=$($_.state)" }) -join '  ')); return $rs }

Step 'Replica set before'
$rs = Members
$primary = ($rs.members | Where-Object state -eq 'PRIMARY').name.Split(':')[0]
Wait-Demo

Step "docker kill $primary (no clean step-down)"
docker kill $primary | Out-Null
$sw = [Diagnostics.Stopwatch]::StartNew()
do { Start-Sleep -Milliseconds 500; $rs = Api GET "$($Urls.Catalog)/admin/replicaset" -Quiet } until (($rs.members | Where-Object state -eq 'PRIMARY') -or $sw.Elapsed.TotalSeconds -gt 40)
Note ("new primary elected after {0:N1}s" -f $sw.Elapsed.TotalSeconds)
Members | Out-Null
Note 'catalog keeps working: a stock change is projected into Mongo through the new primary'
Api POST "$($Urls.Inv1)/products/JBL-FLIP-6/restock" @{ qty = 1 } -Quiet | Out-Null
Start-Sleep -Seconds 3
$c = Api GET "$($Urls.Catalog)/catalog/products/JBL-FLIP-6" -Quiet
Note "JBL-FLIP-6 in catalog: available=$($c.stock.available) version=$($c.stock.version)"
Wait-Demo

Step "Restart $primary"
docker start $primary | Out-Null
Start-Sleep -Seconds 15
Members | Out-Null
Note 'the old primary rejoins as secondary, catches up from the oplog, and (priority 2) is re-elected'
