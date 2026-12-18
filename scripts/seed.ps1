#Requires -Version 5.1
# Creates a demo catalogue (scripts/products/*.json): products in several categories, spread over both shards.
. "$PSScriptRoot/lib.ps1"
# One JSON file per product: start.sh and start.cmd read the same files.
$products = Get-ChildItem "$PSScriptRoot/products" -Filter *.json | ForEach-Object { Get-Content $_.FullName -Raw | ConvertFrom-Json }
Step 'Seeding products'
foreach ($p in $products) {
    $existing = Api GET "$($Urls.Inv1)/products/$($p.sku)" -Quiet
    if ($LastStatus -eq 200) { Note "$($p.sku) exists (shard $($existing.shard))"; continue }
    $r = Api POST "$($Urls.Inv1)/products" $p -Quiet
    Note ("{0,-16} -> shard {1}, stock {2}" -f $p.sku, $r.shard, $p.initialStock)
}
Step 'Shard distribution'
Show (Api GET "$($Urls.Inv1)/admin/shards" -Quiet).shards
