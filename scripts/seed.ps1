#Requires -Version 5.1
# Seeds demo products from scripts/products/*.json. Run: scripts\run.cmd seed
. "$PSScriptRoot/lib.ps1"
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
