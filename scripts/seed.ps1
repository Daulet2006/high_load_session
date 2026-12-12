#Requires -Version 7
# Creates a demo catalogue: products in several categories, spread over both shards.
. "$PSScriptRoot/lib.ps1"
$products = @(
    @{ sku = 'IPHONE-15';       name = 'Apple iPhone 15 128GB';         category = 'phones';   priceKzt = 450000; initialStock = 25; attributes = @{ brand = 'Apple';   color = 'black'; memory = '128GB' } }
    @{ sku = 'IPHONE-15-PRO';   name = 'Apple iPhone 15 Pro 256GB';     category = 'phones';   priceKzt = 690000; initialStock = 10; attributes = @{ brand = 'Apple';   color = 'titanium'; memory = '256GB' } }
    @{ sku = 'GALAXY-S24';      name = 'Samsung Galaxy S24 256GB';      category = 'phones';   priceKzt = 420000; initialStock = 20; attributes = @{ brand = 'Samsung'; color = 'black'; memory = '256GB' } }
    @{ sku = 'REDMI-NOTE-13';   name = 'Xiaomi Redmi Note 13 128GB';    category = 'phones';   priceKzt = 110000; initialStock = 60; attributes = @{ brand = 'Xiaomi';  color = 'blue'; memory = '128GB' } }
    @{ sku = 'AIRPODS-PRO';     name = 'Apple AirPods Pro 2';           category = 'audio';    priceKzt = 120000; initialStock = 30; attributes = @{ brand = 'Apple';   color = 'white' } }
    @{ sku = 'JBL-FLIP-6';      name = 'JBL Flip 6 speaker';            category = 'audio';    priceKzt = 55000;  initialStock = 40; attributes = @{ brand = 'JBL';     color = 'red' } }
    @{ sku = 'SONY-WH1000XM5';  name = 'Sony WH-1000XM5 headphones';    category = 'audio';    priceKzt = 170000; initialStock = 12; attributes = @{ brand = 'Sony';    color = 'black' } }
    @{ sku = 'MACBOOK-AIR-M3';  name = 'Apple MacBook Air 13 M3';       category = 'laptops';  priceKzt = 640000; initialStock = 8;  attributes = @{ brand = 'Apple';   color = 'silver'; ram = '16GB' } }
    @{ sku = 'LENOVO-LOQ-15';   name = 'Lenovo LOQ 15 gaming laptop';   category = 'laptops';  priceKzt = 520000; initialStock = 6;  attributes = @{ brand = 'Lenovo';  color = 'grey'; ram = '16GB' } }
    @{ sku = 'PS5-SLIM';        name = 'Sony PlayStation 5 Slim';       category = 'consoles'; priceKzt = 260000; initialStock = 15; attributes = @{ brand = 'Sony';    color = 'white' } }
    @{ sku = 'SWITCH-OLED';     name = 'Nintendo Switch OLED';          category = 'consoles'; priceKzt = 175000; initialStock = 9;  attributes = @{ brand = 'Nintendo'; color = 'white' } }
    @{ sku = 'NIKE-AIR-MAX-42'; name = 'Nike Air Max 90 size 42';       category = 'shoes';    priceKzt = 65000;  initialStock = 18; attributes = @{ brand = 'Nike';    color = 'white'; size = '42' } }
    @{ sku = 'ADIDAS-SAMBA-41'; name = 'Adidas Samba OG size 41';       category = 'shoes';    priceKzt = 58000;  initialStock = 14; attributes = @{ brand = 'Adidas';  color = 'black'; size = '41' } }
    @{ sku = 'CASE-IP15-BLK';   name = 'iPhone 15 silicone case black'; category = 'accessories'; priceKzt = 9900; initialStock = 200; attributes = @{ brand = 'Apple'; color = 'black' } }
)
Step 'Seeding products'
foreach ($p in $products) {
    $existing = Api GET "$($Urls.Inv1)/products/$($p.sku)" -Quiet
    if ($LastStatus -eq 200) { Note "$($p.sku) exists (shard $($existing.shard))"; continue }
    $r = Api POST "$($Urls.Inv1)/products" $p -Quiet
    Note ("{0,-16} -> shard {1}, stock {2}" -f $p.sku, $r.shard, $p.initialStock)
}
Step 'Shard distribution'
Show (Api GET "$($Urls.Inv1)/admin/shards" -Quiet).shards
