# Shared helpers for the demo scripts (PowerShell 7+).
$ErrorActionPreference = 'Stop'
$Global:Urls = @{
    Order     = 'http://localhost:8081'
    Inv1      = 'http://localhost:8082'
    Inv2      = 'http://localhost:8083'
    Payment   = 'http://localhost:8084'
    Catalog   = 'http://localhost:8085'
    Sync      = 'http://localhost:8086'
    Market    = 'http://localhost:8087'
}
$Global:Root = Split-Path -Parent $PSScriptRoot   # lib.ps1 lives in scripts/

function Step([string]$title) {
    Write-Host ''
    Write-Host ('=' * 78) -ForegroundColor DarkCyan
    Write-Host "  $title" -ForegroundColor Cyan
    Write-Host ('=' * 78) -ForegroundColor DarkCyan
}

function Note([string]$text) { Write-Host "  > $text" -ForegroundColor DarkGray }

function Wait-Demo {
    if (-not $Global:NoPause) { Read-Host '  [Enter] to continue' | Out-Null }
}

# Api calls an endpoint and returns the parsed body; non-2xx answers are returned, not thrown.
function Api {
    param([string]$Method = 'GET', [string]$Url, $Body = $null, [hashtable]$Headers = @{}, [switch]$Quiet)
    $req = @{ Method = $Method; Uri = $Url; Headers = $Headers; SkipHttpErrorCheck = $true;
              StatusCodeVariable = 'code'; ResponseHeadersVariable = 'hdrs'; TimeoutSec = 15 }
    if ($null -ne $Body) { $req.Body = ($Body | ConvertTo-Json -Depth 10 -Compress); $req.ContentType = 'application/json' }
    try { $resp = Invoke-RestMethod @req }
    catch { Write-Host "  $Method $Url -> no answer ($($_.Exception.Message))" -ForegroundColor Red; $Global:LastStatus = 0; return $null }
    $Global:LastStatus = $code
    $Global:LastHeaders = $hdrs
    if (-not $Quiet) {
        $color = if ($code -lt 300) { 'Green' } elseif ($code -lt 500) { 'Yellow' } else { 'Red' }
        Write-Host "  $Method $Url -> $code" -ForegroundColor $color
    }
    return $resp
}

function Show {
    param([Parameter(ValueFromPipeline = $true)]$obj)
    process { $obj | ConvertTo-Json -Depth 10 | Write-Host }
}

function New-Order([string]$channel, [string]$customer, [array]$items, [string]$key = $null) {
    if (-not $key) { $key = [guid]::NewGuid().ToString() }
    return Api POST "$($Urls.Order)/orders" @{ channel = $channel; customer = $customer; items = $items } @{ 'Idempotency-Key' = $key }
}

function Get-OrderStrong([string]$id) { (Api GET "$($Urls.Order)/orders/$($id)?consistency=strong" -Quiet).order }

# Wait-OrderFinal polls until the saga reaches CONFIRMED/CANCELLED (it is asynchronous!).
function Wait-OrderFinal([string]$id, [int]$timeoutSec = 30) {
    $sw = [Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $timeoutSec) {
        $o = Get-OrderStrong $id
        if ($o.status -in 'CONFIRMED', 'CANCELLED') {
            Note ("order {0} -> {1} after {2:N1}s {3}" -f $id.Substring(0, 8), $o.status, $sw.Elapsed.TotalSeconds, $o.cancelReason)
            return $o
        }
        Start-Sleep -Milliseconds 300
    }
    Note "order $id still $($o.status) after ${timeoutSec}s"
    return $o
}

function Show-History([string]$id) {
    (Api GET "$($Urls.Order)/orders/$id/history" -Quiet).history |
        ForEach-Object { '    {0,-15} -> {1,-15} {2}' -f $_.from, $_.to, $_.cause } | Write-Host
}

function Get-Stock([string]$sku) { (Api GET "$($Urls.Inv1)/products/$sku" -Quiet).stock }

function Show-Stock([string]$sku) {
    $s = Get-Stock $sku
    Write-Host ("    {0}: available={1} reserved={2} sold={3} version={4}" -f $sku, $s.available, $s.reserved, $s.sold, $s.version)
}

function Get-Leader {
    $st = Api GET "$($Urls.Inv1)/admin/leader" -Quiet
    if (-not $st) { $st = Api GET "$($Urls.Inv2)/admin/leader" -Quiet }
    return $st.election.currentLeader
}

function Run-K6([string]$script, [string[]]$envs = @()) {
    $e = @(); foreach ($x in $envs) { $e += @('-e', $x) }
    docker run --rm -i --network omnistock_default -v "$($Root)/loadtest:/scripts" grafana/k6 run -q @e "/scripts/$script" 2>&1 |
        Where-Object { "$_" -match '=====|sales_ok|sales_rejected|orders_accepted|orders_rejected|http_req_duration' } |
        ForEach-Object { ("$_" -replace '^time=.*?msg="', '' -replace '" source=console$', '' -replace '\\n', "`n" -replace '\\"', '"') } | Write-Host
}

# Assert-Stack fails fast with a clear message when Docker or a service is down,
# instead of letting a demo print misleading results built from empty answers.
function Assert-Stack {
    docker info --format '{{.ServerVersion}}' *> $null
    if ($LASTEXITCODE -ne 0) {
        Write-Host '  Docker is not running: start Docker Desktop, then: docker compose up -d' -ForegroundColor Red
        [Environment]::Exit(2)
    }
    $down = @()
    foreach ($kv in $Global:Urls.GetEnumerator()) {
        try { $null = Invoke-WebRequest "$($kv.Value)/healthz" -TimeoutSec 3 -SkipHttpErrorCheck:$false }
        catch { $down += "$($kv.Key) ($($kv.Value))" }
    }
    if ($down.Count -gt 0) {
        Write-Host "  Not healthy: $($down -join ', ')" -ForegroundColor Red
        Write-Host '  Run: docker compose up -d ; docker compose ps' -ForegroundColor Red
        [Environment]::Exit(2)
    }
}
if (-not $Global:SkipStackCheck) { Assert-Stack }
