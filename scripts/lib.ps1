# Shared helpers for demo and chaos scripts. Dot-sourced, not run directly.
if ($PSVersionTable.PSVersion.Major -lt 6) {
    # PowerShell 5.1: native stderr and array JSON need these settings.
    $ErrorActionPreference = 'Continue'
    Remove-TypeData System.Array -ErrorAction SilentlyContinue
    Add-Type -AssemblyName System.Net.Http
} else { $ErrorActionPreference = 'Stop' }
$h = if ($env:OMNI_HOST) { $env:OMNI_HOST } else { 'localhost' }   # run.sh sets host.docker.internal
$Global:Urls = @{
    Order     = "http://${h}:8081"
    Inv1      = "http://${h}:8082"
    Inv2      = "http://${h}:8083"
    Payment   = "http://${h}:8084"
    Catalog   = "http://${h}:8085"
    Sync      = "http://${h}:8086"
    Market    = "http://${h}:8087"
}
$Global:Http = New-Object System.Net.Http.HttpClient
$Global:Http.Timeout = [TimeSpan]::FromSeconds(15)
$Global:Root = Split-Path -Parent $PSScriptRoot   # repo root
# Repo path as the Docker host sees it (differs inside run.sh).
$Global:HostRoot = if ($env:HOST_ROOT) { $env:HOST_ROOT } else { $Root }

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

# Returns the parsed body; non-2xx answers are returned, not thrown.
function Api {
    param([string]$Method = 'GET', [string]$Url, $Body = $null, [hashtable]$Headers = @{}, [switch]$Quiet)
    $msg = New-Object System.Net.Http.HttpRequestMessage ([System.Net.Http.HttpMethod]::new($Method)), $Url
    foreach ($k in $Headers.Keys) { [void]$msg.Headers.TryAddWithoutValidation($k, [string]$Headers[$k]) }
    if ($null -ne $Body) {
        $msg.Content = New-Object System.Net.Http.StringContent (($Body | ConvertTo-Json -Depth 10 -Compress), [Text.Encoding]::UTF8, 'application/json')
    }
    try {
        $resp = $Http.SendAsync($msg).GetAwaiter().GetResult()
        $text = $resp.Content.ReadAsStringAsync().GetAwaiter().GetResult()
    } catch {
        Write-Host "  $Method $Url -> no answer ($($_.Exception.Message))" -ForegroundColor Red
        $Global:LastStatus = 0; return $null
    }
    $code = [int]$resp.StatusCode
    $hdrs = @{}; foreach ($x in $resp.Headers) { $hdrs[$x.Key] = $x.Value -join ',' }
    $Global:LastStatus = $code
    $Global:LastHeaders = $hdrs
    if (-not $Quiet) {
        $color = if ($code -lt 300) { 'Green' } elseif ($code -lt 500) { 'Yellow' } else { 'Red' }
        Write-Host "  $Method $Url -> $code" -ForegroundColor $color
    }
    if (-not $text) { return $null }
    try { return ($text | ConvertFrom-Json) } catch { return $text }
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

# Polls until the saga ends (CONFIRMED or CANCELLED).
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
    docker run --rm -i --network omnistock_default -v "$($HostRoot)/scripts/loadtest:/scripts" grafana/k6 run -q @e "/scripts/$script" 2>&1 |
        Where-Object { "$_" -match '=====|sales_ok|sales_rejected|orders_accepted|orders_rejected|http_req_duration' } |
        ForEach-Object { ("$_" -replace '^time=.*?msg="', '' -replace '" source=console$', '' -replace '\\n', "`n" -replace '\\"', '"') } | Write-Host
}

# Stops early with a clear message if Docker or a service is down.
function Assert-Stack {
    docker info --format '{{.ServerVersion}}' *> $null
    if ($LASTEXITCODE -ne 0) {
        Write-Host '  Docker is not running: start Docker Desktop, then: start.cmd (Windows) or ./start.sh' -ForegroundColor Red
        [Environment]::Exit(2)
    }
    $down = @()
    foreach ($kv in $Global:Urls.GetEnumerator()) {
        $ok = $false
        try { $ok = $Http.GetAsync("$($kv.Value)/healthz").GetAwaiter().GetResult().IsSuccessStatusCode } catch {}
        if (-not $ok) { $down += "$($kv.Key) ($($kv.Value))" }
    }
    if ($down.Count -gt 0) {
        Write-Host "  Not healthy: $($down -join ', ')" -ForegroundColor Red
        Write-Host '  Run: start.cmd (Windows) or ./start.sh, then: docker compose ps' -ForegroundColor Red
        [Environment]::Exit(2)
    }
}
if (-not $Global:SkipStackCheck) { Assert-Stack }
