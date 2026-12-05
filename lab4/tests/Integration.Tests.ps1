$ErrorActionPreference = 'Stop'

$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$brokerDll = if ($env:LAB4_BROKER_DLL) { $env:LAB4_BROKER_DLL } else { Join-Path $root 'Broker\bin\Debug\net8.0\Broker.dll' }
$subscriberDll = if ($env:LAB4_BROKER_DLL) { Join-Path (Split-Path $brokerDll) 'Subscriber.dll' } else { Join-Path $root 'Subscriber\bin\Debug\net8.0\Subscriber.dll' }
if (-not (Test-Path $brokerDll) -or -not (Test-Path $subscriberDll)) {
    throw 'Build the solution first with: dotnet build MessageBroker.sln'
}

$port = Get-Random -Minimum 18000 -Maximum 48000
$baseUrl = "http://localhost:$port"
$listenerPrefix = "$baseUrl/"
$tempDirectory = Join-Path ([IO.Path]::GetTempPath()) "lab4-broker-$([guid]::NewGuid().ToString('N'))"
New-Item -ItemType Directory -Path $tempDirectory | Out-Null
$tokenFile = Join-Path $tempDirectory 'tokens.json'
$tokenMap = @{ teacher = 'teacher-token'; admin = 'admin-token' }
$tokenConfiguration = @(
    @{ token = 'teacher-token'; name = 'teacher'; topics = @('grades') }
    @{ token = 'admin-token'; name = 'admin'; topics = @('grades', 'math', 'idle', 'disconnect') }
)
$tokenConfiguration | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath $tokenFile -Encoding utf8
$brokerOutput = Join-Path $tempDirectory 'broker.log'
$brokerErrors = Join-Path $tempDirectory 'broker-errors.log'
$http = [System.Net.Http.HttpClient]::new()
$subscriberProcesses = [System.Collections.Generic.List[System.Diagnostics.Process]]::new()
$jobs = @()

function Assert-True([bool]$condition, [string]$message) {
    if (-not $condition) { throw "FAIL: $message" }
}

function Wait-For([scriptblock]$condition, [string]$description, [int]$timeoutSeconds = 12) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    while ($timer.Elapsed.TotalSeconds -lt $timeoutSeconds) {
        if (& $condition) { return }
        [Threading.Thread]::Sleep(100)
    }
    throw "Timed out waiting for $description"
}

function Get-LogText {
    if (Test-Path $brokerOutput) {
        try { return Get-Content -LiteralPath $brokerOutput -Raw -ErrorAction SilentlyContinue } catch { }
    }
    return ''
}

function Wait-ForStreamCount([string]$topic, [int]$count) {
    Wait-For { @((Get-LogText) -split "`r?`n" | Where-Object { $_ -match "request .*topic=$([regex]::Escape($topic)) .*result=200 stream open" }).Count -ge $count } "${count} subscriber(s) on topic '$topic'"
}

function Wait-ForOutputCount([string]$path, [string]$topic, [int]$count) {
    Wait-For {
        if (-not (Test-Path $path)) { return $false }
        try {
            $lines = @(Get-Content -LiteralPath $path -ErrorAction SilentlyContinue | Where-Object { $_.StartsWith("[$topic] ") })
            return $lines.Count -ge $count
        } catch { return $false }
    } "$count message(s) in subscriber output for '$topic'"
    return @(Get-Content -LiteralPath $path | Where-Object { $_.StartsWith("[$topic] ") })
}

function Start-Subscriber([string]$topic, [string]$name) {
    $stdout = Join-Path $tempDirectory "$name.out"
    $stderr = Join-Path $tempDirectory "$name.err"
    $process = Start-Process -FilePath dotnet -ArgumentList @($subscriberDll, $baseUrl, $topic) -PassThru -RedirectStandardOutput $stdout -RedirectStandardError $stderr -WindowStyle Hidden
    $subscriberProcesses.Add($process)
    return [pscustomobject]@{ Process = $process; Output = $stdout; Error = $stderr }
}

function Publish([string]$topic, [string]$sender, [string]$body) {
    $url = "$baseUrl/topics/$([uri]::EscapeDataString($topic))/messages"
    $json = ConvertTo-Json -Compress -InputObject @{ sender = $sender; body = $body }
    $content = [System.Net.Http.StringContent]::new($json, [Text.Encoding]::UTF8, 'application/json')
    $request = [System.Net.Http.HttpRequestMessage]::new([System.Net.Http.HttpMethod]::Post, $url)
    $request.Content = $content
    $request.Headers.Authorization = [System.Net.Http.Headers.AuthenticationHeaderValue]::new('Bearer', $tokenMap[$sender])
    $timer = [Diagnostics.Stopwatch]::StartNew()
    try {
        $response = $http.SendAsync($request).GetAwaiter().GetResult()
        try {
            $responseText = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
            return [pscustomobject]@{
                Status = [int]$response.StatusCode
                Message = ($responseText | ConvertFrom-Json)
                ResponseBody = $responseText
                ElapsedMilliseconds = $timer.ElapsedMilliseconds
            }
        } finally { $response.Dispose() }
    } finally { $request.Dispose(); $content.Dispose() }
}

try {
    $brokerProcess = Start-Process -FilePath dotnet -ArgumentList @($brokerDll, $listenerPrefix, $tempDirectory, $tokenFile) -PassThru -RedirectStandardOutput $brokerOutput -RedirectStandardError $brokerErrors -WindowStyle Hidden
    Wait-For {
        try {
            $response = $http.GetAsync("$baseUrl/topics").GetAwaiter().GetResult()
            $ready = [int]$response.StatusCode -eq 200
            $response.Dispose()
            return $ready
        } catch { return $false }
    } 'broker startup'

    # One publisher and one subscriber on the same topic.
    $gradesA = Start-Subscriber 'grades' 'grades-a'
    Wait-ForStreamCount 'grades' 1
    $seed = Publish 'grades' 'teacher' 'seed-message'
    Assert-True ($seed.Status -eq 202 -and $seed.Message.id -eq 1) 'single publish returns 202 and ID 1'
    $seedDocument = [System.Text.Json.JsonDocument]::Parse($seed.ResponseBody)
    $seedFields = @($seedDocument.RootElement.EnumerateObject() | ForEach-Object { $_.Name } | Sort-Object) -join ','
    Assert-True ($seedFields -eq 'body,id,sender,time,topic') 'publication response contains the exact lowercase message fields'
    $seedTime = [DateTimeOffset]::Parse($seedDocument.RootElement.GetProperty('time').GetString())
    $seedDocument.Dispose()
    Assert-True ($seedTime.Offset -eq [TimeSpan]::Zero) 'publication timestamp is UTC'
    Assert-True ($seed.ElapsedMilliseconds -lt 2000) 'publish response is returned promptly'
    $gradesALines = @(Wait-ForOutputCount $gradesA.Output 'grades' 1)
    Assert-True ($gradesALines[0] -eq '[grades] teacher: seed-message') "subscriber prints the documented message format (got '$($gradesALines[0])')"

    # Two independent publishers issue requests concurrently to the same topic.
    $gradesB = Start-Subscriber 'grades' 'grades-b'
    Wait-ForStreamCount 'grades' 2
    $publishUrl = "$baseUrl/topics/grades/messages"
    $jobs = @(
        (Start-Job -ArgumentList $publishUrl, 'admin', 'A', $tokenMap['admin'] -ScriptBlock {
            param($url, $sender, $prefix, $token)
            $client = [System.Net.Http.HttpClient]::new()
            $client.DefaultRequestHeaders.Authorization = [System.Net.Http.Headers.AuthenticationHeaderValue]::new('Bearer', $token)
            try {
                foreach ($number in 1..20) {
                    $body = "$prefix-$number"
                    $json = ConvertTo-Json -Compress -InputObject @{ sender = $sender; body = $body }
                    $content = [System.Net.Http.StringContent]::new($json, [Text.Encoding]::UTF8, 'application/json')
                    try {
                        $response = $client.PostAsync($url, $content).GetAwaiter().GetResult()
                        try {
                            $responseText = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
                            [pscustomobject]@{ Status = [int]$response.StatusCode; Message = ($responseText | ConvertFrom-Json) }
                        } finally { $response.Dispose() }
                    } finally { $content.Dispose() }
                }
            } finally { $client.Dispose() }
        }),
        (Start-Job -ArgumentList $publishUrl, 'admin', 'B', $tokenMap['admin'] -ScriptBlock {
            param($url, $sender, $prefix, $token)
            $client = [System.Net.Http.HttpClient]::new()
            $client.DefaultRequestHeaders.Authorization = [System.Net.Http.Headers.AuthenticationHeaderValue]::new('Bearer', $token)
            try {
                foreach ($number in 1..20) {
                    $body = "$prefix-$number"
                    $json = ConvertTo-Json -Compress -InputObject @{ sender = $sender; body = $body }
                    $content = [System.Net.Http.StringContent]::new($json, [Text.Encoding]::UTF8, 'application/json')
                    try {
                        $response = $client.PostAsync($url, $content).GetAwaiter().GetResult()
                        try {
                            $responseText = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
                            [pscustomobject]@{ Status = [int]$response.StatusCode; Message = ($responseText | ConvertFrom-Json) }
                        } finally { $response.Dispose() }
                    } finally { $content.Dispose() }
                }
            } finally { $client.Dispose() }
        })
    )
    Wait-Job -Job $jobs -Timeout 30 | Out-Null
    Assert-True (@($jobs | Where-Object State -ne 'Completed').Count -eq 0) 'both concurrent publisher jobs complete'
    $concurrent = @(Receive-Job -Job $jobs)
    Remove-Job -Job $jobs -Force
    $jobs = @()
    Assert-True ($concurrent.Count -eq 40 -and @($concurrent | Where-Object Status -ne 202).Count -eq 0) 'all concurrent publishes are accepted'
    $concurrent = @($concurrent | Sort-Object { [long]$_.Message.id })
    $concurrentIds = @($concurrent | ForEach-Object { [long]$_.Message.id })
    Assert-True (($concurrentIds -join ',') -eq ((2..41) -join ',')) 'concurrent messages have unique contiguous IDs'

    $gradesALines = Wait-ForOutputCount $gradesA.Output 'grades' 41
    $gradesBLines = Wait-ForOutputCount $gradesB.Output 'grades' 40
    $expectedConcurrent = @($concurrent | ForEach-Object { "[grades] $($_.Message.sender): $($_.Message.body)" })
    Assert-True (($gradesALines | Select-Object -Skip 1) -join "`n" -eq ($expectedConcurrent -join "`n")) 'first subscriber receives concurrent messages in ID order'
    Assert-True (($gradesBLines -join "`n") -eq ($expectedConcurrent -join "`n")) 'second subscriber receives the same messages in the same order'

    # Topic IDs are independent, and subscribers only receive their own topic.
    $mathSubscriber = Start-Subscriber 'math' 'math-a'
    Wait-ForStreamCount 'math' 1
    $math = Publish 'math' 'admin' 'math-only'
    Assert-True ($math.Status -eq 202 -and $math.Message.id -eq 1) 'a different topic starts its IDs at 1'
    $mathLines = @(Wait-ForOutputCount $mathSubscriber.Output 'math' 1)
    Assert-True ($mathLines[0] -eq '[math] admin: math-only') 'math subscriber receives its topic message'
    $gradeExtra = Publish 'grades' 'teacher' 'grades-only'
    Assert-True ($gradeExtra.Status -eq 202) 'grades publication remains available'
    Wait-ForOutputCount $gradesA.Output 'grades' 42 | Out-Null
    $mathLines = @(Get-Content -LiteralPath $mathSubscriber.Output | Where-Object { $_.StartsWith('[math] ') })
    Assert-True ($mathLines.Count -eq 1) 'math subscriber does not receive grades messages'

    # Publishing without subscribers still accepts and stores the message.
    $idle = Publish 'idle' 'admin' 'nobody-listening'
    Assert-True ($idle.Status -eq 202 -and $idle.Message.id -eq 1 -and $idle.ElapsedMilliseconds -lt 2000) 'publishing with no subscribers is accepted promptly'

    # Disconnect one subscriber while its peer remains connected.
    $disconnectA = Start-Subscriber 'disconnect' 'disconnect-a'
    $disconnectB = Start-Subscriber 'disconnect' 'disconnect-b'
    Wait-ForStreamCount 'disconnect' 2
    $firstDisconnect = Publish 'disconnect' 'admin' 'before-close'
    Assert-True ($firstDisconnect.Status -eq 202) 'disconnect test initial publish succeeds'
    Wait-ForOutputCount $disconnectA.Output 'disconnect' 1 | Out-Null
    Wait-ForOutputCount $disconnectB.Output 'disconnect' 1 | Out-Null
    Stop-Process -Id $disconnectA.Process.Id -Force
    $disconnectA.Process.WaitForExit()
    foreach ($number in 2..3) {
        $result = Publish 'disconnect' 'admin' "after-close-$number"
        Assert-True ($result.Status -eq 202) "publish $number succeeds after one subscriber disconnects"
    }
    $disconnectBLines = Wait-ForOutputCount $disconnectB.Output 'disconnect' 3
    Assert-True (($disconnectBLines -join "`n") -eq "[disconnect] admin: before-close`n[disconnect] admin: after-close-2`n[disconnect] admin: after-close-3") 'connected subscriber continues receiving in order'
    Wait-For { (Get-LogText) -match 'delivery client=.*topic=disconnect .*result=failed' } 'failed delivery log for disconnected subscriber'

    # Topic sizes and malformed requests.
    $topicsResponse = $http.GetAsync("$baseUrl/topics").GetAwaiter().GetResult()
    Assert-True ([int]$topicsResponse.StatusCode -eq 200) 'GET /topics returns 200'
    $topicsText = $topicsResponse.Content.ReadAsStringAsync().GetAwaiter().GetResult()
    $topicsResponse.Dispose()
    $topics = $topicsText | ConvertFrom-Json
    $sizes = @{}
    foreach ($entry in $topics) { $sizes[$entry.topic] = [int]$entry.size }
    Assert-True ($sizes.grades -eq 42 -and $sizes.math -eq 1 -and $sizes.idle -eq 1 -and $sizes.disconnect -eq 3) 'GET /topics reports accepted message counts'

    $invalidContent = [System.Net.Http.StringContent]::new('{broken', [Text.Encoding]::UTF8, 'application/json')
    try {
        $invalidRequest = [System.Net.Http.HttpRequestMessage]::new([System.Net.Http.HttpMethod]::Post, "$baseUrl/topics/grades/messages")
        $invalidRequest.Content = $invalidContent
        $invalidRequest.Headers.Authorization = [System.Net.Http.Headers.AuthenticationHeaderValue]::new('Bearer', $tokenMap['teacher'])
        $invalidResponse = $http.SendAsync($invalidRequest).GetAwaiter().GetResult()
        Assert-True ([int]$invalidResponse.StatusCode -eq 400) 'malformed JSON returns 400'
        $invalidResponse.Dispose()
        $invalidRequest.Dispose()
    } finally { $invalidContent.Dispose() }
    $missingResponse = $http.GetAsync("$baseUrl/not-an-endpoint").GetAwaiter().GetResult()
    Assert-True ([int]$missingResponse.StatusCode -eq 404) 'unknown endpoint returns 404'
    $missingResponse.Dispose()
    $healthResponse = $http.GetAsync("$baseUrl/topics").GetAwaiter().GetResult()
    Assert-True ([int]$healthResponse.StatusCode -eq 200) 'broker remains available after invalid requests'
    $healthResponse.Dispose()

    $logText = Get-LogText
    $requestLogCount = @($logText -split "`r?`n" | Where-Object { $_ -match ' request client=' }).Count
    $deliveryLogCount = @($logText -split "`r?`n" | Where-Object { $_ -match ' delivery client=' }).Count
    Assert-True ($requestLogCount -ge 56) 'every test HTTP request has a request log entry'
    Assert-True ($deliveryLogCount -ge 85) 'successful deliveries are logged'
    Assert-True ($logText.Contains('result=400 malformed JSON') -and $logText.Contains('result=202 accepted')) 'invalid and successful publication results are logged'

    Write-Output 'PASS: 12 integration checks'
}
finally {
    foreach ($job in $jobs) {
        if ($job.State -eq 'Running') { Stop-Job -Job $job }
        Remove-Job -Job $job -Force -ErrorAction SilentlyContinue
    }
    foreach ($process in $subscriberProcesses) {
        if (-not $process.HasExited) { Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue }
    }
    if ($brokerProcess -and -not $brokerProcess.HasExited) {
        Stop-Process -Id $brokerProcess.Id -Force -ErrorAction SilentlyContinue
    }
    $http.Dispose()
    Remove-Item -LiteralPath $tempDirectory -Recurse -Force -ErrorAction SilentlyContinue
}