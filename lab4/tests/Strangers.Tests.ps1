$ErrorActionPreference = 'Stop'

$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$brokerOutput = Join-Path $root 'Broker\bin\Debug\net8.0'
$publisherOutput = Join-Path $root 'Publisher\bin\Debug\net8.0'
$subscriberOutput = Join-Path $root 'Subscriber\bin\Debug\net8.0'
$standardBrokerDll = Join-Path $brokerOutput 'Broker.dll'
$brokerDll = if ($env:LAB4_BROKER_DLL -and (Test-Path -LiteralPath $env:LAB4_BROKER_DLL)) {
    $env:LAB4_BROKER_DLL
} else {
    $standardBrokerDll
}
$publisherDll = Join-Path $publisherOutput 'Publisher.dll'
$subscriberDll = Join-Path $subscriberOutput 'Subscriber.dll'
$missingBinaries = @($brokerDll, $publisherDll, $subscriberDll | Where-Object { -not (Test-Path -LiteralPath $_) })
if ($missingBinaries.Count -gt 0) {
    throw "Build the solution first with: dotnet build MessageBroker.sln. Missing: $($missingBinaries -join ', ')"
}

$port = Get-Random -Minimum 18000 -Maximum 48000
$baseUrl = "http://localhost:$port"
$tempDirectory = Join-Path ([IO.Path]::GetTempPath()) "lab4-strangers-$([guid]::NewGuid().ToString('N'))"
$storageDirectory = Join-Path $tempDirectory 'store'
$tokenFile = Join-Path $tempDirectory 'tokens.json'
New-Item -ItemType Directory -Path $storageDirectory -Force | Out-Null
@'
[
  { "token": "teacher-token", "name": "teacher", "topics": ["grades"] },
  { "token": "ana-token", "name": "Ana", "topics": ["news"] },
  { "token": "admin-token", "name": "admin", "topics": ["grades", "news"] }
]
'@ | Set-Content -LiteralPath $tokenFile -Encoding utf8
$http = [System.Net.Http.HttpClient]::new()
$http.Timeout = [TimeSpan]::FromSeconds(10)
$checks = 0
$broker = $null
$allLogs = [System.Collections.Generic.List[string]]::new()

function Assert-True([bool]$condition, [string]$message) {
    if (-not $condition) { throw "FAIL: $message" }
    $script:checks++
}

function Start-Broker([string]$tokensPath, [string]$storagePath) {
    $startInfo = [Diagnostics.ProcessStartInfo]::new()
    $startInfo.FileName = 'dotnet'
    $startInfo.UseShellExecute = $false
    $startInfo.CreateNoWindow = $true
    $startInfo.RedirectStandardInput = $true
    $startInfo.RedirectStandardOutput = $true
    $startInfo.RedirectStandardError = $true
    $startInfo.ArgumentList.Add($brokerDll)
    $startInfo.ArgumentList.Add("$baseUrl/")
    $startInfo.ArgumentList.Add($storagePath)
    $startInfo.ArgumentList.Add($tokensPath)
    $process = [Diagnostics.Process]::new()
    $process.StartInfo = $startInfo
    [void]$process.Start()
    return [pscustomobject]@{
        Process = $process
        Stdout = $process.StandardOutput.ReadToEndAsync()
        Stderr = $process.StandardError.ReadToEndAsync()
    }
}

function Wait-ForBroker($instance) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    while ($timer.Elapsed.TotalSeconds -lt 12) {
        if ($instance.Process.HasExited) { throw 'Broker exited before becoming ready.' }
        try {
            $response = $http.GetAsync("$baseUrl/topics").GetAwaiter().GetResult()
            $ready = [int]$response.StatusCode -eq 200
            $response.Dispose()
            if ($ready) { return }
        } catch { }
        [Threading.Thread]::Sleep(100)
    }
    throw 'Timed out waiting for broker startup.'
}

function Stop-Broker($instance) {
    if (-not $instance.Process.HasExited) {
        $instance.Process.StandardInput.WriteLine('exit')
        $instance.Process.StandardInput.Flush()
        if (-not $instance.Process.WaitForExit(10000)) { throw 'Broker did not stop in time.' }
    }
    $stdout = $instance.Stdout.GetAwaiter().GetResult()
    $stderr = $instance.Stderr.GetAwaiter().GetResult()
    $instance.Process.Dispose()
    $script:allLogs.Add($stdout + $stderr)
}

function Assert-StartupRejected([string]$tokensPath, [string]$storagePath, [string]$message) {
    $instance = Start-Broker $tokensPath $storagePath
    $exited = $instance.Process.WaitForExit(10000)
    if (-not $exited) {
        $instance.Process.Kill()
        $instance.Process.WaitForExit()
    }
    Assert-True $exited $message
    $stdout = $instance.Stdout.GetAwaiter().GetResult()
    $stderr = $instance.Stderr.GetAwaiter().GetResult()
    $script:allLogs.Add($stdout + $stderr)
    $instance.Process.Dispose()
}

function Publish([string]$topic, [string]$sender, [string]$body, [string]$authorization = $null) {
    $url = "$baseUrl/topics/$([uri]::EscapeDataString($topic))/messages"
    $json = ConvertTo-Json -Compress -InputObject @{ sender = $sender; body = $body }
    $request = [System.Net.Http.HttpRequestMessage]::new([System.Net.Http.HttpMethod]::Post, $url)
    $request.Content = [System.Net.Http.StringContent]::new($json, [Text.Encoding]::UTF8, 'application/json')
    if ($null -ne $authorization) {
        $request.Headers.TryAddWithoutValidation('Authorization', $authorization) | Out-Null
    }
    try {
        $response = $http.SendAsync($request).GetAwaiter().GetResult()
        try {
            $text = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
            $message = $null
            try { $message = $text | ConvertFrom-Json } catch { }
            $challenge = @($response.Headers.WwwAuthenticate | ForEach-Object { $_.ToString() })
            return [pscustomobject]@{
                Status = [int]$response.StatusCode
                Message = $message
                Body = $text
                Challenge = $challenge
            }
        } finally { $response.Dispose() }
    } finally { $request.Dispose() }
}

function Run-Publisher([string]$topic, [string]$name, [string]$token, [string[]]$bodies) {
    $startInfo = [Diagnostics.ProcessStartInfo]::new()
    $startInfo.FileName = 'dotnet'
    $startInfo.UseShellExecute = $false
    $startInfo.CreateNoWindow = $true
    $startInfo.RedirectStandardInput = $true
    $startInfo.RedirectStandardOutput = $true
    $startInfo.RedirectStandardError = $true
    foreach ($argument in @($publisherDll, $baseUrl, $topic, $name, $token)) {
        $startInfo.ArgumentList.Add($argument)
    }
    $process = [Diagnostics.Process]::new()
    $process.StartInfo = $startInfo
    [void]$process.Start()
    $stdoutTask = $process.StandardOutput.ReadToEndAsync()
    $stderrTask = $process.StandardError.ReadToEndAsync()
    foreach ($body in $bodies) { $process.StandardInput.WriteLine($body) }
    $process.StandardInput.Close()
    if (-not $process.WaitForExit(10000)) {
        $process.Kill()
        $process.WaitForExit()
        throw 'Publisher process did not exit after input closed.'
    }
    $output = $stdoutTask.GetAwaiter().GetResult() + $stderrTask.GetAwaiter().GetResult()
    $process.Dispose()
    return $output
}

function Get-Topics {
    $response = $http.GetAsync("$baseUrl/topics").GetAwaiter().GetResult()
    try {
        return @($response.Content.ReadAsStringAsync().GetAwaiter().GetResult() | ConvertFrom-Json)
    } finally { $response.Dispose() }
}

function Get-StorageSnapshot {
    $files = @(Get-ChildItem -LiteralPath $storageDirectory -Filter '*.json' -File -Recurse -ErrorAction SilentlyContinue)
    return @($files | Sort-Object FullName | ForEach-Object { "$($_.FullName)|$((Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256).Hash)" }) -join "`n"
}

try {
    $broker = Start-Broker $tokenFile $storageDirectory
    Wait-ForBroker $broker

    $first = Publish 'grades' 'teacher' 'accepted-one' 'Bearer teacher-token'
    Assert-True ($first.Status -eq 202 -and $first.Message.id -eq 1) 'authorized publication returns 202 and first ID'
    $initialSnapshot = Get-StorageSnapshot

    $missing = Publish 'grades' 'teacher' 'missing-header'
    Assert-True ($missing.Status -eq 401 -and $missing.Challenge -contains 'Bearer') 'missing credentials return 401 with Bearer challenge'
    $unknown = Publish 'grades' 'teacher' 'unknown-token' 'Bearer unknown-token'
    Assert-True ($unknown.Status -eq 401 -and $unknown.Challenge -contains 'Bearer') 'unknown token returns 401 with Bearer challenge'
    $malformed = Publish 'grades' 'teacher' 'malformed-header' 'Basic teacher-token'
    Assert-True ($malformed.Status -eq 401 -and $malformed.Challenge -contains 'Bearer') 'malformed Bearer header returns 401 with Bearer challenge'

    $forbidden = Publish 'news' 'teacher' 'forbidden-topic' 'Bearer teacher-token'
    Assert-True ($forbidden.Status -eq 403) 'valid token on a forbidden topic returns 403'
    Assert-True ((Get-StorageSnapshot) -eq $initialSnapshot -and @(Get-Topics | Where-Object topic -eq 'news').Count -eq 0) '401 and forbidden publication do not change storage or create topics'
    $anaNews = Publish 'news' 'Ana' 'ana-authorized' 'Bearer ana-token'
    $adminGrades = Publish 'grades' 'admin' 'admin-grades' 'Bearer admin-token'
    $adminNews = Publish 'news' 'admin' 'admin-news' 'Bearer admin-token'
    Assert-True ($anaNews.Status -eq 202 -and $adminGrades.Status -eq 202 -and $adminNews.Status -eq 202) 'Ana and multi-topic admin credentials publish to authorized topics'
    Assert-True ($adminGrades.Message.id -eq 2) 'rejected requests do not consume the next grades message ID'

    $baselineSnapshot = Get-StorageSnapshot
    $impersonation = Publish 'grades' 'admin' 'sender-spoof' 'Bearer teacher-token'
    Assert-True ($impersonation.Status -eq 403) 'authenticated publisher cannot impersonate another sender'
    $forbiddenUnknownTopic = Publish 'private-topic' 'admin' 'must-not-create' 'Bearer admin-token'
    Assert-True ($forbiddenUnknownTopic.Status -eq 403) 'forbidden request to an unknown topic is rejected'
    Assert-True ((Get-StorageSnapshot) -eq $baselineSnapshot) 'all rejected requests leave persistent JSON files byte-for-byte unchanged'
    $topicNames = @(Get-Topics | ForEach-Object { $_.topic })
    Assert-True ($topicNames -notcontains 'private-topic') 'rejected publication does not create an unauthorized topic'

    $topicsResponse = $http.GetAsync("$baseUrl/topics").GetAwaiter().GetResult()
    Assert-True ([int]$topicsResponse.StatusCode -eq 200) 'GET /topics remains public'
    $topicsResponse.Dispose()

    $subscriberOutput = Join-Path $tempDirectory 'subscriber.out'
    $subscriberError = Join-Path $tempDirectory 'subscriber.err'
    $subscriber = Start-Process -FilePath dotnet -ArgumentList @($subscriberDll, $baseUrl, 'grades') -PassThru -RedirectStandardOutput $subscriberOutput -RedirectStandardError $subscriberError -WindowStyle Hidden
    $rejectedForSubscriber = Publish 'grades' 'Ana' 'never-deliver' 'Bearer ana-token'
    $acceptedForSubscriber = $null
    $subscriberLines = @()
    foreach ($number in 1..3) {
        $acceptedForSubscriber = Publish 'grades' 'teacher' "deliver-this-$number" 'Bearer teacher-token'
        if ($acceptedForSubscriber.Status -ne 202) { break }
        $timer = [Diagnostics.Stopwatch]::StartNew()
        while ($timer.Elapsed.TotalSeconds -lt 2) {
            if (Test-Path $subscriberOutput) {
                $subscriberLines = @(Get-Content -LiteralPath $subscriberOutput -ErrorAction SilentlyContinue)
                if ($subscriberLines.Count -gt 0) { break }
            }
            [Threading.Thread]::Sleep(100)
        }
        if ($subscriberLines.Count -gt 0) { break }
    }
    $subscriberBodies = @($subscriberLines | ForEach-Object { ($_ -split ': ', 2)[-1] })
    Assert-True ($rejectedForSubscriber.Status -eq 403 -and $acceptedForSubscriber.Status -eq 202 -and $subscriberLines.Count -gt 0 -and @($subscriberBodies | Where-Object { $_ -notlike 'deliver-this-*' }).Count -eq 0) 'public subscriber receives accepted publications and never rejected content'
    if (-not $subscriber.HasExited) { Stop-Process -Id $subscriber.Id -Force }
    $expectedNextId = [long]$acceptedForSubscriber.Message.id + 1

    Stop-Broker $broker
    $broker = $null
    $broker = Start-Broker $tokenFile $storageDirectory
    Wait-ForBroker $broker
    $afterRestart = Publish 'grades' 'teacher' 'after-restart' 'Bearer teacher-token'
    $afterRestartForbidden = Publish 'news' 'teacher' 'still-forbidden' 'Bearer teacher-token'
    Assert-True ($afterRestart.Status -eq 202 -and $afterRestart.Message.id -eq $expectedNextId -and $afterRestartForbidden.Status -eq 403) 'authentication and authorization remain effective after restart'

    $publisherAcceptedOutput = Run-Publisher 'grades' 'teacher' 'teacher-token' @('publisher-cli-accepted')
    $publisherRejectedOutput = Run-Publisher 'news' 'teacher' 'teacher-token' @('publisher-cli-rejected-one', 'publisher-cli-rejected-two')
    Assert-True ($publisherAcceptedOutput -match 'HTTP 202 Accepted.*result=published' -and @([regex]::Matches($publisherRejectedOutput, 'HTTP 403 Forbidden.*result=rejected: publication forbidden \(403 Forbidden\)')).Count -eq 2 -and ($publisherAcceptedOutput + $publisherRejectedOutput) -notmatch 'teacher-token') 'Publisher reports accepted/rejected results, continues after rejection, and never prints tokens'
    Stop-Broker $broker
    $broker = $null

    Assert-StartupRejected (Join-Path $tempDirectory 'absent-tokens.json') (Join-Path $tempDirectory 'missing-store') 'missing token configuration prevents broker startup'

    $malformedConfigPath = Join-Path $tempDirectory 'malformed-tokens.json'
    '{broken' | Set-Content -LiteralPath $malformedConfigPath -Encoding utf8
    Assert-StartupRejected $malformedConfigPath (Join-Path $tempDirectory 'malformed-store') 'malformed JSON token configuration prevents broker startup'

    $invalidEntryPath = Join-Path $tempDirectory 'invalid-entry-tokens.json'
    '[{"token":"=","name":"one","topics":["grades"]}]' | Set-Content -LiteralPath $invalidEntryPath -Encoding utf8
    Assert-StartupRejected $invalidEntryPath (Join-Path $tempDirectory 'invalid-entry-store') 'invalid publisher entry prevents broker startup'

    $invalidConfigPath = Join-Path $tempDirectory 'invalid-tokens.json'
    '[{"token":"duplicate","name":"one","topics":["grades"]},{"token":"duplicate","name":"two","topics":["news"]}]' | Set-Content -LiteralPath $invalidConfigPath -Encoding utf8
    Assert-StartupRejected $invalidConfigPath (Join-Path $tempDirectory 'duplicate-store') 'duplicate token configuration prevents broker startup'

    $combinedLogs = $allLogs -join "`n"
    Assert-True ($combinedLogs -notmatch 'teacher-token|ana-token|admin-token|unknown-token') 'raw authentication tokens never appear in broker logs'
    Assert-True ($combinedLogs -match 'authentication client=.*topic=grades .*result=rejected invalid credentials' -and $combinedLogs -match 'authorization client=.*topic=news .*result=rejected forbidden topic' -and $combinedLogs -match 'sender impersonation') 'authentication, topic rejection, and impersonation attempts are logged'

    Write-Output "PASS: $checks strangers checks"
}
finally {
    if ($subscriber -and -not $subscriber.HasExited) {
        Stop-Process -Id $subscriber.Id -Force -ErrorAction SilentlyContinue
    }
    if ($broker) {
        try { Stop-Broker $broker } catch { }
    }
    $http.Dispose()
    Remove-Item -LiteralPath $tempDirectory -Recurse -Force -ErrorAction SilentlyContinue
}
