$ErrorActionPreference = 'Stop'

$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$brokerDll = if ($env:LAB4_BROKER_DLL) { $env:LAB4_BROKER_DLL } else { Join-Path $root 'Broker\bin\Debug\net8.0\Broker.dll' }
if (-not (Test-Path $brokerDll)) {
    throw 'Build the solution first with: dotnet build MessageBroker.sln'
}

$port = Get-Random -Minimum 18000 -Maximum 48000
$baseUrl = "http://localhost:$port"
$tempDirectory = Join-Path ([IO.Path]::GetTempPath()) "lab4-restarts-$([guid]::NewGuid().ToString('N'))"
$storageDirectory = Join-Path $tempDirectory 'store'
$corruptDirectory = Join-Path $tempDirectory 'corrupt-store'
New-Item -ItemType Directory -Path $storageDirectory | Out-Null
$tokenFile = Join-Path $tempDirectory 'tokens.json'
$tokenMap = @{ teacher = 'teacher-token'; admin = 'admin-token' }
$tokenConfiguration = @(
    @{ token = 'teacher-token'; name = 'teacher'; topics = @('grades') }
    @{ token = 'admin-token'; name = 'admin'; topics = @('grades', 'news', 'offline', 'blocked') }
)
$tokenConfiguration | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath $tokenFile -Encoding utf8
$http = [System.Net.Http.HttpClient]::new()

function Assert-True([bool]$condition, [string]$message) {
    if (-not $condition) { throw "FAIL: $message" }
}

function Wait-Until([scriptblock]$condition, [string]$description, [int]$timeoutSeconds = 12) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    while ($timer.Elapsed.TotalSeconds -lt $timeoutSeconds) {
        if (& $condition) { return }
        [Threading.Thread]::Sleep(100)
    }
    throw "Timed out waiting for $description"
}

function Start-Broker([string]$storage) {
    $startInfo = [Diagnostics.ProcessStartInfo]::new()
    $startInfo.FileName = 'dotnet'
    $startInfo.UseShellExecute = $false
    $startInfo.CreateNoWindow = $true
    $startInfo.RedirectStandardInput = $true
    $startInfo.RedirectStandardOutput = $true
    $startInfo.RedirectStandardError = $true
    $startInfo.ArgumentList.Add($brokerDll)
    $startInfo.ArgumentList.Add("$baseUrl/")
    $startInfo.ArgumentList.Add($storage)
    $startInfo.ArgumentList.Add($tokenFile)

    $process = [Diagnostics.Process]::new()
    $process.StartInfo = $startInfo
    [void]$process.Start()
    $stdoutTask = $process.StandardOutput.ReadToEndAsync()
    $stderrTask = $process.StandardError.ReadToEndAsync()
    return [pscustomobject]@{ Process = $process; Stdout = $stdoutTask; Stderr = $stderrTask }
}

function Wait-ForBroker($broker) {
    Wait-Until {
        if ($broker.Process.HasExited) { return $false }
        try {
            $response = $http.GetAsync("$baseUrl/topics").GetAwaiter().GetResult()
            $ready = [int]$response.StatusCode -eq 200
            $response.Dispose()
            return $ready
        } catch { return $false }
    } 'broker startup'
}

function Stop-Broker($broker, [bool]$force = $false) {
    if (-not $broker.Process.HasExited) {
        if ($force) {
            $broker.Process.Kill()
        } else {
            $broker.Process.StandardInput.WriteLine('exit')
            $broker.Process.StandardInput.Flush()
        }
        if (-not $broker.Process.WaitForExit(10000)) { throw 'Broker did not stop in time.' }
    }
    $stdout = $broker.Stdout.GetAwaiter().GetResult()
    $stderr = $broker.Stderr.GetAwaiter().GetResult()
    $broker.Process.Dispose()
    return [pscustomobject]@{ Stdout = $stdout; Stderr = $stderr }
}

function Publish([string]$topic, [string]$sender, [string]$body) {
    $url = "$baseUrl/topics/$([uri]::EscapeDataString($topic))/messages"
    $json = ConvertTo-Json -Compress -InputObject @{ sender = $sender; body = $body }
    $content = [System.Net.Http.StringContent]::new($json, [Text.Encoding]::UTF8, 'application/json')
    $request = [System.Net.Http.HttpRequestMessage]::new([System.Net.Http.HttpMethod]::Post, $url)
    $request.Content = $content
    $request.Headers.Authorization = [System.Net.Http.Headers.AuthenticationHeaderValue]::new('Bearer', $tokenMap[$sender])
    try {
        $response = $http.SendAsync($request).GetAwaiter().GetResult()
        try {
            $responseText = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
            $message = $null
            try { $message = $responseText | ConvertFrom-Json } catch { }
            return [pscustomobject]@{ Status = [int]$response.StatusCode; Message = $message; Body = $responseText }
        } finally { $response.Dispose() }
    } finally { $request.Dispose(); $content.Dispose() }
}

function Get-Topics {
    $response = $http.GetAsync("$baseUrl/topics").GetAwaiter().GetResult()
    try {
        if ([int]$response.StatusCode -ne 200) { throw "GET /topics returned HTTP $([int]$response.StatusCode)" }
        return @($response.Content.ReadAsStringAsync().GetAwaiter().GetResult() | ConvertFrom-Json)
    } finally { $response.Dispose() }
}

function Get-TopicFile([string]$topic) {
    $sha = [Security.Cryptography.SHA256]::Create()
    try {
        $hash = [Convert]::ToHexString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($topic))).ToLowerInvariant()
    } finally { $sha.Dispose() }
    return Join-Path (Join-Path $storageDirectory 'topics') "$hash.json"
}

function Read-Messages([string]$topic) {
    return @(Get-Content -LiteralPath (Get-TopicFile $topic) -Raw | ConvertFrom-Json)
}

function Get-TopicSize([string]$topic) {
    $entry = @(Get-Topics | Where-Object topic -eq $topic | Select-Object -First 1)
    if ($entry.Count -eq 0) { return -1 }
    return [int]$entry[0].size
}

$broker = $null
$jobs = @()
try {
    $broker = Start-Broker $storageDirectory
    Wait-ForBroker $broker

    # Persist independent topic histories, including messages published offline.
    $gradesOne = Publish 'grades' 'teacher' 'grade-one'
    $gradesTwo = Publish 'grades' 'teacher' 'grade-two'
    $newsOne = Publish 'news' 'admin' 'news-one'
    $offlineOne = Publish 'offline' 'admin' 'no-subscriber'
    Assert-True ($gradesOne.Status -eq 202 -and $gradesTwo.Status -eq 202 -and $newsOne.Status -eq 202 -and $offlineOne.Status -eq 202) 'several messages are accepted without subscribers'
    Assert-True ((Read-Messages 'grades').Count -eq 2 -and (Read-Messages 'news').Count -eq 1 -and (Read-Messages 'offline').Count -eq 1) 'each topic has a separate persisted JSON history'
    $originalGrades = @(Read-Messages 'grades')
    Assert-True ($originalGrades[0].body -eq 'grade-one' -and $originalGrades[1].body -eq 'grade-two' -and $originalGrades[0].time -and $originalGrades[0].sender -eq 'teacher') 'persistent messages retain their fields and content'

    # Stop normally through the broker console command and restore the same store.
    $normalStop = Stop-Broker $broker
    $broker = Start-Broker $storageDirectory
    Wait-ForBroker $broker
    Assert-True ((Get-TopicSize 'grades') -eq 2 -and (Get-TopicSize 'news') -eq 1 -and (Get-TopicSize 'offline') -eq 1) 'topic sizes are restored after a normal restart'
    $restoredGrades = @(Read-Messages 'grades')
    Assert-True ($restoredGrades[0].body -eq $originalGrades[0].body -and $restoredGrades[0].time -eq $originalGrades[0].time) 'restored history preserves body and original timestamp'
    $gradesThree = Publish 'grades' 'teacher' 'grade-three'
    $newsTwo = Publish 'news' 'admin' 'news-two'
    Assert-True ($gradesThree.Status -eq 202 -and $gradesThree.Message.id -eq 3 -and $newsTwo.Status -eq 202 -and $newsTwo.Message.id -eq 2) 'IDs continue independently from each topic highest ID'

    # Kill the process forcibly after acknowledged messages, then restore them.
    $gradesFour = Publish 'grades' 'teacher' 'grade-four-before-force-kill'
    Assert-True ($gradesFour.Status -eq 202 -and $gradesFour.Message.id -eq 4) 'message is acknowledged before forced termination'
    $forcedStop = Stop-Broker $broker -force $true
    $broker = Start-Broker $storageDirectory
    Wait-ForBroker $broker
    Assert-True ((Get-TopicSize 'grades') -eq 4 -and (Read-Messages 'grades').Count -eq 4) 'forcibly stopped broker restores previously acknowledged messages'
    $gradesFive = Publish 'grades' 'teacher' 'grade-five'
    Assert-True ($gradesFive.Status -eq 202 -and $gradesFive.Message.id -eq 5) 'IDs continue after forced process termination'

    # Model a process interrupted while writing a temp snapshot: only the old committed file is authoritative.
    $gradesFile = Get-TopicFile 'grades'
    $committedHash = (Get-FileHash -LiteralPath $gradesFile -Algorithm SHA256).Hash
    $leftoverTemp = "$gradesFile.$([guid]::NewGuid().ToString('N')).tmp"
    [IO.File]::WriteAllText($leftoverTemp, '{"id":')
    $simulatedStop = Stop-Broker $broker
    $broker = Start-Broker $storageDirectory
    Wait-ForBroker $broker
    Assert-True (-not (Test-Path $leftoverTemp) -and (Get-FileHash -LiteralPath $gradesFile -Algorithm SHA256).Hash -eq $committedHash) 'incomplete temp file is discarded without changing committed history'
    Assert-True ((Get-TopicSize 'grades') -eq 5 -and (Read-Messages 'grades').Count -eq 5) 'restart loads committed messages and ignores incomplete temp data'

    # Two concurrent publishers commit ordered snapshots without losing IDs or messages.
    $publishUrl = "$baseUrl/topics/grades/messages"
    $jobs = @(
        (Start-Job -ArgumentList $publishUrl, 'admin', 'A', $tokenMap['admin'] -ScriptBlock {
            param($url, $sender, $prefix, $token)
            $client = [System.Net.Http.HttpClient]::new()
            $client.DefaultRequestHeaders.Authorization = [System.Net.Http.Headers.AuthenticationHeaderValue]::new('Bearer', $token)
            try {
                foreach ($number in 1..10) {
                    $body = "$prefix-$number"
                    $json = ConvertTo-Json -Compress -InputObject @{ sender = $sender; body = $body }
                    $content = [System.Net.Http.StringContent]::new($json, [Text.Encoding]::UTF8, 'application/json')
                    try {
                        $response = $client.PostAsync($url, $content).GetAwaiter().GetResult()
                        try {
                            $text = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
                            [pscustomobject]@{ Status = [int]$response.StatusCode; Message = ($text | ConvertFrom-Json) }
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
                foreach ($number in 1..10) {
                    $body = "$prefix-$number"
                    $json = ConvertTo-Json -Compress -InputObject @{ sender = $sender; body = $body }
                    $content = [System.Net.Http.StringContent]::new($json, [Text.Encoding]::UTF8, 'application/json')
                    try {
                        $response = $client.PostAsync($url, $content).GetAwaiter().GetResult()
                        try {
                            $text = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
                            [pscustomobject]@{ Status = [int]$response.StatusCode; Message = ($text | ConvertFrom-Json) }
                        } finally { $response.Dispose() }
                    } finally { $content.Dispose() }
                }
            } finally { $client.Dispose() }
        })
    )
    Wait-Job -Job $jobs -Timeout 30 | Out-Null
    Assert-True (@($jobs | Where-Object State -ne 'Completed').Count -eq 0) 'concurrent publisher requests complete'
    $concurrent = @(Receive-Job -Job $jobs)
    Remove-Job -Job $jobs -Force
    $jobs = @()
    Assert-True ($concurrent.Count -eq 20 -and @($concurrent | Where-Object Status -ne 202).Count -eq 0) 'all concurrent persisted publishes return 202'
    $concurrentIds = @($concurrent | ForEach-Object { [long]$_.Message.id } | Sort-Object)
    Assert-True (($concurrentIds -join ',') -eq ((6..25) -join ',')) 'concurrent persisted IDs are unique and contiguous'
    $allGrades = @(Read-Messages 'grades')
    Assert-True ($allGrades.Count -eq 25 -and $allGrades[-1].id -eq 25) 'all concurrently acknowledged messages exist in the JSON history'

    # A path collision makes the commit fail deterministically; it must not consume an ID or be acknowledged.
    $blockedPath = Get-TopicFile 'blocked'
    New-Item -ItemType Directory -Path $blockedPath | Out-Null
    $failedPublish = Publish 'blocked' 'admin' 'must-not-commit'
    Assert-True ($failedPublish.Status -eq 503) 'failed persistence returns a service error instead of 202'
    Assert-True ((Get-TopicSize 'blocked') -eq 0) 'failed persistence does not add the message to in-memory state'
    Remove-Item -LiteralPath $blockedPath -Force
    $retry = Publish 'blocked' 'admin' 'first-committed-message'
    Assert-True ($retry.Status -eq 202 -and $retry.Message.id -eq 1 -and (Read-Messages 'blocked').Count -eq 1) 'failed persistence does not consume an ID or create a history entry'

    $finalLogs = Stop-Broker $broker
    $broker = $null
    Assert-True ($finalLogs.Stdout.Contains('result=committed') -and $finalLogs.Stdout.Contains('result=failed IOException')) 'persistence successes and failures are logged'
    Assert-True ($finalLogs.Stdout.Contains('recovered leftover temporary file=')) 'startup logs recovery of the simulated interrupted temp write'
    Assert-True ($finalLogs.Stdout.Contains('result=restored messages=')) 'startup restoration logs topic message counts'

    # Corrupted committed data must prevent startup rather than silently becoming an empty topic.
    $corruptTopics = Join-Path $corruptDirectory 'topics'
    New-Item -ItemType Directory -Path $corruptTopics -Force | Out-Null
    $badFile = Join-Path $corruptTopics 'corrupt.json'
    [IO.File]::WriteAllText($badFile, '{not-valid-json')
    $badBroker = Start-Broker $corruptDirectory
    Assert-True ($badBroker.Process.WaitForExit(10000)) 'broker refuses to start with a corrupt committed file'
    $badLogs = Stop-Broker $badBroker
    Assert-True ([IO.File]::ReadAllText($badFile) -eq '{not-valid-json' -and $badLogs.Stderr.Contains('Could not load broker storage')) 'corrupt data remains untouched and is not overwritten'

    Write-Output 'PASS: 12 restart checks'
}
finally {
    foreach ($job in $jobs) {
        if ($job.State -eq 'Running') { Stop-Job -Job $job }
        Remove-Job -Job $job -Force -ErrorAction SilentlyContinue
    }
    if ($broker) {
        try { Stop-Broker $broker -force $true | Out-Null } catch { }
    }
    $http.Dispose()
    Remove-Item -LiteralPath $tempDirectory -Recurse -Force -ErrorAction SilentlyContinue
}