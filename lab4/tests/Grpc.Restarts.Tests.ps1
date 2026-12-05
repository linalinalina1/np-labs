$ErrorActionPreference = 'Stop'

$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$brokerDll = Join-Path $root 'Grpc\Broker\bin\Debug\net8.0\GrpcBroker.dll'
$helperDll = Join-Path $root 'Grpc\IntegrationTests\bin\Debug\net8.0\GrpcIntegrationTests.dll'
if (-not (Test-Path -LiteralPath $brokerDll) -or -not (Test-Path -LiteralPath $helperDll)) {
    throw 'Build the solution first with: dotnet build MessageBroker.sln'
}

$portListener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
$portListener.Start()
$port = ([Net.IPEndPoint]$portListener.LocalEndpoint).Port
$portListener.Stop()
$address = "http://127.0.0.1:$port"
$tempDirectory = Join-Path ([IO.Path]::GetTempPath()) "lab4-grpc-restarts-$([guid]::NewGuid().ToString('N'))"
$storageDirectory = Join-Path $tempDirectory 'store'
$corruptStorage = Join-Path $tempDirectory 'corrupt-store'
$tokenFile = Join-Path $tempDirectory 'tokens.json'
New-Item -ItemType Directory -Path $storageDirectory -Force | Out-Null
$tokenMap = @{
    teacher = 'grpc-restart-teacher'
    editor = 'grpc-restart-editor'
    sender = 'grpc-restart-sender'
    'writer-a' = 'grpc-restart-writer-a'
    'writer-b' = 'grpc-restart-writer-b'
}
$tokenConfiguration = foreach ($entry in $tokenMap.GetEnumerator()) {
    @{ token = $entry.Value; name = $entry.Key; topics = @('grades', 'news', 'offline', 'blocked') }
}
$tokenConfiguration | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath $tokenFile -Encoding utf8
$checks = 0
$broker = $null
$allLogs = [System.Collections.Generic.List[string]]::new()

function Assert-True([bool]$condition, [string]$message) {
    if (-not $condition) { throw "FAIL: $message" }
    $script:checks++
}

function Start-Broker([string]$storagePath) {
    $startInfo = [Diagnostics.ProcessStartInfo]::new()
    $startInfo.FileName = 'dotnet'
    $startInfo.UseShellExecute = $false
    $startInfo.CreateNoWindow = $true
    $startInfo.RedirectStandardInput = $true
    $startInfo.RedirectStandardOutput = $true
    $startInfo.RedirectStandardError = $true
    foreach ($argument in @($brokerDll, $address, $storagePath, $tokenFile)) {
        $startInfo.ArgumentList.Add($argument)
    }
    $process = [Diagnostics.Process]::new()
    $process.StartInfo = $startInfo
    [void]$process.Start()
    return [pscustomobject]@{
        Process = $process
        Stdout = $process.StandardOutput.ReadToEndAsync()
        Stderr = $process.StandardError.ReadToEndAsync()
        Storage = $storagePath
    }
}

function Stop-Broker($instance, [bool]$force = $false) {
    if (-not $instance.Process.HasExited) {
        if ($force) {
            $instance.Process.Kill()
        } else {
            $instance.Process.StandardInput.WriteLine('exit')
            $instance.Process.StandardInput.Flush()
        }
        if (-not $instance.Process.WaitForExit(10000)) { throw 'gRPC Broker did not stop in time.' }
    }
    $stdout = $instance.Stdout.GetAwaiter().GetResult()
    $stderr = $instance.Stderr.GetAwaiter().GetResult()
    $instance.Process.Dispose()
    $script:allLogs.Add($stdout + $stderr)
}

function Invoke-Helper([string[]]$arguments) {
    $startInfo = [Diagnostics.ProcessStartInfo]::new()
    $startInfo.FileName = 'dotnet'
    $startInfo.UseShellExecute = $false
    $startInfo.CreateNoWindow = $true
    $startInfo.RedirectStandardOutput = $true
    $startInfo.RedirectStandardError = $true
    $startInfo.ArgumentList.Add($helperDll)
    foreach ($argument in $arguments) { $startInfo.ArgumentList.Add([string]$argument) }
    $process = [Diagnostics.Process]::new()
    $process.StartInfo = $startInfo
    [void]$process.Start()
    $stdoutTask = $process.StandardOutput.ReadToEndAsync()
    $stderrTask = $process.StandardError.ReadToEndAsync()
    if (-not $process.WaitForExit(20000)) {
        $process.Kill()
        $process.WaitForExit()
        throw 'Generated-client helper timed out.'
    }
    $result = [pscustomobject]@{
        ExitCode = $process.ExitCode
        Stdout = $stdoutTask.GetAwaiter().GetResult()
        Stderr = $stderrTask.GetAwaiter().GetResult()
    }
    $process.Dispose()
    return $result
}

function Wait-ForBroker($instance) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    while ($timer.Elapsed.TotalSeconds -lt 12) {
        if ($instance.Process.HasExited) {
            $out = $instance.Stdout.GetAwaiter().GetResult()
            $err = $instance.Stderr.GetAwaiter().GetResult()
            throw "gRPC Broker exited during startup.`n$out`n$err"
        }
        $probe = Invoke-Helper @('--list-topics', $address)
        if ($probe.ExitCode -eq 0) { return }
        [Threading.Thread]::Sleep(100)
    }
    throw 'Timed out waiting for gRPC Broker startup.'
}

function Get-Topics {
    $result = Invoke-Helper @('--list-topics', $address)
    if ($result.ExitCode -ne 0) { throw "ListTopics failed: $($result.Stderr)" }
    $topics = @{}
    foreach ($line in ($result.Stdout -split "`r?`n")) {
        if ($line -match '^(.+): (\d+)$') { $topics[$Matches[1]] = [int64]$Matches[2] }
    }
    return $topics
}

function Publish([string]$topic, [string]$sender, [string]$body) {
    $result = Invoke-Helper @('--publish', $address, $topic, $sender, $tokenMap[$sender], $body)
    if ($result.ExitCode -eq 0 -and $result.Stdout -match '^ID\s+(\d+)') {
        return [pscustomobject]@{ Success = $true; Id = [int64]$Matches[1]; Stdout = $result.Stdout; Stderr = $result.Stderr }
    }
    return [pscustomobject]@{ Success = $false; Id = $null; Stdout = $result.Stdout; Stderr = $result.Stderr }
}

function Start-Receiver([string]$topic, [int]$count) {
    $startInfo = [Diagnostics.ProcessStartInfo]::new()
    $startInfo.FileName = 'dotnet'
    $startInfo.UseShellExecute = $false
    $startInfo.CreateNoWindow = $true
    $startInfo.RedirectStandardOutput = $true
    $startInfo.RedirectStandardError = $true
    foreach ($argument in @($helperDll, '--receive', $address, $topic, [string]$count)) {
        $startInfo.ArgumentList.Add($argument)
    }
    $process = [Diagnostics.Process]::new()
    $process.StartInfo = $startInfo
    [void]$process.Start()
    $ready = $process.StandardOutput.ReadLineAsync().WaitAsync([TimeSpan]::FromSeconds(10)).GetAwaiter().GetResult()
    if ($ready -ne 'READY') {
        if (-not $process.HasExited) { $process.Kill(); $process.WaitForExit() }
        throw "Subscriber helper did not become ready: $ready"
    }
    return [pscustomobject]@{ Process = $process; Output = $process.StandardOutput; Error = $process.StandardError }
}

function Read-ReceiverMessages($receiver, [int]$count) {
    $messages = [System.Collections.Generic.List[object]]::new()
    for ($index = 0; $index -lt $count; $index++) {
        $line = $receiver.Output.ReadLineAsync().WaitAsync([TimeSpan]::FromSeconds(10)).GetAwaiter().GetResult()
        if ($null -eq $line -or $line -notmatch '^MESSAGE\t(\d+)\t([^\t]+)\t([^\t]+)\t([^\t]*)\t(.+)$') {
            throw "Unexpected subscriber output: $line"
        }
        $messages.Add([pscustomobject]@{ Id = [int64]$Matches[1]; Topic = $Matches[2]; Sender = $Matches[3]; Body = $Matches[4]; Time = $Matches[5] })
    }
    if (-not $receiver.Process.WaitForExit(10000)) { throw 'Finite subscriber helper did not finish.' }
    if ($receiver.Process.ExitCode -ne 0) { throw "Subscriber helper failed: $($receiver.Error.ReadToEnd())" }
    $receiver.Process.Dispose()
    return @($messages)
}

function Get-TopicFile([string]$storage, [string]$topic) {
    $sha = [Security.Cryptography.SHA256]::Create()
    try {
        $hash = [Convert]::ToHexString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($topic))).ToLowerInvariant()
    } finally { $sha.Dispose() }
    return Join-Path (Join-Path $storage 'topics') "$hash.json"
}

try {
    $broker = Start-Broker $storageDirectory
    Wait-ForBroker $broker
    Assert-True ((Get-Topics).Count -eq 0) 'broker starts with an empty isolated store'

    $gradeOne = Publish 'grades' 'teacher' 'grade-one'
    $gradeTwo = Publish 'grades' 'teacher' 'grade-two'
    $newsOne = Publish 'news' 'editor' 'news-one'
    $offlineOne = Publish 'offline' 'sender' 'saved-without-subscribers'
    Assert-True ($gradeOne.Success -and $gradeOne.Id -eq 1 -and $gradeTwo.Success -and $gradeTwo.Id -eq 2 -and $newsOne.Success -and $newsOne.Id -eq 1 -and $offlineOne.Success -and $offlineOne.Id -eq 1) 'messages commit with independent topic IDs, including without subscribers'

    $gradesFile = Get-TopicFile $storageDirectory 'grades'
    $newsFile = Get-TopicFile $storageDirectory 'news'
    $offlineFile = Get-TopicFile $storageDirectory 'offline'
    Assert-True ((Test-Path $gradesFile) -and (Test-Path $newsFile) -and (Test-Path $offlineFile)) 'each topic has its own persistent JSON history'
    $originalGrades = @(Get-Content -LiteralPath $gradesFile -Raw | ConvertFrom-Json)
    $originalGradeOne = $originalGrades[0]
    Assert-True ($originalGradeOne.id -eq 1 -and $originalGradeOne.topic -eq 'grades' -and $originalGradeOne.sender -eq 'teacher' -and $originalGradeOne.body -eq 'grade-one' -and -not [string]::IsNullOrWhiteSpace($originalGradeOne.time)) 'stored messages preserve every field and the protobuf timestamp string'
    Assert-True (@(Get-Content -LiteralPath $offlineFile -Raw | ConvertFrom-Json).Count -eq 1) 'accepted offline messages are persisted'

    Stop-Broker $broker
    $broker = $null
    $broker = Start-Broker $storageDirectory
    Wait-ForBroker $broker
    $restoredTopics = Get-Topics
    Assert-True ($restoredTopics['grades'] -eq 2 -and $restoredTopics['news'] -eq 1 -and $restoredTopics['offline'] -eq 1) 'ListTopics immediately reports restored topics and counts'
    $restoredGradeOne = @((Get-Content -LiteralPath $gradesFile -Raw | ConvertFrom-Json))[0]
    Assert-True ($restoredGradeOne.time -ceq $originalGradeOne.time -and $restoredGradeOne.body -ceq $originalGradeOne.body -and $restoredGradeOne.sender -ceq $originalGradeOne.sender) 'restart preserves original content and timestamp text exactly'
    $gradeThree = Publish 'grades' 'teacher' 'grade-three-after-restart'
    $newsTwo = Publish 'news' 'editor' 'news-two-after-restart'
    Assert-True ($gradeThree.Success -and $gradeThree.Id -eq 3 -and $newsTwo.Success -and $newsTwo.Id -eq 2) 'IDs continue independently from restored per-topic histories'

    $postRestartSubscriber = Start-Receiver 'grades' 2
    $gradeFour = Publish 'grades' 'teacher' 'grade-four'
    $gradeFive = Publish 'grades' 'teacher' 'grade-five'
    $received = Read-ReceiverMessages $postRestartSubscriber 2
    Assert-True ($gradeFour.Id -eq 4 -and $gradeFive.Id -eq 5 -and $received[0].Id -eq 4 -and $received[1].Id -eq 5 -and $received[0].Body -eq 'grade-four' -and $received[1].Body -eq 'grade-five') 'subscriber after restart receives only new messages in FIFO order'

    $gradeSix = Publish 'grades' 'teacher' 'acknowledged-before-force-stop'
    $newsThree = Publish 'news' 'editor' 'acknowledged-news-before-force-stop'
    Assert-True ($gradeSix.Success -and $gradeSix.Id -eq 6 -and $newsThree.Success -and $newsThree.Id -eq 3) 'forced-stop test messages are acknowledged before termination'
    Stop-Broker $broker -force $true
    $broker = $null
    $broker = Start-Broker $storageDirectory
    Wait-ForBroker $broker
    $afterForceTopics = Get-Topics
    $gradeSeven = Publish 'grades' 'teacher' 'grade-seven-after-force-restart'
    $newsFour = Publish 'news' 'editor' 'news-four-after-force-restart'
    Assert-True ($afterForceTopics['grades'] -eq 6 -and $afterForceTopics['news'] -eq 3 -and $gradeSeven.Id -eq 7 -and $newsFour.Id -eq 4) 'committed messages and next IDs survive forced process termination after acknowledgements'

    Stop-Broker $broker
    $broker = $null
    $committedHash = (Get-FileHash -LiteralPath $gradesFile -Algorithm SHA256).Hash
    $leftoverTemp = "$gradesFile.$([guid]::NewGuid().ToString('N')).tmp"
    [IO.File]::WriteAllText($leftoverTemp, '{"id":')
    $broker = Start-Broker $storageDirectory
    Wait-ForBroker $broker
    Assert-True (-not (Test-Path $leftoverTemp) -and (Get-FileHash -LiteralPath $gradesFile -Algorithm SHA256).Hash -eq $committedHash) 'simulated partial temp-file interruption is cleaned without changing committed history'

    $nextBeforeConcurrency = Publish 'grades' 'teacher' 'before-concurrent-batch'
    Assert-True ($nextBeforeConcurrency.Success -and $nextBeforeConcurrency.Id -eq 8) 'the ID remains correct after temp recovery'
    $concurrentOutputs = @(
        (Start-Process -FilePath dotnet -ArgumentList @($helperDll, '--publish-many', $address, 'grades', 'writer-a', $tokenMap['writer-a'], 'A', '12') -PassThru -RedirectStandardOutput (Join-Path $tempDirectory 'writer-a.out') -RedirectStandardError (Join-Path $tempDirectory 'writer-a.err') -WindowStyle Hidden),
        (Start-Process -FilePath dotnet -ArgumentList @($helperDll, '--publish-many', $address, 'grades', 'writer-b', $tokenMap['writer-b'], 'B', '12') -PassThru -RedirectStandardOutput (Join-Path $tempDirectory 'writer-b.out') -RedirectStandardError (Join-Path $tempDirectory 'writer-b.err') -WindowStyle Hidden)
    )
    foreach ($process in $concurrentOutputs) {
        if (-not $process.WaitForExit(30000)) { Stop-Process -Id $process.Id -Force; throw 'Concurrent generated publisher timed out.' }
        Assert-True ($process.ExitCode -eq 0) 'concurrent generated publisher process succeeds'
        $process.Dispose()
    }
    $concurrentLines = @((Get-Content -LiteralPath (Join-Path $tempDirectory 'writer-a.out')) + (Get-Content -LiteralPath (Join-Path $tempDirectory 'writer-b.out')))
    $concurrentIds = @($concurrentLines | ForEach-Object { if ($_ -match '^ID\t(\d+)\t') { [int64]$Matches[1] } } | Sort-Object)
    $persistedGrades = @(Get-Content -LiteralPath $gradesFile -Raw | ConvertFrom-Json)
    Assert-True ($concurrentIds.Count -eq 24 -and ($concurrentIds -join ',') -eq ((9..32) -join ',') -and $persistedGrades.Count -eq 32 -and $persistedGrades[-1].id -eq 32) 'concurrent persistent publishers commit unique contiguous IDs without lost messages'

    $blockedFile = Get-TopicFile $storageDirectory 'blocked'
    New-Item -ItemType Directory -Path $blockedFile | Out-Null
    $blockedSubscriber = Start-Receiver 'blocked' 1
    $failedPublish = Publish 'blocked' 'teacher' 'must-not-be-acknowledged'
    Assert-True (-not $failedPublish.Success -and $failedPublish.Stderr -match 'RPC_ERROR\s+Unavailable') 'storage failure returns gRPC Unavailable without an acknowledgement'
    $temporaryFilesAfterFailure = @(Get-ChildItem -LiteralPath (Join-Path $storageDirectory 'topics') -Filter '*.tmp' -File -ErrorAction SilentlyContinue)
    Assert-True ($temporaryFilesAfterFailure.Count -eq 0) 'failed persistence cleans up its temporary file'
    Remove-Item -LiteralPath $blockedFile -Force
    $blockedRetry = Publish 'blocked' 'teacher' 'first-committed-blocked-message'
    $blockedReceived = Read-ReceiverMessages $blockedSubscriber 1
    Assert-True ($blockedRetry.Success -and $blockedRetry.Id -eq 1 -and $blockedReceived.Count -eq 1 -and $blockedReceived[0].Id -eq 1 -and $blockedReceived[0].Body -eq 'first-committed-blocked-message') 'failed publication consumes no ID and is never delivered; retry is delivered as ID 1'
    Assert-True (@(Get-Content -LiteralPath $blockedFile -Raw | ConvertFrom-Json).Count -eq 1) 'only the successful retry is present in committed storage'

    Stop-Broker $broker
    $broker = $null
    $corruptTopics = Join-Path $corruptStorage 'topics'
    New-Item -ItemType Directory -Path $corruptTopics -Force | Out-Null
    $corruptFile = Join-Path $corruptTopics 'corrupt.json'
    [IO.File]::WriteAllText($corruptFile, '{broken-committed-history')
    $corruptBroker = Start-Broker $corruptStorage
    $refused = $corruptBroker.Process.WaitForExit(10000)
    $corruptStdout = $corruptBroker.Stdout.GetAwaiter().GetResult()
    $corruptStderr = $corruptBroker.Stderr.GetAwaiter().GetResult()
    $allLogs.Add($corruptStdout + $corruptStderr)
    $corruptBroker.Process.Dispose()
    Assert-True ($refused -and [IO.File]::ReadAllText($corruptFile) -ceq '{broken-committed-history' -and $corruptStderr -match 'Could not load gRPC broker storage') 'corrupt committed JSON prevents startup and remains untouched'

    $combinedLogs = $allLogs -join "`n"
    Assert-True ($combinedLogs -match 'result=loading directory=' -and $combinedLogs -match 'result=restored messages=' -and $combinedLogs -match 'result=committed') 'startup restore and successful commits are logged'
    Assert-True ($combinedLogs -match 'result=recovered leftover temporary file=' -and $combinedLogs -match 'result=failed IOException' -and $combinedLogs -match 'result=invalid committed storage') 'temp recovery, persistence failure, and corrupt storage are logged'

    Write-Output "PASS: $checks gRPC restart checks"
}
finally {
    if ($broker) {
        try { Stop-Broker $broker -force $true } catch { }
    }
    Remove-Item -LiteralPath $tempDirectory -Recurse -Force -ErrorAction SilentlyContinue
}
