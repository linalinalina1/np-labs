$ErrorActionPreference = 'Stop'

$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$brokerDll = Join-Path $root 'Grpc\Broker\bin\Debug\net8.0\GrpcBroker.dll'
$helperDll = Join-Path $root 'Grpc\IntegrationTests\bin\Debug\net8.0\GrpcIntegrationTests.dll'
$publisherDll = Join-Path $root 'Grpc\Publisher\bin\Debug\net8.0\GrpcPublisher.dll'
$exampleTokens = Join-Path $root 'tokens.example.json'
if (-not (Test-Path $brokerDll) -or -not (Test-Path $helperDll) -or -not (Test-Path $publisherDll) -or -not (Test-Path $exampleTokens)) {
    throw 'Build the solution first with: dotnet build MessageBroker.sln'
}

$portListener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
$portListener.Start()
$port = ([Net.IPEndPoint]$portListener.LocalEndpoint).Port
$portListener.Stop()
$address = "http://127.0.0.1:$port"
$tempDirectory = Join-Path ([IO.Path]::GetTempPath()) "lab4-grpc-strangers-$([guid]::NewGuid().ToString('N'))"
$storageDirectory = Join-Path $tempDirectory 'store'
$tokenFile = Join-Path $tempDirectory 'tokens.json'
New-Item -ItemType Directory -Path $storageDirectory -Force | Out-Null
Copy-Item -LiteralPath $exampleTokens -Destination $tokenFile
$checks = 0
$broker = $null
$allLogs = [System.Collections.Generic.List[string]]::new()
$demoTokens = @('teacher-token', 'ana-token', 'admin-token')

function Assert-True([bool]$condition, [string]$message) {
    if (-not $condition) { throw "FAIL: $message" }
    $script:checks++
}

function Start-Broker([string]$storePath, [string]$credentialsPath) {
    $startInfo = [Diagnostics.ProcessStartInfo]::new()
    $startInfo.FileName = 'dotnet'
    $startInfo.UseShellExecute = $false
    $startInfo.CreateNoWindow = $true
    $startInfo.RedirectStandardInput = $true
    $startInfo.RedirectStandardOutput = $true
    $startInfo.RedirectStandardError = $true
    foreach ($argument in @($brokerDll, $address, $storePath, $credentialsPath)) {
        $startInfo.ArgumentList.Add($argument)
    }
    $process = [Diagnostics.Process]::new()
    $process.StartInfo = $startInfo
    [void]$process.Start()
    return [pscustomobject]@{
        Process = $process
        Stdout = $process.StandardOutput.ReadToEndAsync()
        Stderr = $process.StandardError.ReadToEndAsync()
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
    if ($result.ExitCode -ne 0) { throw "Public ListTopics failed: $($result.Stderr)" }
    $topics = @{}
    foreach ($line in ($result.Stdout -split "`r?`n")) {
        if ($line -match '^(.+): (\d+)$') { $topics[$Matches[1]] = [int64]$Matches[2] }
    }
    return $topics
}

function Probe([string]$topic, [string]$sender, [string]$mode, [string]$token = $null) {
    $arguments = @('--auth-probe', $address, $topic, $sender, $mode)
    if ($null -ne $token) { $arguments += $token }
    $result = Invoke-Helper $arguments
    if ($result.ExitCode -ne 0 -or $result.Stdout -notmatch '^STATUS\t([^\t]+)') {
        throw "Authentication probe failed unexpectedly: $($result.Stdout) $($result.Stderr)"
    }
    return $Matches[1].Trim()
}

function Publish([string]$topic, [string]$sender, [string]$token, [string]$body) {
    $result = Invoke-Helper @('--publish', $address, $topic, $sender, $token, $body)
    if ($result.ExitCode -eq 0 -and $result.Stdout -match '^ID\t(\d+)') {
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
        throw "Unauthenticated subscriber did not become ready: $ready"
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
        $messages.Add([pscustomobject]@{ Id = [int64]$Matches[1]; Topic = $Matches[2]; Sender = $Matches[3]; Body = $Matches[4] })
    }
    if (-not $receiver.Process.WaitForExit(10000)) { throw 'Finite subscriber helper did not finish.' }
    if ($receiver.Process.ExitCode -ne 0) { throw "Subscriber helper failed: $($receiver.Error.ReadToEnd())" }
    $receiver.Process.Dispose()
    return @($messages)
}

function Get-StorageSnapshot {
    $files = @(Get-ChildItem -LiteralPath $storageDirectory -Filter '*.json' -File -Recurse -ErrorAction SilentlyContinue)
    return @($files | Sort-Object FullName | ForEach-Object { "$($_.FullName)|$((Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256).Hash)" }) -join "`n"
}

function Run-Publisher([string]$topic, [string]$name, [string]$token, [string[]]$bodies) {
    $startInfo = [Diagnostics.ProcessStartInfo]::new()
    $startInfo.FileName = 'dotnet'
    $startInfo.UseShellExecute = $false
    $startInfo.CreateNoWindow = $true
    $startInfo.RedirectStandardInput = $true
    $startInfo.RedirectStandardOutput = $true
    $startInfo.RedirectStandardError = $true
    foreach ($argument in @($publisherDll, $address, $topic, $name, $token)) {
        $startInfo.ArgumentList.Add($argument)
    }
    $process = [Diagnostics.Process]::new()
    $process.StartInfo = $startInfo
    [void]$process.Start()
    $stdoutTask = $process.StandardOutput.ReadToEndAsync()
    $stderrTask = $process.StandardError.ReadToEndAsync()
    foreach ($body in $bodies) { $process.StandardInput.WriteLine($body) }
    $process.StandardInput.Close()
    if (-not $process.WaitForExit(15000)) {
        $process.Kill()
        $process.WaitForExit()
        throw 'Publisher process did not finish after input closed.'
    }
    $result = $stdoutTask.GetAwaiter().GetResult() + $stderrTask.GetAwaiter().GetResult()
    $process.Dispose()
    return $result
}

function Assert-StartupRejected([string]$credentialsPath, [string]$storagePath, [string]$description) {
    $instance = Start-Broker $storagePath $credentialsPath
    $exited = $instance.Process.WaitForExit(10000)
    if (-not $exited) {
        $instance.Process.Kill()
        $instance.Process.WaitForExit()
    }
    $stdout = $instance.Stdout.GetAwaiter().GetResult()
    $stderr = $instance.Stderr.GetAwaiter().GetResult()
    $script:allLogs.Add($stdout + $stderr)
    $instance.Process.Dispose()
    Assert-True $exited $description
    return $stdout + $stderr
}

try {
    $broker = Start-Broker $storageDirectory $tokenFile
    Wait-ForBroker $broker
    $unauthenticatedSubscriber = Start-Receiver 'grades' 3

    $first = Publish 'grades' 'teacher' 'teacher-token' 'accepted-teacher-one'
    Assert-True ($first.Success -and $first.Id -eq 1) 'valid teacher token publishes to grades and receives ID 1'
    $snapshotAfterAccepted = Get-StorageSnapshot

    $missingMetadataStatus = Probe 'grades' 'teacher' 'missing'
    Assert-True ($missingMetadataStatus -eq 'Unauthenticated') "missing metadata returns Unauthenticated (got '$missingMetadataStatus')"
    Assert-True ((Probe 'grades' 'teacher' 'unknown') -eq 'Unauthenticated') 'unknown token returns Unauthenticated'
    Assert-True ((Probe 'grades' 'teacher' 'malformed') -eq 'Unauthenticated') 'malformed Bearer metadata returns Unauthenticated'
    Assert-True ((Probe 'grades' 'teacher' 'duplicate') -eq 'Unauthenticated') 'duplicate authorization metadata returns Unauthenticated'
    Assert-True ((Probe 'news' 'teacher' 'token' 'teacher-token') -eq 'PermissionDenied') 'valid token on a forbidden topic returns PermissionDenied'
    Assert-True ((Probe 'grades' 'admin' 'token' 'teacher-token') -eq 'PermissionDenied') 'sender impersonation returns PermissionDenied'
    Assert-True ((Probe 'secret-topic' 'admin' 'token' 'admin-token') -eq 'PermissionDenied') 'forbidden request to an unknown topic is rejected before topic creation'
    Assert-True ((Get-StorageSnapshot) -eq $snapshotAfterAccepted) 'rejected requests do not change persistent JSON files'
    $preAuthorizationTopics = Get-Topics
    Assert-True ($preAuthorizationTopics.Count -eq 1 -and $preAuthorizationTopics['grades'] -eq 1 -and -not $preAuthorizationTopics.ContainsKey('news') -and -not $preAuthorizationTopics.ContainsKey('secret-topic')) 'rejected requests do not create topics or change counts'

    $anaNews = Publish 'news' 'Ana' 'ana-token' 'accepted-ana-news'
    $adminGrades = Publish 'grades' 'admin' 'admin-token' 'accepted-admin-grades'
    $adminNews = Publish 'news' 'admin' 'admin-token' 'accepted-admin-news'
    Assert-True ($anaNews.Success -and $anaNews.Id -eq 1 -and $adminGrades.Success -and $adminGrades.Id -eq 2 -and $adminNews.Success -and $adminNews.Id -eq 2) 'Ana and multi-topic admin publish only to authorized topics with sequential IDs'

    $publisherAccepted = Run-Publisher 'grades' 'teacher' 'teacher-token' @('publisher-cli-accepted')
    Assert-True ($publisherAccepted -match 'Published; id=3; result=accepted' -and $publisherAccepted -notmatch 'teacher-token') 'actual Publisher reports accepted ID and does not print its token'
    $snapshotBeforePublisherReject = Get-StorageSnapshot
    $publisherRejected = Run-Publisher 'news' 'teacher' 'teacher-token' @('publisher-cli-rejected-one', 'publisher-cli-rejected-two')
    $permissionMessages = @([regex]::Matches($publisherRejected, 'gRPC PermissionDenied')).Count
    Assert-True ($permissionMessages -eq 2 -and $publisherRejected -notmatch 'teacher-token') 'actual Publisher displays PermissionDenied and continues after rejection without printing token'
    Assert-True ((Get-StorageSnapshot) -eq $snapshotBeforePublisherReject) 'Publisher rejected requests do not alter storage'

    $messages = Read-ReceiverMessages $unauthenticatedSubscriber 3
    Assert-True ($messages.Count -eq 3 -and $messages[0].Body -eq 'accepted-teacher-one' -and $messages[1].Body -eq 'accepted-admin-grades' -and $messages[2].Body -eq 'publisher-cli-accepted' -and ($messages | ForEach-Object Id) -join ',' -eq '1,2,3') 'unauthenticated Subscribe receives accepted messages only in order'

    $publicTopics = Get-Topics
    Assert-True ($publicTopics['grades'] -eq 3 -and $publicTopics['news'] -eq 2) 'unauthenticated ListTopics returns accepted topic sizes'

    Stop-Broker $broker
    $broker = $null
    $broker = Start-Broker $storageDirectory $tokenFile
    Wait-ForBroker $broker
    $afterRestartTeacher = Publish 'grades' 'teacher' 'teacher-token' 'accepted-after-restart'
    $afterRestartAna = Publish 'news' 'Ana' 'ana-token' 'ana-after-restart'
    $afterRestartForbidden = Probe 'news' 'teacher' 'token' 'teacher-token'
    Assert-True ($afterRestartTeacher.Success -and $afterRestartTeacher.Id -eq 4 -and $afterRestartAna.Success -and $afterRestartAna.Id -eq 3 -and $afterRestartForbidden -eq 'PermissionDenied') 'authentication, authorization, histories, and IDs remain correct after restart'
    $restartTopics = Get-Topics
    Assert-True ($restartTopics['grades'] -eq 4 -and $restartTopics['news'] -eq 3) 'public ListTopics reports restored and newly accepted counts after restart'

    Stop-Broker $broker
    $broker = $null

    $missingPath = Join-Path $tempDirectory 'missing-tokens.json'
    $missingLogs = Assert-StartupRejected $missingPath (Join-Path $tempDirectory 'missing-store') 'missing token configuration prevents startup'
    Assert-True ($missingLogs -match 'Could not load gRPC publisher tokens') 'missing token configuration reports a startup error'

    $malformedPath = Join-Path $tempDirectory 'malformed-tokens.json'
    '{invalid-json' | Set-Content -LiteralPath $malformedPath -Encoding utf8
    $malformedLogs = Assert-StartupRejected $malformedPath (Join-Path $tempDirectory 'malformed-store') 'malformed token JSON prevents startup'
    Assert-True ($malformedLogs -match 'token configuration failed') 'malformed token JSON logs a configuration failure'

    $duplicatePath = Join-Path $tempDirectory 'duplicate-tokens.json'
    '[{"token":"dup-token","name":"one","topics":["grades"]},{"token":"dup-token","name":"two","topics":["news"]}]' | Set-Content -LiteralPath $duplicatePath -Encoding utf8
    Assert-StartupRejected $duplicatePath (Join-Path $tempDirectory 'duplicate-store') 'duplicate tokens prevent startup' | Out-Null

    $invalidEntryPath = Join-Path $tempDirectory 'invalid-entry-tokens.json'
    '[{"token":"bad token","name":"bad name ","topics":["grades/secret"]}]' | Set-Content -LiteralPath $invalidEntryPath -Encoding utf8
    Assert-StartupRejected $invalidEntryPath (Join-Path $tempDirectory 'invalid-entry-store') 'malformed token, publisher name, and topic permission prevent startup' | Out-Null

    $logText = $allLogs -join "`n"
    Assert-True ($logText -match 'result=authenticated publisher=teacher' -and $logText -match 'result=authorized publisher=admin') 'successful authentication and topic authorization are logged'
    $loggedMissing = $logText -match 'rejected Unauthenticated missing authorization metadata'
    $loggedUnknown = $logText -match 'rejected Unauthenticated unknown token'
    $loggedAmbiguous = $logText -match 'rejected Unauthenticated ambiguous authorization metadata'
    Assert-True ($loggedMissing -and $loggedUnknown -and $loggedAmbiguous) "missing, unknown, and ambiguous credentials are logged (missing=$loggedMissing unknown=$loggedUnknown ambiguous=$loggedAmbiguous)"
    Assert-True ($logText -match 'rejected PermissionDenied forbidden topic' -and $logText -match 'rejected PermissionDenied sender impersonation' -and $logText -match 'result=committed') 'forbidden topics, impersonation, and successful commits are logged'
    Assert-True (($demoTokens | Where-Object { $logText.Contains($_, [StringComparison]::Ordinal) }).Count -eq 0) 'raw demonstration tokens never appear in broker logs'

    Write-Output "PASS: $checks gRPC strangers checks"
}
finally {
    if ($broker) {
        try { Stop-Broker $broker -force $true } catch { }
    }
    Remove-Item -LiteralPath $tempDirectory -Recurse -Force -ErrorAction SilentlyContinue
}
