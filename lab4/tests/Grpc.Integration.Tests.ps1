$ErrorActionPreference = 'Stop'

$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$brokerDll = Join-Path $root 'Grpc\Broker\bin\Debug\net8.0\GrpcBroker.dll'
$testDll = Join-Path $root 'Grpc\IntegrationTests\bin\Debug\net8.0\GrpcIntegrationTests.dll'
if (-not (Test-Path -LiteralPath $brokerDll) -or -not (Test-Path -LiteralPath $testDll)) {
    throw 'Build the solution first with: dotnet build MessageBroker.sln'
}

$portListener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
$portListener.Start()
$port = ([Net.IPEndPoint]$portListener.LocalEndpoint).Port
$portListener.Stop()
$address = "http://127.0.0.1:$port"
$tempDirectory = Join-Path ([IO.Path]::GetTempPath()) "lab4-grpc-tests-$([guid]::NewGuid().ToString('N'))"
$storageDirectory = Join-Path $tempDirectory 'store'
$tokenFile = Join-Path $tempDirectory 'tokens.json'
New-Item -ItemType Directory -Path $storageDirectory -Force | Out-Null
$tokenConfiguration = @(
    @{ token = 'grpc-integration-admin'; name = 'admin'; topics = @('grades', 'news', 'offline', 'slow') }
)
$tokenJson = ConvertTo-Json -InputObject $tokenConfiguration -Depth 4
[IO.File]::WriteAllText($tokenFile, $tokenJson, [Text.UTF8Encoding]::new($false))
$brokerOutput = Join-Path $tempDirectory 'broker.log'
$testOutput = Join-Path $tempDirectory 'test.log'
$testError = Join-Path $tempDirectory 'test-error.log'
$brokerProcess = $null
$brokerOutputTask = $null
$brokerErrorTask = $null

try {
    $brokerStartInfo = [Diagnostics.ProcessStartInfo]::new()
    $brokerStartInfo.FileName = 'dotnet'
    $brokerStartInfo.UseShellExecute = $false
    $brokerStartInfo.CreateNoWindow = $true
    $brokerStartInfo.RedirectStandardInput = $true
    $brokerStartInfo.RedirectStandardOutput = $true
    $brokerStartInfo.RedirectStandardError = $true
    $brokerStartInfo.ArgumentList.Add($brokerDll)
    $brokerStartInfo.ArgumentList.Add($address)
    $brokerStartInfo.ArgumentList.Add($storageDirectory)
    $brokerStartInfo.ArgumentList.Add($tokenFile)
    $brokerProcess = [Diagnostics.Process]::new()
    $brokerProcess.StartInfo = $brokerStartInfo
    [void]$brokerProcess.Start()
    $brokerOutputTask = $brokerProcess.StandardOutput.ReadToEndAsync()
    $brokerErrorTask = $brokerProcess.StandardError.ReadToEndAsync()

    $testProcess = Start-Process -FilePath dotnet -ArgumentList @($testDll, $address, 'grpc-integration-admin') -PassThru -Wait -RedirectStandardOutput $testOutput -RedirectStandardError $testError -WindowStyle Hidden
    $testText = if (Test-Path -LiteralPath $testOutput) { Get-Content -LiteralPath $testOutput -Raw } else { '' }
    $errorText = if (Test-Path -LiteralPath $testError) { Get-Content -LiteralPath $testError -Raw } else { '' }
    if ($testProcess.ExitCode -ne 0) {
        throw "gRPC integration tests failed (exit $($testProcess.ExitCode)).`n$testText`n$errorText"
    }
    if ($testText -notmatch 'PASS: 16 gRPC checks') {
        throw "The gRPC helper did not report all expected functional checks.`n$testText`n$errorText"
    }

    $brokerProcess.StandardInput.WriteLine('exit')
    $brokerProcess.StandardInput.Flush()
    if (-not $brokerProcess.WaitForExit(10000)) {
        throw 'The gRPC broker did not stop in time.'
    }
    $brokerLogs = $brokerOutputTask.GetAwaiter().GetResult() + $brokerErrorTask.GetAwaiter().GetResult()
    $requiredLogPatterns = @(
        'rpc=Publish .*result=accepted',
        'rpc=Subscribe .*result=subscribed',
        'rpc=ListTopics .*result=listed topics=',
        'rpc=delivery .*result=delivered',
        'result=invalid request',
        'result=subscriber disconnected'
    )
    $missingLogPatterns = @($requiredLogPatterns | Where-Object { $brokerLogs -notmatch $_ })
    if ($missingLogPatterns.Count -gt 0) {
        throw "Broker logs missed required entries: $($missingLogPatterns -join ', ')`n$brokerLogs"
    }

    'PASS: 17 gRPC checks' | Write-Output
}
finally {
    if ($brokerProcess -and -not $brokerProcess.HasExited) {
        try {
            $brokerProcess.StandardInput.WriteLine('exit')
            $brokerProcess.StandardInput.Flush()
        } catch { }
        if (-not $brokerProcess.WaitForExit(5000)) {
            $brokerProcess.Kill()
            $brokerProcess.WaitForExit()
        }
    }
    if ($brokerProcess) {
        $brokerProcess.Dispose()
    }
    Remove-Item -LiteralPath $tempDirectory -Recurse -Force -ErrorAction SilentlyContinue
}
