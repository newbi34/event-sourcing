param(
    [string]$OutputRoot = "results\h1-components"
)

$ErrorActionPreference = "Stop"
$repositoryRoot = Split-Path -Parent $PSScriptRoot
$wrapper = Join-Path $repositoryRoot "mvnw.cmd"
$maven = if (Test-Path $wrapper) { $wrapper } else { (Get-Command mvn -ErrorAction Stop).Source }
$runId = [DateTime]::UtcNow.ToString("yyyyMMdd'T'HHmmssfff'Z'")
$outputDirectory = Join-Path $repositoryRoot (Join-Path $OutputRoot $runId)

function Invoke-NativeCommandWithOutput {
    param([scriptblock]$Command)

    $previousErrorActionPreference = $ErrorActionPreference
    try {
        $ErrorActionPreference = "Continue"
        $output = & $Command 2>&1 | Out-String
        $exitCode = $LASTEXITCODE
        return [pscustomobject]@{
            Output = $output.Trim()
            ExitCode = $exitCode
        }
    }
    finally {
        $ErrorActionPreference = $previousErrorActionPreference
    }
}

if (-not (Test-Path (Join-Path $repositoryRoot ".env"))) {
    throw "Database benchmarks require .env. Copy .env.example to .env and configure PostgreSQL."
}

New-Item -ItemType Directory -Path $outputDirectory -Force | Out-Null
Push-Location $repositoryRoot

try {
    $javaVersionOutput = & $env:ComSpec /d /c 'java -version 2>&1'
    if ($LASTEXITCODE -ne 0) {
        throw "Could not read the Java version."
    }
    $javaVersion = ($javaVersionOutput | Out-String).Trim()
    if ($javaVersion -notmatch '(?m)^(?:openjdk|java) version "21(?:\.|")') {
        throw "Set PATH and JAVA_HOME to JDK 21."
    }

    $mavenVersionResult = Invoke-NativeCommandWithOutput { & $maven -version }
    if ($mavenVersionResult.ExitCode -ne 0) {
        throw "Could not read the Maven version."
    }
    $mavenVersion = $mavenVersionResult.Output
    if ($mavenVersion -notmatch 'Java version: 21(?:\.|,)') {
        throw "Set JAVA_HOME to JDK 21 for Maven."
    }

    $commitResult = Invoke-NativeCommandWithOutput { & git rev-parse HEAD }
    if ($commitResult.ExitCode -ne 0) {
        throw "Could not read the Git revision."
    }

    $buildResult = Invoke-NativeCommandWithOutput {
        & $maven clean -Pbenchmarks -DskipTests package
    }
    $buildResult.Output |
        Out-File -FilePath (Join-Path $outputDirectory "build.log") -Encoding utf8
    if ($buildResult.ExitCode -ne 0) {
        throw "Building the JMH benchmark jar failed. See build.log in $outputDirectory."
    }

    $processor = Get-CimInstance Win32_Processor | Select-Object -First 1
    if ($null -eq $processor -or [string]::IsNullOrWhiteSpace($processor.Name)) {
        throw "Could not determine the processor model."
    }
    $operatingSystem = (Get-CimInstance Win32_OperatingSystem).Caption
    $architecture = $env:PROCESSOR_ARCHITEW6432
    if ([string]::IsNullOrWhiteSpace($architecture)) {
        $architecture = $env:PROCESSOR_ARCHITECTURE
    }

    $environment = [ordered]@{
        environment = "development-windows"
        runIdUtc = $runId
        gitCommit = $commitResult.Output
        javaVersion = $javaVersion
        mavenVersion = $mavenVersion
        operatingSystem = $operatingSystem
        architecture = $architecture
        logicalProcessorCount = [Environment]::ProcessorCount
        processorModel = $processor.Name.Trim()
        jmhVersion = "1.37"
        dataSeed = 12345
        eventsPerStream = @(100, 500, 1000, 5000, 10000)
        jmhSettings = [ordered]@{
            forks = 3
            warmupIterations = 5
            measurementIterations = 10
            warmupDuration = "1s"
            measurementDuration = "1s"
            mode = "AverageTime"
            unit = "ns/op"
        }
        scope = "PostgreSQL stream read/replay, individual and batch inserts, lazy-evidence lookups and first/repeated T1 reads, and in-memory T1 upcasting."
        databaseNote = "Credentials are read from .env and are not written to this file."
    }
    $environment | ConvertTo-Json -Depth 8 |
        Set-Content -Path (Join-Path $outputDirectory "environment.json") -Encoding utf8

    $benchmarkJar = Join-Path $repositoryRoot "target\benchmarks.jar"
    $resultFile = Join-Path $outputDirectory "jmh-results.json"
    $consoleLog = Join-Path $outputDirectory "jmh-console.log"
    $jmhArguments = @(
        "-jar", $benchmarkJar,
        "com.eventstore.benchmark.H1ComponentJmhBenchmarks.*",
        "-f", "3",
        "-wi", "5",
        "-i", "10",
        "-w", "1s",
        "-r", "1s",
        "-rf", "json",
        "-rff", $resultFile
    )
    $previousErrorActionPreference = $ErrorActionPreference
    try {
        $ErrorActionPreference = "Continue"
        & java @jmhArguments 2>&1 | Tee-Object -FilePath $consoleLog
        $jmhExitCode = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $previousErrorActionPreference
    }
    $benchmarkFailed = Select-String -Path $consoleLog -Pattern "<failure>" -Quiet
    if ($jmhExitCode -ne 0 -or $benchmarkFailed) {
        throw "JMH failed. See $consoleLog."
    }
    if (-not (Test-Path $resultFile)) {
        throw "JMH did not produce a results file. See $consoleLog."
    }
    $benchmarkResults = Get-Content -Path $resultFile -Raw | ConvertFrom-Json
    $expectedResultCount = (7 * 5) + 3
    if ($benchmarkResults.Count -ne $expectedResultCount) {
        throw "Expected $expectedResultCount benchmark results, got $($benchmarkResults.Count). See $consoleLog."
    }

    Write-Output "H1 component results saved to $outputDirectory"
}
finally {
    Pop-Location
}
