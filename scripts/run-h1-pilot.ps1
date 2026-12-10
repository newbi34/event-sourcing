param(
    [string]$OutputRoot = "results\h1-pilot"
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

New-Item -ItemType Directory -Path $outputDirectory -Force | Out-Null
Push-Location $repositoryRoot

try {
    $javaVersionOutput = & $env:ComSpec /d /c 'java -version 2>&1'
    $javaVersionExitCode = $LASTEXITCODE
    if ($javaVersionExitCode -ne 0) {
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
    $commit = $commitResult.Output

    $buildResult = Invoke-NativeCommandWithOutput {
        & $maven clean -Pbenchmarks -DskipTests package
    }
    $buildResult.Output | Out-File -FilePath (Join-Path $outputDirectory "build.log") -Encoding utf8
    if ($buildResult.ExitCode -ne 0) {
        throw "Building the JMH benchmark jar failed. See build.log in $outputDirectory."
    }

    $operatingSystem = [System.Runtime.InteropServices.RuntimeInformation]::OSDescription
    $architecture = $env:PROCESSOR_ARCHITEW6432
    if ([string]::IsNullOrWhiteSpace($architecture)) {
        $architecture = $env:PROCESSOR_ARCHITECTURE
    }
    if ([string]::IsNullOrWhiteSpace($architecture)) {
        throw "Could not determine the operating system architecture."
    }

    $processor = Get-CimInstance Win32_Processor | Select-Object -First 1
    if ($null -eq $processor -or [string]::IsNullOrWhiteSpace($processor.Name)) {
        throw "Could not determine the processor model."
    }
    $processorModel = $processor.Name.Trim()

    $environment = [ordered]@{
        environment = "development-windows"
        runIdUtc = $runId
        gitCommit = $commit
        javaVersion = $javaVersion
        mavenVersion = $mavenVersion
        operatingSystem = $operatingSystem
        architecture = $architecture
        logicalProcessorCount = [Environment]::ProcessorCount
        processorModel = $processorModel
        jmhVersion = "1.37"
        dataSeed = 12345
        reconstructionSample = [ordered]@{
            population = "min(10000, floor(10000000 / eventsPerStream))"
            sampleSize = 1000
            sampleSelection = "uniform without replacement, fixed seed"
        }
        benchmarkParameters = [ordered]@{
            eventsPerStream = @(100, 500, 1000, 5000, 10000)
            microbenchmarkChainDepth = @(0, 1, 3, 6, 9)
            reconstructionChainDepth = @(0, 3, 9)
        }
        jmhSettings = [ordered]@{
            forks = 3
            warmupIterations = 5
            measurementIterations = 10
            warmupDuration = "1s"
            measurementDuration = "1s"
            mode = "AverageTime"
            unit = "ns/op"
        }
        upcasting = "OptionalAttributeUpcasting production chain, version-1 inputs"
        scope = "In-memory JSON payload deserialization, all-event upcasting, and reconstruction of a fixed 1,000-aggregate sample; PostgreSQL I/O excluded."
    }
    $environment | ConvertTo-Json -Depth 8 |
        Set-Content -Path (Join-Path $outputDirectory "environment.json") -Encoding utf8

    $benchmarkJar = Join-Path $repositoryRoot "target\benchmarks.jar"
    $resultFile = Join-Path $outputDirectory "jmh-results.json"
    $consoleLog = Join-Path $outputDirectory "jmh-console.log"
    $jmhArguments = @(
        "-jar", $benchmarkJar,
        "com.eventstore.benchmark.H1JmhBenchmarks.*",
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
    if ($jmhExitCode -ne 0) {
        throw "JMH failed. See $consoleLog."
    }

    Write-Output "H1 pilot results saved to $outputDirectory"
}
finally {
    Pop-Location
}
