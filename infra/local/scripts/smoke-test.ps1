Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ComposeFile = [System.IO.Path]::GetFullPath((Join-Path $ScriptDir '..\compose.yaml'))

$ProjectName = if ($env:SMOKE_COMPOSE_PROJECT_NAME) { $env:SMOKE_COMPOSE_PROJECT_NAME } else { "cosm-local-smoke-$PID" }
$PostgresPort = if ($env:SMOKE_POSTGRES_PORT) { $env:SMOKE_POSTGRES_PORT } else { '15432' }
$GcsPort = if ($env:SMOKE_GCS_PORT) { $env:SMOKE_GCS_PORT } else { '14443' }
$PubSubPort = if ($env:SMOKE_PUBSUB_PORT) { $env:SMOKE_PUBSUB_PORT } else { '18085' }
$ClamdPort = if ($env:SMOKE_CLAMD_PORT) { $env:SMOKE_CLAMD_PORT } else { '13310' }
$WaitTimeoutSeconds = if ($env:SMOKE_WAIT_TIMEOUT_SECONDS) { [int]$env:SMOKE_WAIT_TIMEOUT_SECONDS } else { 180 }

# Pin canonical defaults so local infra/local/.env customizations cannot affect smoke assertions.
$SmokeEnv = [ordered]@{
    POSTGRES_PORT                            = $PostgresPort
    GCS_PORT                                 = $GcsPort
    PUBSUB_PORT                              = $PubSubPort
    CLAMD_PORT                               = $ClamdPort
    INIT_WAIT_TIMEOUT_SECONDS                = "$WaitTimeoutSeconds"
    POSTGRES_DB                              = 'cosm'
    POSTGRES_USER                            = 'cosm'
    POSTGRES_PASSWORD                        = 'cosm_local_dev'
    GCP_PROJECT_ID                           = 'cosm-local'
    GCS_PUBLIC_BASE_URL                      = "http://localhost:$GcsPort"
    GCS_PUBLIC_HOST                          = "localhost:$GcsPort"
    GCS_BUCKET_QUARANTINE                    = 'cosm-quarantine-local'
    GCS_BUCKET_VERIFIED                      = 'cosm-verified-local'
    CLAMAV_NO_FRESHCLAMD                     = 'true'
    CLAMD_STREAM_MAX_LENGTH                  = '25M'
    PUBSUB_TOPIC_CONVERSION_JOBS             = 'cosm-conversion-jobs'
    PUBSUB_SUBSCRIPTION_CONVERSION_JOBS      = 'cosm-conversion-jobs-worker'
    PUBSUB_TOPIC_CONVERSION_JOBS_DLQ         = 'cosm-conversion-jobs-dlq'
    PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ  = 'cosm-conversion-jobs-dlq-ingestion'
    PUBSUB_JOBS_ACK_DEADLINE_SECONDS         = '60'
    PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS        = '5'
    PUBSUB_TOPIC_CONVERSION_RESULTS          = 'cosm-conversion-results'
    PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS   = 'cosm-conversion-results-ingestion'
    PUBSUB_TOPIC_QUARANTINE_EVENTS           = 'cosm-quarantine-events'
    PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS    = 'cosm-quarantine-events-worker'
    PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ       = 'cosm-quarantine-events-dlq'
    PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS_DLQ = 'cosm-quarantine-events-dlq-ingestion'
    PUBSUB_QUARANTINE_ACK_DEADLINE_SECONDS   = '60'
    PUBSUB_QUARANTINE_MAX_DELIVERY_ATTEMPTS  = '5'
    PUBSUB_TOPIC_SCAN_RESULTS                = 'cosm-scan-results'
    PUBSUB_SUBSCRIPTION_SCAN_RESULTS         = 'cosm-scan-results-ingestion'
}

$SavedEnv = @{}
$StackStarted = $false
$TestPassed = $false
$ExitCode = 0

function Write-Log {
    param([string]$Message)
    Write-Output "[smoke-test] $Message"
}

function Invoke-Docker {
    param(
        [string[]]$Arguments,
        [switch]$AllowFailure,
        [switch]$MergeStderr
    )
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        if ($MergeStderr) {
            $output = & docker @Arguments 2>&1
        } else {
            $output = & docker @Arguments
        }
        $code = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevEap
    }
    if (-not $AllowFailure -and $code -ne 0) {
        $text = ($output | Where-Object { $null -ne $_ } | ForEach-Object { $_.ToString() }) -join [Environment]::NewLine
        throw "docker $($Arguments -join ' ') failed with exit code $code.`n$text"
    }
    return [pscustomobject]@{
        ExitCode = $code
        Output   = (($output | Where-Object { $null -ne $_ } | ForEach-Object { $_.ToString() }) -join [Environment]::NewLine)
    }
}

function Invoke-Compose {
    param(
        [string[]]$Arguments,
        [switch]$AllowFailure,
        [switch]$MergeStderr
    )
    $fullArgs = @('compose', '-p', $ProjectName, '-f', $ComposeFile) + $Arguments
    return Invoke-Docker -Arguments $fullArgs -AllowFailure:$AllowFailure -MergeStderr:$MergeStderr
}

function Wait-ForHealthy {
    param([string]$Service)
    $elapsed = 0
    Write-Log "Waiting for '$Service' to become healthy..."
    while ($true) {
        $cidRes = Invoke-Compose -Arguments @('ps', '-aq', $Service)
        $cid = $cidRes.Output.Trim()
        if ($cid) {
            $stateRes = Invoke-Docker -Arguments @('inspect', '-f', '{{.State.Status}}', $cid) -AllowFailure -MergeStderr
            $healthRes = Invoke-Docker -Arguments @('inspect', '-f', '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}', $cid) -AllowFailure -MergeStderr
            $state = if ($stateRes.ExitCode -eq 0) { $stateRes.Output.Trim() } else { '' }
            $health = if ($healthRes.ExitCode -eq 0) { $healthRes.Output.Trim() } else { '' }

            if ($health -eq 'healthy') {
                Write-Log "'$Service' is healthy (${elapsed}s)."
                return
            }
            if ($health -eq 'unhealthy' -or $state -eq 'exited' -or $state -eq 'dead') {
                throw "'$Service' entered failed state (status=$state, health=$health)."
            }
        }
        if ($elapsed -ge $WaitTimeoutSeconds) {
            throw "Timed out after ${WaitTimeoutSeconds}s waiting for '$Service' to become healthy."
        }
        Start-Sleep -Seconds 1
        $elapsed++
    }
}

function Wait-ForInitExit {
    $service = 'emulator-init'
    $elapsed = 0
    Write-Log "Waiting for '$service' to exit cleanly..."
    while ($true) {
        $cidRes = Invoke-Compose -Arguments @('ps', '-aq', $service)
        $cid = $cidRes.Output.Trim()
        if ($cid) {
            $stateRes = Invoke-Docker -Arguments @('inspect', '-f', '{{.State.Status}}', $cid) -AllowFailure -MergeStderr
            $state = if ($stateRes.ExitCode -eq 0) { $stateRes.Output.Trim() } else { '' }
            if ($state -eq 'exited') {
                $codeRes = Invoke-Docker -Arguments @('inspect', '-f', '{{.State.ExitCode}}', $cid) -AllowFailure -MergeStderr
                $code = if ($codeRes.ExitCode -eq 0) { $codeRes.Output.Trim() } else { '' }
                if ($code -eq '0') {
                    Write-Log "'$service' exited with code 0 (${elapsed}s)."
                    return
                }
                throw "'$service' exited with non-zero code $code."
            }
            if ($state -eq 'dead') {
                throw "'$service' entered dead state."
            }
        }
        if ($elapsed -ge $WaitTimeoutSeconds) {
            throw "Timed out after ${WaitTimeoutSeconds}s waiting for '$service' to exit."
        }
        Start-Sleep -Seconds 1
        $elapsed++
    }
}

try {
    if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
        throw "Required command 'docker' is not available on PATH."
    }
    if ($ProjectName -eq 'cosm-local') {
        throw "SMOKE_COMPOSE_PROJECT_NAME must not be 'cosm-local' to protect the local dev stack."
    }

    foreach ($key in $SmokeEnv.Keys) {
        $SavedEnv[$key] = [System.Environment]::GetEnvironmentVariable($key, 'Process')
        [System.Environment]::SetEnvironmentVariable($key, $SmokeEnv[$key], 'Process')
    }

    Write-Log "Project: $ProjectName (ports: postgres=$PostgresPort, gcs=$GcsPort, pubsub=$PubSubPort, clamd=$ClamdPort)"

    Write-Log '1/7 Checking Docker Compose configuration...'
    [void](Invoke-Compose -Arguments @('config', '-q') -MergeStderr)

    Write-Log '2/7 Starting isolated Compose stack...'
    $StackStarted = $true
    [void](Invoke-Compose -Arguments @('up', '-d') -MergeStderr)

    Wait-ForHealthy -Service 'postgres'
    Wait-ForHealthy -Service 'pubsub-emulator'
    Wait-ForHealthy -Service 'clamav'
    Wait-ForInitExit

    Write-Log '3/7 Checking emulator-init idempotency...'
    $initRes = Invoke-Compose -Arguments @('run', '--rm', '-T', 'emulator-init') -MergeStderr
    if ($initRes.Output) {
        Write-Output $initRes.Output
    }
    if ($initRes.Output -notmatch [regex]::Escape('All emulator resources are initialized.')) {
        throw 'emulator-init did not report completion.'
    }
    if ($initRes.Output -notmatch [regex]::Escape('HTTP 409')) {
        throw 'emulator-init idempotency check did not observe HTTP 409.'
    }

    Write-Log '4/7 Checking PostgreSQL connectivity (SELECT 1)...'
    $pgRes = Invoke-Compose -Arguments @('exec', '-T', 'postgres', 'psql', '-U', $SmokeEnv['POSTGRES_USER'], '-d', $SmokeEnv['POSTGRES_DB'], '-tAc', 'SELECT 1;')
    $pgOut = $pgRes.Output.Trim()
    if ($pgOut -ne '1') {
        throw "PostgreSQL SELECT 1 check failed: got '$pgOut'."
    }
    Write-Log 'PostgreSQL query returned 1.'

    Write-Log '5/7 Running Cloud Storage and Cloud Pub/Sub API checks inside Compose network...'
    $apiRes = Invoke-Compose -Arguments @('run', '--rm', '--no-deps', '-T', '--entrypoint', 'sh', 'emulator-init', '/scripts/smoke-checks.sh') -MergeStderr
    if ($apiRes.Output) {
        Write-Output $apiRes.Output
    }

    Write-Log '6/7 Checking host-published port reachability...'
    $pgPortRes = Invoke-Compose -Arguments @('port', 'postgres', '5432')
    $pgPortOut = $pgPortRes.Output.Trim()
    if (-not $pgPortOut) {
        throw 'PostgreSQL port 5432 is not published.'
    }
    if (-not $pgPortOut.EndsWith(":$PostgresPort")) {
        throw "PostgreSQL published port mismatch: expected suffix ':$PostgresPort', got '$pgPortOut'."
    }
    Write-Log "PostgreSQL port bound to $pgPortOut."

    $gcsUrl = "http://localhost:$GcsPort/storage/v1/b?project=$($SmokeEnv['GCP_PROJECT_ID'])"
    [void](Invoke-WebRequest -UseBasicParsing -TimeoutSec 10 -Uri $gcsUrl)
    Write-Log "Host-published GCS endpoint reachable on localhost:$GcsPort."

    $pubsubUrl = "http://localhost:$PubSubPort/v1/projects/$($SmokeEnv['GCP_PROJECT_ID'])/topics"
    [void](Invoke-WebRequest -UseBasicParsing -TimeoutSec 10 -Uri $pubsubUrl)
    Write-Log "Host-published Pub/Sub endpoint reachable on localhost:$PubSubPort."

    $clamdPortRes = Invoke-Compose -Arguments @('port', 'clamav', '3310')
    $clamdPortOut = $clamdPortRes.Output.Trim()
    if (-not $clamdPortOut) {
        throw 'ClamAV port 3310 is not published.'
    }
    if (-not $clamdPortOut.EndsWith(":$ClamdPort")) {
        throw "ClamAV published port mismatch: expected suffix ':$ClamdPort', got '$clamdPortOut'."
    }
    Write-Log "ClamAV port bound to $clamdPortOut."

    $tcpClient = New-Object System.Net.Sockets.TcpClient
    try {
        $tcpClient.ReceiveTimeout = 5000
        $tcpClient.SendTimeout = 5000
        $tcpClient.Connect('127.0.0.1', [int]$ClamdPort)
        $stream = $tcpClient.GetStream()
        $pingBytes = [System.Text.Encoding]::ASCII.GetBytes("PING`n")
        $stream.Write($pingBytes, 0, $pingBytes.Length)
        $reader = New-Object System.IO.StreamReader($stream, [System.Text.Encoding]::ASCII)
        $pong = $reader.ReadLine()
        if ($pong -ne 'PONG') {
            throw "Host-published ClamAV endpoint PING failed: expected 'PONG', got '$pong'."
        }
        Write-Log "Host-published ClamAV endpoint responded PONG on localhost:$ClamdPort."
    } finally {
        $tcpClient.Dispose()
    }

    $TestPassed = $true
    Write-Log '7/7 All smoke tests passed.'
} catch {
    $ExitCode = 1
    [Console]::Error.WriteLine("[smoke-test] ERROR: $($_.Exception.Message)")
} finally {
    if ($StackStarted) {
        if (-not $TestPassed) {
            [Console]::Error.WriteLine('[smoke-test] Smoke test failed; dumping container status and logs...')
            $psDump = Invoke-Compose -Arguments @('ps', '-a') -AllowFailure -MergeStderr
            if ($psDump.Output) {
                [Console]::Error.WriteLine($psDump.Output)
            }
            $logDump = Invoke-Compose -Arguments @('logs', '--no-color') -AllowFailure -MergeStderr
            if ($logDump.Output) {
                [Console]::Error.WriteLine($logDump.Output)
            }
        }
        Write-Log "Cleaning up isolated stack '$ProjectName' (down -v --remove-orphans)..."
        $downRes = Invoke-Compose -Arguments @('down', '-v', '--remove-orphans') -AllowFailure -MergeStderr
        if ($downRes.ExitCode -ne 0) {
            [Console]::Error.WriteLine("[smoke-test] WARNING: Failed to clean up stack $ProjectName.`n$($downRes.Output)")
            if ($ExitCode -eq 0) {
                $ExitCode = 1
            }
        }
    }

    foreach ($key in $SavedEnv.Keys) {
        [System.Environment]::SetEnvironmentVariable($key, $SavedEnv[$key], 'Process')
    }
}

exit $ExitCode
