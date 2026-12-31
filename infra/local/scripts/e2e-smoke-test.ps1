Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ComposeFile = [System.IO.Path]::GetFullPath((Join-Path $ScriptDir '..\compose.yaml'))

$ProjectName = if ($env:E2E_COMPOSE_PROJECT_NAME) { $env:E2E_COMPOSE_PROJECT_NAME } else { "cosm-local-e2e-$PID" }
$PostgresPort = if ($env:E2E_POSTGRES_PORT) { $env:E2E_POSTGRES_PORT } else { '25432' }
$GcsPort = if ($env:E2E_GCS_PORT) { $env:E2E_GCS_PORT } else { '24443' }
$PubSubPort = if ($env:E2E_PUBSUB_PORT) { $env:E2E_PUBSUB_PORT } else { '28085' }
$ClamdPort = if ($env:E2E_CLAMD_PORT) { $env:E2E_CLAMD_PORT } else { '23310' }
$IngestionApiPort = if ($env:E2E_INGESTION_API_PORT) { $env:E2E_INGESTION_API_PORT } else { '28080' }
$ConversionWorkerPort = if ($env:E2E_CONVERSION_WORKER_PORT) { $env:E2E_CONVERSION_WORKER_PORT } else { '28081' }
$DistributionServicePort = if ($env:E2E_DISTRIBUTION_SERVICE_PORT) { $env:E2E_DISTRIBUTION_SERVICE_PORT } else { '28082' }
$VirusScanWorkerPort = if ($env:E2E_VIRUS_SCAN_WORKER_PORT) { $env:E2E_VIRUS_SCAN_WORKER_PORT } else { '28083' }
$WebPort = if ($env:E2E_WEB_PORT) { $env:E2E_WEB_PORT } else { '23000' }
$WaitTimeoutSeconds = if ($env:E2E_WAIT_TIMEOUT_SECONDS) { [int]$env:E2E_WAIT_TIMEOUT_SECONDS } else { 180 }
$NoBuild = ($env:E2E_NO_BUILD -eq '1')

$DefaultSpaceId = '00000000-0000-0000-0000-000000000001'
# Solid RGB 640x480 PNG (1587 bytes, zlib level 9) embedded so no external image tool is required.
$SamplePngB64 = 'iVBORw0KGgoAAAANSUhEUgAAAoAAAAHgCAIAAAC6s0uzAAAF+klEQVR42u3VMQ0AAAgEsZeDRCQiCxewNKmCWy7VAwAciwQAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAYMAqAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwACAAQOAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAIABA4ABA4ABAwAGDAAGDAAYMAAYMABgwABgwACAAQOAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAIABA4ABA4ABAwAGDAAGDAAYMAAYMABgwABgwACAAQOAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAIABA4ABA4ABqwAABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMAAYMABgwABgwAGDAAGDAAIABA4ABAwAGDAAGDAAGDAAYMAAYMABgwABgwACAAQOAAQMABgwABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMAAYMABgwABgwAGDAAGDAAIABA4ABAwAGDAAGDAAGDAAYMAAYMABgwABgwACAAQOAAQMABgwABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMAAYMABgwABgwAGDAAGDAAIABA4ABAwAGDAAGDAAGDAAYMAAYMABgwABgwACAAQOAAQMABgwABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMAAYsAQAYMAAYMABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwABgwAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMAAYMABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwABgwAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMAAYMABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAGDAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwABgwAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMAAYsAoAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAYMAAgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAGDAAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwABgwACAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAYMAqAIABA4ABAwAGDAAGDAAYMAAYMABgwABgwACAAQOAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAIABA4ABA4ABAwAGDAAGDAAYMAAYMABgwABgwACAAQOAAQOAAQMABgwABgwAGDAAGDAAYMAAYMAAgAEDgAEDgAEDAAYMAAYMABgwABgwAGDAAGDAAIABA8C/BeFp4trnM94UAAAAAElFTkSuQmCC'

# Pin canonical defaults so local infra/local/.env customizations cannot affect E2E assertions.
$E2eEnv = [ordered]@{
    POSTGRES_PORT                         = $PostgresPort
    GCS_PORT                              = $GcsPort
    PUBSUB_PORT                           = $PubSubPort
    CLAMD_PORT                            = $ClamdPort
    INGESTION_API_PORT                    = $IngestionApiPort
    CONVERSION_WORKER_PORT                = $ConversionWorkerPort
    DISTRIBUTION_SERVICE_PORT             = $DistributionServicePort
    VIRUS_SCAN_WORKER_PORT                = $VirusScanWorkerPort
    WEB_PORT                              = $WebPort
    INIT_WAIT_TIMEOUT_SECONDS             = "$WaitTimeoutSeconds"
    POSTGRES_DB                           = 'cosm'
    POSTGRES_USER                         = 'cosm'
    POSTGRES_PASSWORD                     = 'cosm_local_dev'
    GCP_PROJECT_ID                        = 'cosm-local'
    GCS_PUBLIC_BASE_URL                   = "http://localhost:$GcsPort"
    GCS_PUBLIC_HOST                       = "localhost:$GcsPort"
    GCS_BUCKET_QUARANTINE                 = 'cosm-quarantine-local'
    GCS_BUCKET_VERIFIED                   = 'cosm-verified-local'
    CLAMAV_NO_FRESHCLAMD                  = 'true'
    CLAMD_STREAM_MAX_LENGTH               = '25M'
    PUBSUB_TOPIC_CONVERSION_JOBS          = 'cosm-conversion-jobs'
    PUBSUB_SUBSCRIPTION_CONVERSION_JOBS   = 'cosm-conversion-jobs-worker'
    PUBSUB_TOPIC_CONVERSION_JOBS_DLQ      = 'cosm-conversion-jobs-dlq'
    PUBSUB_SUBSCRIPTION_CONVERSION_JOBS_DLQ = 'cosm-conversion-jobs-dlq-ingestion'
    PUBSUB_JOBS_ACK_DEADLINE_SECONDS      = '60'
    PUBSUB_JOBS_MAX_DELIVERY_ATTEMPTS     = '5'
    PUBSUB_TOPIC_CONVERSION_RESULTS       = 'cosm-conversion-results'
    PUBSUB_SUBSCRIPTION_CONVERSION_RESULTS = 'cosm-conversion-results-ingestion'
    PUBSUB_TOPIC_QUARANTINE_EVENTS        = 'cosm-quarantine-events'
    PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS = 'cosm-quarantine-events-worker'
    PUBSUB_TOPIC_QUARANTINE_EVENTS_DLQ    = 'cosm-quarantine-events-dlq'
    PUBSUB_SUBSCRIPTION_QUARANTINE_EVENTS_DLQ = 'cosm-quarantine-events-dlq-ingestion'
    PUBSUB_QUARANTINE_ACK_DEADLINE_SECONDS = '60'
    PUBSUB_QUARANTINE_MAX_DELIVERY_ATTEMPTS = '5'
    PUBSUB_TOPIC_SCAN_RESULTS             = 'cosm-scan-results'
    PUBSUB_SUBSCRIPTION_SCAN_RESULTS      = 'cosm-scan-results-ingestion'
    COSM_DEFAULT_SPACE_ID                 = $DefaultSpaceId
}

$SavedEnv = @{}
$StackStarted = $false
$TestPassed = $false
$ExitCode = 0
$TmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ("cosm-e2e-" + $PID + "-" + [guid]::NewGuid().ToString('N').Substring(0, 8))

function Write-Log {
    param([string]$Message)
    Write-Output "[e2e-smoke] $Message"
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
    $fullArgs = @('compose', '-p', $ProjectName, '-f', $ComposeFile, '--profile', 'app') + $Arguments
    return Invoke-Docker -Arguments $fullArgs -AllowFailure:$AllowFailure -MergeStderr:$MergeStderr
}

function Assert-PngDimensions {
    param(
        [string]$Path,
        [int]$ExpectedWidth,
        [int]$ExpectedHeight
    )
    $bytes = [System.IO.File]::ReadAllBytes($Path)
    if ($bytes.Length -lt 24) {
        throw "PNG verification failed for '$Path': file too short ($($bytes.Length) bytes)."
    }
    $sig = [System.BitConverter]::ToString($bytes[0..7])
    if ($sig -ne '89-50-4E-47-0D-0A-1A-0A') {
        throw "PNG verification failed for '$Path': invalid signature ($sig)."
    }
    $ihdr = [System.Text.Encoding]::ASCII.GetString($bytes[12..15])
    if ($ihdr -ne 'IHDR') {
        throw "PNG verification failed for '$Path': missing IHDR chunk (got '$ihdr')."
    }
    $w = [System.BitConverter]::ToUInt32([byte[]]@($bytes[19], $bytes[18], $bytes[17], $bytes[16]), 0)
    $h = [System.BitConverter]::ToUInt32([byte[]]@($bytes[23], $bytes[22], $bytes[21], $bytes[20]), 0)
    if ($w -ne $ExpectedWidth -or $h -ne $ExpectedHeight) {
        throw "PNG verification failed for '$Path': expected ${ExpectedWidth}x${ExpectedHeight}, got ${w}x${h}."
    }
    Write-Log "Verified PNG '$Path' dimensions: ${w}x${h}."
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
    if (-not (Get-Command curl.exe -ErrorAction SilentlyContinue)) {
        throw "Required command 'curl.exe' is not available on PATH."
    }
    if ($ProjectName -eq 'cosm-local') {
        throw "E2E_COMPOSE_PROJECT_NAME must not be 'cosm-local' to protect the local dev stack."
    }

    New-Item -ItemType Directory -Force -Path $TmpDir | Out-Null

    foreach ($key in $E2eEnv.Keys) {
        $SavedEnv[$key] = [System.Environment]::GetEnvironmentVariable($key, 'Process')
        [System.Environment]::SetEnvironmentVariable($key, $E2eEnv[$key], 'Process')
    }

    Write-Log "Project: $ProjectName (pg=$PostgresPort, gcs=$GcsPort, pubsub=$PubSubPort, clamd=$ClamdPort, ing=$IngestionApiPort, worker=$ConversionWorkerPort, dist=$DistributionServicePort, scan=$VirusScanWorkerPort, web=$WebPort)"

    Write-Log '1/9 Checking Docker Compose configuration (--profile app)...'
    [void](Invoke-Compose -Arguments @('config', '-q') -MergeStderr)

    Write-Log '2/9 Starting isolated full E2E Compose stack...'
    $StackStarted = $true
    $upArgs = if ($NoBuild) { @('up', '-d', '--no-build') } else { @('up', '-d', '--build') }
    [void](Invoke-Compose -Arguments $upArgs -MergeStderr)

    Write-Log '3/9 Waiting for all infra and app services to become healthy...'
    Wait-ForHealthy -Service 'postgres'
    Wait-ForHealthy -Service 'pubsub-emulator'
    Wait-ForHealthy -Service 'clamav'
    Wait-ForInitExit
    Wait-ForHealthy -Service 'ingestion-api'
    Wait-ForHealthy -Service 'conversion-worker'
    Wait-ForHealthy -Service 'virus-scan-worker'
    Wait-ForHealthy -Service 'distribution-service'
    Wait-ForHealthy -Service 'web'

    Write-Log '4/9 Checking host-published health endpoints and Web UI root page...'
    $ingHealth = & curl.exe -fsS --connect-timeout 5 --max-time 10 "http://localhost:${IngestionApiPort}/actuator/health"
    if ($ingHealth -notmatch '"status"\s*:\s*"UP"') { throw "Ingestion API health check did not return UP: $ingHealth" }
    $workerHealth = & curl.exe -fsS --connect-timeout 5 --max-time 10 "http://localhost:${ConversionWorkerPort}/health"
    if ($workerHealth -notmatch '"service"\s*:\s*"conversion-worker"') { throw "Conversion Worker health mismatch: $workerHealth" }
    $scanHealth = & curl.exe -fsS --connect-timeout 5 --max-time 10 "http://localhost:${VirusScanWorkerPort}/health"
    if ($scanHealth -notmatch '"service"\s*:\s*"virus-scan-worker"') { throw "Virus Scan Worker health mismatch: $scanHealth" }
    $distHealth = & curl.exe -fsS --connect-timeout 5 --max-time 10 "http://localhost:${DistributionServicePort}/health"
    if ($distHealth -notmatch '"service"\s*:\s*"distribution-service"') { throw "Distribution Service health mismatch: $distHealth" }
    $webHealth = & curl.exe -fsS --connect-timeout 5 --max-time 10 "http://localhost:${WebPort}/api/health"
    if ($webHealth -notmatch '"service"\s*:\s*"web"') { throw "Web UI health mismatch: $webHealth" }

    $homeHtmlPath = Join-Path $TmpDir 'home.html'
    $homeStatus = & curl.exe -sS --connect-timeout 5 --max-time 10 -o $homeHtmlPath -w '%{http_code}' "http://localhost:${WebPort}/"
    if ($homeStatus -ne '200') { throw "Web UI GET / returned HTTP $homeStatus (expected 200)." }
    $homeHtml = [System.IO.File]::ReadAllText($homeHtmlPath, [System.Text.Encoding]::UTF8)
    if ($homeHtml -notmatch 'COSM' -or $homeHtml -notmatch [regex]::Escape($DefaultSpaceId)) {
        throw 'Web UI GET / missing expected COSM heading or default Space ID.'
    }
    Write-Log 'Verified all health endpoints and Web UI root page.'

    Write-Log '5/9 Verifying Distribution Service rejects non-read method (POST -> 405)...'
    $postStatus = & curl.exe -sS --connect-timeout 5 --max-time 10 -o NUL -w '%{http_code}' -X POST "http://localhost:${DistributionServicePort}/api/v1/spaces/${DefaultSpaceId}/objects/${DefaultSpaceId}/types/original"
    if ($postStatus -ne '405') { throw "Distribution Service POST returned HTTP $postStatus (expected 405)." }
    Write-Log 'Verified Distribution Service returned 405 Method Not Allowed for POST.'

    Write-Log '6/9 Uploading 640x480 PNG fixture via Web UI Route Handler...'
    $samplePng = Join-Path $TmpDir 'sample-640x480.png'
    [System.IO.File]::WriteAllBytes($samplePng, [System.Convert]::FromBase64String($SamplePngB64))
    Assert-PngDimensions -Path $samplePng -ExpectedWidth 640 -ExpectedHeight 480

    $uploadBodyPath = Join-Path $TmpDir 'upload.json'
    $uploadStatus = & curl.exe -sS --connect-timeout 5 --max-time 30 -o $uploadBodyPath -w '%{http_code}' `
        -X POST "http://localhost:${WebPort}/api/spaces/${DefaultSpaceId}/objects" `
        -F "file=@${samplePng};type=image/png"
    $uploadBody = [System.IO.File]::ReadAllText($uploadBodyPath, [System.Text.Encoding]::UTF8)
    if ($uploadStatus -ne '201') {
        throw "Upload via Web UI returned HTTP $uploadStatus (expected 201): $uploadBody"
    }
    $created = $uploadBody | ConvertFrom-Json
    $objectId = [string]$created.id
    if (-not $objectId) { throw "Failed to extract objectId from upload response: $uploadBody" }
    Write-Log "Uploaded objectId=$objectId (HTTP 201)."

    Write-Log '7/9 Polling Ingestion API until thumbnail_png reaches ready...'
    $thumbStatus = 'pending'
    $elapsed = 0
    $pollTimeout = 60
    while ($elapsed -lt $pollTimeout) {
        $detailJson = & curl.exe -fsS --connect-timeout 5 --max-time 10 "http://localhost:${IngestionApiPort}/api/v1/spaces/${DefaultSpaceId}/objects/${objectId}"
        $detail = ($detailJson -join "`n") | ConvertFrom-Json
        $thumb = $detail.types | Where-Object { $_.typeName -eq 'thumbnail_png' } | Select-Object -First 1
        $thumbStatus = if ($thumb) { [string]$thumb.status } else { '' }
        if ($thumbStatus -eq 'ready') { break }
        if ($thumbStatus -eq 'failed') {
            throw "thumbnail_png conversion entered failed state: $($thumb.errorMessage)"
        }
        Start-Sleep -Seconds 1
        $elapsed++
    }
    if ($thumbStatus -ne 'ready') {
        throw "Timed out waiting for thumbnail_png=ready (last status='$thumbStatus')."
    }
    Write-Log "Ingestion API reported thumbnail_png=ready (${elapsed}s)."

    $webListJson = & curl.exe -fsS --connect-timeout 5 --max-time 10 "http://localhost:${WebPort}/api/spaces/${DefaultSpaceId}/objects"
    $webList = ($webListJson -join "`n") | ConvertFrom-Json
    $webItem = $webList | Where-Object { $_.id -eq $objectId } | Select-Object -First 1
    $webThumb = if ($webItem) { $webItem.types | Where-Object { $_.typeName -eq 'thumbnail_png' } | Select-Object -First 1 } else { $null }
    if (-not $webThumb -or $webThumb.status -ne 'ready') {
        throw "Web UI objects list did not report thumbnail_png=ready for objectId=$objectId."
    }
    Write-Log 'Verified Web UI objects proxy also reports thumbnail_png=ready.'

    Write-Log '8/9 Verifying original (640x480) and thumbnail_png (320x240) from Distribution Service...'
    $distOrig = Join-Path $TmpDir 'dist-original.png'
    $distOrigHdr = Join-Path $TmpDir 'dist-original.hdr'
    $distThumb = Join-Path $TmpDir 'dist-thumbnail.png'
    $distThumbHdr = Join-Path $TmpDir 'dist-thumbnail.hdr'

    $code = & curl.exe -sS --connect-timeout 5 --max-time 15 -o $distOrig -D $distOrigHdr -w '%{http_code}' `
        "http://localhost:${DistributionServicePort}/api/v1/spaces/${DefaultSpaceId}/objects/${objectId}/types/original"
    if ($code -ne '200') { throw "Distribution Service original returned HTTP $code (expected 200)." }
    if ((Get-Content -Raw $distOrigHdr) -notmatch '(?im)^content-type:\s*image/png') {
        throw 'Distribution Service original Content-Type is not image/png.'
    }
    Assert-PngDimensions -Path $distOrig -ExpectedWidth 640 -ExpectedHeight 480

    $code = & curl.exe -sS --connect-timeout 5 --max-time 15 -o $distThumb -D $distThumbHdr -w '%{http_code}' `
        "http://localhost:${DistributionServicePort}/api/v1/spaces/${DefaultSpaceId}/objects/${objectId}/types/thumbnail_png"
    if ($code -ne '200') { throw "Distribution Service thumbnail_png returned HTTP $code (expected 200)." }
    if ((Get-Content -Raw $distThumbHdr) -notmatch '(?im)^content-type:\s*image/png') {
        throw 'Distribution Service thumbnail_png Content-Type is not image/png.'
    }
    Assert-PngDimensions -Path $distThumb -ExpectedWidth 320 -ExpectedHeight 240

    Write-Log '9/9 Verifying original (640x480) and thumbnail_png (320x240) via Web UI media proxy...'
    $webOrig = Join-Path $TmpDir 'web-original.png'
    $webThumb = Join-Path $TmpDir 'web-thumbnail.png'

    $code = & curl.exe -sS --connect-timeout 5 --max-time 15 -o $webThumb -w '%{http_code}' `
        "http://localhost:${WebPort}/api/media/${DefaultSpaceId}/${objectId}/thumbnail_png"
    if ($code -ne '200') { throw "Web UI media proxy thumbnail_png returned HTTP $code (expected 200)." }
    Assert-PngDimensions -Path $webThumb -ExpectedWidth 320 -ExpectedHeight 240

    $code = & curl.exe -sS --connect-timeout 5 --max-time 15 -o $webOrig -w '%{http_code}' `
        "http://localhost:${WebPort}/api/media/${DefaultSpaceId}/${objectId}/original"
    if ($code -ne '200') { throw "Web UI media proxy original returned HTTP $code (expected 200)." }
    Assert-PngDimensions -Path $webOrig -ExpectedWidth 640 -ExpectedHeight 480

    $TestPassed = $true
    Write-Log 'All E2E smoke tests passed.'
} catch {
    $ExitCode = 1
    [Console]::Error.WriteLine("[e2e-smoke] ERROR: $($_.Exception.Message)")
} finally {
    if ($StackStarted) {
        if (-not $TestPassed) {
            [Console]::Error.WriteLine('[e2e-smoke] E2E smoke test failed; dumping container status and logs...')
            $psDump = Invoke-Compose -Arguments @('ps', '-a') -AllowFailure -MergeStderr
            if ($psDump.Output) {
                [Console]::Error.WriteLine($psDump.Output)
            }
            $logDump = Invoke-Compose -Arguments @('logs', '--no-color') -AllowFailure -MergeStderr
            if ($logDump.Output) {
                [Console]::Error.WriteLine($logDump.Output)
            }
        }
        $downArgs = if ($NoBuild) {
            @('down', '-v', '--remove-orphans')
        } else {
            @('down', '-v', '--remove-orphans', '--rmi', 'local')
        }
        Write-Log "Cleaning up isolated E2E stack '$ProjectName' ($($downArgs -join ' '))..."
        $downRes = Invoke-Compose -Arguments $downArgs -AllowFailure -MergeStderr
        if ($downRes.ExitCode -ne 0) {
            [Console]::Error.WriteLine("[e2e-smoke] WARNING: Failed to clean up stack $ProjectName.`n$($downRes.Output)")
            if ($ExitCode -eq 0) {
                $ExitCode = 1
            }
        }
    }

    if (Test-Path $TmpDir) {
        Remove-Item -Recurse -Force -ErrorAction SilentlyContinue $TmpDir
    }

    foreach ($key in $SavedEnv.Keys) {
        [System.Environment]::SetEnvironmentVariable($key, $SavedEnv[$key], 'Process')
    }
}

exit $ExitCode
