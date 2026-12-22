[CmdletBinding()]
param(
    [ValidateSet('api', 'e2e', 'test-all', 'all')]
    [string]$Suite = 'all',
    [switch]$Stress,
    [switch]$SkipComposeUp,
    [switch]$KeepMonitors
)

$ErrorActionPreference = 'Stop'

$UrlMonitorDir = Split-Path -Parent $PSScriptRoot
$EnvFilePath = Join-Path $UrlMonitorDir '.env'

function Parse-DotEnv {
    param([string]$Path)
    $vars = @{}
    if (-not (Test-Path $Path)) {
        return $vars
    }
    Get-Content $Path | Where-Object { $_ -match '^\s*[^#\s][^=]*=' } | ForEach-Object {
        $k, $v = $_ -split '=', 2
        $vars[$k.Trim()] = $v.Trim().Trim([char]34, [char]39)
    }
    return $vars
}

function Wait-HttpOk {
    param(
        [string]$Url,
        [string]$Label,
        [int]$TimeoutSeconds = 120
    )
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        try {
            $resp = Invoke-WebRequest -Uri $Url -Method Get -TimeoutSec 5 -UseBasicParsing
            if ($resp.StatusCode -ge 200 -and $resp.StatusCode -lt 300) {
                Write-Host "[OK] $Label ($Url -> $($resp.StatusCode))"
                return
            }
        } catch {
            # retry until timeout
        }
        Start-Sleep -Seconds 2
    }
    throw "Timed out after ${TimeoutSeconds}s waiting for $Label ($Url)"
}

function Wait-ApiReady {
    param(
        [string]$ContainerName,
        [string]$ManagementPort,
        [string]$FallbackHealthUrl,
        [int]$TimeoutSeconds = 120
    )
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $running = (& docker inspect -f '{{.State.Running}}' $ContainerName 2>$null)
        if ($LASTEXITCODE -eq 0 -and $running -eq 'true') {
            & docker exec $ContainerName curl -fsS "http://localhost:${ManagementPort}/actuator/health" 2>$null | Out-Null
            if ($LASTEXITCODE -eq 0) {
                Write-Host "[OK] Monitor URLs API ($ContainerName internal :$ManagementPort/actuator/health -> 200)"
                return
            }
        } else {
            try {
                $resp = Invoke-WebRequest -Uri $FallbackHealthUrl -Method Get -TimeoutSec 5 -UseBasicParsing
                if ($resp.StatusCode -ge 200 -and $resp.StatusCode -lt 300) {
                    Write-Host "[OK] Monitor URLs API ($FallbackHealthUrl -> $($resp.StatusCode))"
                    return
                }
            } catch {
                # retry until timeout
            }
        }
        Start-Sleep -Seconds 2
    }
    throw "Timed out after ${TimeoutSeconds}s waiting for Monitor URLs API"
}

$dotEnv = Parse-DotEnv -Path $EnvFilePath
$postgresUser = if ($dotEnv.ContainsKey('POSTGRES_USER') -and $dotEnv['POSTGRES_USER']) { $dotEnv['POSTGRES_USER'] } else { 'monitor_user' }
$postgresDb = if ($dotEnv.ContainsKey('POSTGRES_DB') -and $dotEnv['POSTGRES_DB']) { $dotEnv['POSTGRES_DB'] } else { 'monitor_urls' }
$serverPort = if ($dotEnv.ContainsKey('SERVER_PORT') -and $dotEnv['SERVER_PORT']) { $dotEnv['SERVER_PORT'] } else { '8080' }
$managementPort = if ($dotEnv.ContainsKey('MANAGEMENT_SERVER_PORT') -and $dotEnv['MANAGEMENT_SERVER_PORT']) { $dotEnv['MANAGEMENT_SERVER_PORT'] } else { '9091' }
$mockTargetPort = if ($dotEnv.ContainsKey('MOCK_TARGET_PORT') -and $dotEnv['MOCK_TARGET_PORT']) { $dotEnv['MOCK_TARGET_PORT'] } else { '8089' }
$prometheusPort = if ($dotEnv.ContainsKey('PROMETHEUS_PORT') -and $dotEnv['PROMETHEUS_PORT']) { $dotEnv['PROMETHEUS_PORT'] } else { '9090' }

$apiBaseUrl = "http://localhost:$serverPort"
$mockTargetHostUrl = "http://localhost:$mockTargetPort"
$prometheusUrl = "http://localhost:$prometheusPort"

Push-Location $UrlMonitorDir
$syntheticEmail = $null

try {
    if (-not $SkipComposeUp) {
        # Note: Empty PowerShell env vars do NOT override Docker Compose `env_file: .env`.
        # Setting DOCKER_SPRING_PROFILES_ACTIVE=docker,loadtest activates `application-loadtest.properties`,
        # which literally blanks `spring.mail.host=`, `spring.mail.username=`, `spring.mail.password=`
        # and disables `management.health.mail.enabled=false` so outage bursts always use LoggingEmailSender.
        $env:DOCKER_SPRING_PROFILES_ACTIVE = 'docker,loadtest'
        $env:MAIL_USERNAME = ''
        $env:MAIL_PASSWORD = ''

        Write-Host 'Starting Docker Compose (app + observability + loadtest) with DOCKER_SPRING_PROFILES_ACTIVE=docker,loadtest...'
        & docker compose -f Docker.yml --profile app --profile observability --profile loadtest up -d --build postgres redis kafka prometheus grafana mock-target api
        if ($LASTEXITCODE -ne 0) {
            throw "docker compose up failed with exit code $LASTEXITCODE"
        }
    }

    Wait-ApiReady -ContainerName 'monitor-urls-api' -ManagementPort $managementPort -FallbackHealthUrl "$apiBaseUrl/actuator/health" -TimeoutSeconds 120
    Wait-HttpOk -Url "$mockTargetHostUrl/health" -Label 'Mock Target (nginx:8089)' -TimeoutSeconds 60
    Wait-HttpOk -Url "$prometheusUrl/-/healthy" -Label 'Prometheus' -TimeoutSeconds 60

    $runGuid = [Guid]::NewGuid().ToString('N').Substring(0, 12)
    $syntheticEmail = "loadtest-$runGuid@loadtest.local"
    $syntheticPassword = 'LoadTest!' + [Guid]::NewGuid().ToString('N').Substring(0, 16)

    Write-Host "Registering ephemeral loadtest user $syntheticEmail..."
    $registerBody = @{ email = $syntheticEmail; password = $syntheticPassword } | ConvertTo-Json -Compress
    [void](Invoke-RestMethod -Method Post -Uri "$apiBaseUrl/api/v1/auth/register" -ContentType 'application/json' -Body $registerBody)

    Write-Host "Verifying $syntheticEmail in PostgreSQL ($postgresDb)..."
    & docker exec monitor-urls-postgres psql -U $postgresUser -d $postgresDb -v ON_ERROR_STOP=1 -c "UPDATE users SET email_verified = true WHERE email = '$syntheticEmail';" | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to mark synthetic user verified in PostgreSQL (exit $LASTEXITCODE)"
    }

    $loginBody = @{ email = $syntheticEmail; password = $syntheticPassword } | ConvertTo-Json -Compress
    $loginResp = Invoke-RestMethod -Method Post -Uri "$apiBaseUrl/api/v1/auth/login" -ContentType 'application/json' -Body $loginBody
    $accessToken = $loginResp.accessToken
    if (-not $accessToken) {
        throw 'Auth login returned empty accessToken'
    }

    $scripts = switch ($Suite) {
        'api'      { @('api-crud.js') }
        'test-all' { @('test-all-burst.js') }
        'e2e'      { @('pipeline-e2e.js') }
        'all'      { @('api-crud.js', 'test-all-burst.js', 'pipeline-e2e.js') }
    }

    $k6Exe = Get-Command k6 -ErrorAction SilentlyContinue
    $stressStr = if ($Stress) { 'true' } else { 'false' }
    $keepStr = if ($KeepMonitors) { 'true' } else { 'false' }

    foreach ($script in $scripts) {
        Write-Host "=== Running k6 suite: k6/$script (STRESS=$stressStr) ==="
        if ($k6Exe) {
            $env:API_BASE_URL = $apiBaseUrl
            $env:PROMETHEUS_URL = $prometheusUrl
            $env:MOCK_TARGET_URL = 'http://mock-target:8089'
            $env:K6_EMAIL = $syntheticEmail
            $env:K6_PASSWORD = $syntheticPassword
            $env:K6_ACCESS_TOKEN = $accessToken
            $env:STRESS = $stressStr
            $env:KEEP_MONITORS = $keepStr

            & k6 run (Join-Path 'k6' $script)
            if ($LASTEXITCODE -ne 0) {
                throw "k6 suite $script failed with exit code $LASTEXITCODE"
            }
        } else {
            Write-Host 'Local k6.exe not found; falling back to grafana/k6 Docker Compose profile...'
            & docker compose -f Docker.yml --profile k6 run --rm --no-deps `
                -e API_BASE_URL=http://api:8080 `
                -e PROMETHEUS_URL=http://prometheus:9090 `
                -e MOCK_TARGET_URL=http://mock-target:8089 `
                -e K6_EMAIL=$syntheticEmail `
                -e K6_PASSWORD=$syntheticPassword `
                -e K6_ACCESS_TOKEN=$accessToken `
                -e STRESS=$stressStr `
                -e KEEP_MONITORS=$keepStr `
                k6 run "/scripts/$script"
            if ($LASTEXITCODE -ne 0) {
                throw "Docker k6 suite $script failed with exit code $LASTEXITCODE"
            }
        }
    }

    Write-Host '=== All requested k6 load tests PASSED ==='
} finally {
    if ($syntheticEmail -and -not $KeepMonitors) {
        try {
            Write-Host "Cleaning up synthetic user $syntheticEmail..."
            & docker exec monitor-urls-postgres psql -U $postgresUser -d $postgresDb -c "DELETE FROM users WHERE email = '$syntheticEmail';" | Out-Null
        } catch {
            Write-Warning "Failed to delete synthetic user ${syntheticEmail}: $_"
        }
    }
    Pop-Location
}
