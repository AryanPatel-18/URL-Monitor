[CmdletBinding()]
param(
    [ValidateSet('cold-stop', 'snapshot')]
    [string]$ConsistencyMode = 'cold-stop',
    [string]$OutputDir,
    [string[]]$ComposeFiles = @('Docker.yml', 'Docker.prod.yml'),
    [string]$VolumeName,
    [string]$PostgresContainer = 'monitor-urls-postgres'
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

function Resolve-ComposeFileArgs {
    param([string[]]$Files)
    $expanded = @()
    foreach ($entry in $Files) {
        foreach ($part in ($entry -split ',')) {
            $trimmed = $part.Trim()
            if ($trimmed) {
                $expanded += $trimmed
            }
        }
    }
    if ($expanded.Count -eq 0) {
        throw 'At least one Docker Compose file must be specified.'
    }
    $args = @()
    foreach ($file in $expanded) {
        $fullPath = if ([System.IO.Path]::IsPathRooted($file)) { $file } else { Join-Path $UrlMonitorDir $file }
        if (-not (Test-Path $fullPath)) {
            throw "Compose file not found: $fullPath"
        }
        $args += '-f'
        $args += $fullPath
    }
    return $args
}

function Resolve-PostgresVolume {
    param(
        [string]$ExplicitVolume,
        [string]$ContainerName
    )
    if ($ExplicitVolume) {
        $prevErrorAction = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        try {
            & docker volume inspect $ExplicitVolume *> $null
            $inspectExitCode = $LASTEXITCODE
        } finally {
            $ErrorActionPreference = $prevErrorAction
        }
        if ($inspectExitCode -ne 0) {
            throw "Specified Docker volume '$ExplicitVolume' was not found."
        }
        return $ExplicitVolume
    }

    $prevErrorAction = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $mountsJson = (& docker inspect -f '{{json .Mounts}}' $ContainerName 2>$null)
        if ($LASTEXITCODE -eq 0 -and $mountsJson) {
            $mounts = $mountsJson | ConvertFrom-Json
            $pgMount = $mounts | Where-Object { $_.Destination -eq '/var/lib/postgresql/data' } | Select-Object -First 1
            if ($pgMount -and $pgMount.Name) {
                return $pgMount.Name.Trim()
            }
        }
    } finally {
        $ErrorActionPreference = $prevErrorAction
    }

    $candidates = @(& docker volume ls --format '{{.Name}}' | Where-Object { $_ -eq 'postgres_data' -or $_ -like '*_postgres_data' })
    if ($LASTEXITCODE -ne 0) {
        throw 'Failed to list Docker volumes.'
    }
    if ($candidates.Count -eq 1) {
        return $candidates[0].Trim()
    }
    if ($candidates.Count -gt 1) {
        throw "Multiple postgres_data volumes found ($($candidates -join ', ')). Pass -VolumeName explicitly."
    }
    throw "Could not resolve PostgreSQL volume from container '$ContainerName' or Docker volumes. Pass -VolumeName explicitly."
}

$dotEnv = Parse-DotEnv -Path $EnvFilePath
$pgUser = if ($env:POSTGRES_USER) {
    $env:POSTGRES_USER
} elseif ($dotEnv.ContainsKey('POSTGRES_USER') -and $dotEnv['POSTGRES_USER']) {
    $dotEnv['POSTGRES_USER']
} else {
    'monitor_user'
}
$pgDb = if ($env:POSTGRES_DB) {
    $env:POSTGRES_DB
} elseif ($dotEnv.ContainsKey('POSTGRES_DB') -and $dotEnv['POSTGRES_DB']) {
    $dotEnv['POSTGRES_DB']
} else {
    'monitor_urls'
}
$activeKeyVersion = if ($env:APP_ENCRYPTION_ACTIVE_KEY_VERSION) {
    $env:APP_ENCRYPTION_ACTIVE_KEY_VERSION
} elseif ($dotEnv.ContainsKey('APP_ENCRYPTION_ACTIVE_KEY_VERSION') -and $dotEnv['APP_ENCRYPTION_ACTIVE_KEY_VERSION']) {
    $dotEnv['APP_ENCRYPTION_ACTIVE_KEY_VERSION']
} else {
    '1'
}

if (-not $OutputDir) {
    $OutputDir = if ($dotEnv.ContainsKey('BACKUP_OUTPUT_DIR') -and $dotEnv['BACKUP_OUTPUT_DIR']) {
        $candidate = $dotEnv['BACKUP_OUTPUT_DIR']
        if ([System.IO.Path]::IsPathRooted($candidate)) { $candidate } else { Join-Path $UrlMonitorDir $candidate }
    } else {
        Join-Path $UrlMonitorDir 'backups'
    }
}
New-Item -ItemType Directory -Force -Path $OutputDir | Out-Null
$resolvedOutputDir = (Resolve-Path $OutputDir).Path

$timestamp = (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssZ')
$archiveName = "postgres-data-${ConsistencyMode}-${timestamp}.tar.gz"
$archivePath = Join-Path $resolvedOutputDir $archiveName
$shaPath = "${archivePath}.sha256"
$manifestPath = "${archivePath}.manifest.txt"

Push-Location $UrlMonitorDir
$stoppedWriters = @()
$stoppedPostgres = $false
$composeArgs = @()

try {
    if ($ConsistencyMode -eq 'snapshot') {
        Write-Warning 'SNAPSHOT MODE: This mode MUST ONLY target a pre-frozen atomic storage-layer snapshot (LVM/ZFS/EBS) — NEVER a live mutating PostgreSQL data volume! Copying a live mutating volume causes physical page corruption.'
        if (-not $VolumeName) {
            throw 'In snapshot mode, -VolumeName must be specified explicitly pointing to the pre-frozen atomic snapshot volume.'
        }
        $resolvedVolume = Resolve-PostgresVolume -ExplicitVolume $VolumeName -ContainerName $PostgresContainer
    } else {
        $composeArgs = Resolve-ComposeFileArgs -Files $ComposeFiles
        $resolvedVolume = Resolve-PostgresVolume -ExplicitVolume $VolumeName -ContainerName $PostgresContainer

        $prevErrorAction = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        try {
            $runningServices = @(& docker compose @composeArgs ps --services --status running)
            $psExitCode = $LASTEXITCODE
        } finally {
            $ErrorActionPreference = $prevErrorAction
        }
        if ($psExitCode -ne 0) {
            throw "docker compose ps failed with exit code $psExitCode; refusing to proceed with cold-stop backup."
        }

        $writerPriority = @('api', 'outbox', 'scheduler', 'worker', 'result', 'notification')
        $stoppedWriters = @($writerPriority | Where-Object { $runningServices -contains $_ })
        $stoppedPostgres = ($runningServices -contains 'postgres')

        if ($stoppedWriters.Count -gt 0) {
            Write-Host "[C-7 cold-stop] Stopping writer role services: $($stoppedWriters -join ', ')..."
            & docker compose @composeArgs stop @stoppedWriters
            if ($LASTEXITCODE -ne 0) {
                throw "Failed to stop writer services (exit code $LASTEXITCODE)."
            }
        }
        if ($stoppedPostgres) {
            Write-Host '[C-7 cold-stop] Stopping postgres cleanly to flush data files...'
            & docker compose @composeArgs stop postgres
            if ($LASTEXITCODE -ne 0) {
                throw "Failed to stop postgres (exit code $LASTEXITCODE)."
            }
        }

        $prevErrorAction = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        try {
            $pgRunning = (& docker inspect -f '{{.State.Running}}' $PostgresContainer 2>$null)
            $pgInspectExitCode = $LASTEXITCODE
        } finally {
            $ErrorActionPreference = $prevErrorAction
        }
        if ($pgInspectExitCode -eq 0 -and $pgRunning -and $pgRunning.Trim() -eq 'true') {
            throw "PostgreSQL container '$PostgresContainer' is still running; refusing cold-stop tar."
        }
    }

    Write-Host "[C-7 $ConsistencyMode] Archiving raw volume '$resolvedVolume' -> $archivePath ..."
    & docker run --rm `
        -v "${resolvedVolume}:/source:ro" `
        -v "${resolvedOutputDir}:/backup" `
        alpine:3.21 `
        tar -czf "/backup/${archiveName}" -C /source .
    if ($LASTEXITCODE -ne 0) {
        throw "Raw volume tar archive failed with exit code $LASTEXITCODE."
    }

    $sha256Hex = (Get-FileHash -Algorithm SHA256 -Path $archivePath).Hash.ToLowerInvariant()
    $shaLine = "$sha256Hex  $archiveName`n"
    [System.IO.File]::WriteAllText($shaPath, $shaLine, [System.Text.UTF8Encoding]::new($false))

    $manifestLines = @(
        "created_utc=$timestamp"
        "policy=C-7-Option-B-raw-volume-only"
        "consistency_mode=$ConsistencyMode"
        "volume_name=$resolvedVolume"
        "archive_file=$archiveName"
        "sha256=$sha256Hex"
        "retention_policy=7-daily,4-weekly"
        "rpo_target=<=24h"
        "rto_target=<=30m"
        "app_encryption_active_key_version=$activeKeyVersion"
        "key_cobackup_required=Co-archive encrypted APP_ENCRYPTION_KEYS + APP_ENCRYPTION_ACTIVE_KEY_VERSION offline alongside this volume archive (D-JSONB). Raw keys are never written here."
    ) -join "`n"
    [System.IO.File]::WriteAllText($manifestPath, "$manifestLines`n", [System.Text.UTF8Encoding]::new($false))

    Write-Host "[OK] Volume archive created: $archivePath"
    Write-Host "[OK] SHA-256 checksum written: $shaPath ($sha256Hex)"
    Write-Host "[OK] Backup manifest written: $manifestPath"
    Write-Host ''
    Write-Host 'IMPORTANT (D-JSONB / C-7 Option B):'
    Write-Host "  1. Co-backup encrypted APP_ENCRYPTION_KEYS and APP_ENCRYPTION_ACTIVE_KEY_VERSION (active=$activeKeyVersion) to off-host encrypted storage alongside this archive."
    Write-Host '  2. Restoring postgres_data without the matching key version(s) permanently breaks decryption of stored request_config secrets.'
    Write-Host '  3. Copy archive, .sha256, and .manifest.txt off-host (daily 02:00 UTC cadence; retain 7 daily / 4 weekly).'
} finally {
    if ($ConsistencyMode -eq 'cold-stop' -and $composeArgs.Count -gt 0) {
        if ($stoppedPostgres) {
            Write-Host '[C-7 cold-stop] Restarting postgres...'
            & docker compose @composeArgs start postgres
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "Failed to restart postgres cleanly (exit code $LASTEXITCODE)."
            } else {
                $pgReady = $false
                $prevErrorAction = $ErrorActionPreference
                $ErrorActionPreference = 'Continue'
                try {
                    for ($attempt = 1; $attempt -le 30; $attempt++) {
                        & docker exec $PostgresContainer pg_isready -U $pgUser -d $pgDb *> $null
                        if ($LASTEXITCODE -eq 0) {
                            $pgReady = $true
                            break
                        }
                        Start-Sleep -Seconds 1
                    }
                } finally {
                    $ErrorActionPreference = $prevErrorAction
                }
                if (-not $pgReady) {
                    Write-Warning "PostgreSQL container '$PostgresContainer' did not report pg_isready within 30s before starting writer roles."
                }
            }
        }
        if ($stoppedWriters.Count -gt 0) {
            Write-Host "[C-7 cold-stop] Restarting previously running role services: $($stoppedWriters -join ', ')..."
            & docker compose @composeArgs start @stoppedWriters
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "Failed to restart writer role services (exit code $LASTEXITCODE)."
            }
        }
    }
    Pop-Location
}
