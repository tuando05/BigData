<#
.SYNOPSIS
    Sao lưu và khôi phục các named volume quan trọng của BigLearning.

.EXAMPLE
    .\scripts\backup_volumes.ps1 -Action backup
    .\scripts\backup_volumes.ps1 -Action restore -BackupDir backups\20261203_094500
#>
param(
    [Parameter(Mandatory = $false)]
    [ValidateSet("backup", "restore")]
    [string]$Action = "backup",

    [Parameter(Mandatory = $false)]
    [string]$BackupDir
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Push-Location $root
try {
    $volumes = @(
        "biglearning_postgres_data",
        "biglearning_hive_metastore_data",
        "biglearning_nifi_conf"
    )

    if ($Action -eq "backup") {
        $stamp = Get-Date -Format "yyyyMMdd_HHmmss"
        $targetDir = if ($BackupDir) { $BackupDir } else { Join-Path $root "backups\$stamp" }
        New-Item -ItemType Directory -Force -Path $targetDir | Out-Null
        $absTarget = (Resolve-Path $targetDir).Path

        foreach ($vol in $volumes) {
            docker volume inspect $vol *> $null
            if ($LASTEXITCODE -ne 0) {
                Write-Host "[backup] Bỏ qua '$vol' (chưa tồn tại)." -ForegroundColor Yellow
                continue
            }
            $archive = "$vol.tar.gz"
            Write-Host "[backup] Đang nén $vol -> $archive ..." -ForegroundColor Cyan
            docker run --rm -v "${vol}:/data:ro" -v "${absTarget}:/backup" alpine `
                tar czf "/backup/$archive" -C /data .
            if ($LASTEXITCODE -ne 0) { throw "Sao lưu volume '$vol' thất bại" }
        }
        Write-Host "[backup] Hoàn tất tại: $absTarget" -ForegroundColor Green
    }
    elseif ($Action -eq "restore") {
        if (-not $BackupDir) {
            $latest = Get-ChildItem (Join-Path $root "backups") -Directory -ErrorAction SilentlyContinue |
                Sort-Object Name -Descending | Select-Object -First 1
            if (-not $latest) { throw "Không tìm thấy thư mục backup nào trong .\backups\" }
            $BackupDir = $latest.FullName
        }
        $absSource = (Resolve-Path $BackupDir).Path
        Write-Host "[restore] Nguồn khôi phục: $absSource" -ForegroundColor Yellow
        Write-Host "[restore] Đang dừng các container dùng chung volume..." -ForegroundColor Yellow
        docker compose stop postgres-db hive-metastore hive-metastore-postgresql hive-server nifi

        foreach ($vol in $volumes) {
            $archivePath = Join-Path $absSource "$vol.tar.gz"
            if (-not (Test-Path $archivePath)) {
                Write-Host "[restore] Không có $vol.tar.gz, bỏ qua." -ForegroundColor Yellow
                continue
            }
            docker volume create $vol *> $null
            Write-Host "[restore] Đang giải nén $vol.tar.gz -> $vol ..." -ForegroundColor Cyan
            docker run --rm -v "${vol}:/data" -v "${absSource}:/backup:ro" alpine `
                sh -c "rm -rf /data/* /data/.[!.]* /data/..?* 2>/dev/null || true; tar xzf /backup/$vol.tar.gz -C /data"
            if ($LASTEXITCODE -ne 0) { throw "Khôi phục volume '$vol' thất bại" }
        }

        Write-Host "[restore] Khởi động lại cụm..." -ForegroundColor Cyan
        docker compose up -d
        Write-Host "[restore] Hoàn tất!" -ForegroundColor Green
    }
}
finally {
    Pop-Location
}
