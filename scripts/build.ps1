<#
.SYNOPSIS
    Собирает готовые архивы плагина Deezer для YaJarvis (arm64 и armv7).
.EXAMPLE
    .\scripts\build.ps1
    $env:ZIG = 'C:\path\to\zig.exe'; .\scripts\build.ps1
#>
param(
    [string[]]$Arches = @('arm64', 'armv7')
)

$ErrorActionPreference = 'Stop'

$root = Split-Path -Parent $PSScriptRoot
$zigExe = if ($env:ZIG) { $env:ZIG } else { (Get-Command zig -ErrorAction Stop).Source }
$pythonExe = (Get-Command python -ErrorAction Stop).Source

$targets = @{
    arm64 = @{ Rust = 'aarch64-unknown-linux-musl'; Zig = 'aarch64-linux-musl'; Cpu = '' }
    armv7 = @{ Rust = 'armv7-unknown-linux-musleabihf'; Zig = 'arm-linux-musleabihf'; Cpu = 'cortex_a7' }
}

$manifestPath = Join-Path $root 'plugin.json'
$manifest = Get-Content -Raw -Encoding UTF8 $manifestPath | ConvertFrom-Json
$binName = $manifest.main

$distRoot = Join-Path $root 'dist'
$toolsDir = Join-Path $distRoot 'tools'
New-Item -ItemType Directory -Force -Path $distRoot, $toolsDir | Out-Null

$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$zigPy = Join-Path $toolsDir 'zig_wrap.py'
[IO.File]::WriteAllText($zigPy, @'
import os
import subprocess
import sys

tool, *args = sys.argv[1:]
command = [os.environ["ZIG"], tool]
if tool == "cc":
    command.extend(["-target", os.environ["DEEZER_ZIG_TARGET"]])
    cpu = os.environ.get("DEEZER_ZIG_CPU")
    if cpu:
        command.append(f"-mcpu={cpu}")
    args = [arg for arg in args if not arg.startswith("--target=") and arg != "-Wl,--fix-cortex-a53-843419"]
sys.exit(subprocess.call(command + args))
'@.Replace("`r`n", "`n"), $utf8NoBom)

$ccCmd = Join-Path $toolsDir 'cc.cmd'
$arCmd = Join-Path $toolsDir 'ar.cmd'
[IO.File]::WriteAllLines($ccCmd, @('@echo off', "`"$pythonExe`" `"%~dp0zig_wrap.py`" cc %*"), $utf8NoBom)
[IO.File]::WriteAllLines($arCmd, @('@echo off', "`"$pythonExe`" `"%~dp0zig_wrap.py`" ar %*"), $utf8NoBom)

Push-Location $root
try {
    $env:ZIG = $zigExe
    $builtZips = @()

    foreach ($arch in $Arches) {
        if (-not $targets.ContainsKey($arch)) {
            throw "Неизвестная архитектура: $arch"
        }
        $t = $targets[$arch]
        $rustTarget = $t.Rust
        $cargoKey = $rustTarget.ToUpper().Replace('-', '_')
        $ccKey = $rustTarget.Replace('-', '_')

        Write-Host "=== Сборка $arch ($rustTarget) ==="
        $env:DEEZER_ZIG_TARGET = $t.Zig
        $env:DEEZER_ZIG_CPU = $t.Cpu
        [Environment]::SetEnvironmentVariable("CARGO_TARGET_${cargoKey}_LINKER", "rust-lld")
        [Environment]::SetEnvironmentVariable("CC_${ccKey}", $ccCmd)
        [Environment]::SetEnvironmentVariable("AR_${ccKey}", $arCmd)
        [Environment]::SetEnvironmentVariable("CARGO_TARGET_${cargoKey}_RUSTFLAGS", "-C target-feature=+crt-static")

        & cargo build --release --target $rustTarget
        if ($LASTEXITCODE -ne 0) { throw "cargo build failed for $arch" }

        $binPath = Join-Path $root "target\$rustTarget\release\$binName"
        if (-not (Test-Path $binPath)) { throw "Не найден собранный бинарник: $binPath" }

        $stageDir = Join-Path $distRoot $arch
        $zipPath = Join-Path $distRoot "jarvis-plugin-$arch.zip"
        if (Test-Path $stageDir) { Remove-Item -Recurse -Force $stageDir }
        if (Test-Path $zipPath) { Remove-Item -Force $zipPath }
        New-Item -ItemType Directory -Force -Path $stageDir | Out-Null

        Copy-Item $binPath (Join-Path $stageDir $binName)

        $archManifest = Get-Content -Raw -Encoding UTF8 $manifestPath | ConvertFrom-Json
        $archManifest.arch = $arch
        $archJson = $archManifest | ConvertTo-Json -Depth 10
        [IO.File]::WriteAllText((Join-Path $stageDir 'plugin.json'), $archJson.Replace("`r`n", "`n") + "`n", $utf8NoBom)

        # Собираем ZIP с Unix-правами 0755 на бинарник и 0644 на plugin.json
        & $pythonExe -c @"
import os, zipfile, stat
stage = r'$stageDir'
out = r'$zipPath'
bin_name = r'$binName'
with zipfile.ZipFile(out, 'w', zipfile.ZIP_DEFLATED) as zf:
    for name in sorted(os.listdir(stage)):
        full = os.path.join(stage, name)
        zi = zipfile.ZipInfo(name)
        zi.compress_type = zipfile.ZIP_DEFLATED
        mode = 0o755 if name == bin_name else 0o644
        zi.external_attr = (stat.S_IFREG | mode) << 16
        with open(full, 'rb') as f:
            zf.writestr(zi, f.read())
"@
        if ($LASTEXITCODE -ne 0) { throw "Не удалось упаковать $zipPath" }
        $builtZips += $zipPath
        Write-Host "Готово: $zipPath"
    }

    # SHA256SUMS
    $sums = foreach ($z in $builtZips) {
        $hash = (Get-FileHash -Algorithm SHA256 $z).Hash.ToLower()
        "$hash  $(Split-Path -Leaf $z)"
    }
    [IO.File]::WriteAllLines((Join-Path $distRoot 'SHA256SUMS'), $sums, $utf8NoBom)
    Write-Host "=== SHA256SUMS ==="
    $sums | ForEach-Object { Write-Host $_ }
} finally {
    Pop-Location
}
