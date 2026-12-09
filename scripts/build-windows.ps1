$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

function Resolve-Cargo {
    $cmd = Get-Command cargo -ErrorAction SilentlyContinue
    if ($cmd) { return $cmd.Source }
    $homeDir = if ($env:CARGO_HOME) { $env:CARGO_HOME } else { Join-Path $env:USERPROFILE ".cargo" }
    $exe = Join-Path $homeDir "bin\cargo.exe"
    if (Test-Path $exe) { return $exe }
    throw "cargo not found. Run: . .\scripts\use-rust.ps1  (or install rustup from https://rustup.rs)"
}

$cargo = Resolve-Cargo
$cargoBin = Split-Path -Parent $cargo
if (($env:Path -split ';') -notcontains $cargoBin) {
    $env:Path = "$cargoBin;$env:Path"
}

& $cargo test --locked --workspace
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

& $cargo build --locked -p litchat-app --release
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$metaJson = & $cargo metadata --locked --format-version 1 --no-deps
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
$meta = ($metaJson | Out-String) | ConvertFrom-Json
$exe = Join-Path $meta.target_directory "release\litchat.exe"
$out = Join-Path $root "dist\windows"

& $cargo run --locked -q -p litchat-xtask -- dist $exe $out
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Get-ChildItem $out | Select-Object Name, Length, LastWriteTime
Write-Host "Portable binary: dist\windows\litchat.exe (verify: Get-FileHash dist\windows\litchat.exe; compare with litchat.exe.sha256)"
