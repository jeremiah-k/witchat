# Dot-source so PATH persists in this PowerShell session:
#   . .\scripts\use-rust.ps1
# Run inside a child scope so $ErrorActionPreference and helper locals do not
# leak into the caller's session; $env:Path is process-scoped and persists.
& {
    $ErrorActionPreference = "Stop"
    $cargoHome = if ($env:CARGO_HOME) { $env:CARGO_HOME } else { Join-Path $env:USERPROFILE ".cargo" }
    $bin = Join-Path $cargoHome "bin"
    $cargo = Join-Path $bin "cargo.exe"
    if (-not (Test-Path $cargo)) {
        throw "cargo.exe not found at $cargo. Install rustup from https://rustup.rs then open a new terminal."
    }
    if (($env:Path -split ';') -notcontains $bin) {
        $env:Path = "$bin;$env:Path"
    }
    Write-Host "cargo: $((Get-Command cargo -ErrorAction Stop).Source)"
    & $cargo --version
    if ($LASTEXITCODE -ne 0) { throw "cargo --version failed (exit $LASTEXITCODE)" }
}
