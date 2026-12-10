# Build ZeroTrack Native Desktop/C SDK dynamic library for Windows x64 (`zerotrack_sdk.dll`).
# Usage: pwsh sdks/native/build_native.ps1
$ErrorActionPreference = "Stop"

$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..\..")
Set-Location $RepoRoot

$env:RUSTC_WRAPPER = ""
cargo build -p zerotrack-sdk-native --target x86_64-pc-windows-msvc --release

$OutDir = Join-Path $RepoRoot "sdks\native\dist\windows-x64"
$IncDir = Join-Path $RepoRoot "sdks\native\dist\include"
New-Item -ItemType Directory -Force -Path $OutDir, $IncDir | Out-Null

Copy-Item "target\x86_64-pc-windows-msvc\release\zerotrack_sdk.dll" $OutDir -Force
if (Test-Path "target\x86_64-pc-windows-msvc\release\zerotrack_sdk.dll.lib") {
    Copy-Item "target\x86_64-pc-windows-msvc\release\zerotrack_sdk.dll.lib" $OutDir -Force
}
Copy-Item "sdks\native\include\zerotrack_sdk.h" $IncDir -Force

Get-FileHash (Join-Path $OutDir "zerotrack_sdk.dll") -Algorithm SHA256 | Format-List
