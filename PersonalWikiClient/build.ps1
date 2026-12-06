[CmdletBinding()]
param(
  [string]$CargoPath = "cargo",
  [Alias("ServerTarget")]
  [ValidateSet("x86_64-pc-windows-msvc", "x86_64-pc-windows-gnu")]
  [string]$Target = "x86_64-pc-windows-msvc",
  [Alias("ServerProfile")]
  [ValidateSet("release", "release-size")]
  [string]$Profile = "release",
  [string]$OutputPath = (Join-Path $PSScriptRoot "dist")
)

$ErrorActionPreference = "Stop"
$project = Split-Path -Parent $PSScriptRoot
$build = @{
  CargoPath = $CargoPath
  ServerTarget = $Target
  ServerProfile = $Profile
  ClientOutputPath = $OutputPath
  SkipServer = $true
}
& (Join-Path $project "build.ps1") @build
