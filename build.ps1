[CmdletBinding()]
param(
  [string]$CargoPath = "cargo",
  [ValidateSet("x86_64-pc-windows-msvc", "x86_64-pc-windows-gnu")]
  [string]$ServerTarget = "x86_64-pc-windows-msvc",
  [ValidateSet("release", "release-size")]
  [string]$ServerProfile = "release",
  [string]$OutputRoot = (Join-Path $PSScriptRoot "dist"),
  [string]$ClientOutputPath,
  [switch]$SkipServer,
  [switch]$SkipClient
)

$ErrorActionPreference = "Stop"

function Resolve-Executable([string]$Requested) {
  if (Test-Path -LiteralPath $Requested -PathType Leaf) {
    return (Resolve-Path -LiteralPath $Requested).Path
  }
  return (Get-Command $Requested -CommandType Application -ErrorAction Stop | Select-Object -First 1).Source
}

function Write-RustNotices($Metadata, [string[]]$RootPackages, [string]$Product, [string]$Destination) {
  $packages = @{}
  $graph = @{}
  $dependencies = New-Object 'System.Collections.Generic.Queue[string]'
  foreach ($package in $metadata.packages) {
    $packages[$package.id] = $package
    if ($package.name -in $RootPackages -and $metadata.workspace_members -contains $package.id) {
      $dependencies.Enqueue($package.id)
    }
  }
  foreach ($node in $metadata.resolve.nodes) { $graph[$node.id] = $node }
  $visited = @{}
  $notices = New-Object System.Text.StringBuilder
  [void]$notices.AppendLine("Third-party runtime components of $Product")
  while ($dependencies.Count -gt 0) {
    $id = $dependencies.Dequeue()
    if ($visited.ContainsKey($id)) { continue }
    $visited[$id] = $true
    foreach ($dependency in $graph[$id].deps) {
      if (@($dependency.dep_kinds | Where-Object { $null -eq $_.kind }).Count -gt 0) {
        $dependencies.Enqueue($dependency.pkg)
      }
    }
    $package = $packages[$id]
    if ($metadata.workspace_members -contains $package.id) { continue }
    [void]$notices.AppendLine()
    [void]$notices.AppendLine("$($package.name) $($package.version) ($($package.license))")
    if ($package.repository) { [void]$notices.AppendLine($package.repository) }
    $directory = Split-Path -Parent $package.manifest_path
    $files = Get-ChildItem -LiteralPath $directory -File | Where-Object {
      $_.Name -match '^(licen[cs]e|copying|copyright|notice)([._-]|$)'
    }
    $licensePaths = @($files | ForEach-Object { $_.FullName })
    if ($package.license_file) { $licensePaths += Join-Path $directory $package.license_file }
    # These source and font assets are compiled into the executable. Their
    # license files are outside the crate root.
    if ($package.name -eq "libwebp-sys") {
      $licensePaths += Join-Path $directory "vendor\COPYING"
      $licensePaths += Join-Path $directory "vendor\PATENTS"
    }
    if ($package.name -eq "epaint_default_fonts") {
      $licensePaths += @(Get-ChildItem -LiteralPath (Join-Path $directory "fonts") -File -Filter "*.txt" |
        ForEach-Object { $_.FullName })
    }
    foreach ($path in ($licensePaths | Sort-Object -Unique)) {
      [void]$notices.AppendLine()
      [void]$notices.AppendLine([IO.Path]::GetFileName($path))
      [void]$notices.AppendLine([IO.File]::ReadAllText($path))
    }
  }
  [IO.File]::WriteAllText($Destination, $notices.ToString(), (New-Object System.Text.UTF8Encoding($false)))
}

function Copy-Default([string]$Source, [string]$Destination) {
  if (-not (Test-Path -LiteralPath $Destination)) {
    # File.Copy's create-new behavior also protects data if another process
    # adds the destination between the existence check and this copy.
    [IO.File]::Copy($Source, $Destination, $false)
  }
}

function Install-Products([array]$Products) {
  $installed = New-Object 'System.Collections.Generic.List[object]'
  try {
    foreach ($product in $Products) {
      [void][IO.Directory]::CreateDirectory($product.Destination)
      foreach ($name in ($product.Executables + @("LICENSE", "THIRD-PARTY-NOTICES.txt"))) {
        $source = Join-Path $product.Stage $name
        $target = Join-Path $product.Destination $name
        $suffix = [guid]::NewGuid().ToString("N")
        $pending = Join-Path $product.Destination ".$name.$suffix.new"
        $backup = Join-Path $product.Destination ".$name.$suffix.previous"
        $hadOriginal = [IO.File]::Exists($target)
        try {
          [IO.File]::Copy($source, $pending, $false)
          if ($hadOriginal) {
            if ((Get-Item -LiteralPath $target -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) {
              throw "Cannot replace linked distribution file $target."
            }
            [IO.File]::Replace($pending, $target, $backup)
          } else {
            [IO.File]::Move($pending, $target)
          }
          $installed.Add(@{Target=$target; Backup=$backup; HadOriginal=$hadOriginal})
        } finally {
          if ([IO.File]::Exists($pending)) { [IO.File]::Delete($pending) }
        }
      }
    }
  } catch {
    for ($index = $installed.Count - 1; $index -ge 0; $index--) {
      $entry = $installed[$index]
      try {
        if ($entry.HadOriginal) {
          [IO.File]::Replace($entry.Backup, $entry.Target, [NullString]::Value)
        } else {
          [IO.File]::Delete($entry.Target)
        }
      } catch {
        Write-Warning "Could not restore $($entry.Target). Previous copy: $($entry.Backup). $($_.Exception.Message)"
      }
    }
    throw
  }
  foreach ($entry in $installed) {
    if ($entry.HadOriginal) { [IO.File]::Delete($entry.Backup) }
  }
}

if ($SkipServer -and $SkipClient) { throw "Select at least one product to build." }

$cargo = Resolve-Executable $CargoPath
$project = (Resolve-Path -LiteralPath $PSScriptRoot).Path
$manifest = Join-Path $project "Cargo.toml"
$output = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($OutputRoot)
$backend = Join-Path $output "PersonalWiki"
$client = if ($ClientOutputPath) {
  $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($ClientOutputPath)
} else {
  Join-Path $output "PersonalWikiClient"
}
if (-not $SkipServer -and -not $SkipClient -and $backend.TrimEnd('\', '/') -eq $client.TrimEnd('\', '/')) {
  throw "The server and client need distinct distribution directories."
}
$tempRoot = [IO.Path]::GetFullPath([IO.Path]::GetTempPath())
$stage = Join-Path $tempRoot ("PersonalWiki-build-" + [guid]::NewGuid().ToString("N"))
$products = @(
  if (-not $SkipServer) {
    @{
      Name = "PersonalWiki and PersonalWikiDBFix"
      Packages = @("wiki-server", "wiki-storage")
      Executables = @("PersonalWiki.exe", "PersonalWikiDBFix.exe")
      Destination = $backend
      Stage = Join-Path $stage "Server"
    }
  }
  if (-not $SkipClient) {
    @{
      Name = "PersonalWikiClient"
      Packages = @("wiki-client")
      Executables = @("PersonalWikiClient.exe")
      Destination = $client
      Stage = Join-Path $stage "Client"
    }
  }
)

New-Item -ItemType Directory -Path $stage | Out-Null
try {
  $buildArgs = @("build", "--locked", "--manifest-path", $manifest, "--profile", $ServerProfile,
    "--target", $ServerTarget)
  foreach ($product in $products) {
    foreach ($package in $product.Packages) { $buildArgs += @("--package", $package) }
    foreach ($exe in $product.Executables) { $buildArgs += @("--bin", [IO.Path]::GetFileNameWithoutExtension($exe)) }
  }
  & $cargo @buildArgs
  if ($LASTEXITCODE -ne 0) { throw "PersonalWiki Rust build failed." }

  $metadataJson = & $cargo metadata --locked --format-version 1 --filter-platform $ServerTarget --manifest-path $manifest
  if ($LASTEXITCODE -ne 0) { throw "Cargo could not locate the build or enumerate runtime packages." }
  $metadata = ($metadataJson -join [Environment]::NewLine) | ConvertFrom-Json
  $binaries = Join-Path (Join-Path $metadata.target_directory $ServerTarget) $ServerProfile
  foreach ($product in $products) {
    [void][IO.Directory]::CreateDirectory($product.Stage)
    foreach ($exe in $product.Executables) {
      Copy-Item -LiteralPath (Join-Path $binaries $exe) -Destination $product.Stage
    }
    Copy-Item -LiteralPath (Join-Path $project "LICENSE") -Destination $product.Stage
    Write-RustNotices $metadata $product.Packages $product.Name (Join-Path $product.Stage "THIRD-PARTY-NOTICES.txt")
  }

  if (-not $SkipServer) {
    foreach ($relative in @("doc", "doc\json", "img", "file")) {
      [void][IO.Directory]::CreateDirectory((Join-Path $backend $relative))
    }
    Copy-Default (Join-Path $project "wikisettings.cfg") (Join-Path $backend "wikisettings.cfg")
    Get-ChildItem -LiteralPath (Join-Path $project "img") -File | ForEach-Object {
      Copy-Default $_.FullName (Join-Path (Join-Path $backend "img") $_.Name)
    }
    $syntaxDoc = -join @([char]0xC704, [char]0xD0A4, "-", [char]0xBB38, [char]0xBC95, "-", [char]0xC124, [char]0xBA85, [char]0xC11C)
    foreach ($relative in @("doc\$syntaxDoc.md", "doc\json\$syntaxDoc.json")) {
      Copy-Default (Join-Path $project $relative) (Join-Path $backend $relative)
    }
  }
  Install-Products $products
} finally {
  if (Test-Path -LiteralPath $stage) {
    $resolvedStage = (Resolve-Path -LiteralPath $stage).Path
    if ([IO.Path]::GetDirectoryName($resolvedStage).TrimEnd('\') -eq $tempRoot.TrimEnd('\') -and
        [IO.Path]::GetFileName($resolvedStage) -match '^PersonalWiki-build-[0-9a-f]{32}$' -and
        -not ((Get-Item -LiteralPath $resolvedStage -Force).Attributes -band [IO.FileAttributes]::ReparsePoint)) {
      Remove-Item -LiteralPath $resolvedStage -Recurse -Force
    }
  }
}

if (-not $SkipServer) {
  Write-Host "Run: $(Join-Path $backend 'PersonalWiki.exe')"
  Write-Host "Fix tool: $(Join-Path $backend 'PersonalWikiDBFix.exe')"
}
if (-not $SkipClient) { Write-Host "Native client: $(Join-Path $client 'PersonalWikiClient.exe')" }
