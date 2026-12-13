param(
    [ValidatePattern('^v[0-9]+\.[0-9]+\.[0-9]+$')]
    [string]$Tag = 'v1.0.0',
    [string]$AssetsDirectory,
    [string]$InstallDirectory = $env:ROZECTL_INSTALL_DIR
)

$ErrorActionPreference = 'Stop'
if (-not [Runtime.InteropServices.RuntimeInformation]::IsOSPlatform([Runtime.InteropServices.OSPlatform]::Windows) -or
    [Runtime.InteropServices.RuntimeInformation]::OSArchitecture -ne 'X64') {
    throw 'This installer requires Windows x86-64.'
}
if (-not $InstallDirectory) {
    $cargoHome = if ($env:CARGO_HOME) { $env:CARGO_HOME } else { Join-Path $HOME '.cargo' }
    $InstallDirectory = Join-Path $cargoHome 'bin'
}
$bin = (New-Item -ItemType Directory -Force -Path $InstallDirectory).FullName
$work = (New-Item -ItemType Directory -Path (Join-Path $bin ('.rozectl-install-' + [guid]::NewGuid().ToString('N')))).FullName
$archive = 'rozectl-windows-x86_64.zip'

try {
    foreach ($asset in @($archive, 'SHA256SUMS')) {
        $destination = Join-Path $work $asset
        if ($AssetsDirectory) {
            Copy-Item -LiteralPath (Join-Path $AssetsDirectory $asset) -Destination $destination
        } else {
            Invoke-WebRequest -Uri "https://github.com/roze-team/roze/releases/download/$Tag/$asset" -OutFile $destination
        }
    }
    $hashes = @(Get-Content -LiteralPath (Join-Path $work 'SHA256SUMS') | ForEach-Object {
        if ($_ -cmatch '^([a-f0-9]{64}) [ *]rozectl-windows-x86_64\.zip$') { $Matches[1] }
    })
    $zip = Join-Path $work $archive
    if ($hashes.Count -ne 1 -or (Get-FileHash -LiteralPath $zip -Algorithm SHA256).Hash -ne $hashes[0]) {
        throw "SHA-256 verification failed for $archive."
    }
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $opened = [IO.Compression.ZipFile]::OpenRead($zip)
    $staged = Join-Path $work 'rozectl.exe'
    try {
        $entry = $opened.GetEntry('rozectl.exe')
        if (-not $entry) { throw 'The archive is missing rozectl.exe.' }
        [IO.Compression.ZipFileExtensions]::ExtractToFile($entry, $staged)
    } finally {
        $opened.Dispose()
    }
    $version = & $staged --version
    if ($LASTEXITCODE -ne 0 -or $version -cne "rozectl $($Tag.Substring(1))") {
        throw "The binary version does not match $Tag."
    }

    $target = Join-Path $bin 'rozectl.exe'
    if (Test-Path -LiteralPath $target -PathType Leaf) {
        $backup = Join-Path $bin ('.rozectl-previous-' + [guid]::NewGuid().ToString('N') + '.exe')
        for ($attempt = 1; ; $attempt++) {
            try {
                [IO.File]::Replace($staged, $target, $backup)
                break
            } catch {
                # A recently scanned executable can briefly have an open non-shareable handle.
                $cause = $_.Exception.InnerException
                if ($cause -isnot [IO.IOException] -or ($cause.HResult -band 0xffff) -notin @(32, 33)) {
                    throw
                }
                if ($attempt -eq 10) {
                    throw "Could not replace $target because it is in use. Close any running rozectl processes and retry."
                }
                Start-Sleep -Milliseconds 300
            }
        }
        Write-Output "Previous executable saved at $backup"
    } else {
        [IO.File]::Move($staged, $target)
    }
    Write-Output "Installed $Tag at $target"
    & $target --version
    if ($LASTEXITCODE -ne 0) { throw 'The installed CLI failed to start.' }
} finally {
    foreach ($file in @('rozectl.exe', $archive, 'SHA256SUMS')) {
        $path = Join-Path $work $file
        if (Test-Path -LiteralPath $path) { Remove-Item -LiteralPath $path }
    }
    Remove-Item -LiteralPath $work
}
