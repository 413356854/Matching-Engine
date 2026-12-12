param(
    [string]$Module,
    [switch]$SkipTests
)
$ErrorActionPreference = 'Stop'
. "$PSScriptRoot\env.ps1"
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    $mvnArgs = @('clean', 'verify')
    if ($SkipTests) { $mvnArgs += '-DskipTests' }
    if ($Module) { $mvnArgs += @('-pl', $Module, '-am') }
    & mvn @mvnArgs
    exit $LASTEXITCODE
}
finally {
    Pop-Location
}