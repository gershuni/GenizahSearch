# Publish one signed generation of the research data (scripts/publish_data_release.py).
# Run on the publisher's machine with gh signed in. Re-run it after any interruption:
# each step does only what is left. Add -Prune once verify_data_release.py passes.
param(
    [Parameter(Mandatory = $true)][string]$Dir,
    [switch]$Prune
)
$ErrorActionPreference = 'Stop'
$pyArgs = @('scripts/publish_data_release.py', '--dir', $Dir)
if ($Prune) { $pyArgs += '--prune' }
python @pyArgs
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
python scripts/verify_data_release.py
exit $LASTEXITCODE
