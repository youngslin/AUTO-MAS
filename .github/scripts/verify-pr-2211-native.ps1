#Requires -Version 7.0
param([Parameter(Mandatory)][string]$TestDir)
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

if (-not $env:GITHUB_ACTIONS -or $env:GITHUB_REPOSITORY -ne 'youngslin/AUTO-MAS' -or $env:GITHUB_REF_NAME -ne 'test/pr-2211-windows-isolation') {
    throw 'Temporary GitHub Windows runner only'
}
$pkg = Join-Path $TestDir 'test-package'
$expectedPython = Join-Path $pkg 'runtime/environment/venv/Scripts/python.exe'
$runtime = Join-Path $pkg 'resources/auto-mas-runtime.exe'
$helpText = & $runtime backend supervise --help
if ($LASTEXITCODE -ne 0 -or ($helpText -join "`n") -notmatch '--reuse-managed-environment') { throw 'Runtime capability missing' }
$uvPath = Join-Path $pkg 'runtime/tools/uv/0.12.3/uv.exe'
$null = New-Item -ItemType Directory -Path (Split-Path -Parent $uvPath) -Force
Copy-Item -LiteralPath (Get-Command uv -CommandType Application | Select-Object -First 1).Source -Destination $uvPath
$env:UV_OFFLINE = '1'
$env:UV_NO_SYNC = '1'
$env:AUTO_MAS_TELEMETRY = 'disabled'
Remove-Item Env:AUTO_MAS_DEVELOPER_AUTOMATION -ErrorAction SilentlyContinue

function Wait-Until([scriptblock] $Condition, [int]$Seconds, [string]$Message) {
    $stop = [DateTime]::UtcNow.AddSeconds($Seconds)
    do {
        $result = & $Condition
        if ($result) { return $result }
        Start-Sleep -Milliseconds 450
    } while ([DateTime]::UtcNow -lt $stop)
    throw $Message
}
function LocalHealth {
    try { Invoke-RestMethod -Uri 'http://127.0.0.1:36164/api/core/health' -TimeoutSec 2 -ErrorAction Stop }
    catch { return $null }
}
function PkgProcesses([string]$Name, [string]$ExpectedPath) {
    @(Get-Process -Name $Name -ErrorAction SilentlyContinue | Where-Object { $_.Path -eq $ExpectedPath })
}
function Start-Launcher([string]$Repo, [string]$Label) {
    $path = Join-Path $Repo 'scripts/dev-backend.ps1'
    Start-Process -FilePath (Get-Command pwsh -CommandType Application | Select-Object -First 1).Source -ArgumentList @('-NoProfile','-File',('"{0}"' -f $path),'Start') -WorkingDirectory $Repo -PassThru -WindowStyle Hidden -RedirectStandardOutput (Join-Path $TestDir "$Label.stdout") -RedirectStandardError (Join-Path $TestDir "$Label.stderr")
}

foreach ($name in 'tree A', 'tree B') {
    $repo = Join-Path $TestDir $name
    git -C $repo config --local automas.backendAppRoot $pkg
    if ($LASTEXITCODE -ne 0) { throw 'Could not register disposable package' }
    $config = Join-Path $repo 'config/frontend_config.json'
    $null = New-Item -ItemType Directory -Path (Split-Path -Parent $config) -Force
    @{ confirmBeforeClose = $false; lastCloseAction = 'quit'; initializedVersion = '5.10.0-beta.1'; Function = @{ IfEnableTelemetry = $false } } | ConvertTo-Json | Set-Content -LiteralPath $config -Encoding utf8
}
foreach ($phase in @(@{ Tree='tree A'; Label='A1' }, @{ Tree='tree B'; Label='B' }, @{ Tree='tree A'; Label='A2' })) {
    $repo = Join-Path $TestDir $phase.Tree
    $label = $phase.Label
    if (LocalHealth) { throw 'Port was not clean before launch' }
    $launcher = Start-Launcher $repo $label
    try {
        $health = Wait-Until {
            if ($launcher.HasExited) {
                Get-Content -LiteralPath (Join-Path $TestDir "$label.stderr") -Tail 30 | Write-Host
                throw "Native Start returned early: $($launcher.ExitCode)"
            }
            $healthResult = LocalHealth
            if ($healthResult -and $healthResult.ready) { return $healthResult }
        } 110 "$label did not bring up an owned backend"
        $exe = Join-Path $pkg 'AUTO-MAS.exe'
        $main = Wait-Until { PkgProcesses 'AUTO-MAS' $exe | Where-Object { $_.MainWindowHandle -ne 0 } | Select-Object -First 1 } 35 "$label has no controllable main window"
        $listener = Get-NetTCPConnection -LocalPort 36164 -State Listen -ErrorAction Stop | Select-Object -First 1
        $backendProcess = Get-CimInstance Win32_Process -Filter "ProcessId=$($listener.OwningProcess)"
        if ($backendProcess.ExecutablePath -ne $expectedPython) {
            # Windows venv redirector may launch the pinned base executable as its child.
            $parent = Get-CimInstance Win32_Process -Filter "ProcessId=$($backendProcess.ParentProcessId)"
            if ($parent.ExecutablePath -ne $expectedPython) { throw "$label backend did not use the shared package interpreter" }
        }
        if (Test-Path -LiteralPath (Join-Path $repo '.venv')) { throw "$label unexpectedly created a worktree venv" }
        if (-not (Test-Path -LiteralPath (Join-Path $repo '.automas-dev-electron/AUTO-MAS-dev') -PathType Container)) { throw "$label has no isolated desktop profile" }
        if ($label -eq 'A1') {
            $second = Start-Launcher (Join-Path $TestDir 'tree B') 'parallel-denied'
            if (-not $second.WaitForExit(25000)) { throw 'Second launcher did not return' }
            if ($second.ExitCode -eq 0 -or (Get-Content -LiteralPath (Join-Path $TestDir 'parallel-denied.stderr') -Raw) -notmatch '已有通过此入口启动的开发实例') { throw 'Second launcher did not fail via the shared mutex' }
            if (-not (LocalHealth)) { throw 'Rejecting B disturbed A' }
            Write-Host 'PASS: concurrent Start refused B without stopping A'
        }
        if (-not $main.CloseMainWindow()) { throw 'Could not request a native window close' }
        if (-not $launcher.WaitForExit(50000) -or $launcher.ExitCode -ne 0) { throw "$label did not exit normally" }
        $null = Wait-Until { -not (LocalHealth) -and -not (PkgProcesses 'auto-mas-runtime' $runtime) } 25 "$label left a Runtime process or responsive port"
        Write-Host "PASS: native Start $label used owned Runtime and shared Python, then shut down"
    } finally {
        if (-not $launcher.HasExited) {
            # This runner is disposable. Kill only the tracked test process tree on an assertion failure.
            taskkill.exe /PID $launcher.Id /T /F | Out-Null
        }
    }
}
