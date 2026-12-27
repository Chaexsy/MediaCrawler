[CmdletBinding()]
param([Parameter(Mandatory)][ValidateSet('install','start','stop','status','uninstall')][string]$Action)
$ErrorActionPreference = 'Stop'
$taskName = 'Glimmer-Douyin-PC'
$project = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..\..')).Path
$appDir = Join-Path $env:LOCALAPPDATA 'Glimmer'
$python = Join-Path $project '.venv\Scripts\python.exe'
$pythonw = Join-Path $project '.venv\Scripts\pythonw.exe'
$currentUser = [System.Security.Principal.WindowsIdentity]::GetCurrent()
$existing = Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
if ($existing -and ($existing.Actions.Execute -ne $pythonw -or $existing.Actions.Arguments -ne '-m douyin_pc')) {
    throw 'Another task is using the Glimmer task name.'
}
switch ($Action) {
    'install' {
        if (-not (Test-Path -LiteralPath $pythonw)) { throw 'Run uv sync --frozen first.' }
        if (-not (Test-Path -LiteralPath $appDir)) {
            New-Item -ItemType Directory -Path $appDir | Out-Null
        }
        if ((Get-Item -LiteralPath $appDir).Attributes -band [IO.FileAttributes]::ReparsePoint) {
            throw 'Glimmer directory must be a local directory.'
        }
        $sid = '*' + $currentUser.User.Value + ':(OI)(CI)F'
        & icacls.exe $appDir /inheritance:r /grant:r $sid '*S-1-5-18:(OI)(CI)F' | Out-Null
        if ($LASTEXITCODE) { throw 'Unable to restrict device directory.' }
        Push-Location -LiteralPath $project
        try {
            & $python -c "from importlib.metadata import version; from tools.browser_environment import PLAYWRIGHT_VERSION; assert version('playwright') == PLAYWRIGHT_VERSION"
            if ($LASTEXITCODE) { throw 'Playwright must match uv.lock.' }
            & $python -m playwright install --no-shell chromium
            if ($LASTEXITCODE) { throw 'Chromium installation failed.' }
            & $python -c "import asyncio; from tools.browser_environment import diagnose, browser_ready; env = asyncio.run(diagnose()); print(env.get('playwright'), env.get('browser'), env.get('checks')); raise SystemExit(0 if browser_ready(env) else 1)"
            if ($LASTEXITCODE) { throw 'Chromium runtime verification failed.' }
            & $python -m douyin_pc --pair
            if ($LASTEXITCODE) { throw 'Device pairing failed.' }
        } finally { Pop-Location }
        $launch = New-ScheduledTaskAction -Execute $pythonw -Argument '-m douyin_pc' -WorkingDirectory $project
        $trigger = New-ScheduledTaskTrigger -AtLogOn -User $currentUser.Name
        $principal = New-ScheduledTaskPrincipal -UserId $currentUser.Name -LogonType Interactive -RunLevel Limited
        $settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -ExecutionTimeLimit ([TimeSpan]::Zero) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable
        Register-ScheduledTask -TaskName $taskName -Action $launch -Settings $settings -Trigger $trigger -Principal $principal -Force | Out-Null
        Start-ScheduledTask -TaskName $taskName
    }
    'start' { Start-ScheduledTask -TaskName $taskName }
    'stop' { Stop-ScheduledTask -TaskName $taskName }
    'status' {
        if (-not $existing) { Write-Output 'Not installed'; return }
        $existing | Select-Object TaskName,State
        $state = Join-Path $appDir 'status.json'
        if ($existing.State -eq 'Running' -and (Test-Path -LiteralPath $state)) {
            Get-Content -LiteralPath $state -Raw | ConvertFrom-Json | Format-List
        }
    }
    'uninstall' {
        if ($existing) {
            Stop-ScheduledTask -TaskName $taskName
            Unregister-ScheduledTask -TaskName $taskName -Confirm:$false
        }
    }
}
