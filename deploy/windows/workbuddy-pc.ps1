param([ValidateSet('install','start','stop','status','uninstall')][string]$Action = 'status')
$ErrorActionPreference = 'Stop'
$name = 'Glimmer-Workbuddy-PC'
$project = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..\..')).Path
$python = Join-Path $project '.venv\Scripts\python.exe'
$pythonw = Join-Path $project '.venv\Scripts\pythonw.exe'
$directory = Join-Path $env:LOCALAPPDATA 'Glimmer\workbuddy'
$user = [System.Security.Principal.WindowsIdentity]::GetCurrent()
$task = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
if ($task -and ($task.Actions.Execute -ne $pythonw -or $task.Actions.Arguments -ne '-m workbuddy_pc')) {
    throw 'A different task already uses this name.'
}
switch ($Action) {
    'install' {
        New-Item -ItemType Directory -Path $directory -Force | Out-Null
        if ((Get-Item -LiteralPath $directory).Attributes -band [IO.FileAttributes]::ReparsePoint) { throw 'Invalid state directory' }
        $sid = '*' + $user.User.Value + ':(OI)(CI)F'
        & icacls.exe $directory /inheritance:r /grant:r $sid '*S-1-5-18:(OI)(CI)F' | Out-Null
        if ($LASTEXITCODE) { throw 'Cannot secure state directory' }
        Push-Location -LiteralPath $project
        try {
            & $python -m workbuddy_pc --pair
            if ($LASTEXITCODE) { throw 'Device pairing failed' }
        } finally { Pop-Location }
        $launch = New-ScheduledTaskAction -Execute $pythonw -Argument '-m workbuddy_pc' -WorkingDirectory $project
        $trigger = New-ScheduledTaskTrigger -AtLogOn -User $user.Name
        $principal = New-ScheduledTaskPrincipal -UserId $user.Name -LogonType Interactive -RunLevel Limited
        $settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -ExecutionTimeLimit ([TimeSpan]::Zero) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable
        Register-ScheduledTask -TaskName $name -Action $launch -Settings $settings -Trigger $trigger -Principal $principal -Force | Out-Null
        Start-ScheduledTask -TaskName $name
    }
    'start' { Start-ScheduledTask -TaskName $name }
    'stop' { Stop-ScheduledTask -TaskName $name }
    'status' {
        if (-not $task) { Write-Output 'Not installed'; return }
        $task | Select-Object TaskName,State
        $state = Join-Path $directory 'status.json'
        if ($task.State -eq 'Running' -and (Test-Path -LiteralPath $state)) {
            Get-Content -LiteralPath $state -Raw | ConvertFrom-Json | Format-List
        }
    }
    'uninstall' {
        if ($task) {
            Stop-ScheduledTask -TaskName $name
            Unregister-ScheduledTask -TaskName $name -Confirm:$false
        }
    }
}
