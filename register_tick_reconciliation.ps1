<#
.SYNOPSIS
Готовит локальную задачу Windows для ежечасной сверки и догрузки тиков.
.DESCRIPTION
По умолчанию выводит команду и каталоги. С -Enable регистрирует задачу
в папке User библиотеки Планировщика для текущего пользователя и запускает
проверку. Создаёт папку при необходимости. Планировщик запускает отдельный
процесс сверки каждый час и показывает время следующего запуска.
Прежняя задача с постоянным процессом обновляется при повторном запуске с -Enable.
В интерактивной консоли ждёт Enter после вывода, в том числе при ошибке.
.PARAMETER Enable
Регистрирует и запускает задачу. -WhatIf показывает действие без регистрации.
.PARAMETER NoPause
Завершает работу без ожидания Enter, например при запуске из другого скрипта.
.PARAMETER PythonPath
Путь к интерпретатору. По умолчанию используется pythonw.exe из .venv проекта.
.PARAMETER DataDir
Каталог недельных баз, совпадающий с --data-dir сборщика.
.PARAMETER SpoolDir
Каталог пакетов, совпадающий с --spool-dir сборщика.
.PARAMETER Timeout
Предел ожидания одного снимка в секундах. По умолчанию 180.
.PARAMETER TaskName
Имя задачи в папке User библиотеки Планировщика Windows.
.EXAMPLE
.\register_tick_reconciliation.ps1
.EXAMPLE
.\register_tick_reconciliation.ps1 -Enable -WhatIf
.EXAMPLE
.\register_tick_reconciliation.ps1 -Enable -WhatIf -NoPause
.EXAMPLE
.\register_tick_reconciliation.ps1 -Enable -DataDir 'C:\data_quote\tick_data' -SpoolDir '.\spool'
#>
[CmdletBinding(SupportsShouldProcess)]
param(
    [switch] $Enable,
    [switch] $NoPause,
    [string] $PythonPath,
    [string] $DataDir = 'C:\data_quote\tick_data',
    [string] $SpoolDir,
    [ValidateRange(1, 3599)]
    [int] $Timeout = 180,
    [ValidateNotNullOrEmpty()]
    [string] $TaskName = 'QUIK Tick Reconciliation'
)

$ErrorActionPreference = 'Stop'

function Format-ProcessPath {
    <#
    .SYNOPSIS
    Заключает абсолютный путь Path в кавычки для командной строки Windows.
    .PARAMETER Path
    Исходный абсолютный или относительный путь.
    .OUTPUTS
    System.String
    #>
    param([Parameter(Mandatory)][string] $Path)

    $absolute = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Path)
    if ($absolute.Contains('"')) {
        throw 'Путь содержит недопустимую кавычку.'
    }
    return '"' + ($absolute -replace '[\\]+$', '$0$0') + '"'
}

$failed = $false
try {
    if (-not $PSBoundParameters.ContainsKey('PythonPath')) {
        $PythonPath = Join-Path $PSScriptRoot '.venv\Scripts\pythonw.exe'
    }
    if (-not $PSBoundParameters.ContainsKey('SpoolDir')) {
        $SpoolDir = Join-Path $PSScriptRoot 'spool'
    }
    $python = (Resolve-Path -LiteralPath $PythonPath).ProviderPath
    $scriptPath = Join-Path $PSScriptRoot 'reconcile_ticks.py'
    $folderName = 'User'
    $taskPath = "\$folderName\"
    $taskLocation = "$taskPath$TaskName"
    $scriptArgument = Format-ProcessPath $scriptPath
    $options = '--data-dir {0} --spool-dir {1} --timeout {2}' -f (
        (Format-ProcessPath $DataDir), (Format-ProcessPath $SpoolDir), $Timeout
    )
    $taskArguments = "$scriptArgument --scheduled $options"
    $legacyArguments = "$scriptArgument --watch $options"
    $interval = New-TimeSpan -Hours 1
    $intervalXml = [System.Xml.XmlConvert]::ToString($interval)
    Write-Output "Задача $taskLocation"
    Write-Output "$python $taskArguments"
    Write-Output "Интервал между запусками $intervalXml (1 час)."

    if (-not $Enable) {
        Write-Output 'Режим просмотра. Для регистрации запустите скрипт с параметром -Enable.'
    }
    elseif ($PSCmdlet.ShouldProcess($taskLocation, 'Зарегистрировать и запустить сверку')) {
        $account = [Security.Principal.WindowsIdentity]::GetCurrent().Name
        $existing = Get-ScheduledTask -TaskName $TaskName -TaskPath $taskPath -ErrorAction SilentlyContinue
        $upgradeLegacy = $false
        $replaceTrigger = $false
        if ($existing) {
            $action = $existing.Actions
            if ($action.Count -ne 1 -or $action.Execute -ne $python -or
                $action.Arguments -notin @($taskArguments, $legacyArguments)) {
                throw 'Задача с этим именем имеет другие параметры. Укажите свободное имя в -TaskName.'
            }
            $upgradeLegacy = $action.Arguments -eq $legacyArguments
            $triggers = @($existing.Triggers)
            $replaceTrigger = $triggers.Count -ne 1 -or
                $triggers[0].CimClass.CimClassName -ne 'MSFT_TaskTimeTrigger' -or
                $triggers[0].Repetition.Interval -ne $intervalXml -or
                -not $triggers[0].Enabled -or $triggers[0].EndBoundary -or $triggers[0].Repetition.Duration
        }
        if (-not $existing -or $upgradeLegacy -or $replaceTrigger) {
            $action = New-ScheduledTaskAction -Execute $python -Argument $taskArguments -WorkingDirectory $PSScriptRoot
            $trigger = New-ScheduledTaskTrigger -Once -At ((Get-Date) + $interval) -RepetitionInterval $interval `
                -RepetitionDuration (New-TimeSpan -Days 1)
            # Пустая длительность в определении задачи означает повторение без ограничения по сроку.
            $trigger.Repetition.Duration = $null
        }
        if ($existing -and ($upgradeLegacy -or $replaceTrigger)) {
            $null = Set-ScheduledTask -TaskName $TaskName -TaskPath $taskPath -Action $action -Trigger $trigger
            $existing = Get-ScheduledTask -TaskName $TaskName -TaskPath $taskPath
            if ($upgradeLegacy -and $existing.State -in @('Running', 'Queued')) {
                Stop-ScheduledTask -TaskName $TaskName -TaskPath $taskPath
                $deadline = (Get-Date).AddSeconds(20)
                do {
                    Start-Sleep -Milliseconds 250
                    $existing = Get-ScheduledTask -TaskName $TaskName -TaskPath $taskPath
                } while ($existing.State -in @('Running', 'Queued') -and (Get-Date) -lt $deadline)
                if ($existing.State -in @('Running', 'Queued')) {
                    throw 'Определение обновлено. Предыдущий процесс сверки ещё завершает работу.'
                }
            }
        }
        elseif (-not $existing) {
            $principal = New-ScheduledTaskPrincipal -UserId $account -LogonType Interactive
            $settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew `
                -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable `
                -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)
            $scheduler = New-Object -ComObject 'Schedule.Service'
            $scheduler.Connect()
            $rootFolder = $scheduler.GetFolder('\')
            $folders = $rootFolder.GetFolders(0)
            if (-not ($folders | Where-Object Name -eq $folderName)) {
                $null = $rootFolder.CreateFolder($folderName, $null)
            }
            $existing = Register-ScheduledTask -TaskName $TaskName -TaskPath $taskPath -Action $action -Trigger $trigger `
                -Principal $principal -Settings $settings -Description 'Ежечасная сверка и догрузка тиков RTS и MIX из QUIK.'
        }
        if ($existing.State -eq 'Disabled') {
            Enable-ScheduledTask -TaskName $TaskName -TaskPath $taskPath | Out-Null
        }
        if ($existing.State -ne 'Running') {
            Start-ScheduledTask -TaskName $TaskName -TaskPath $taskPath
        }
        Write-Output "Настройка задачи $taskLocation завершена."
    }
}
catch {
    $failed = $true
    Write-Error -ErrorRecord $_ -ErrorAction Continue
}
finally {
    if (-not $NoPause -and $Host.Name -eq 'ConsoleHost' -and [Environment]::UserInteractive `
        -and -not [Console]::IsInputRedirected -and -not [Console]::IsOutputRedirected `
        -and [Environment]::GetCommandLineArgs() -notcontains '-NonInteractive') {
        $null = Read-Host 'Нажмите Enter, чтобы завершить работу скрипта'
    }
}
if ($failed) {
    exit 1
}
