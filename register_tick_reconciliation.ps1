<#
.SYNOPSIS
Регистрирует отдельные почасовые запуски сверки тиков QUIK в Планировщике Windows.
.DESCRIPTION
Задача запускает reconcile_ticks.py --scheduled ежедневно с 08:00 до 00:00
включительно по местному времени Windows. При пропуске задача ждёт следующего часа по расписанию.
Лимит одного процесса составляет 55 минут. Регистрация выполняется с -Enable
для текущего пользователя в папке User, первый запуск выполняется по расписанию.
.PARAMETER Enable
Регистрирует задачу. Без параметра выводит настройки для просмотра.
.PARAMETER NoPause
Завершает работу без ожидания Enter, например при вызове из CMD или тестов.
.PARAMETER PythonPath
Путь к интерпретатору. По умолчанию используется .venv\Scripts\pythonw.exe в проекте.
.PARAMETER DataDir
Каталог недельных баз, совпадающий с --data-dir сборщика.
.PARAMETER SpoolDir
Каталог пакетов, совпадающий с --spool-dir сборщика.
.PARAMETER Timeout
Предел ожидания одного снимка в секундах. По умолчанию 180.
.PARAMETER TaskName
Имя новой задачи в папке User библиотеки Планировщика.
.EXAMPLE
.\register_tick_reconciliation.ps1 -NoPause
.EXAMPLE
.\register_tick_reconciliation.ps1 -Enable -WhatIf -NoPause
.EXAMPLE
.\register_tick_reconciliation.ps1 -Enable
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
    Возвращает абсолютный путь в кавычках для командной строки Windows.
    .PARAMETER Path
    Абсолютный или относительный путь к файлу или каталогу.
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
    if (-not (Test-Path -LiteralPath $PythonPath -PathType Leaf)) {
        throw "Интерпретатор Python не найден по пути $PythonPath."
    }
    $scriptPath = Join-Path $PSScriptRoot 'reconcile_ticks.py'
    if (-not (Test-Path -LiteralPath $scriptPath -PathType Leaf)) {
        throw "Скрипт сверки не найден по пути $scriptPath."
    }

    $folderName = 'User'
    $taskPath = "\$folderName\"
    $taskLocation = "$taskPath$TaskName"
    $start = [datetime]::Today.AddHours(8)
    $python = (Resolve-Path -LiteralPath $PythonPath).ProviderPath
    $arguments = '{0} --scheduled --data-dir {1} --spool-dir {2} --timeout {3}' -f (
        (Format-ProcessPath $scriptPath), (Format-ProcessPath $DataDir), (Format-ProcessPath $SpoolDir), $Timeout
    )

    # Планировщик включает последний повтор на границе окна. Длительность окна
    # в 16 часов даёт запуск в 00:00. StopAtDurationEnd=false позволяет ему завершиться после полуночи.
    $definition = [xml] @'
<Task xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task" version="1.2">
    <RegistrationInfo>
        <Description>Почасовая сверка и догрузка тиков RTS и MIX из QUIK.</Description>
    </RegistrationInfo>
    <Triggers>
        <CalendarTrigger>
            <Repetition>
                <Interval>PT1H</Interval>
                <Duration>PT16H</Duration>
                <StopAtDurationEnd>false</StopAtDurationEnd>
            </Repetition>
            <StartBoundary />
            <ScheduleByDay><DaysInterval>1</DaysInterval></ScheduleByDay>
        </CalendarTrigger>
    </Triggers>
    <Principals>
        <Principal>
            <UserId />
            <LogonType>InteractiveToken</LogonType>
        </Principal>
    </Principals>
    <Settings>
        <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
        <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
        <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
        <StartWhenAvailable>false</StartWhenAvailable>
        <ExecutionTimeLimit>PT55M</ExecutionTimeLimit>
    </Settings>
    <Actions>
        <Exec>
            <Command />
            <Arguments />
            <WorkingDirectory />
        </Exec>
    </Actions>
</Task>
'@
    $trigger = $definition.Task.Triggers.CalendarTrigger
    $trigger.StartBoundary = $start.ToString("yyyy-MM-dd'T'HH:mm:ss", [Globalization.CultureInfo]::InvariantCulture)
    $definition.Task.Principals.Principal.UserId = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
    $definition.Task.Actions.Exec.Command = $python
    $definition.Task.Actions.Exec.Arguments = $arguments
    $definition.Task.Actions.Exec.WorkingDirectory = $PSScriptRoot

    $end = $start.Add([Xml.XmlConvert]::ToTimeSpan($trigger.Repetition.Duration))
    Write-Output "Задача $taskLocation"
    Write-Output "Команда: $python $arguments"
    Write-Output ('Ежедневно с {0:HH:mm} до {1:HH:mm} включительно, интервал {2}.' -f $start, $end, $trigger.Repetition.Interval)
    Write-Output "Лимит запуска $($definition.Task.Settings.ExecutionTimeLimit) (55 минут). При пропуске задача ждёт следующего часа по расписанию."

    if (-not $Enable) {
        Write-Output 'Режим просмотра. Для регистрации запустите скрипт с параметром -Enable.'
    }
    elseif ($PSCmdlet.ShouldProcess($taskLocation, 'Зарегистрировать задачу сверки')) {
        $scheduler = New-Object -ComObject 'Schedule.Service'
        $scheduler.Connect()
        $rootFolder = $scheduler.GetFolder('\')
        if (-not ($rootFolder.GetFolders(0) | Where-Object Name -eq $folderName)) {
            $null = $rootFolder.CreateFolder($folderName, $null)
        }

        $null = Register-ScheduledTask -TaskName $TaskName -TaskPath $taskPath -Xml $definition.OuterXml
        Write-Output "Задача $taskLocation зарегистрирована. Первый запуск состоится по расписанию."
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
