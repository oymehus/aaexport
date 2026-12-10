# Run with Windows PowerShell 5.1 so the offline REST fixture also serves row generation.
# Optionally pass the previous exporter to compare no-date CSVs byte-for-byte.
#requires -PSEdition Desktop
param([string]$BaselineScript)
$ErrorActionPreference = 'Stop'
$exporter = Join-Path $PSScriptRoot '..\aaexport.ps1'
$items = @{}
$histories = @{}
$calls = [Collections.Generic.List[string]]::new()

function Stamp($LocalTime) {
    ([datetime]::Parse($LocalTime, [cultureinfo]::InvariantCulture)).ToUniversalTime().ToString('o')
}

function Edit($When, $Values) { @{ When = $When; Values = $Values } }

function Add-Item($Id, $Created, $State, $Changes = @()) {
    $fields = @{}
    $history = @(Edit $Created @{
        'System.CreatedDate' = Stamp $Created; 'System.WorkItemType' = 'User Story'; 'System.State' = $State
        'System.AreaId' = 1; 'System.AreaPath' = 'Project'; 'System.Title' = "Item $Id"; 'WEF.Column' = 'Ready'
    }) + $Changes
    $histories[$Id] = @(foreach ($change in $history) {
        $change.Values['System.ChangedDate'] = Stamp $change.When
        $delta = @{}
        foreach ($key in $change.Values.Keys) {
            $delta[$key] = @{ oldValue = $fields[$key]; newValue = $change.Values[$key] }
            $fields[$key] = $change.Values[$key]
        }
        [pscustomobject]@{ rev = 1 + $history.IndexOf($change); fields = $delta }
    })
    $items[$Id] = [pscustomobject]@{ id = $Id; fields = $fields }
}

$before = '2023-12-01'
Add-Item 1 '2024-02-01' 'Active'
Add-Item 2 $before 'Shipped' @(Edit '2024-02-08' @{'System.State' = 'Active'})
Add-Item 3 $before 'Active' @(Edit '2024-02-07' @{'System.State' = 'Shipped'; 'WEF.Column' = 'Done'})
Add-Item 4 $before 'Rejected' @(Edit '2024-01-31T23:59:59.999' @{'WEF.Column' = 'Done'})
Add-Item 5 $before 'Shipped' @(Edit '2024-01-20' @{'System.State' = 'Rejected'})
Add-Item 6 $before 'Rejected' @(Edit '2024-01-21' @{'System.Title' = 'Retitled'; 'WEF.Column' = 'Ready'})
Add-Item 7 $before 'Shipped' @(
    (Edit '2024-01-01' @{'System.State' = 'Active'}),
    (Edit '2024-01-15' @{'System.State' = 'Shipped'})
)
Add-Item 8 '2024-01-01' 'Shipped'
Add-Item 9 $before 'Verified'
Add-Item 10 $before 'Rejected'
Add-Item 11 $before 'Retired state' @(Edit '2024-02-06' @{'System.State' = 'Rejected'})
Add-Item 12 $before 'Shipped' @(Edit '2024-01-12' @{'WEF.Done' = $true})
Add-Item 13 $before 'Rejected' @(Edit '2024-01-11' @{'System.BoardColumn' = 'Done'})

function Invoke-RestMethod($Uri, $Method, $Headers, $ContentType, $Body, $ErrorAction) {
    $calls.Add([string]$Uri)
    switch -Regex ($Uri) {
        '/work/boards\?' { return @{value = @(@{name = 'Stories'; url = 'https://fixture.invalid/board'; fields = @{
            columnField = @{referenceName = 'WEF.Column'}; doneField = @{referenceName = 'WEF.Done'}
        }})} }
        '/columns\?' { return @{value = @(@{name = 'Ready'; isSplit = $true}, @{name = 'Done'})} }
        '/classificationnodes/' { return @{id = 1; name = 'Project'} }
        '/wiql\?' { return @{workItems = @($items.Values | Sort-Object { $_.fields.'System.ChangedDate' } -Descending | Select-Object id)} }
        '/workitems\?ids=([\d,]+)&fields=' {
            $ids = $Matches[1] -split ','
            [array]::Reverse($ids)
            return @{value = @($ids | ForEach-Object { $items[[int]$_] })}
        }
        '/workitemtypes/User%20Story/states\?' { return @{value = @(
            @{name = 'Active'; category = 'InProgress'}, @{name = 'Verified'; category = 'Resolved'},
            @{name = 'Shipped'; category = 'Completed'}, @{name = 'Rejected'; category = 'Removed'}
        )} }
        '/workitemtypes/Legacy/states\?' {
            $ex = [Exception]::new('Type no longer exists.')
            $ex | Add-Member -NotePropertyName Response -NotePropertyValue @{StatusCode = 404}
            throw $ex
        }
        '/workitems/(\d+)/updates\?' { return @{value = $histories[[int]$Matches[1]]} }
        '/workitems/(\d+)\?' { return $items[[int]$Matches[1]] }
        default { throw "Unexpected fixture request: $Uri" }
    }
}
function Start-Sleep($Seconds) { throw "Unexpected REST retry for $($calls[-1])" }

$folder = Join-Path ([IO.Path]::GetTempPath()) ([guid]::NewGuid().ToString())
$null = New-Item -ItemType Directory -Path $folder
$out = Join-Path $folder 'export.csv'
$settings = @{Org = 'fixture'; Project = 'Project'; Team = 'Team'; Board = 'Stories'; Pat = 'fixture';
    Output = $out; Format = 'csv'; AreaPaths = 'Project'; WorkItemTypes = 'User Story'}
$january = @{DateFrom = '2024-01-01'; DateTo = '2024-01-31'}

function Run-Export($Options, $ScriptPath = $exporter) {
    $calls.Clear()
    $script:warnings = @(& $ScriptPath @settings @Options 3>&1 6>$null)
}
function Assert-Ids([int[]]$Expected) {
    $actual = @((Import-Csv $out) | ForEach-Object { [int]$_.ID } | Sort-Object)
    if (($actual -join ',') -ne (($Expected | Sort-Object) -join ',')) {
        throw "Expected IDs [$Expected]; got [$actual]."
    }
}

try {
    foreach ($incremental in $false, $true) {
        $noDates = @{IncrementalUpdate = $incremental}
        Run-Export $noDates
        Assert-Ids (1..13)
        if ($warnings -or ($calls -match '/states\?|fields=.*CreatedDate')) { throw 'Date filter ran without dates.' }
        if ($incremental -and ($calls -match '/updates\?')) { throw 'Unchanged no-date cache rows were reprocessed.' }
        if ($BaselineScript) {
            $hash = (Get-FileHash $out).Hash
            $settings.Output = Join-Path $folder 'baseline.csv'
            Run-Export $noDates $BaselineScript
            if ($hash -ne (Get-FileHash $settings.Output).Hash) { throw "No-date output differs (incremental=$incremental)." }
            $settings.Output = $out
        }
    }

    Run-Export ($january + @{IncrementalUpdate = $true})
    Assert-Ids @(3,4,5,7,8,9,11,12,13)
    if ($warnings.Count -ne 1 -or $warnings[0] -notlike '*11*Retired state*') { throw "Unexpected warnings: $warnings" }
    if (($calls -match '/updates\?' -match '/(1|8|9|10)/') -or ($calls -match '/workitems/\d+\?')) {
        throw 'Pre-filter or incremental row reuse did not short-circuit.'
    }
    if (@($calls -match '/states\?').Count -ne 1) { throw 'State mappings were not reused.' }
    $filteredRows = Import-Csv $out | ConvertTo-Csv -NoTypeInformation

    Run-Export $january
    Assert-Ids @(3,4,5,7,8,9,11,12,13)
    if (Compare-Object $filteredRows (Import-Csv $out | ConvertTo-Csv -NoTypeInformation)) { throw 'Full and incremental rows differ.' }
    $row = Import-Csv $out | Where-Object ID -eq 3
    if ($row.State -ne 'Shipped' -or $row.Ready -notlike '2023-12-*' -or $row.Done -notlike '2024-02-*') {
        throw 'Date filtering clipped the exported flow or changed current state.'
    }

    Run-Export ($january + @{HistoryLimit = 2})
    Assert-Ids @(3,11)
    Run-Export @{DateTo = '2023-12-31'}
    Assert-Ids @(2,3,4,5,6,7,9,10,11,12,13)
    Run-Export @{DateTo = '2000-01-01'; IncrementalUpdate = $true}
    Assert-Ids @()
    if ((Get-Content $out).Count -ne 1 -or (Get-Content $out) -notmatch '"ID"') { throw 'Expected a header-only CSV.' }

    $today = [datetime]::Today
    Add-Item 14 ($today.ToString('yyyy-MM-dd')) 'Shipped'
    Add-Item 15 ($today.AddDays(1).ToString('yyyy-MM-dd')) 'Active'
    Run-Export @{DateFrom = $today.ToString('yyyy-MM-dd')}
    Assert-Ids @(1,2,9,14)

    foreach ($invalid in @(@{DateFrom='2024-1-01'}, @{DateTo='2023-02-29'}, @{DateFrom=''}, @{DateFrom='2024-02-01'; DateTo='2024-01-01'})) {
        $rejected = $false
        try { Run-Export $invalid } catch { $rejected = $true }
        if (-not $rejected -or $calls.Count) { throw 'Invalid bounds must fail before any REST request.' }
    }

    Add-Item 16 $before 'Shipped' @(
        (Edit '2023-12-15' @{'System.WorkItemType' = 'Legacy'}),
        (Edit '2024-02-28' @{'System.WorkItemType' = 'User Story'})
    )
    $settings.Format = 'json'
    $settings.Output = Join-Path $folder 'export.json'
    Run-Export @{}
    Run-Export ($january + @{HistoryLimit = 1; IncrementalUpdate = $true})
    $matrix = Get-Content $settings.Output -Raw | ConvertFrom-Json
    if ($matrix.Count -ne 2 -or $matrix[1][0] -ne '16' -or -not ($warnings -like '*16*Legacy*')) {
        throw 'Expected the item with a retired historical type in the incremental JSON export.'
    }

    foreach ($id in 100..299) { Add-Item $id '2024-03-01' 'Active' }
    Run-Export ($january + @{HistoryLimit = 2})
    $matrix = Get-Content $settings.Output -Raw | ConvertFrom-Json
    if ($matrix.Count -ne 3 -or $matrix[1][0] -ne '16' -or $matrix[2][0] -ne '3' -or @($calls -match 'fields=.*CreatedDate').Count -ne 2) {
        throw 'Expected the newest eligible items from the second metadata batch.'
    }
    'Date-window export checks passed.'
} finally {
    foreach ($name in 'export.csv', 'baseline.csv', 'export.json') {
        $file = Join-Path $folder $name
        if (Test-Path -LiteralPath $file) { Remove-Item -LiteralPath $file }
    }
    Remove-Item -LiteralPath $folder
}
