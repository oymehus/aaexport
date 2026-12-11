# Run with Windows PowerShell 5.1 so the offline REST fixture also serves row generation.
# Optionally pass the previous exporter to compare no-date CSVs byte-for-byte.
#requires -PSEdition Desktop
param([string]$BaselineScript)
$ErrorActionPreference = 'Stop'
$exporter = Join-Path $PSScriptRoot '..\aaexport.ps1'
$items = @{}
$histories = @{}
$calls = [Collections.Generic.List[string]]::new()
$global:StateCategoryVariant = $false
$global:BumpDetailRev = $false
$global:LastWiql = ''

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
    $items[$Id] = [pscustomobject]@{ id = $Id; rev = $history.Count; fields = $fields }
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

# Applies the date-window pre-filter the way Azure DevOps evaluates the WIQL clause.
function Select-ServerCandidates([string]$Query) {
    $all = @($items.Values)
    if ($Query -notmatch "\[System\.ChangedDate\] >= '(\d{4}-\d{2}-\d{2})'") { return $all }
    $cutoff = [datetime]::ParseExact($Matches[1], 'yyyy-MM-dd', [cultureinfo]::InvariantCulture)
    $closed = @{}
    foreach ($match in [regex]::Matches($Query, "\(\[System\.WorkItemType\] = '([^']+)' AND \[System\.State\] NOT IN \(([^)]*)\)\)")) {
        $closed[$match.Groups[1].Value] = @([regex]::Matches($match.Groups[2].Value, "'([^']*)'") | ForEach-Object { $_.Groups[1].Value })
    }
    return @($all | Where-Object {
        $type = $_.fields.'System.WorkItemType'
        [datetime]::Parse($_.fields.'System.ChangedDate', [cultureinfo]::InvariantCulture).ToUniversalTime() -ge $cutoff -or
            -not $closed.ContainsKey($type) -or $_.fields.'System.State' -notin $closed[$type]
    })
}

function Invoke-RestMethod($Uri, $Method, $Headers, $ContentType, $Body, $ErrorAction) {
    $calls.Add([string]$Uri)
    switch -Regex ($Uri) {
        '/work/boards\?' { return @{value = @(@{name = 'Stories'; url = 'https://fixture.invalid/board'; fields = @{
            columnField = @{referenceName = 'WEF.Column'}; doneField = @{referenceName = 'WEF.Done'}
        }})} }
        '/columns\?' { return @{value = @(@{name = 'Ready'; isSplit = $true}, @{name = 'Done'})} }
        '/classificationnodes/' { return @{id = 1; name = 'Project'} }
        '/work/backlogs\?' { return @{value = @(@{name = 'Stories'; categoryReferenceName = 'Microsoft.RequirementCategory'; workItemTypes = @(@{name = 'User Story'})})} }
        '/wiql\?' {
            $global:LastWiql = ($Body | ConvertFrom-Json).query
            return @{workItems = @(Select-ServerCandidates $global:LastWiql | Sort-Object { $_.fields.'System.ChangedDate' } -Descending | Select-Object id)}
        }
        '/workitems\?ids=([\d,]+)&fields=' {
            $ids = $Matches[1] -split ','
            [array]::Reverse($ids)
            return @{value = @($ids | ForEach-Object { $items[[int]$_] })}
        }
        '/workitemtypes/User%20Story/states\?' {
            $activeCategory = if ($global:StateCategoryVariant) { 'Completed' } else { 'InProgress' }
            return @{value = @(
            @{name = 'Active'; category = $activeCategory}, @{name = 'Verified'; category = 'Resolved'},
            @{name = 'Shipped'; category = 'Completed'}, @{name = 'Rejected'; category = 'Removed'}
        )} }
        '/workitemtypes/Legacy/states\?' {
            $ex = [Exception]::new('Type no longer exists.')
            $ex | Add-Member -NotePropertyName Response -NotePropertyValue @{StatusCode = 404}
            throw $ex
        }
        '/workitems/(\d+)/updates\?' { return @{value = $histories[[int]$Matches[1]]} }
        '/workitems/(\d+)\?' {
            $item = $items[[int]$Matches[1]]
            if ($global:BumpDetailRev) { $item = [pscustomobject]@{ id = $item.id; rev = $item.rev + 1; fields = $item.fields } }
            return $item
        }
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
# IDs from a run without a checkpoint, which reused decisions must match.
function Get-FreshIds($Options) {
    $settings.Output = Join-Path $folder 'fresh.csv'
    try { Run-Export $Options } finally { $settings.Output = $out }
    return @((Import-Csv (Join-Path $folder 'fresh.csv')) | ForEach-Object { [int]$_.ID } | Sort-Object)
}

try {
    foreach ($incremental in $false, $true) {
        $noDates = @{IncrementalUpdate = $incremental}
        Run-Export $noDates
        Assert-Ids (1..13)
        if ($warnings -or ($calls -match '/states\?|fields=.*CreatedDate')) { throw 'Date filter ran without dates.' }
        if ($global:LastWiql -ne "SELECT [System.Id], [System.ChangedDate] FROM WorkItems WHERE [System.TeamProject] = 'Project' AND [System.WorkItemType] IN ('User Story') AND ( [System.AreaPath] UNDER 'Project' ) ORDER BY [System.ChangedDate] DESC") {
            throw "No-date exports must keep the original query: $($global:LastWiql)"
        }
        if (Test-Path -LiteralPath "$out.checkpoint.json") { throw 'No-date exports must not create a checkpoint.' }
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
    $expectedPrefilter = "AND ( [System.ChangedDate] >= '2023-12-30' OR [System.WorkItemType] NOT IN ('User Story') OR ([System.WorkItemType] = 'User Story' AND [System.State] NOT IN ('Rejected', 'Shipped')) )"
    if (-not $global:LastWiql.Contains($expectedPrefilter) -or ($calls -match 'ids=([\d,]*,)?10(,|&)')) {
        throw "The query should skip items closed and unchanged since before DateFrom: $($global:LastWiql)"
    }
    if (-not (Test-Path -LiteralPath "$out.checkpoint.json")) { throw 'Date-filtered incremental run did not create its checkpoint.' }
    $checkpoint = Get-Content -LiteralPath "$out.checkpoint.json" -Raw | ConvertFrom-Json
    if ($checkpoint.version -ne 2 -or $checkpoint.fingerprint -notmatch '^[0-9a-f]{64}$' -or @($checkpoint.items.PSObject.Properties).Count -lt 9) {
        throw 'Checkpoint is missing its version, fingerprint, or evaluated eligibility records.'
    }
    if ($checkpoint.window.from -ne '2024-01-01' -or $checkpoint.window.to -ne '2024-01-31' -or -not $checkpoint.savedAt) {
        throw 'Checkpoint is missing its date window or save time.'
    }
    if ((Get-Content -LiteralPath "$out.checkpoint.json" -Raw) -match 'fixture') { throw 'Checkpoint unexpectedly contains the PAT.' }

    Run-Export ($january + @{IncrementalUpdate = $true})
    Assert-Ids @(3,4,5,7,8,9,11,12,13)
    if ($warnings -or ($calls -match '/updates\?') -or ($calls -match '/workitems/\d+\?')) {
        throw "Unchanged incremental run did not reuse cached eligibility and rows: $warnings"
    }

    # A shorter window rechecks included items but keeps excluded ones excluded.
    $changedWindow = @{} + $january
    $changedWindow.DateTo = '2024-01-30'
    $changedWindow.IncrementalUpdate = $true
    Run-Export $changedWindow
    Assert-Ids @(3,5,7,8,9,11,12,13)
    if (($warnings -like '*settings or version changed*') -or -not ($calls -match '/workitems/4/updates\?') -or ($calls -match '/workitems/(2|6)/updates\?')) {
        throw "A shorter window should recheck included items and reuse excluded decisions. Warnings=[$warnings]"
    }

    # The previous run ended after its window, so a longer window rechecks excluded items.
    Run-Export ($january + @{IncrementalUpdate = $true})
    Assert-Ids @(3,4,5,7,8,9,11,12,13)
    if ($warnings -or -not ($calls -match '/workitems/4/updates\?') -or ($calls -match '/workitems/(3|5|7|11|12|13)/updates\?')) {
        throw "A longer window should reuse included decisions and recheck excluded ones. Warnings=[$warnings]"
    }

    # Decisions skipped by -HistoryLimit under a new window must not be carried into it:
    # item 4 was excluded under the shorter window and is not reached here.
    Run-Export $changedWindow
    Run-Export ($january + @{HistoryLimit = 1; IncrementalUpdate = $true})
    Run-Export ($january + @{IncrementalUpdate = $true})
    Assert-Ids @(3,4,5,7,8,9,11,12,13)

    # Daily runs without -DateTo move the window end forward; nothing needs rechecking.
    $openEnded = @{DateFrom = '2024-01-01'; DateTo = '2099-12-30'}
    $expected = Get-FreshIds $openEnded
    Run-Export ($openEnded + @{IncrementalUpdate = $true})
    Assert-Ids $expected
    $nextDay = @{DateFrom = '2024-01-01'; DateTo = '2099-12-31'}
    $expected = Get-FreshIds $nextDay
    Run-Export ($nextDay + @{IncrementalUpdate = $true})
    Assert-Ids $expected
    if ($warnings -or ($calls -match '/updates\?') -or ($calls -match '/workitems/\d+\?')) {
        throw "Moving the window end forward should reuse every saved decision and row. Warnings=[$warnings]"
    }

    # A run that finished after its window ended cannot vouch for excluded items.
    $document = Get-Content -LiteralPath "$out.checkpoint.json" -Raw | ConvertFrom-Json
    $document.savedAt = '2100-01-01T12:00:00.0000000Z'
    $document | ConvertTo-Json -Depth 20 | Set-Content -LiteralPath "$out.checkpoint.json" -Encoding UTF8
    $later = @{DateFrom = '2024-01-01'; DateTo = '2100-01-02'}
    $expected = Get-FreshIds $later
    Run-Export ($later + @{IncrementalUpdate = $true})
    Assert-Ids $expected
    if (-not ($calls -match '/workitems/6/updates\?') -or ($calls -match '/workitems/(3|4|5|7|11|12|13)/updates\?')) {
        throw 'A checkpoint saved after its window ended should recheck only excluded items.'
    }

    # Rolling windows: a later start rechecks included items, an earlier one rechecks excluded items.
    $rolled = @{DateFrom = '2024-01-16'; DateTo = '2100-01-02'}
    $expected = Get-FreshIds $rolled
    Run-Export ($rolled + @{IncrementalUpdate = $true})
    Assert-Ids $expected
    if (-not ($calls -match '/workitems/3/updates\?') -or ($calls -match '/workitems/6/updates\?')) {
        throw 'A later start should recheck included items and reuse excluded decisions.'
    }
    $expected = Get-FreshIds $later
    Run-Export ($later + @{IncrementalUpdate = $true})
    Assert-Ids $expected
    if (-not ($calls -match '/workitems/6/updates\?') -or ($calls -match '/workitems/(3|4|11)/updates\?')) {
        throw 'An earlier start should recheck excluded items and reuse included decisions.'
    }

    Set-Content -LiteralPath "$out.checkpoint.json" -Value '{"version":1,"fingerprint":"0","items":{}}' -Encoding UTF8
    Run-Export ($january + @{IncrementalUpdate = $true})
    Assert-Ids @(3,4,5,7,8,9,11,12,13)
    if (-not ($warnings -like '*settings or version changed*') -or -not ($calls -match '/updates\?')) {
        throw 'A checkpoint from an older version should be rebuilt.'
    }

    $global:StateCategoryVariant = $true
    Run-Export ($january + @{IncrementalUpdate = $true})
    Assert-Ids @(4,5,7,8,9,11,12,13)
    if (-not ($warnings -like '*State categories changed*') -or -not ($calls -match '/updates\?')) {
        throw "Changing state-category definitions should invalidate eligibility and re-evaluate candidates. Warnings=[$warnings] Updates=[$($calls -match '/updates\?' -join ',')]"
    }
    $global:StateCategoryVariant = $false
    Run-Export ($january + @{IncrementalUpdate = $true})
    if (-not ($warnings -like '*State categories changed*')) { throw 'Restoring state categories should invalidate the changed-category checkpoint.' }

    Add-Item 3 $before 'Active' @(
        (Edit '2024-02-07' @{'System.State' = 'Shipped'; 'WEF.Column' = 'Done'}),
        (Edit '2024-02-10' @{'System.Title' = 'Changed after reporting window'})
    )
    Run-Export ($january + @{IncrementalUpdate = $true})
    Assert-Ids @(3,4,5,7,8,9,11,12,13)
    $changedItemHistoryCalls = @($calls | Where-Object { $_ -match '/workitems/3/updates\?' })
    if ($changedItemHistoryCalls.Count -ne 1 -or @($calls | Where-Object { $_ -match '/workitems/(4|5|7|11|12|13)/updates\?' }).Count -ne 0) {
        throw 'A changed candidate should be re-evaluated and re-exported with one history read, without refreshing other histories.'
    }
    $filteredRows = Import-Csv $out | ConvertTo-Csv -NoTypeInformation

    Run-Export $january
    Assert-Ids @(3,4,5,7,8,9,11,12,13)
    if (Compare-Object $filteredRows (Import-Csv $out | ConvertTo-Csv -NoTypeInformation)) { throw 'Full and incremental rows differ.' }
    if (@($calls | Where-Object { $_ -match '/workitems/3/updates\?' }).Count -ne 1) {
        throw 'A full date-filtered export should reuse the eligibility history when building rows.'
    }
    $row = Import-Csv $out | Where-Object ID -eq 3
    if ($row.State -ne 'Shipped' -or $row.Ready -notlike '2023-12-*' -or $row.Done -notlike '2024-02-*') {
        throw 'Date filtering clipped the exported flow or changed current state.'
    }

    # History from the date check is reused only when it ends at the item's current revision.
    $global:BumpDetailRev = $true
    Run-Export $january
    $global:BumpDetailRev = $false
    if (@($calls | Where-Object { $_ -match '/workitems/3/updates\?' }).Count -ne 2) {
        throw 'History that does not reach the current revision must be fetched again.'
    }

    $settings.Remove('WorkItemTypes')
    try { Run-Export $january } finally { $settings.WorkItemTypes = 'User Story' }
    Assert-Ids @(3,4,5,7,8,9,11,12,13)
    if (-not $global:LastWiql.Contains("IN GROUP 'Microsoft.RequirementCategory'") -or -not $global:LastWiql.Contains("[System.WorkItemType] NOT IN ('User Story')")) {
        throw "The pre-filter should use the backlog's work item types: $($global:LastWiql)"
    }

    Run-Export ($january + @{HistoryLimit = 2; IncrementalUpdate = $true})
    Assert-Ids @(3,11)
    $items.Remove(3); $items.Remove(11)
    $histories.Remove(3); $histories.Remove(11)
    Run-Export ($january + @{HistoryLimit = 2; IncrementalUpdate = $true})
    Assert-Ids @(4,5)
    if (@($calls | Where-Object { $_ -match '/workitems/4/updates\?|/workitems/5/updates\?' }).Count -ne 2) {
        throw 'Departed items should be removed and previously evaluated items should fill the limit without repeating eligibility history.'
    }

    Add-Item 14 '2024-01-30' 'Active'
    Run-Export ($january + @{HistoryLimit = 2; IncrementalUpdate = $true})
    Assert-Ids @(4,14)
    if (@($calls | Where-Object { $_ -match '/workitems/14/updates\?' }).Count -ne 1) {
        throw 'A newly created-in-window candidate should need only its export history, not a separate eligibility-history read.'
    }

    Set-Content -LiteralPath "$out.checkpoint.json" -Value '{invalid' -Encoding UTF8
    Run-Export ($january + @{HistoryLimit = 2; IncrementalUpdate = $true})
    Assert-Ids @(4,14)
    if (-not ($warnings -like '*Could not read the date-window checkpoint*') -or -not ($calls -match '/updates\?')) {
        throw 'A corrupt checkpoint should warn and rebuild eligibility safely.'
    }

    $failedCheckpointPath = "$out.checkpoint.json"
    Remove-Item -LiteralPath $failedCheckpointPath
    New-Item -ItemType Directory -Path $failedCheckpointPath | Out-Null
    Run-Export ($january + @{HistoryLimit = 2; IncrementalUpdate = $true})
    Assert-Ids @(4,14)
    if (-not ($warnings -like '*checkpoint could not be saved*')) {
        throw 'A checkpoint persistence failure should warn without failing the export.'
    }
    Remove-Item -LiteralPath $failedCheckpointPath -Recurse -Force

    $previousOutput = $settings.Output
    $failedOutput = Join-Path $folder 'missing\failed.csv'
    $settings.Output = $failedOutput
    $exportFailed = $false
    try { Run-Export ($january + @{IncrementalUpdate = $true}) } catch { $exportFailed = $true }
    if (-not $exportFailed -or (Test-Path -LiteralPath "$failedOutput.checkpoint.json")) {
        throw 'A failed export must not advance or create its checkpoint.'
    }
    $settings.Output = $previousOutput

    Run-Export @{DateTo = '2023-12-31'}
    Assert-Ids @(2,4,5,6,7,9,10,12,13)
    if ($global:LastWiql -match 'ChangedDate\] >=') { throw 'Without -DateFrom there is no lower bound to pre-filter on.' }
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
    Run-Export ($january + @{HistoryLimit = 1; IncrementalUpdate = $true})
    $matrix = Get-Content $settings.Output -Raw | ConvertFrom-Json
    if ($matrix.Count -ne 2 -or $matrix[1][0] -ne '16') { throw 'JSON checkpoint reuse changed the selected output.' }
    if ($calls -match '/updates\?' -or $calls -match '/workitems/\d+\?') {
        throw 'An unchanged JSON incremental run should reuse its eligibility and row caches.'
    }

    foreach ($id in 100..299) { Add-Item $id '2024-03-01' 'Active' }
    Run-Export ($january + @{HistoryLimit = 2})
    $matrix = Get-Content $settings.Output -Raw | ConvertFrom-Json
    if ($matrix.Count -ne 3 -or $matrix[1][0] -ne '16' -or $matrix[2][0] -ne '4' -or @($calls -match 'fields=.*CreatedDate').Count -ne 2) {
        throw "Expected the newest eligible items from the second metadata batch. IDs=$(@($matrix | Select-Object -Skip 1 | ForEach-Object { $_[0] }) -join ',') MetadataCalls=$(@($calls | Where-Object { $_ -match 'fields=.*CreatedDate' }).Count)"
    }

    $strictJson = [Windows.Data.Json.JsonValue, Windows.Data.Json, ContentType = WindowsRuntime]
    $controlTitle = "Tab`there`nLine`r$([char]1) `"quoted`" \ end"
    Add-Item 17 $before 'Active' @(Edit '2024-04-01' @{'System.Title' = $controlTitle})
    Run-Export @{}
    $raw = Get-Content -LiteralPath $settings.Output -Raw -Encoding UTF8
    $null = $strictJson::Parse($raw)
    if (-not $raw.Contains('"Tab\there\nLine\r\u0001 \"quoted\" \\ end"')) { throw 'Control characters in a title were not escaped.' }
    $row = (ConvertFrom-Json $raw) | Where-Object { $_[0] -eq '17' }
    if ($row[2] -ne $controlTitle) { throw 'Escaped title did not round-trip.' }

    # A file written by an older version contains the raw tab; the next run must repair it.
    Set-Content -LiteralPath $settings.Output -Value $raw.Replace('Tab\there', "Tab`there") -Encoding UTF8 -NoNewline
    Run-Export @{IncrementalUpdate = $true}
    $null = $strictJson::Parse((Get-Content -LiteralPath $settings.Output -Raw -Encoding UTF8))
    'Date-window export checks passed.'
} finally {
    $global:StateCategoryVariant = $false
    $global:BumpDetailRev = $false
    foreach ($name in 'export.csv', 'baseline.csv', 'fresh.csv', 'export.json', 'export.csv.checkpoint.json', 'export.json.checkpoint.json') {
        $file = Join-Path $folder $name
        if (Test-Path -LiteralPath $file) { Remove-Item -LiteralPath $file -Recurse -Force }
    }
    Remove-Item -LiteralPath $folder
}
