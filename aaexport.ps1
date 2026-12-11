param(
    [Parameter(Mandatory=$true)][string]$Org,
    [Parameter(Mandatory=$true)][string]$Project,
    [Parameter(Mandatory=$true)][string]$Team,
    [Parameter(Mandatory=$true)][string]$Board,
    [string]$Pat,
    [Parameter(Mandatory=$true)][string]$Output,
    [ValidateSet('json', 'csv', 'excel')][string]$Format = 'json',
    [string[]]$WorkItemTypes, 
    [string[]]$AreaPaths,
    [string[]]$AdditionalFields,
    [switch]$FixDecreasingDates,
    [switch]$IncrementalUpdate,
    [switch]$ChildCount,
    [int]$HistoryLimit = 1000,
    [int]$ThrottleLimit = 8,
    [string]$DateFrom,
    [string]$DateTo
)

$hasDateWindow = $PSBoundParameters.ContainsKey('DateFrom') -or $PSBoundParameters.ContainsKey('DateTo')
if ($hasDateWindow) {
    $windowStart = [datetime]::MinValue
    $windowEnd = [datetime]::Today
    foreach ($name in 'DateFrom', 'DateTo') {
        if (-not $PSBoundParameters.ContainsKey($name)) { continue }
        $day = [datetime]::MinValue
        if (-not [datetime]::TryParseExact($PSBoundParameters[$name], 'yyyy-MM-dd', [cultureinfo]::InvariantCulture, [Globalization.DateTimeStyles]::None, [ref]$day)) {
            throw "-$name must be a valid calendar date in yyyy-MM-dd format."
        }
        if ($name -eq 'DateFrom') { $windowStart = $day } else { $windowEnd = $day }
    }
    if ($windowStart -gt $windowEnd) { throw "-DateFrom must not be later than -DateTo." }
}

# --- Personal Access Token resolution ---
# Falls back to the ADO_PAT environment variable so the token never has to be
# written into launch.json, shell history or CI definitions.
if ([string]::IsNullOrWhiteSpace($Pat)) { $Pat = $env:ADO_PAT }
if ([string]::IsNullOrWhiteSpace($Pat)) {
    Write-Error "No Personal Access Token supplied. Pass -Pat, or set the ADO_PAT environment variable (e.g. [Environment]::SetEnvironmentVariable('ADO_PAT','<token>','User') then restart VS Code)."
    exit 1
}

# --- Auto-Correct File Extensions based on Format ---
if ($Format -eq 'excel' -and $Output -match '\.(json|csv)$') { $Output = $Output -replace '\.(json|csv)$', '.xlsx' }
elseif ($Format -eq 'csv' -and $Output -match '\.(json|xlsx)$') { $Output = $Output -replace '\.(json|xlsx)$', '.csv' }
elseif ($Format -eq 'json' -and $Output -match '\.(csv|xlsx)$') { $Output = $Output -replace '\.(csv|xlsx)$', '.json' }

$checkpointEnabled = $IncrementalUpdate -and $hasDateWindow -and $Format -in @('json', 'csv')

# --- 0. Constants & Helpers ---
$apiVersion = "7.0"
$encodedProject = [Uri]::EscapeDataString($Project)
$encodedTeam    = [Uri]::EscapeDataString($Team)

$baseUrl = "https://dev.azure.com/$Org/$encodedProject"
$base64AuthInfo = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes(":$($Pat)"))
$headers = @{Authorization=("Basic {0}" -f $base64AuthInfo)}

function Invoke-AdoRest {
    param([string]$Url, $Headers, [switch]$AllowNotFound)
    $maxRetries = 5
    $retryCount = 0
    $completed = $false
    while (-not $completed) {
        try {
            return Invoke-RestMethod -Uri $Url -Method Get -Headers $Headers -ContentType "application/json" -ErrorAction Stop
        } catch {
            $statusCode = if ($_.Exception.Response) { [int]$_.Exception.Response.StatusCode } else { 0 }
            if ($AllowNotFound -and $statusCode -eq 404) { return $null }
            if ($retryCount -ge $maxRetries) { Write-Error "API Call Failed ($statusCode): $($_.Exception.Message) | URL: $Url"; exit 1 }
            $wait = [Math]::Pow(2, $retryCount)
            Start-Sleep -Seconds $wait
            $retryCount++
        }
    }
}

function Get-LocalDay {
    param($Timestamp)
    if ($Timestamp -is [datetime]) { return $Timestamp.ToLocalTime().Date }
    if ($Timestamp -is [datetimeoffset]) { return $Timestamp.LocalDateTime.Date }
    return [datetimeoffset]::Parse($Timestamp, [cultureinfo]::InvariantCulture, [Globalization.DateTimeStyles]::AssumeUniversal).LocalDateTime.Date
}

function Add-TypeStateCategories {
    param([string]$Type, [hashtable]$Categories)

    if ($Categories.ContainsKey($Type)) { return }
    $Categories[$Type] = @{}
    if ($Type) {
        $typeUrl = "$baseUrl/_apis/wit/workitemtypes/$([Uri]::EscapeDataString($Type))/states?api-version=$apiVersion"
        $states = Invoke-AdoRest -Url $typeUrl -Headers $headers -AllowNotFound
        foreach ($entry in $states.value) { $Categories[$Type][$entry.name] = $entry.category }
    }
}

function Test-ActiveWindowState {
    param($Id, [string]$Type, [string]$State, [hashtable]$Categories)

    Add-TypeStateCategories $Type $Categories
    $category = $Categories[$Type][$State]
    if (-not $category) {
        Write-Warning "Including work item $Id because state '$State' has no known category for '$Type'."
        return $true
    }
    return $category -notin 'Completed', 'Removed'
}

function Get-ServerChangedDateKey {
    param([string]$ChangedDate)
    return [datetimeoffset]::Parse($ChangedDate, [cultureinfo]::InvariantCulture).ToUniversalTime().ToString('o', [cultureinfo]::InvariantCulture)
}

function Get-JsonHash {
    param($Value)
    $json = ConvertTo-Json -InputObject $Value -Depth 20 -Compress
    $bytes = [Text.Encoding]::UTF8.GetBytes($json)
    $sha = [Security.Cryptography.SHA256]::Create()
    try { return [BitConverter]::ToString($sha.ComputeHash($bytes)).Replace('-', '').ToLowerInvariant() }
    finally { $sha.Dispose() }
}

function ConvertTo-CanonicalStateCategories {
    param([hashtable]$Categories)
    $canonical = [ordered]@{}
    foreach ($type in @($Categories.Keys | Sort-Object)) {
        $states = [ordered]@{}
        foreach ($state in @($Categories[$type].Keys | Sort-Object)) {
            $states[$state] = [string]$Categories[$type][$state]
        }
        $canonical[$type] = $states
    }
    return $canonical
}

function ConvertFrom-CheckpointStateCategories {
    param($Categories)
    $result = @{}
    if ($null -eq $Categories) { return $result }
    foreach ($typeProperty in $Categories.PSObject.Properties) {
        $states = @{}
        foreach ($stateProperty in $typeProperty.Value.PSObject.Properties) {
            $states[$stateProperty.Name] = [string]$stateProperty.Value
        }
        $result[$typeProperty.Name] = $states
    }
    return $result
}

function ConvertFrom-CheckpointDay {
    param($Value, [switch]$Optional)
    if ($Optional -and [string]::IsNullOrEmpty([string]$Value)) { return [datetime]::MinValue }
    if ($Value -is [datetime]) { return $Value.Date }
    return [datetime]::ParseExact([string]$Value, 'yyyy-MM-dd', [cultureinfo]::InvariantCulture)
}

function Format-DateWindow {
    param([datetime]$StartDay, [datetime]$EndDay)
    $start = if ($StartDay -eq [datetime]::MinValue) { '' } else { $StartDay.ToString('yyyy-MM-dd', [cultureinfo]::InvariantCulture) }
    return "$start..$($EndDay.ToString('yyyy-MM-dd', [cultureinfo]::InvariantCulture))"
}

function Read-DateWindowCheckpoint {
    param([string]$Path, [string]$Fingerprint)

    if (-not (Test-Path -LiteralPath $Path)) { return $null }
    try {
        $document = Get-Content -LiteralPath $Path -Raw -Encoding UTF8 | ConvertFrom-Json
        if ($document.version -ne 2 -or $document.fingerprint -ne $Fingerprint) {
            Write-Warning "Date-window checkpoint settings or version changed; rechecking eligibility."
            return $null
        }
        $items = @{}
        if ($document.items) {
            foreach ($property in $document.items.PSObject.Properties) {
                # PowerShell 7 parses ISO timestamps into DateTime; restore the stored key.
                $storedChangedDate = $property.Value.changedDate
                if ($storedChangedDate -is [datetime]) {
                    $storedChangedDate = ([datetimeoffset]$storedChangedDate).ToUniversalTime().ToString('o', [cultureinfo]::InvariantCulture)
                }
                $items[$property.Name] = @{
                    ChangedDate = [string]$storedChangedDate
                    Eligible = [bool]$property.Value.eligible
                }
            }
        }
        $savedAt = $document.savedAt
        if ($savedAt -is [datetime]) { $savedAt = [datetimeoffset]$savedAt }
        else { $savedAt = [datetimeoffset]::Parse([string]$savedAt, [cultureinfo]::InvariantCulture, [Globalization.DateTimeStyles]::AssumeUniversal) }
        return @{
            Version = 2
            Fingerprint = $Fingerprint
            WindowStart = ConvertFrom-CheckpointDay $document.window.from -Optional
            WindowEnd = ConvertFrom-CheckpointDay $document.window.to
            SavedAt = $savedAt
            Items = $items
            StateCategories = ConvertFrom-CheckpointStateCategories $document.stateCategories
        }
    } catch {
        Write-Warning "Could not read the date-window checkpoint; rechecking eligibility. Error: $($_.Exception.Message)"
        return $null
    }
}

function Write-DateWindowCheckpoint {
    param([string]$Path, $Checkpoint)

    $items = [ordered]@{}
    foreach ($id in @($Checkpoint.Items.Keys | Sort-Object)) {
        $items[$id] = [ordered]@{
            changedDate = $Checkpoint.Items[$id].ChangedDate
            eligible = [bool]$Checkpoint.Items[$id].Eligible
        }
    }
    $windowFrom = $null
    if ($Checkpoint.WindowStart -ne [datetime]::MinValue) { $windowFrom = $Checkpoint.WindowStart.ToString('yyyy-MM-dd', [cultureinfo]::InvariantCulture) }
    $document = [ordered]@{
        version = 2
        fingerprint = $Checkpoint.Fingerprint
        window = [ordered]@{ from = $windowFrom; to = $Checkpoint.WindowEnd.ToString('yyyy-MM-dd', [cultureinfo]::InvariantCulture) }
        savedAt = [datetimeoffset]::UtcNow.ToString('o', [cultureinfo]::InvariantCulture)
        stateCategories = ConvertTo-CanonicalStateCategories $Checkpoint.StateCategories
        items = $items
    }
    $fullPath = [IO.Path]::GetFullPath($Path)
    $tempPath = "$fullPath.$([guid]::NewGuid().ToString('N')).tmp"
    $backupPath = "$fullPath.$([guid]::NewGuid().ToString('N')).bak"
    try {
        ConvertTo-Json -InputObject $document -Depth 20 | Set-Content -LiteralPath $tempPath -Encoding UTF8 -ErrorAction Stop
        if (Test-Path -LiteralPath $fullPath) {
            [IO.File]::Replace($tempPath, $fullPath, $backupPath)
            if (Test-Path -LiteralPath $backupPath) { Remove-Item -LiteralPath $backupPath -Force }
        } else {
            [IO.File]::Move($tempPath, $fullPath)
        }
    } catch {
        Write-Warning "Export succeeded, but the date-window checkpoint could not be saved. The next incremental run will recheck eligibility. Error: $($_.Exception.Message)"
    } finally {
        foreach ($temporaryFile in $tempPath, $backupPath) {
            if (Test-Path -LiteralPath $temporaryFile) {
                Remove-Item -LiteralPath $temporaryFile -Force -ErrorAction SilentlyContinue
            }
        }
    }
}

function Test-CheckpointStateCategories {
    param($Checkpoint, [hashtable]$CurrentCategories)

    if ($null -eq $Checkpoint) { return $true }
    foreach ($type in $Checkpoint.StateCategories.Keys) {
        Add-TypeStateCategories $type $CurrentCategories
        $currentMap = @{ $type = $CurrentCategories[$type] }
        $savedMap = @{ $type = $Checkpoint.StateCategories[$type] }
        if ((Get-JsonHash (ConvertTo-CanonicalStateCategories $currentMap)) -ne (Get-JsonHash (ConvertTo-CanonicalStateCategories $savedMap))) {
            Write-Warning "State categories changed for work item type '$type'; rechecking date-window eligibility."
            return $false
        }
    }
    return $true
}

function Get-CheckpointReuse {
    param($Checkpoint, [datetime]$StartDay, [datetime]$EndDay)

    $reuse = @{ SameWindow = $false; Included = $false; Excluded = $false }
    if ($null -eq $Checkpoint) { return $reuse }
    $oldStart = $Checkpoint.WindowStart
    $oldEnd = $Checkpoint.WindowEnd
    $reuse.SameWindow = $StartDay -eq $oldStart -and $EndDay -eq $oldEnd
    if ($reuse.SameWindow) { $reuse.Included = $true; $reuse.Excluded = $true; return $reuse }

    # An included item keeps its in-window evidence when the window only grows.
    $reuse.Included = $StartDay -le $oldStart -and $EndDay -ge $oldEnd
    # An excluded item had no qualifying change up to the save, and any later
    # change advances its Changed Date. The margin allows for clock skew.
    $savedWithinOldWindow = (Get-LocalDay $Checkpoint.SavedAt.AddMinutes(5)) -le $oldEnd
    $reuse.Excluded = $StartDay -ge $oldStart -and ($EndDay -le $oldEnd -or $savedWithinOldWindow)

    $change = "Date window changed from $(Format-DateWindow $oldStart $oldEnd) to $(Format-DateWindow $StartDay $EndDay)"
    if ($reuse.Included -and $reuse.Excluded) { Write-Host "${change}; reusing saved eligibility decisions." -ForegroundColor DarkGray }
    elseif ($reuse.Included) { Write-Host "${change}; reusing saved decisions for included items and rechecking excluded ones." -ForegroundColor DarkGray }
    elseif ($reuse.Excluded) { Write-Host "${change}; reusing saved decisions for excluded items and rechecking included ones." -ForegroundColor DarkGray }
    else { Write-Warning "${change}; rechecking eligibility." }
    return $reuse
}

function Test-ItemInDateWindow {
    param($Item, [datetime]$StartDay, [datetime]$EndDay, [hashtable]$Categories, [hashtable]$HistoryCache)

    $created = Get-LocalDay $Item.fields.'System.CreatedDate'
    if ($created -gt $EndDay) { return $false }
    if ($created -ge $StartDay) { return $true }

    $type = $Item.fields.'System.WorkItemType'
    $state = $Item.fields.'System.State'
    $changed = Get-LocalDay $Item.fields.'System.ChangedDate'
    if ($changed -le $EndDay) {
        $active = Test-ActiveWindowState $Item.id $type $state $Categories
        if ($active -or $changed -lt $StartDay) { return $active }
    }

    # Undo later transitions: an item reopened after EndDay was not necessarily
    # active inside the window. An actual state or board move inside it qualifies.
    $updates = Invoke-AdoRest -Url "$baseUrl/_apis/wit/workitems/$($Item.id)/updates?api-version=$apiVersion" -Headers $headers
    if ($null -ne $HistoryCache) { $HistoryCache[[string]$Item.id] = $updates }
    foreach ($update in ($updates.value | Sort-Object rev -Descending)) {
        $fields = $update.fields
        if (-not $fields.'System.ChangedDate'.newValue) { continue }
        $day = Get-LocalDay $fields.'System.ChangedDate'.newValue
        if ($day -lt $StartDay) { break }
        $stateDelta = $fields.'System.State'
        $typeDelta = $fields.'System.WorkItemType'
        if ($day -le $EndDay) {
            $column = $fields.$colFieldRef
            if (-not $column) { $column = $fields.'System.BoardColumn' }
            $done = $fields.$doneFieldRef
            if (-not $done) { $done = $fields.'System.BoardColumnDone' }
            foreach ($delta in $stateDelta, $column, $done) {
                if ($delta -and $delta.oldValue -ne $delta.newValue) { return $true }
            }
            if ($typeDelta -and (Test-ActiveWindowState $Item.id $type $state $Categories)) { return $true }
        }
        if ($stateDelta) { $state = $stateDelta.oldValue }
        if ($typeDelta) { $type = $typeDelta.oldValue }
    }
    return Test-ActiveWindowState $Item.id $type $state $Categories
}

function ConvertTo-WiqlString {
    param([string]$Value)
    return "'" + $Value.Replace("'", "''") + "'"
}

function Get-DateWindowPrefilter {
    param([string[]]$Types, [datetime]$StartDay, [hashtable]$Categories)

    # Very old dates would filter nothing and may fall outside the server's date range.
    if ($StartDay.Year -lt 1900) { return '' }
    $filteredTypes = @()
    $typeClauses = @()
    foreach ($type in @($Types | Where-Object { $_ } | Sort-Object -Unique)) {
        Add-TypeStateCategories $type $Categories
        $terminalStates = @($Categories[$type].Keys | Where-Object { $Categories[$type][$_] -in 'Completed', 'Removed' } | Sort-Object)
        if ($terminalStates.Count -eq 0) { continue }
        $filteredTypes += ConvertTo-WiqlString $type
        $stateList = @($terminalStates | ForEach-Object { ConvertTo-WiqlString $_ }) -join ', '
        $typeClauses += "([System.WorkItemType] = $(ConvertTo-WiqlString $type) AND [System.State] NOT IN ($stateList))"
    }
    if ($filteredTypes.Count -eq 0) { return '' }

    # Items closed now and last changed before DateFrom are excluded without
    # reading history, so the server can skip them. The two-day margin covers
    # the difference between the Azure DevOps profile time zone and this computer's.
    $cutoff = $StartDay.AddDays(-2).ToString('yyyy-MM-dd', [cultureinfo]::InvariantCulture)
    return "AND ( [System.ChangedDate] >= '$cutoff' OR [System.WorkItemType] NOT IN ($($filteredTypes -join ', ')) OR $($typeClauses -join ' OR ') )"
}

function Select-DateWindowItems {
    param($Candidates, [datetime]$StartDay, [datetime]$EndDay, [ValidateRange(0, 2147483647)][int]$Limit, [hashtable]$Categories, [hashtable]$HistoryCache)

    $selected = 0
    for ($i = 0; $i -lt $Candidates.Count -and $selected -lt $Limit; $i += 200) {
        $last = [Math]::Min($i + 199, $Candidates.Count - 1)
        $batch = @($Candidates[$i..$last])
        $ids = $batch.id -join ','
        $url = "$baseUrl/_apis/wit/workitems?ids=$ids&fields=System.Id,System.WorkItemType,System.State,System.CreatedDate,System.ChangedDate&api-version=$apiVersion"
        $details = Invoke-AdoRest -Url $url -Headers $headers
        $byId = @{}
        foreach ($wi in $details.value) { $byId[[string]$wi.id] = $wi }

        # Only WIQL promises ChangedDate order; the batch response need not match it.
        foreach ($candidate in $batch) {
            $wi = $byId[[string]$candidate.id]
            if (-not $wi) { throw "Work item $($candidate.id) was missing from the date-filter metadata response." }
            if (Test-ItemInDateWindow $wi $StartDay $EndDay $Categories $HistoryCache) {
                $candidate
                $selected++
                if ($selected -eq $Limit) { break }
            } elseif ($null -ne $HistoryCache) {
                $HistoryCache.Remove([string]$candidate.id)
            }
        }
    }
}

function Select-DateWindowItemsWithCheckpoint {
    param($Candidates, [datetime]$StartDay, [datetime]$EndDay, [ValidateRange(0, 2147483647)][int]$Limit, $Checkpoint, [string]$Fingerprint, [hashtable]$Categories, [hashtable]$HistoryCache, [hashtable]$ReusableRowKeys = @{})

    $candidateList = @($Candidates | Where-Object { $null -ne $_ -and $null -ne $_.id })
    $currentIds = @{}
    foreach ($candidate in $candidateList) { $currentIds[[string]$candidate.id] = $true }

    if (-not (Test-CheckpointStateCategories $Checkpoint $Categories)) { $Checkpoint = $null }
    $reuse = Get-CheckpointReuse $Checkpoint $StartDay $EndDay

    $selectedItems = [Collections.Generic.List[object]]::new()
    $metadataById = @{}
    $checkpointItems = @{}
    # Unevaluated decisions stay valid only for the window they were made for.
    if ($Checkpoint -and $reuse.SameWindow) {
        foreach ($id in $Checkpoint.Items.Keys) {
            if ($currentIds.ContainsKey([string]$id)) { $checkpointItems[[string]$id] = $Checkpoint.Items[$id] }
        }
    }
    $selected = 0

    for ($i = 0; $i -lt $candidateList.Count -and $selected -lt $Limit; $i += 200) {
        $last = [Math]::Min($i + 199, $candidateList.Count - 1)
        $batch = @($candidateList[$i..$last])
        $ids = $batch.id -join ','
        $fields = 'System.Id,System.WorkItemType,System.State,System.CreatedDate,System.ChangedDate,System.AreaId,System.AreaPath'
        $url = "$baseUrl/_apis/wit/workitems?ids=$ids&fields=$fields&api-version=$apiVersion"
        $details = Invoke-AdoRest -Url $url -Headers $headers
        $byId = @{}
        foreach ($wi in $details.value) { $byId[[string]$wi.id] = $wi }

        foreach ($candidate in $batch) {
            $id = [string]$candidate.id
            $wi = $byId[$id]
            if (-not $wi) { throw "Work item $id was missing from the date-filter metadata response." }
            $changedDate = Get-ServerChangedDateKey ([string]$wi.fields.'System.ChangedDate')
            $previous = if ($Checkpoint -and $Checkpoint.Items.ContainsKey($id)) { $Checkpoint.Items[$id] } else { $null }
            $eligible = $null
            if ($previous -and $previous.ChangedDate -eq $changedDate) {
                if (($previous.Eligible -and $reuse.Included) -or (-not $previous.Eligible -and $reuse.Excluded)) { $eligible = $previous.Eligible }
            }
            if ($null -eq $eligible) {
                $eligible = Test-ItemInDateWindow $wi $StartDay $EndDay $Categories $HistoryCache
            }
            # Keep history only for rows that will be rebuilt.
            if ($null -ne $HistoryCache -and (-not $eligible -or $ReusableRowKeys[$id] -eq $changedDate)) {
                $HistoryCache.Remove($id)
            }
            $checkpointItems[$id] = @{ ChangedDate = $changedDate; Eligible = [bool]$eligible }
            if ($eligible) {
                $selectedItems.Add($candidate)
                $metadataById[$id] = $wi
                $selected++
                if ($selected -eq $Limit) { break }
            }
        }
    }

    return [pscustomobject]@{
        Items = $selectedItems.ToArray()
        MetadataById = $metadataById
        Checkpoint = @{
            Version = 2
            Fingerprint = $Fingerprint
            WindowStart = $StartDay
            WindowEnd = $EndDay
            Items = $checkpointItems
            StateCategories = $Categories
        }
    }
}

function Add-AreaNodePaths {
    param(
        $Node,
        [hashtable]$AreaPathMap
    )

    # Paths are composed from node names rather than taken from node.path,
    # because the classification API returns paths that include the "Area" root
    # segment (\Project\Area\Team) which work item System.AreaPath values omit
    # (Project\Team). Composing from names also avoids localisation of that
    # root segment.
    # The walk is iterative to avoid recursion limits on deep trees and the
    # PowerShell pitfall where @($node.children) on a leaf yields one $null item.
    if ($null -eq $Node) { return }

    $stack = [System.Collections.Stack]::new()
    $stack.Push([pscustomobject]@{ Node = $Node; Path = $null })

    while ($stack.Count -gt 0) {
        $entry = $stack.Pop()
        $current = $entry.Node
        if ($null -eq $current) { continue }

        $name = [string]$current.name
        $path = if ([string]::IsNullOrEmpty($entry.Path)) { $name } else { "$($entry.Path)\$name" }

        if ($null -ne $current.id -and -not [string]::IsNullOrWhiteSpace($path)) {
            $AreaPathMap[[string]$current.id] = $path
        }

        $children = $current.children
        if ($null -ne $children) {
            foreach ($child in $children) {
                if ($null -ne $child) {
                    $stack.Push([pscustomobject]@{ Node = $child; Path = $path })
                }
            }
        }
    }
}

function Get-AreaPathMap {
    param(
        $BaseUrl,
        $ApiVersion,
        $Headers
    )

    # Resolved directly (not via Invoke-AdoRest) so that a failure here degrades
    # gracefully instead of terminating the whole export: Invoke-AdoRest calls
    # exit after retries, which would abort the run before any file is written.
    $areaPathMap = @{}
    try {
        $areaTree = Invoke-RestMethod -Uri "$BaseUrl/_apis/wit/classificationnodes/areas?`$depth=14&api-version=$ApiVersion" -Method Get -Headers $Headers -ContentType "application/json" -ErrorAction Stop
        Add-AreaNodePaths -Node $areaTree -AreaPathMap $areaPathMap
    }
    catch {
        Write-Warning "Could not load the Area Path classification tree ($($_.Exception.Message)). Area Path values will use each work item's System.AreaPath as-is."
        return @{}
    }

    return $areaPathMap
}

function Resolve-AreaPath {
    param(
        $Fields,
        [hashtable]$AreaPathMap,
        $WorkItemId,
        $AreaId
    )

    # System.AreaId is the stable identifier for a classification node, while
    # System.AreaPath is a denormalised copy that Azure DevOps reconciles with a
    # background job after a node is moved or renamed. That reconciliation can
    # lag or be skipped for work items excluded from backlog and board
    # processing, such as Removed and Rejected, which leaves the path stale on
    # the live item. Resolving the id against the current classification tree
    # keeps the export correct regardless of that lag.
    $resolvedId = if ($AreaId) { [string]$AreaId } else { [string]$Fields."System.AreaId" }

    if ($resolvedId) {
        if ($AreaPathMap.ContainsKey($resolvedId)) {
            return $AreaPathMap[$resolvedId]
        }
        if ($AreaPathMap.Count -gt 0) {
            Write-Warning "Could not resolve Area ID '$resolvedId' for work item $WorkItemId from the current classification tree. Using System.AreaPath."
        }
    }

    return $Fields."System.AreaPath"
}

function Set-RowValue {
    param(
        $Row,
        [string]$Name,
        $Value
    )

    if ($Row -is [System.Collections.IDictionary]) {
        $Row[$Name] = $Value
        return
    }

    $property = $Row.PSObject.Properties[$Name]
    if ($property) {
        $property.Value = $Value
    }
}

function Set-AreaPathMetadata {
    param(
        $RowMap,
        [string]$AreaPath,
        [System.Collections.IDictionary]$CalcFlags
    )

    $areaParts = $AreaPath -split '\\'

    if ($CalcFlags["NodeName"]) { Set-RowValue -Row $RowMap -Name "Node Name" -Value $areaParts[-1] }

    if ($CalcFlags["AreaHierarchy"]) {
        for ($i = 0; $i -lt 7; $i++) {
            $value = if ($areaParts.Count -gt $i) { $areaParts[$i] } else { "" }
            Set-RowValue -Row $RowMap -Name "Area Level $($i + 1)" -Value $value
        }
    }

    Set-RowValue -Row $RowMap -Name "Area Path" -Value $AreaPath
}

function Get-ExistingCache {
    param($Path, $TargetHeaders, $Format)
    
    if (-not (Test-Path $Path)) { return $null }

    try {
        Write-Host "Reading existing file for incremental comparison..." -ForegroundColor Cyan
        $cache = @{}

        if ($Format -eq 'json') {
            $jsonContent = Get-Content -Path $Path -Raw -Encoding UTF8 | ConvertFrom-Json
            if ($jsonContent.Count -lt 2) { return $null } 

            $fileHeaders = $jsonContent[0]
            if (($fileHeaders -join "|") -ne ($TargetHeaders -join "|")) { 
                Write-Warning "Schema mismatch detected. Forcing full reload."
                return $null 
            }

            $idIndex = $fileHeaders.IndexOf("ID")
            $changeIndex = $fileHeaders.IndexOf("Changed Date")

            if ($idIndex -eq -1 -or $changeIndex -eq -1) {
                Write-Warning "Existing file missing ID or Changed Date. Forcing full reload."
                return $null
            }

            for ($i = 1; $i -lt $jsonContent.Count; $i++) {
                $row = $jsonContent[$i]
                $objMap = [ordered]@{}
                for ($c = 0; $c -lt $fileHeaders.Count; $c++) { $objMap[$fileHeaders[$c]] = $row[$c] }
                $cache[$row[$idIndex]] = @{ Data = [PSCustomObject]$objMap; ChangedDate = $row[$changeIndex] }
            }
        }
        elseif ($Format -eq 'csv') {
            $csvContent = Import-Csv -Path $Path -Encoding UTF8
            if (-not $csvContent -or $csvContent.Count -eq 0) { return $null }
            
            $fileHeaders = $csvContent[0].psobject.properties.name
            if (($fileHeaders -join "|") -ne ($TargetHeaders -join "|")) { 
                Write-Warning "Schema mismatch detected. Forcing full reload."
                return $null 
            }

            foreach ($row in $csvContent) {
                $cache[$row.ID] = @{ Data = $row; ChangedDate = $row."Changed Date" }
            }
        }
        else {
            Write-Warning "Incremental updates cannot read existing Excel (.xlsx) files directly. Starting fresh."
            return $null
        }

        return $cache
    }
    catch {
        Write-Warning "Could not parse existing file. Starting fresh. Error: $($_.Exception.Message)"
        return $null
    }
}

function Get-FlowMetricsRow {
    param(
        $Id,
        $BaseUrl,
        $ApiVersion,
        $BoardColumns,
        $SplitMap,
        $FieldRefMap,
        $CalcFlags,
        $FixDecreasingDates,
        $ColFieldRef,
        $DoneFieldRef,
        $AreaPathMap,
        $AreaId,
        $IncludeChildCount,
        $Headers,
        $PrefetchedUpdates
    )

    # 1. Fetch Current State
    $expandParam = if ($IncludeChildCount) { "Relations" } else { "None" }
    $wiDetail = Invoke-AdoRest -Url "$BaseUrl/_apis/wit/workitems/$($Id)?`$expand=$expandParam&api-version=$ApiVersion" -Headers $Headers
    
    $rawTags = $wiDetail.fields."System.Tags"
    $formattedTags = ""
    if (-not [string]::IsNullOrWhiteSpace($rawTags)) {
        $tagList = $rawTags -split ";" | ForEach-Object { $_.Trim() }
        $formattedTags = "[" + ($tagList -join "|") + "]"
    }

    $changedDateStr = ""
    if ($wiDetail.fields."System.ChangedDate") {
        try {
            $changedDateStr = ([DateTimeOffset]::Parse(
                [string]$wiDetail.fields."System.ChangedDate",
                [Globalization.CultureInfo]::InvariantCulture
            )).ToLocalTime().ToString("o", [Globalization.CultureInfo]::InvariantCulture)
        } catch {
            $changedDateStr = $wiDetail.fields."System.ChangedDate"
        }
    }

    $rowMap = [ordered]@{
        "ID" = $wiDetail.id
        "Link" = $wiDetail._links.html.href
        "Title" = $wiDetail.fields."System.Title"
        "Work Item Type" = $wiDetail.fields."System.WorkItemType"
        "Tags" = $formattedTags
        "Changed Date" = $changedDateStr 
    }

    # 2. Dynamic Field Injection
    $fullAreaPath = Resolve-AreaPath -Fields $wiDetail.fields -AreaPathMap $AreaPathMap -WorkItemId $wiDetail.id -AreaId $AreaId
    Set-AreaPathMetadata -RowMap $rowMap -AreaPath $fullAreaPath -CalcFlags $CalcFlags

    foreach ($h in $FieldRefMap.Keys) {
        $val = $wiDetail.fields."$($FieldRefMap[$h])"
        if ($val -match '^\d{4}-\d{2}-\d{2}T') {
            try { $val = ([DateTime]$val).ToString("yyyy-MM-dd") } catch {}
        }
        $rowMap[$h] = $val
    }

    $rowMap["State"] = $wiDetail.fields."System.State"
    $rowMap["Blocked"] = $wiDetail.fields."Microsoft.VSTS.CMMI.Blocked"
    $rowMap["Blocked Days"] = 0

    if ($IncludeChildCount) {
        $cCount = 0
        if ($wiDetail.relations) {
            $cCount = @($wiDetail.relations | Where-Object { $_.rel -eq 'System.LinkTypes.Hierarchy-Forward' }).Count
        }
        $rowMap["ChildCount"] = $cCount
    }

    foreach ($col in $BoardColumns) { $rowMap[$col] = $null }

    # 3. History Replay (With WEF Field Detection)
    # Reuse history read by the date filter only if it already ends at the current revision.
    $updates = $null
    if ($PrefetchedUpdates -and $null -ne $wiDetail.rev) {
        $latestRev = ($PrefetchedUpdates.value | Measure-Object -Property rev -Maximum).Maximum
        if ($latestRev -eq $wiDetail.rev) { $updates = $PrefetchedUpdates }
    }
    if (-not $updates) {
        $updates = Invoke-AdoRest -Url "$BaseUrl/_apis/wit/workitems/$($Id)/updates?api-version=$ApiVersion" -Headers $Headers
    }
    
    $currentColName = $null
    $currentIsDone = $false
    $totalBlockedDays = 0
    $blockedStartDate = $null
    $isCurrentlyBlocked = $false
    $maxColIndexReached = -1

    $updates.value | Sort-Object -Property "rev" | ForEach-Object {
        $update = $_
        $changeDateVal = $update.fields."System.ChangedDate".newValue
        $currentDate = if ($changeDateVal) { [DateTime]$changeDateVal } else { $null }

        # Blocked Logic
        if ($update.fields -and $update.fields."Microsoft.VSTS.CMMI.Blocked") {
            $blockedStatus = $update.fields."Microsoft.VSTS.CMMI.Blocked".newValue
            if ($blockedStatus -eq "Yes") { $blockedStartDate = $currentDate; $isCurrentlyBlocked = $true } 
            elseif ($blockedStatus -eq "No" -and $isCurrentlyBlocked -and $blockedStartDate) {
                if ($currentDate) {
                    $days = ($currentDate.Date - $blockedStartDate.Date).Days
                    if ($days -gt 0) { $totalBlockedDays += $days }
                }
                $isCurrentlyBlocked = $false; $blockedStartDate = $null
            }
        }

        # Column Logic - Checking both WEF fields and System fields
        $hasColChange = $false
        
        $colUpdate = if ($update.fields."$ColFieldRef") { $update.fields."$ColFieldRef" } else { $update.fields."System.BoardColumn" }
        if ($colUpdate) { 
            $currentColName = $colUpdate.newValue
            $currentIsDone = $false
            $hasColChange = $true 
        }
        
        $doneUpdate = if ($update.fields."$DoneFieldRef") { $update.fields."$DoneFieldRef" } else { $update.fields."System.BoardColumnDone" }
        if ($doneUpdate) { 
            $currentIsDone = [bool]$doneUpdate.newValue
            $hasColChange = $true 
        }

        if ($hasColChange -and $currentColName) {
            $targetHeader = $currentColName
            if ($currentIsDone -and $SplitMap[$currentColName]) { $targetHeader = "$currentColName Done" }
            
            $targetIndex = $BoardColumns.IndexOf($targetHeader)

            if ($targetIndex -ge 0) {
                if (-not $rowMap[$targetHeader]) {
                    if ($currentDate) { $rowMap[$targetHeader] = $currentDate.ToString("yyyy-MM-dd") } 
                }
                if ($targetIndex -lt $maxColIndexReached) {
                    for ($i = $targetIndex + 1; $i -le $maxColIndexReached; $i++) {
                        $colToClear = $BoardColumns[$i]
                        $rowMap[$colToClear] = $null
                    }
                    $maxColIndexReached = $targetIndex
                } 
                else {
                    $maxColIndexReached = $targetIndex
                }
            }
        }
    }

    # 3.5. Live State Anchor
    # If the history replay missed the final column placement (e.g. State change bypass), force it here.
    $liveCol = if ($wiDetail.fields."$ColFieldRef") { $wiDetail.fields."$ColFieldRef" } else { $wiDetail.fields."System.BoardColumn" }
    $liveDone = if ($null -ne $wiDetail.fields."$DoneFieldRef") { $wiDetail.fields."$DoneFieldRef" } else { $wiDetail.fields."System.BoardColumnDone" }
    
    if ($liveCol) {
        $liveTarget = $liveCol
        if ($liveDone -and $SplitMap[$liveCol]) { $liveTarget = "$liveCol Done" }
        
        $liveTargetIndex = $BoardColumns.IndexOf($liveTarget)
        if ($liveTargetIndex -ge 0 -and -not $rowMap[$liveTarget]) {
            $anchorDateVal = $wiDetail.fields."Microsoft.VSTS.Common.StateChangeDate"
            if (-not $anchorDateVal) { $anchorDateVal = $wiDetail.fields."System.ChangedDate" }
            if ($anchorDateVal) {
                try {
                    $rowMap[$liveTarget] = ([DateTime]$anchorDateVal).ToString("yyyy-MM-dd")
                } catch {
                    $rowMap[$liveTarget] = $anchorDateVal
                }
                if ($liveTargetIndex -gt $maxColIndexReached) { $maxColIndexReached = $liveTargetIndex }
            }
        }
    }

    if ($isCurrentlyBlocked -and $blockedStartDate) {
        $now = Get-Date
        $days = ($now.Date - $blockedStartDate.Date).Days
        if ($days -gt 0) { $totalBlockedDays += $days }
    }
    $rowMap["Blocked Days"] = $totalBlockedDays


    # 4. Date Fix: Backward-Fill (ActionableAgile Compliance)
    if ($FixDecreasingDates) {
        $runningMinDate = [DateTime]::MaxValue

        # Sweep right-to-left
        for ($i = $BoardColumns.Count - 1; $i -ge 0; $i--) {
            $colName = $BoardColumns[$i]
            $thisDateStr = $rowMap[$colName]

            if ([string]::IsNullOrWhiteSpace($thisDateStr)) {
                # If column is empty but we have a downstream date, back-fill it
                if ($runningMinDate -lt [DateTime]::MaxValue) {
                    $rowMap[$colName] = $runningMinDate.ToString("yyyy-MM-dd")
                }
            }
            else {
                $thisDate = [DateTime]$thisDateStr
                # Enforce monotonicity: An upstream date cannot be newer than a downstream date
                if ($runningMinDate -lt [DateTime]::MaxValue -and $thisDate -gt $runningMinDate) {
                    $rowMap[$colName] = $runningMinDate.ToString("yyyy-MM-dd")
                } else {
                    # Establish new anchor
                    $runningMinDate = $thisDate
                }
            }
        }

        # Fallback for the initial column if empty
        if ([string]::IsNullOrWhiteSpace($rowMap[$BoardColumns[0]])) {
            if ($wiDetail.fields."System.CreatedDate") {
                $rowMap[$BoardColumns[0]] = ([DateTime]$wiDetail.fields."System.CreatedDate").ToString("yyyy-MM-dd")
            }
        }
    } 
    else {
        $createdDateVal = $wiDetail.fields."System.CreatedDate"
        if ($createdDateVal) {
            $createdDate = [DateTime]$createdDateVal
            $firstCol = $BoardColumns[0]
            if (-not $rowMap[$firstCol]) { $rowMap[$firstCol] = $createdDate.ToString("yyyy-MM-dd") }
        }
    }

    return $rowMap
}

Write-Host "Connecting to Azure DevOps organization: $Org" -ForegroundColor Cyan

# --- 1. Get Board Configuration ---
Write-Host "Fetching board configuration for '$Board'..."
$boards = Invoke-AdoRest -Url "$baseUrl/$encodedTeam/_apis/work/boards?api-version=$apiVersion" -Headers $headers
$boardConfig = $boards.value | Where-Object { $_.name -eq $Board }

if (-not $boardConfig) { Write-Error "Board '$Board' not found."; exit 1 }

$areaPathMap = Get-AreaPathMap -BaseUrl $baseUrl -ApiVersion $apiVersion -Headers $headers
Write-Host "Loaded $($areaPathMap.Count) canonical Area Paths." -ForegroundColor DarkGray

$colFieldRef = if ($boardConfig.fields.columnField.referenceName) { $boardConfig.fields.columnField.referenceName } else { "System.BoardColumn" }
$doneFieldRef = if ($boardConfig.fields.doneField.referenceName) { $boardConfig.fields.doneField.referenceName } else { "System.BoardColumnDone" }
Write-Host "Resolved Board Fields: Column = $colFieldRef" -ForegroundColor DarkGray

$columns = Invoke-AdoRest -Url "$($boardConfig.url)/columns?api-version=$apiVersion" -Headers $headers
$boardColumns = @(); $splitMap = @{}
foreach ($col in $columns.value) {
    $boardColumns += $col.name
    if ($col.isSplit) { $splitMap[$col.name] = $true; $boardColumns += "$($col.name) Done" }
}
Write-Host "Found Columns: $($boardColumns -join ' -> ')" -ForegroundColor Green

# --- 2. Configure Headers ---
$extraHeaders = @(); $fieldRefMap = @{}; $calcFlags = @{ "AreaHierarchy" = $false; "NodeName" = $false }
foreach ($fieldDef in $AdditionalFields) {
    if ($fieldDef -eq "AreaHierarchy") { $calcFlags["AreaHierarchy"] = $true; $extraHeaders += @("Area Level 1", "Area Level 2", "Area Level 3", "Area Level 4", "Area Level 5", "Area Level 6", "Area Level 7"); continue }
    if ($fieldDef -eq "NodeName") { $calcFlags["NodeName"] = $true; $extraHeaders += "Node Name"; continue }
    if ($fieldDef -match "=") { $p = $fieldDef -split "="; $h = $p[0].Trim(); $r = $p[1].Trim(); $extraHeaders += $h; $fieldRefMap[$h] = $r }
    else { $extraHeaders += $fieldDef; $fieldRefMap[$fieldDef] = $fieldDef }
}

# --- REORDERED: ID, Link, Title -> Workflow Steps -> Metadata
$finalHeaders = @("ID", "Link", "Title") + $boardColumns + @("Work Item Type", "Tags", "Changed Date") + $extraHeaders + @("State", "Area Path", "Blocked", "Blocked Days")
if ($ChildCount) { $finalHeaders += "ChildCount" }

# --- 3. Incremental Cache Load ---
$cache = $null
if ($IncrementalUpdate) {
    $cache = Get-ExistingCache -Path $Output -TargetHeaders $finalHeaders -Format $Format
    if ($cache) { Write-Host "Cache loaded: $($cache.Count) items found." -ForegroundColor Cyan }
}

# --- 4. Fetch Work Items (Lightweight) ---
Write-Host "Fetching work item list..."
$typeWhere = ""
$cleanTypes = $WorkItemTypes | ForEach-Object { $_ -split "," } | ForEach-Object { $_.Trim() } | Where-Object { $_ }
if ($cleanTypes.Count -gt 0) { $formattedList = ($cleanTypes | ForEach-Object { "'$_'" }) -join ","; $typeWhere = "AND [System.WorkItemType] IN ($formattedList)" } 
else {
    $backlogs = Invoke-AdoRest -Url "$baseUrl/$encodedTeam/_apis/work/backlogs?api-version=$apiVersion" -Headers $headers
    $backlogLevel = $backlogs.value | Where-Object { $_.name -eq $Board }
    if (-not $backlogLevel) { $backlogLevel = $backlogs.value | Where-Object { $_.id -eq $boardConfig.id } }
    if ($backlogLevel) { $category = $backlogLevel.categoryReferenceName; $typeWhere = "AND [System.WorkItemType] IN GROUP '$category'" } 
    else { Write-Error "Backlog Level not found."; exit 1 }
}

$areaWhere = ""; $targetAreas = @(); $cleanAreas = $AreaPaths | ForEach-Object { $_ -split "," } | ForEach-Object { $_.Trim().TrimStart('\') } | Where-Object { $_ }
if ($cleanAreas.Count -gt 0) { $targetAreas = $cleanAreas }
else {
    $teamSettings = Invoke-AdoRest -Url "$baseUrl/$encodedTeam/_apis/work/teamsettings/teamfieldvalues?api-version=$apiVersion" -Headers $headers
    foreach ($val in $teamSettings.values) { $targetAreas += $val.value }
}
if ($targetAreas.Count -gt 0) { $areaClauses = $targetAreas | ForEach-Object { "[System.AreaPath] UNDER '$_'" }; $areaWhere = "AND ( " + ($areaClauses -join " OR ") + " )" }

$stateCategories = @{}
$dateWindowHistory = @{}
$wiqlFilters = "$typeWhere $areaWhere"
if ($hasDateWindow -and $PSBoundParameters.ContainsKey('DateFrom')) {
    $prefilterTypes = if ($cleanTypes.Count -gt 0) { @($cleanTypes) } else { @($backlogLevel.workItemTypes | ForEach-Object { $_.name }) }
    $prefilterWhere = Get-DateWindowPrefilter -Types $prefilterTypes -StartDay $windowStart -Categories $stateCategories
    if ($prefilterWhere) { $wiqlFilters += " $prefilterWhere" }
}
$wiql = "SELECT [System.Id], [System.ChangedDate] FROM WorkItems WHERE [System.TeamProject] = '$Project' $wiqlFilters ORDER BY [System.ChangedDate] DESC"
$dateWindowCheckpoint = $null
$dateWindowMetadataLookup = $null
if ($checkpointEnabled) {
    # The window itself is stored in the checkpoint so a moving window can reuse decisions.
    $scopeFingerprint = [ordered]@{
        Organization = $Org
        Project = $Project
        Team = $Team
        Board = $Board
        WorkItemTypes = @($cleanTypes | Sort-Object)
        WorkItemTypeClause = $typeWhere
        AreaPaths = @($targetAreas | Sort-Object)
        TimeZone = [TimeZoneInfo]::Local.Id
        ColumnField = $colFieldRef
        DoneField = $doneFieldRef
        BoardColumns = @($boardColumns)
    }
    $dateWindowFingerprint = Get-JsonHash $scopeFingerprint
    $dateWindowCheckpoint = Read-DateWindowCheckpoint -Path "$Output.checkpoint.json" -Fingerprint $dateWindowFingerprint
}
$queryResponse = Invoke-RestMethod -Uri "$baseUrl/_apis/wit/wiql?api-version=$apiVersion" -Method Post -Headers $headers -Body (@{ query = $wiql } | ConvertTo-Json) -ContentType "application/json"
if ($hasDateWindow) {
    if ($checkpointEnabled) {
        $reusableRowKeys = @{}
        if ($cache) {
            foreach ($cachedId in $cache.Keys) {
                $cachedDate = [string]$cache[$cachedId].ChangedDate
                if ($cachedDate -match 'T') {
                    try { $reusableRowKeys[[string]$cachedId] = Get-ServerChangedDateKey $cachedDate } catch {}
                }
            }
        }
        $selection = Select-DateWindowItemsWithCheckpoint -Candidates $queryResponse.workItems -StartDay $windowStart -EndDay $windowEnd -Limit $HistoryLimit -Checkpoint $dateWindowCheckpoint -Fingerprint $dateWindowFingerprint -Categories $stateCategories -HistoryCache $dateWindowHistory -ReusableRowKeys $reusableRowKeys
        $rawWorkItems = @($selection.Items)
        $dateWindowCheckpoint = $selection.Checkpoint
        $dateWindowMetadataLookup = $selection.MetadataById
    } else {
        $rawWorkItems = @(Select-DateWindowItems -Candidates $queryResponse.workItems -StartDay $windowStart -EndDay $windowEnd -Limit $HistoryLimit -Categories $stateCategories -HistoryCache $dateWindowHistory)
    }
    $allIds = @($rawWorkItems | Select-Object -ExpandProperty id)
} else {
    $rawWorkItems = $queryResponse.workItems | Select-Object -First $HistoryLimit
    $allIds = @($rawWorkItems.id)
}

# --- 5. Determine Delta ---
$itemsToProcess = [System.Collections.Generic.List[Object]]::new()
$cachedRowsToKeep = [System.Collections.Generic.List[Object]]::new()

# Lightweight metadata for every item in scope. This always runs because
# System.AreaId is only returned when requested through the fields= option,
# which cannot be combined with the $expand used for the full item fetch.
# Without it a full (non-incremental) export could not detect a stale
# System.AreaPath left behind by a moved classification node.
$areaIdLookup = @{}
$batchedItems = [System.Collections.Generic.List[Object]]::new()
if ($dateWindowMetadataLookup) {
    foreach ($item in $rawWorkItems) {
        $wi = $dateWindowMetadataLookup[[string]$item.id]
        if ($wi) {
            $batchedItems.Add($wi)
            $areaId = [string]$wi.fields."System.AreaId"
            if ($areaId) { $areaIdLookup[[string]$wi.id] = $areaId }
        }
    }
} else {
    $start = 0
    while ($start -lt $allIds.Count) {
        $count = [Math]::Min(200, $allIds.Count - $start)
        $batchIds = $allIds[$start..($start + $count - 1)]
        $start += $count

        $batchUrl = "$baseUrl/_apis/wit/workitems?ids=$($batchIds -join ',')&fields=System.Id,System.ChangedDate,System.AreaId,System.AreaPath&api-version=$apiVersion"
        $batchResponse = Invoke-AdoRest -Url $batchUrl -Headers $headers

        foreach ($wi in $batchResponse.value) {
            $batchedItems.Add($wi)
            $areaId = [string]$wi.fields."System.AreaId"
            if ($areaId) { $areaIdLookup[[string]$wi.id] = $areaId }
        }
    }
}

if ($cache) {
    Write-Host "Calculating delta..." -ForegroundColor Cyan
    $newCount = 0; $changeCount = 0; $skipCount = 0

    foreach ($wi in $batchedItems) {
        $id = [string]$wi.id
        $serverDateStr = $wi.fields."System.ChangedDate"

        if ($cache.ContainsKey($id)) {
            $cachedDateStr = $cache[$id].ChangedDate
            $isMatch = $false
            if ($serverDateStr -and $cachedDateStr -and $cachedDateStr -match 'T') {
                try {
                    $dtServer = [DateTimeOffset]::Parse([string]$serverDateStr, [Globalization.CultureInfo]::InvariantCulture).ToUniversalTime()
                    $dtCache = [DateTimeOffset]::Parse([string]$cachedDateStr, [Globalization.CultureInfo]::InvariantCulture).ToUniversalTime()
                    if ($dtServer -eq $dtCache) { $isMatch = $true }
                } catch {
                    if ($serverDateStr -eq $cachedDateStr) { $isMatch = $true }
                }
            }

            if ($isMatch) {
                $cachedRow = $cache[$id].Data
                $canonicalAreaPath = Resolve-AreaPath -Fields $wi.fields -AreaPathMap $areaPathMap -WorkItemId $wi.id
                Set-AreaPathMetadata -RowMap $cachedRow -AreaPath $canonicalAreaPath -CalcFlags $calcFlags
                $cachedRowsToKeep.Add($cachedRow)
                $skipCount++
            } else {
                $itemsToProcess.Add($wi)
                $changeCount++
            }
        } else {
            $itemsToProcess.Add($wi)
            $newCount++
        }
    }
    Write-Host "Delta: $newCount New, $changeCount Changed, $skipCount Skipped." -ForegroundColor Yellow
} else {
    foreach($item in $rawWorkItems) { $itemsToProcess.Add($item) }
}

# --- 6. Process Loop ---
$psVersion = $PSVersionTable.PSVersion.Major
$processedResults = [System.Collections.Generic.List[Object]]::new()

if ($itemsToProcess.Count -gt 0) {
    if ($psVersion -ge 7) {
        Write-Host "Processing $($itemsToProcess.Count) items in Parallel..." -ForegroundColor Yellow
        $funcInvokeRest = ${function:Invoke-AdoRest}.ToString()
        $funcGetRow = ${function:Get-FlowMetricsRow}.ToString()
        $funcResolveAreaPath = ${function:Resolve-AreaPath}.ToString()
        $funcSetRowValue = ${function:Set-RowValue}.ToString()
        $funcSetAreaPathMetadata = ${function:Set-AreaPathMetadata}.ToString()
        $itemsArray = $itemsToProcess.ToArray()

        $pResults = $itemsArray | ForEach-Object -Parallel {
            ${function:Invoke-AdoRest} = $using:funcInvokeRest
            ${function:Get-FlowMetricsRow} = $using:funcGetRow
            ${function:Resolve-AreaPath} = $using:funcResolveAreaPath
            ${function:Set-RowValue} = $using:funcSetRowValue
            ${function:Set-AreaPathMetadata} = $using:funcSetAreaPathMetadata
            
            $row = Get-FlowMetricsRow `
                -Id $_.id `
                -BaseUrl $using:baseUrl `
                -ApiVersion $using:apiVersion `
                -BoardColumns $using:boardColumns `
                -SplitMap $using:splitMap `
                -FieldRefMap $using:fieldRefMap `
                -CalcFlags $using:calcFlags `
                -FixDecreasingDates $using:FixDecreasingDates `
                -ColFieldRef $using:colFieldRef `
                -DoneFieldRef $using:doneFieldRef `
                -AreaPathMap $using:areaPathMap `
                -AreaId ($using:areaIdLookup)[[string]$_.id] `
                -IncludeChildCount $using:ChildCount `
                -Headers $using:headers `
                -PrefetchedUpdates ($using:dateWindowHistory)[[string]$_.id]
            return [PSCustomObject]$row
        } -ThrottleLimit $ThrottleLimit

        foreach($r in $pResults) { $processedResults.Add($r) }
    } 
    else {
        Write-Host "Processing $($itemsToProcess.Count) items Sequentially..." -ForegroundColor Yellow
        $current = 0; $total = $itemsToProcess.Count
        foreach ($item in $itemsToProcess) {
            $current++
            $row = Get-FlowMetricsRow `
                -Id $item.id `
                -BaseUrl $baseUrl `
                -ApiVersion $apiVersion `
                -BoardColumns $boardColumns `
                -SplitMap $splitMap `
                -FieldRefMap $fieldRefMap `
                -CalcFlags $calcFlags `
                -FixDecreasingDates $FixDecreasingDates `
                -ColFieldRef $colFieldRef `
                -DoneFieldRef $doneFieldRef `
                -AreaPathMap $areaPathMap `
                -AreaId $areaIdLookup[[string]$item.id] `
                -IncludeChildCount $ChildCount `
                -Headers $headers `
                -PrefetchedUpdates $dateWindowHistory[[string]$item.id]

            $processedResults.Add([PSCustomObject]$row)
            Write-Progress -Activity "Processing Work Items" -Status "ID: $($item.id) ($current/$total)" -PercentComplete (($current / $total) * 100)
        }
    }
}

# --- 7. Merge and Export ---
Write-Host "Merging & Exporting to $Format format..." -ForegroundColor Cyan

$allData = [System.Collections.Generic.List[PSCustomObject]]::new()
foreach($c in $cachedRowsToKeep) { $allData.Add($c) }
foreach($p in $processedResults) { $allData.Add($p) }

if ($Format -eq 'json') {
    $jsonRows = [System.Collections.Generic.List[String]]::new()
    function Format-JsonStr { 
        param($s) 
        if ($s -is [DateTime]) { return '"' + $s.ToString("yyyy-MM-dd") + '"' }
        $text = $s.ToString().Replace('\', '\\').Replace('"', '\"')
        # JSON forbids raw control characters, e.g. a tab pasted into a work item title.
        if ($text -match '[\x00-\x1F]') {
            $text = [regex]::Replace($text, '[\x00-\x1F]', {
                param($m)
                switch ([int][char]$m.Value) {
                    8 { '\b' } 9 { '\t' } 10 { '\n' } 12 { '\f' } 13 { '\r' }
                    default { '\u{0:x4}' -f [int][char]$m.Value }
                }
            })
        }
        return '"' + $text + '"'
    }

    $headerStr = "[" + (($finalHeaders | ForEach-Object { Format-JsonStr $_ }) -join ",") + "]"
    $jsonRows.Add($headerStr)

    foreach ($item in $allData) {
        $rowValues = @()
        foreach ($h in $finalHeaders) {
            $val = $item.$h
            if ($null -eq $val) { $val = "" }
            $rowValues += Format-JsonStr $val
        }
        $jsonRows.Add("[" + ($rowValues -join ",") + "]")
    }

    $finalJson = "[" + [Environment]::NewLine + ($jsonRows -join "," + [Environment]::NewLine) + [Environment]::NewLine + "]"
    if ($checkpointEnabled) {
        $finalJson | Set-Content -Path $Output -Encoding UTF8 -ErrorAction Stop
    } else {
        $finalJson | Set-Content -Path $Output -Encoding UTF8
    }

} elseif ($Format -eq 'csv' -or $Format -eq 'excel') {
    $excelSuccess = $false

    function Export-FlowCsv {
        param($Path, [switch]$UseCulture)
        $csvOptions = @{ NoTypeInformation = $true }
        if ($UseCulture) { $csvOptions.UseCulture = $true }
        if ($checkpointEnabled) { $csvOptions.ErrorAction = 'Stop' }
        if ($hasDateWindow -and $allData.Count -eq 0) {
            # Export-Csv needs an object to discover column names.
            [pscustomobject]@{} | Select-Object $finalHeaders | ConvertTo-Csv @csvOptions |
                Select-Object -First 1 | Set-Content -LiteralPath $Path -Encoding UTF8 -ErrorAction Stop
        } else {
            $allData | Select-Object $finalHeaders | Export-Csv -Path $Path -Encoding UTF8 @csvOptions
        }
    }

    if ($Format -eq 'excel') {
        $absOutput = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Output) -replace '/', '\'
        $outDir = Split-Path $absOutput
        if (-not (Test-Path $outDir)) { New-Item -ItemType Directory -Force -Path $outDir | Out-Null }
        if (Test-Path $absOutput) { Remove-Item $absOutput -Force }

        $tempCsv = Join-Path $outDir ("~temp_" + [System.Guid]::NewGuid().ToString().Substring(0,8) + ".csv")
        Export-FlowCsv -Path $tempCsv -UseCulture

        try {
            Write-Host "Invoking Excel COM Object for native .xlsx conversion..." -ForegroundColor Gray
            $excel = New-Object -ComObject Excel.Application
            $excel.DisplayAlerts = $false
            $wb = $excel.Workbooks.Open($tempCsv)
            
            $wb.Worksheets.Item(1).Rows.Item(1).Font.Bold = $true
            
            $wb.SaveAs($absOutput, 51) # 51 = xlOpenXMLWorkbook (.xlsx)
            
            if (Test-Path $absOutput) {
                $excelSuccess = $true
            } else {
                Write-Warning "Excel reported success but the file was not found at: $absOutput"
            }
            
        } catch {
            Write-Warning "Failed to generate native Excel file: $($_.Exception.Message)"
        } finally {
            if ($null -ne $wb) { try { $wb.Close($false) } catch {} }
            if ($null -ne $excel) { 
                try { $excel.Quit() } catch {}
                [System.Runtime.Interopservices.Marshal]::ReleaseComObject($excel) | Out-Null
            }
            if (Test-Path $tempCsv) { Remove-Item $tempCsv -Force -ErrorAction SilentlyContinue }
        }
    }

    if ($Format -eq 'csv' -or -not $excelSuccess) {
        if (-not $excelSuccess -and $Format -eq 'excel') {
            Write-Warning "Falling back to standard CSV format."
            $Output = $Output -replace '\.xlsx$', '.csv'
        }
        Export-FlowCsv -Path $Output
    }
}

Write-Host "Export complete! File saved to: $Output" -ForegroundColor Green
if ($checkpointEnabled -and $dateWindowCheckpoint) {
    Write-DateWindowCheckpoint -Path "$Output.checkpoint.json" -Checkpoint $dateWindowCheckpoint
}
