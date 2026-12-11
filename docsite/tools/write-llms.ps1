<#
.SYNOPSIS
  Writes llms.txt into the built documentation site: the task index, then one line for each page of the guide.

.DESCRIPTION
  The task index comes from the "Task index" section of docsite/index.md; the script fails when
  Source/Core/README.md does not hold the same lines.
  The pages and their groups come from docsite/articles/toc.yml. Each line is the page's first heading, its address
  and the first sentence of prose under the heading, so there is nothing to keep up to date by hand.
  The script fails when a page has no heading or no such sentence, or when its page is not in the built site.

.PARAMETER Site
  The built site (the DocFX output folder).

.EXAMPLE
  dotnet docfx docsite/docfx.json
  pwsh docsite/tools/write-llms.ps1
#>
#Requires -Version 7.0
[CmdletBinding()]
param([string]$Site = (Join-Path $PSScriptRoot '..\_site'))

$ErrorActionPreference = 'Stop'
$Site = (Resolve-Path $Site).Path
$articles = Join-Path $PSScriptRoot '..\articles'
$base = 'https://open-net-libraries.github.io/Open.Database.Extensions'

function Get-PageLine([string]$href) {
  $title = $null
  $summary = $null
  $inFence = $false
  foreach ($line in Get-Content (Join-Path $articles $href)) {
    if ($line -match '^\s*(```|~~~)') { $inFence = -not $inFence; continue }
    if ($inFence) { continue }
    if (-not $title) {
      if ($line -match '^# (.+)') { $title = $Matches[1].Trim() }
      continue
    }
    # Prose only: not a heading, note, image, table, list, include or tag. A paragraph may open in bold.
    if ($line -match '^\s*$|^\s*(#|>|!|\||-|<|\[!|\d+\.|\* )') { continue }
    $summary = $line
    break
  }

  if (-not $title -or -not $summary) { throw "${href}: no heading, or no sentence under it" }

  $summary = $summary -replace '\[([^\]]+)\]\([^)]*\)', '$1' -replace '\*\*', ''
  $summary = ($summary -split '(?<=[.?!])\s+(?=[A-Z`])', 2)[0].Trim()
  $page = $href -replace '\.md$', '.html'
  if (-not (Test-Path (Join-Path $Site "articles/$page"))) { throw "${href}: the built site has no articles/$page" }

  "- [$title]($base/articles/$page): $summary"
}

$lines = [System.Collections.Generic.List[string]]::new()
$lines.Add('# Open.Database.Extensions (ODX)')
$lines.Add('')
$lines.Add('> You write the SQL. ODX writes the ADO.NET around it, for any ADO.NET provider.')
# The home page's task index comes first. The Core README holds the same lines with the same addresses.
$homePage = Get-Content -Raw (Join-Path $PSScriptRoot '..\index.md')
$index = [regex]::Match($homePage, '(?ms)^## Task index\r?\n(.*?)(?=^## )').Groups[1].Value.Trim()
$index = $index -replace '\]\((articles/[^)#]+)\.md', "]($base/`$1.html"
$readme = Get-Content (Join-Path $PSScriptRoot '..\..\Source\Core\README.md')
$tasks = 0
$lines.Add('')
$lines.Add('## Task index')
$lines.Add('')
foreach ($line in $index -split '\r?\n') {
  if ($line.StartsWith('- ')) {
    if ($readme -cnotcontains $line) { throw "Source/Core/README.md lacks this task index line of index.md: $line" }
    $tasks++
  }

  $lines.Add($line)
}

if ($tasks -eq 0) { throw 'No task index lines were read from index.md' }
$group = 'Guide'
$written = $null
$count = 0
foreach ($entry in Get-Content (Join-Path $articles 'toc.yml')) {
  if ($entry -match '^- name:\s*(.+)') { $group = $Matches[1].Trim(); continue }
  if ($entry -match '^- href:') { $group = 'Performance' }
  if ($entry -notmatch 'href:\s*(\S+\.md)\s*$') { continue }
  $href = $Matches[1]
  if ($group -ne $written) {
    $lines.Add('')
    $lines.Add("## $group")
    $lines.Add('')
    $written = $group
  }

  $lines.Add((Get-PageLine $href))
  $count++
}

$lines.Add('')
$lines.Add('## Reference')
$lines.Add('')
$lines.Add("- [API reference]($base/api/index.html): every public type and member.")

if ($count -lt 20) { throw "Only $count pages were read from toc.yml" }
Set-Content -Path (Join-Path $Site 'llms.txt') -Value $lines -Encoding utf8
"llms.txt lists $tasks tasks and $count pages."
