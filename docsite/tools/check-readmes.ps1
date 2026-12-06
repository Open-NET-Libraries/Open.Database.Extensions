<#
.SYNOPSIS
  Checks the rules of docsite/CONTRIBUTING-DOCS.md that apply to the five package READMEs.

.DESCRIPTION
  A package README is the page nuget.org shows for the package, so it must stand on its own:
  - the "The packages" section (the table and the sentence after it) is the same in all five, apart from which row
    says "(this package)";
  - the banner is directly under the H1, is linked by its absolute raw.githubusercontent.com URL, and the tagline
    in its alt text is not repeated as text anywhere in the README;
  - every image is on a host that nuget.org renders images from (the list on
    https://learn.microsoft.com/nuget/nuget-org/package-readme-on-nuget-org);
  - no raw HTML tag that nuget.org's Markdown renderer would drop is needed: none is used.
  Link targets are checked by check-links.ps1.

.PARAMETER Repo
  The repository checkout.
#>
[CmdletBinding()]
param([string]$Repo = (Join-Path $PSScriptRoot '..\..'))

$ErrorActionPreference = 'Stop'
$Repo = (Resolve-Path $Repo).Path.TrimEnd('\', '/')
$readmes = 'Core', 'MSSqlClient', 'Channel', 'Dataflow', 'Extensions' | ForEach-Object { "Source/$_/README.md" }

# Hosts nuget.org renders images from (learn.microsoft.com/nuget/nuget-org/package-readme-on-nuget-org).
$allowedHosts = @(
  'api.codacy.com', 'api.codeclimate.com', 'api.dependabot.com', 'api.reuse.software', 'api.travis-ci.com',
  'app.codacy.com', 'app.deepsource.com', 'avatars.githubusercontent.com', 'badgen.net', 'badges.gitter.im',
  'camo.githubusercontent.com', 'caniuse.bitsofco.de', 'cdn.jsdelivr.net', 'cdn.syncfusion.com', 'ci.appveyor.com',
  'circleci.com', 'cloudback.it', 'codecov.io', 'codefactor.io', 'coveralls.io', 'dev.azure.com', 'devpod.sh',
  'flat.badgen.net', 'gitlab.com', 'i.imgur.com', 'img.shields.io', 'infragistics.com', 'isitmaintained.com',
  'media.githubusercontent.com', 'opencollective.com', 'raw.github.com', 'raw.githubusercontent.com', 'snyk.io',
  'sonarcloud.io', 'travis-ci.com', 'travis-ci.org', 'user-images.githubusercontent.com')

$errors = [System.Collections.Generic.List[string]]::new()
$sections = @{}
$heroPattern = '^\[!\[(?<alt>[^\]]+)\]\(https://raw\.githubusercontent\.com/Open-NET-Libraries/Open\.Database\.Extensions/master/docsite/images/hero-[a-z]+\.svg\)\]\(https://[^)\s]+\)\s*$'

foreach ($readme in $readmes) {
  $file = Join-Path $Repo $readme
  if (-not (Test-Path $file)) { $errors.Add("${readme}: file not found"); continue }
  $lines = [System.IO.File]::ReadAllText($file).Replace("`r`n", "`n").Split("`n")

  # The banner: the first non-blank line after the H1.
  if (-not $lines[0].StartsWith('# ')) { $errors.Add("${readme}: the first line must be the H1") }
  $i = 1
  while ($i -lt $lines.Count -and $lines[$i].Trim() -eq '') { $i++ }
  $hero = [regex]::Match($lines[$i], $heroPattern)
  if (-not $hero.Success) {
    $errors.Add("${readme}: the line under the H1 must be the banner, [![alt](https://raw.githubusercontent.com/.../docsite/images/hero-<package>.svg)](link)")
  }
  else {
    $tagline = ($hero.Groups['alt'].Value -split ': ', 2)[1]
    $rest = ($lines | Select-Object -Skip ($i + 1)) -join "`n"
    if ($tagline -and $rest.Contains($tagline)) { $errors.Add("${readme}: the banner's tagline '$tagline' is repeated as text") }
  }

  # Image hosts.
  $text = $lines -join "`n"
  $images = @([regex]::Matches($text, '!\[[^\]]*\]\((https?://[^)\s]+)\)') | ForEach-Object { $_.Groups[1].Value }) +
    @([regex]::Matches($text, '<img\b[^>]*\bsrc\s*=\s*"([^"]+)"', 'IgnoreCase') | ForEach-Object { $_.Groups[1].Value })
  foreach ($url in $images) {
    $uriHost = ([uri]$url).Host
    if ($uriHost -notin $allowedHosts) { $errors.Add("${readme}: image host '$uriHost' is not one nuget.org renders ($url)") }
  }
  if ($text -match '(?i)<(?:picture|video|iframe|details|div|table|p)\b') { $errors.Add("${readme}: raw HTML block tag; use Markdown only") }

  # "The packages": from its heading to the next heading or the bold line that follows the sentence, with the
  # row of this package turned into a plain row so that the five can be compared.
  $start = [array]::IndexOf($lines, '## The packages')
  if ($start -lt 0) { $errors.Add("${readme}: no '## The packages' section"); continue }
  $block = [System.Collections.Generic.List[string]]::new()
  for ($j = $start; $j -lt $lines.Count; $j++) {
    if ($j -gt $start -and ($lines[$j].StartsWith('## ') -or $lines[$j].StartsWith('**Coming from') -or $lines[$j].StartsWith('[Documentation]'))) { break }
    $block.Add($lines[$j])
  }
  $normal = ($block -join "`n").Trim() -replace '\*\*(Open\.Database\.Extensions[A-Za-z.]*)\*\* \(this package\)', '[$1](https://www.nuget.org/packages/$1/)'
  if (([regex]::Matches($block -join "`n", '\(this package\)')).Count -ne 1) { $errors.Add("${readme}: exactly one row must say '(this package)'") }
  $sections[$readme] = $normal
}

$reference = $sections.Values | Select-Object -First 1
foreach ($readme in $sections.Keys) {
  if ($sections[$readme] -ne $reference) { $errors.Add("${readme}: the 'The packages' section differs from the other READMEs (it must be identical in all five)") }
}

if ($errors.Count -gt 0) {
  $summary = @('## README check', '') + ($errors | ForEach-Object { "- $_" })
  $summary
  if ($env:GITHUB_STEP_SUMMARY) { $summary -join "`n" | Out-File -FilePath $env:GITHUB_STEP_SUMMARY -Append -Encoding utf8 }
  exit 1
}
"The five package READMEs follow the rules: banner, image hosts, one packages table."
exit 0
