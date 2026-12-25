param(
    [string]$Token = $(if ($env:MODRINTH_TOKEN) { $env:MODRINTH_TOKEN } else { [Environment]::GetEnvironmentVariable("MODRINTH_API_TK", "User") }),
    [switch]$Publish
)

$ErrorActionPreference = "Stop"

if ([string]::IsNullOrWhiteSpace($Token)) {
    Write-Error "Set MODRINTH_TOKEN (Modrinth Personal Access Token with PROJECT_CREATE scope) or pass -Token <pat>."
    exit 1
}

$repoRoot = Split-Path -Parent $PSScriptRoot
$bodyText = [System.IO.File]::ReadAllText((Join-Path $PSScriptRoot "DESCRIPTION.md"), [System.Text.Encoding]::UTF8)
$iconPath = Join-Path $repoRoot "src\main\resources\assets\hopline\icon.png"

$payload = @{
    slug                  = "stagehop"
    title                 = "StageHop"
    description           = "P2P host prewarming and Art-Net/Resolume UDP tunneling library (Hopline fork for SwapCraft & StageCraft)."
    body                  = $bodyText
    categories            = @("library")
    additional_categories = @("utility")
    client_side           = "required"
    server_side           = "unsupported"
    project_type          = "mod"
    license_id            = "MIT"
    license_url           = "https://github.com/KorahX365/hopline/blob/main/LICENSE"
    source_url            = "https://github.com/KorahX365/hopline"
    issues_url            = "https://github.com/KorahX365/hopline/issues"
    disclosures           = @("ai_content_code", "derivative_work")
    initial_versions      = @()
    is_draft              = (-not $Publish.IsPresent)
} | ConvertTo-Json -Depth 5

Add-Type -AssemblyName System.Net.Http
$client = [System.Net.Http.HttpClient]::new()
$client.DefaultRequestHeaders.Add("Authorization", $Token)
$client.DefaultRequestHeaders.TryAddWithoutValidation("User-Agent", "KorahX365/StageHop-Setup/1.0 (https://github.com/KorahX365/hopline)") | Out-Null

$multipart = [System.Net.Http.MultipartFormDataContent]::new()
$dataContent = [System.Net.Http.StringContent]::new($payload, [System.Text.Encoding]::UTF8, "application/json")
$multipart.Add($dataContent, "data")

$iconStream = [System.IO.File]::OpenRead($iconPath)
$iconContent = [System.Net.Http.StreamContent]::new($iconStream)
$iconContent.Headers.ContentType = [System.Net.Http.Headers.MediaTypeHeaderValue]::Parse("image/png")
$multipart.Add($iconContent, "icon", "icon.png")

try {
    $response = $client.PostAsync("https://api.modrinth.com/v2/project", $multipart).GetAwaiter().GetResult()
    $respText = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
    if (-not $response.IsSuccessStatusCode) {
        Write-Error "Modrinth API error ($([int]$response.StatusCode)): $respText"
        exit 1
    }
    Write-Output "Modrinth project created successfully:"
    Write-Output $respText

    $created = $respText | ConvertFrom-Json
    $projectId = $created.id
    $bannerPath = Join-Path $PSScriptRoot "banner-16x9.png"
    if ($projectId -and (Test-Path $bannerPath)) {
        $bannerBytes = [System.IO.File]::ReadAllBytes($bannerPath)
        $bannerContent = [System.Net.Http.ByteArrayContent]::new($bannerBytes)
        $bannerContent.Headers.ContentType = [System.Net.Http.Headers.MediaTypeHeaderValue]::Parse("image/png")
        $galleryUrl = "https://api.modrinth.com/v2/project/$projectId/gallery?ext=png&featured=true&title=StageHop%20Banner"
        $gResp = $client.PostAsync($galleryUrl, $bannerContent).GetAwaiter().GetResult()
        $gText = $gResp.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        if ($gResp.IsSuccessStatusCode) {
            Write-Output "Featured 16:9 gallery banner uploaded."
        } else {
            Write-Warning "Project created ($projectId), but gallery banner upload failed ($([int]$gResp.StatusCode)): $gText"
        }
    }
} finally {
    $iconStream.Dispose()
    $client.Dispose()
}
