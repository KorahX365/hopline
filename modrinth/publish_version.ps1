param(
    [string]$Token = $(if ($env:MODRINTH_TOKEN) { $env:MODRINTH_TOKEN } else { [Environment]::GetEnvironmentVariable("MODRINTH_API_TK", "User") }),
    [string]$ProjectId = "XgrbKQUF",
    [string]$JarPath,
    [string]$VersionNumber = "1.2.2+1.21.1-fabric",
    [string[]]$GameVersions = @("1.21.1"),
    [string[]]$Loaders = @("fabric"),
    [switch]$SubmitReview
)

$ErrorActionPreference = "Stop"
if ([string]::IsNullOrWhiteSpace($Token)) {
    Write-Error "Missing Modrinth token (MODRINTH_TOKEN or MODRINTH_API_TK)."
    exit 1
}
if (-not (Test-Path $JarPath)) {
    Write-Error "Jar not found: $JarPath"
    exit 1
}

Add-Type -AssemblyName System.Net.Http
$client = [System.Net.Http.HttpClient]::new()
$client.DefaultRequestHeaders.Add("Authorization", $Token)
$client.DefaultRequestHeaders.TryAddWithoutValidation("User-Agent", "KorahX365/StageHop-Setup/1.0 (https://github.com/KorahX365/hopline)") | Out-Null

function Invoke-ModrinthPatch([string]$Url, [string]$Json) {
    $req = [System.Net.Http.HttpRequestMessage]::new([System.Net.Http.HttpMethod]::new("PATCH"), $Url)
    $req.Content = [System.Net.Http.StringContent]::new($Json, [System.Text.Encoding]::UTF8, "application/json")
    $resp = $client.SendAsync($req).GetAwaiter().GetResult()
    $txt = $resp.Content.ReadAsStringAsync().GetAwaiter().GetResult()
    if (-not $resp.IsSuccessStatusCode) {
        throw "PATCH $Url failed ($([int]$resp.StatusCode)): $txt"
    }
    return $txt
}

try {
    # 1. Mark client_side = required, server_side = unsupported
    $envJson = @{
        client_side = "required"
        server_side = "unsupported"
    } | ConvertTo-Json
    Invoke-ModrinthPatch "https://api.modrinth.com/v2/project/$ProjectId" $envJson | Out-Null
    Write-Output "Updated client_side=required, server_side=unsupported."

    # 2. Upload version jar
    $fileName = [System.IO.Path]::GetFileName($JarPath)
    $verData = @{
        name            = "StageHop $VersionNumber"
        version_number  = $VersionNumber
        changelog       = "Initial StageHop release (Hopline fork): P2P host prewarming for SwapCraft and optional Art-Net (UDP 6454) / Resolume (UDP 6455) P2P tunnels for StageCraft."
        dependencies    = @(
            @{ project_id = "P7dR8mSH"; dependency_type = "required" }, # Fabric API
            @{ project_id = "Ha28R6CL"; dependency_type = "required" }  # Fabric Language Kotlin
        )
        game_versions   = $GameVersions
        version_type    = "release"
        loaders         = $Loaders
        featured        = $true
        status          = "listed"
        project_id      = $ProjectId
        file_parts      = @("file")
        primary_file    = "file"
    } | ConvertTo-Json -Depth 6

    $multipart = [System.Net.Http.MultipartFormDataContent]::new()
    $multipart.Add([System.Net.Http.StringContent]::new($verData, [System.Text.Encoding]::UTF8, "application/json"), "data")

    $jarStream = [System.IO.File]::OpenRead($JarPath)
    try {
        $jarContent = [System.Net.Http.StreamContent]::new($jarStream)
        $jarContent.Headers.ContentType = [System.Net.Http.Headers.MediaTypeHeaderValue]::Parse("application/java-archive")
        $multipart.Add($jarContent, "file", $fileName)

        $vResp = $client.PostAsync("https://api.modrinth.com/v2/version", $multipart).GetAwaiter().GetResult()
        $vText = $vResp.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        if (-not $vResp.IsSuccessStatusCode) {
            throw "POST /v2/version failed ($([int]$vResp.StatusCode)): $vText"
        }
        Write-Output "Version uploaded: $vText"
    } finally {
        $jarStream.Dispose()
    }

    # 3. Submit project for review if requested
    if ($SubmitReview.IsPresent) {
        $revJson = @{ status = "processing" } | ConvertTo-Json
        Invoke-ModrinthPatch "https://api.modrinth.com/v2/project/$ProjectId" $revJson | Out-Null
        Write-Output "Project submitted for Modrinth review (status=processing)."
    }
} finally {
    $client.Dispose()
}
