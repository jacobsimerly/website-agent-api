<#
Bootstrap GCP for GitHub Actions -> Artifact Registry -> Cloud Run deploys.

Creates/ensures:
- Required APIs enabled
- Artifact Registry Docker repo
- Deployer service account with minimal roles
- Workload Identity Pool + Provider for GitHub Actions OIDC
- IAM binding allowing the GitHub repo to impersonate the deployer SA

Prereqs:
- gcloud installed and authenticated as a user with permissions
- You know: PROJECT_ID, REGION, ARTIFACT_REPO, SERVICE_ACCOUNT_NAME, GITHUB_OWNER, GITHUB_REPO

Usage:
  .\gcp_bootstrap.ps1 -ProjectId soulpoint-website -Region us-central1 -ArtifactRepo soulpoint-services \
    -ServiceAccountName gha-cloudrun-deployer -GithubOwner <org> -GithubRepo <repo>

After running, set GitHub secrets from the printed outputs.
#>

[CmdletBinding()]
param(
  [Parameter(Mandatory=$true)][string]$ProjectId,
  [Parameter(Mandatory=$true)][string]$Region,
  [Parameter(Mandatory=$true)][string]$ArtifactRepo,
  [Parameter(Mandatory=$true)][string]$ServiceAccountName,
  [Parameter(Mandatory=$true)][string]$GithubOwner,
  [Parameter(Mandatory=$true)][string]$GithubRepo,
  [string]$PoolId = "github-pool",
  [string]$ProviderId = "github-provider"
)

$ErrorActionPreference = "Stop"

Write-Host "Setting project..." -ForegroundColor Cyan
gcloud config set project $ProjectId | Out-Null

Write-Host "Enabling required APIs..." -ForegroundColor Cyan
$apis = @(
  "run.googleapis.com",
  "artifactregistry.googleapis.com",
  "iamcredentials.googleapis.com",
  "iam.googleapis.com"
)
gcloud services enable $apis | Out-Null

Write-Host "Ensuring Artifact Registry repo exists..." -ForegroundColor Cyan
$repoExists = $false
try {
  $null = gcloud artifacts repositories describe $ArtifactRepo --location=$Region 2>$null
  $repoExists = $true
} catch {
  $repoExists = $false
}
if (-not $repoExists) {
  gcloud artifacts repositories create $ArtifactRepo --repository-format=docker --location=$Region --description="Docker images for Cloud Run" | Out-Null
}

Write-Host "Ensuring deployer service account exists..." -ForegroundColor Cyan
$saEmail = "$ServiceAccountName@$ProjectId.iam.gserviceaccount.com"
$saExists = $false
try {
  $null = gcloud iam service-accounts describe $saEmail 2>$null
  $saExists = $true
} catch {
  $saExists = $false
}
if (-not $saExists) {
  gcloud iam service-accounts create $ServiceAccountName --display-name "GitHub Actions Cloud Run Deployer" | Out-Null
}

Write-Host "Granting roles to deployer service account..." -ForegroundColor Cyan
# Cloud Run deploy + allow GitHub to act as the SA + push to Artifact Registry
$roles = @(
  "roles/run.admin",
  "roles/iam.serviceAccountUser",
  "roles/artifactregistry.writer"
)
foreach ($role in $roles) {
  gcloud projects add-iam-policy-binding $ProjectId --member="serviceAccount:$saEmail" --role=$role | Out-Null
}

Write-Host "Ensuring Workload Identity Pool exists..." -ForegroundColor Cyan
$poolExists = $false
try {
  $null = gcloud iam workload-identity-pools describe $PoolId --location="global" 2>$null
  $poolExists = $true
} catch {
  $poolExists = $false
}
if (-not $poolExists) {
  gcloud iam workload-identity-pools create $PoolId --location="global" --display-name="GitHub Actions Pool" | Out-Null
}

Write-Host "Ensuring Workload Identity Provider exists..." -ForegroundColor Cyan
$providerExists = $false
try {
  $null = gcloud iam workload-identity-pools providers describe $ProviderId --location="global" --workload-identity-pool=$PoolId 2>$null
  $providerExists = $true
} catch {
  $providerExists = $false
}

# Attribute mapping for GitHub OIDC
# issuer: https://token.actions.githubusercontent.com
# audience will be "https://github.com/<owner>/<repo>" in many cases; we bind using attribute.repository
if (-not $providerExists) {
  gcloud iam workload-identity-pools providers create-oidc $ProviderId `
    --location="global" `
    --workload-identity-pool=$PoolId `
    --display-name="GitHub Actions Provider" `
    --issuer-uri="https://token.actions.githubusercontent.com" `
    --attribute-mapping="google.subject=assertion.sub,attribute.actor=assertion.actor,attribute.repository=assertion.repository" | Out-Null
}

Write-Host "Binding GitHub repo to impersonate deployer service account..." -ForegroundColor Cyan
$fullPoolName = "projects/$(gcloud projects describe $ProjectId --format='value(projectNumber)')/locations/global/workloadIdentityPools/$PoolId"
$member = "principalSet://iam.googleapis.com/$fullPoolName/attribute.repository/$GithubOwner/$GithubRepo"

gcloud iam service-accounts add-iam-policy-binding $saEmail `
  --role="roles/iam.workloadIdentityUser" `
  --member="$member" | Out-Null

$providerResource = "$fullPoolName/providers/$ProviderId"

Write-Host "\nBootstrap complete. Set these GitHub secrets:" -ForegroundColor Green
Write-Host "GCP_PROJECT_ID=$ProjectId"
Write-Host "GCP_REGION=$Region"
Write-Host "GCP_SERVICE_ACCOUNT_EMAIL=$saEmail"
Write-Host "GCP_WORKLOAD_IDENTITY_PROVIDER=$providerResource"
Write-Host "GCP_ARTIFACT_REGISTRY_HOST=$Region-docker.pkg.dev"
Write-Host "GCP_ARTIFACT_REPO=$ArtifactRepo"
