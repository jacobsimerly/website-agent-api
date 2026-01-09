# sales-agent-api

FastAPI service that exposes a streaming endpoint (`/agent/stream`) for the website to talk to the deployed agent.

## Setup (Windows / PowerShell)

```powershell
cd .\sales-agent-api
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env
```

Set `DEPLOYED_AGENT_STREAM_URL` in `.env`.

If `DEPLOYED_AGENT_STREAM_URL` points to a Vertex AI Agent Engine Reasoning Engine `:streamQuery` endpoint (for example an `aiplatform.googleapis.com/...:streamQuery?alt=sse` URL), this service will:

- Send OAuth access tokens via Application Default Credentials (ADC)
- Wrap your request into `{ "input": { "text": "..." } }` as required by `streamQuery`

## Run

```powershell
uvicorn app.main:app --reload --host 127.0.0.1 --port 8001
```

## Cloud Run

This service is Cloud Run compatible (listens on `$PORT`). A container image is defined in `Dockerfile`.

### Build & run locally with Docker

```powershell
cd .\sales-agent-api
docker build -t sales-agent-api:local .
docker run --rm -p 8001:8080 --env-file .env sales-agent-api:local
```

### CI/CD

GitHub Actions workflow: `.github/workflows/deploy-sales-agent-api.yml`

It expects these GitHub repo secrets:

- `GCP_PROJECT_ID`
- `GCP_REGION` (e.g. `us-central1`)
- `GCP_WORKLOAD_IDENTITY_PROVIDER` (Workload Identity Provider resource)
- `GCP_SERVICE_ACCOUNT_EMAIL` (deployer SA)
- `GCP_ARTIFACT_REGISTRY_HOST` (e.g. `us-central1-docker.pkg.dev`)
- `GCP_ARTIFACT_REPO` (Artifact Registry repo name)
- `CLOUD_RUN_SERVICE_NAME` (e.g. `sales-agent-api`)
- `CORS_ORIGINS` (your React site origin)
- `DEPLOYED_AGENT_STREAM_URL` (upstream agent SSE endpoint)

### Do I need to create the Cloud Run service first?

No. `gcloud run deploy` will create the service if it doesn’t exist (first deploy) and update it on subsequent deploys.

You _do_ need to set up GCP prerequisites ahead of time (once): APIs, Artifact Registry repo, and GitHub Actions auth via Workload Identity Federation.

There’s a helper script at `sales-agent-api/scripts/gcp_bootstrap.ps1` to bootstrap those.

## Endpoints

- `GET /healthz`
- `POST /agent/stream` (Server-Sent Events)

### Request example

```bash
curl -N -X POST http://127.0.0.1:8001/agent/stream \
  -H "Content-Type: application/json" \
  -d '{"message":"Hi","session_id":"demo"}'
```
