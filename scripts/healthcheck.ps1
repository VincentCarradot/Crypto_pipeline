param(
    [int]$TimeoutSeconds = 300
)

$ErrorActionPreference = "Stop"
$composeFiles = @("-f", "docker-compose.yaml")
if ((Test-Path "docker-compose.prod.yaml") -and $env:GHCR_OWNER) {
    $composeFiles += @("-f", "docker-compose.prod.yaml")
}

$required = @(
    "zookeeper", "kafka", "postgres", "redis", "airflow-scheduler",
    "airflow-webserver", "spark-master", "prometheus", "grafana"
)
$deadline = (Get-Date).AddSeconds($TimeoutSeconds)

while ((Get-Date) -lt $deadline) {
    $allHealthy = $true
    foreach ($service in $required) {
        $containerId = [string](& docker compose @composeFiles ps -q $service)
        $containerId = $containerId.Trim()
        if (-not $containerId) {
            $allHealthy = $false
            continue
        }

        $status = [string](& docker inspect --format "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}" $containerId)
        $status = $status.Trim()
        if ($status -notin @("healthy", "running")) {
            $allHealthy = $false
        }
    }

    if ($allHealthy) {
        $prometheus = Invoke-WebRequest -UseBasicParsing -Uri "http://localhost:9090/-/healthy" -TimeoutSec 10
        $grafana = Invoke-WebRequest -UseBasicParsing -Uri "http://localhost:3000/api/health" -TimeoutSec 10
        $airflow = Invoke-WebRequest -UseBasicParsing -Uri "http://localhost:8080/health" -TimeoutSec 10

        & docker compose @composeFiles ps
        Write-Output "Prometheus health: HTTP $($prometheus.StatusCode)"
        Write-Output "Grafana health: HTTP $($grafana.StatusCode)"
        Write-Output "Airflow health: HTTP $($airflow.StatusCode)"
        Write-Output "Post-deployment healthcheck: OK"
        exit 0
    }

    Start-Sleep -Seconds 10
}

& docker compose @composeFiles ps --all
Write-Error "Post-deployment healthcheck: ECHEC apres $TimeoutSeconds secondes"
exit 1
