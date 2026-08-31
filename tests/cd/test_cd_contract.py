"""Static contract tests for the CD expected by the delivery checklist."""

from pathlib import Path

ROOT = Path(__file__).parents[2]


def test_workflow_has_ci_gate_and_registry_publication():
    workflow = (ROOT / ".github/workflows/ci.yml").read_text()
    assert "needs: quality" in workflow
    assert "needs: [quality, docker-build]" in workflow
    assert "docker/login-action@v3" in workflow
    assert "packages: write" in workflow
    assert "type=sha" in workflow and "type=ref,event=tag" in workflow


def test_production_deployment_is_gated_and_has_smoke_test():
    text = (ROOT / ".github/workflows/ci.yml").read_text()
    assert "environment:" in text and "production" in text
    assert "inputs.deploy" in text
    assert "runs-on: [self-hosted, Windows, X64]" in text
    assert "COMPOSE_PROJECT_NAME: crypto-pipeline" in text
    assert "ToLowerInvariant()" in text
    assert "scripts\\healthcheck.ps1" in text
    assert (ROOT / "scripts/healthcheck.sh").exists()
    assert (ROOT / "scripts/healthcheck.ps1").exists()
    assert (ROOT / "scripts/rollback.sh").exists()


def test_production_override_uses_immutable_image_tag():
    text = (ROOT / "docker-compose.prod.yaml").read_text()
    assert "GHCR_OWNER" in text and "IMAGE_TAG" in text
    assert "crypto-producer" in text and "crypto-consumer" in text
