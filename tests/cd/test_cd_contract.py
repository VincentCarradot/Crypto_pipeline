"""Static contract tests for the CD expected by the delivery checklist."""

from pathlib import Path

import yaml


ROOT = Path(__file__).parents[2]


def test_workflow_has_ci_gate_and_registry_publication():
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())
    jobs = workflow["jobs"]
    assert jobs["docker-build"]["needs"] == "quality"
    assert set(jobs["publish"]["needs"]) == {"quality", "docker-build"}
    publish = (ROOT / ".github/workflows/ci.yml").read_text()
    assert "docker/login-action@v3" in publish
    assert "packages: write" in publish
    assert "type=sha" in publish and "type=ref,event=tag" in publish


def test_production_deployment_is_gated_and_has_smoke_test():
    text = (ROOT / ".github/workflows/ci.yml").read_text()
    assert "environment:" in text and "production" in text
    assert "inputs.deploy" in text
    assert "scripts/deploy.sh" in text
    assert (ROOT / "scripts/healthcheck.sh").exists()
    assert (ROOT / "scripts/rollback.sh").exists()


def test_production_override_uses_immutable_image_tag():
    text = (ROOT / "docker-compose.prod.yaml").read_text()
    assert "GHCR_OWNER" in text and "IMAGE_TAG" in text
    assert "crypto-producer" in text and "crypto-consumer" in text
