#!/usr/bin/env python3
# Copyright 2025 Canonical Ltd.
# See LICENSE file for licensing details.

"""Unit tests for Kubernetes manifest generation helpers."""

from pathlib import Path

from jinja2 import Environment, FileSystemLoader

from utils.helpers_manifests import generate_poddefault_manifest

TEMPLATE_DIR = Path(__file__).resolve().parents[2] / "src" / "templates"


def _poddefault_template():
    env = Environment(
        loader=FileSystemLoader(TEMPLATE_DIR),
        trim_blocks=True,
        lstrip_blocks=True,
    )
    return env.get_template("pod-defaults.yaml.tpl")


def test_generate_poddefault_manifest_includes_labels_without_annotations():
    """Labels should be rendered even when no annotations are provided."""
    manifest = generate_poddefault_manifest(
        template=_poddefault_template(),
        profile="profile",
        creds={"SPARK_SERVICE_ACCOUNT": "spark"},
        database_name="postgresql",
        annotations={},
        labels={"istio.io/dataplane-mode": "ambient"},
    )

    assert manifest.manifest["spec"]["labels"] == {
        "istio.io/dataplane-mode": "ambient",
    }
    assert "annotations" not in manifest.manifest["spec"]


def test_generate_poddefault_manifest_omits_labels_when_none_are_provided():
    """Manifests without labels should not contain a labels field."""
    manifest = generate_poddefault_manifest(
        template=_poddefault_template(),
        profile="profile",
        creds={"SPARK_SERVICE_ACCOUNT": "spark"},
        database_name="postgresql",
    )

    assert "labels" not in manifest.manifest["spec"]
