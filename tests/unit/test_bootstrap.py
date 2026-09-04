"""Bootstrap verification test suite for Stage 0."""

import importlib
import sys
from pathlib import Path

import pytest


@pytest.mark.unit
def test_python_version() -> None:
    """Verify the Python environment meets the minimum requirement (>= 3.12)."""
    assert sys.version_info >= (3, 12), (
        f"Python 3.12+ required, but running on {sys.version_info.major}.{sys.version_info.minor}"
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    "package_name",
    [
        "shared",
        "simulator",
        "services",
        "services.feed_gateway",
        "services.stream_processor",
        "services.api",
        "services.dlq_replayer",
    ],
)
def test_application_packages_importable(package_name: str) -> None:
    """Verify all defined application packages import without errors."""
    module = importlib.import_module(package_name)
    assert module is not None


@pytest.mark.unit
def test_third_party_dependencies() -> None:
    """Verify core third-party dependencies are available."""
    import pydantic

    assert pydantic is not None
    assert hasattr(pydantic, "BaseModel")


@pytest.mark.unit
def test_repository_structure() -> None:
    """Verify required top-level directories and configuration files exist."""
    project_root = Path(__file__).parent.parent.parent.resolve()

    required_dirs = [
        "services",
        "shared",
        "infrastructure",
        "frontend",
        "simulator",
        "load-tests",
        "docs",
        "tests",
    ]
    for d in required_dirs:
        dir_path = project_root / d
        assert dir_path.is_dir(), f"Expected directory '{d}' does not exist."

    required_files = [
        "AGENTS.md",
        "README.md",
        ".env.example",
        ".gitignore",
        "Makefile",
        "pyproject.toml",
    ]
    for f in required_files:
        file_path = project_root / f
        assert file_path.is_file(), f"Expected configuration file '{f}' does not exist."


@pytest.mark.unit
def test_documentation_files_exist() -> None:
    """Verify all authoritative documentation files exist under docs/."""
    docs_dir = Path(__file__).parent.parent.parent.resolve() / "docs"

    expected_docs = [
        "requirements.md",
        "architecture.md",
        "event-schema.md",
        "implementation-plan.md",
        "decisions.md",
        "implementation-status.md",
    ]
    for doc in expected_docs:
        doc_path = docs_dir / doc
        assert doc_path.is_file(), f"Expected doc '{doc}' does not exist in docs/."
        assert doc_path.stat().st_size > 0, f"Doc file '{doc}' is empty."
