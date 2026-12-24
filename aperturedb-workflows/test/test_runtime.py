"""Exercise workflow scripts, argument validation and app overrides."""
from importlib import resources
import subprocess
import sys

import pytest

from aperturedb_workflows import status_server


@pytest.mark.parametrize("script", ["start.sh", "app.sh"])
def test_shell_runtime_parses(script):
    path = resources.files("aperturedb_workflows") / script
    subprocess.run(["bash", "-n", str(path)], check=True)


def test_wf_argparse_command_validates():
    valid = subprocess.run(["wf-argparse", "--type", "bool", "--value", "yes"],
                           capture_output=True, text=True, check=True)
    assert valid.stdout.strip() == "true"
    invalid = subprocess.run(["wf-argparse", "--type", "port", "--value", "x"],
                             capture_output=True, text=True)
    assert invalid.returncode != 0


def test_reconfigure_defaults_to_the_package(monkeypatch):
    monkeypatch.delitem(sys.modules, "reconfigure", raising=False)
    monkeypatch.setattr(
        sys, "path", [p for p in sys.path if p not in ("", ".")])
    assert status_server.reconfigure_workflow() == {
        "message": "Reconfiguration not implemented"}


def test_app_reconfigure_replaces_the_default(tmp_path, monkeypatch):
    (tmp_path / "reconfigure.py").write_text(
        "def reconfigure():\n    return {'message': 'app'}\n")
    monkeypatch.delitem(sys.modules, "reconfigure", raising=False)
    monkeypatch.syspath_prepend(str(tmp_path))
    assert status_server.reconfigure_workflow() == {"message": "app"}
