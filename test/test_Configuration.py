import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from typer.testing import CliRunner

from aperturedb import CommonLibrary
from aperturedb.cli import configure
from aperturedb.Configuration import Configuration
from aperturedb.Connector import Connector
from aperturedb.ConnectorRest import ConnectorRest


def test_offline_import_with_read_only_log(tmp_path):
    # Exercise the first warning during import in a fresh Python process.
    script = """
import errno
import logging
from unittest.mock import patch

with (patch("requests.get", side_effect=ConnectionError("offline")),
      patch.object(logging.FileHandler, "_open", side_effect=OSError(errno.EROFS, "read-only")) as opened):
    import aperturedb
    aperturedb.logger.warning("another warning")
    opened.assert_called_once()
    assert aperturedb.error_file_handler not in aperturedb.logger.handlers
    assert aperturedb.error_console_handler in aperturedb.logger.handlers
"""
    env = dict(os.environ, ADB_LOG_FILE=str(tmp_path / "sdk.log"),
               LOG_FILE_LEVEL="WARNING")
    subprocess.run([sys.executable, "-c", script], env=env, check=True,
                   cwd=Path(__file__).resolve().parents[1])


def test_direct_connector_port_selection():
    assert Connector().port == 55555
    assert ConnectorRest().port == 443
    assert ConnectorRest(use_ssl=False).port == 80
    assert Connector(use_ssl=False, port=55556).port == 55556
    with pytest.raises(ValueError, match="explicit port"):
        Connector(use_ssl=False)


@pytest.mark.parametrize("rest,tls,port,expected", [
    (False, True, None, 55555),
    (True, True, None, 443),
    (True, False, None, 80),
    (False, False, 15432, 15432),
    (True, True, 8443, 8443),
])
def test_port_selection(monkeypatch, tmp_path, rest, tls, port, expected):
    path = tmp_path / "adb.json"
    monkeypatch.setattr(configure, "_config_file_path", lambda _: path)
    args = ["create", "profile", "--no-interactive"]
    profile = {"host": "example.test", "token": "adbs_token",
               "use_rest": rest, "use_ssl": tls}
    if not tls:
        args.append("--no-use-ssl")
    if rest:
        args.append("--use-rest")
    if port is not None:
        args.extend(["--port", str(port)])
        profile["port"] = port
    result = CliRunner().invoke(configure.app, args)
    assert result.exit_code == 0, result.output
    profiles, active = configure.get_configurations(path)
    assert profiles[active].port == expected
    config = CommonLibrary._create_configuration_from_json(profile)
    assert config.port == expected
    assert Configuration.reinflate(config.deflate()).port == expected


def test_plaintext_native_requires_port(monkeypatch, tmp_path):
    path = tmp_path / "adb.json"
    monkeypatch.setattr(configure, "_config_file_path", lambda _: path)
    args = ["create", "profile", "--no-use-ssl", "--no-interactive"]
    result = CliRunner().invoke(configure.app, args)
    assert result.exit_code == 2 and "--port" in result.output
    assert not path.exists()
    with pytest.raises(ValueError, match="explicit port"):
        CommonLibrary._create_configuration_from_json(
            {"host": "example.test", "token": "adbs_token", "use_ssl": False})


def test_interactive_profile_uses_selected_transport(monkeypatch, tmp_path):
    path = tmp_path / "adb.json"
    monkeypatch.setattr(configure, "_config_file_path", lambda _: path)
    # Choose REST and TLS at the prompts and accept the suggested port.
    result = CliRunner().invoke(
        configure.app, ["create", "secure"], input="\ny\ny\n\n\n\n\n\n")
    assert result.exit_code == 0, result.output
    profiles, active = configure.get_configurations(path)
    assert profiles[active].port == 443
    assert profiles[active].use_rest and profiles[active].use_ssl


def test_configuration_repr():
    c = Configuration(
        host="localhost",
        port=55555,
        username="admin",
        password="password",
        name="test_config",
        use_ssl=True,
        use_rest=False,
    )
    r = repr(c)
    assert r.startswith("<")
    assert r.endswith(">")
    assert "[" not in r
    assert "]" not in r
    assert "localhost:55555" in r
    assert "as admin" in r
    assert "using TCP" in r
    assert "auth=password" in r
    assert "SSL=" in r


@pytest.mark.parametrize("token,lifetime", [("adbs_signed", None), ("adbp_personal", 60)])
def test_token_only_json_and_saved_profile(monkeypatch, tmp_path, token, lifetime):
    profile = {"host": "example.test", "token": token, "use_rest": True,
               "verify_hostname": False, "token_lifetime": lifetime,
               "query_timeout": 60}
    monkeypatch.delenv("APERTUREDB_KEY", raising=False)
    monkeypatch.setattr(CommonLibrary, "_get_colab_secret", lambda _: None)
    monkeypatch.setenv("APERTUREDB_JSON", json.dumps(profile))
    client = CommonLibrary.create_connector()
    try:
        config = client.config
        assert config.token == token
        assert config.username is None and config.password is None
        path = tmp_path / "adb.json"
        monkeypatch.setattr(configure, "_config_file_path",
                            lambda as_global: path)
        CommonLibrary._store_config(config, "saved")
        profiles, active = configure.get_configurations(path)
        assert active == "saved"
        assert profiles[active].token == token
        assert profiles[active].token_lifetime == lifetime
        assert profiles[active].query_timeout == 60
        assert profiles[active].verify_hostname is False
    finally:
        client.close()


def test_invalid_configuration_message_keeps_credentials_private():
    with pytest.raises(AssertionError, match="host is required") as failure:
        CommonLibrary._create_configuration_from_json(
            {"token": "adbs_private"})
    assert "adbs_private" not in str(failure.value)
