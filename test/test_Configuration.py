import json

import pytest

from aperturedb import CommonLibrary
from aperturedb.cli import configure
from aperturedb.Configuration import Configuration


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
               "verify_hostname": False, "token_lifetime": lifetime}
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
        assert profiles[active].verify_hostname is False
    finally:
        client.close()


def test_invalid_configuration_message_keeps_credentials_private():
    with pytest.raises(AssertionError, match="host is required") as failure:
        CommonLibrary._create_configuration_from_json(
            {"token": "adbs_private"})
    assert "adbs_private" not in str(failure.value)
