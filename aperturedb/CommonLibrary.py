"""
Common library functions for ApertureDB.
This will not have a big class structure, but rather a collection of functions
This is the place to put functions that are reused in codebase.
"""
import importlib
import os
import sys
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Optional, Tuple, Dict, Union
import logging
import json

from aperturedb.Configuration import Configuration
from aperturedb.Connector import Connector
from aperturedb.ConnectorRest import ConnectorRest
from aperturedb.types import Blobs, CommandResponses, Commands, OutputBlobs
from aperturedb.QueryError import QueryError, QueryInput, command_result, is_error_status

logger = logging.getLogger(__name__)


def import_module_by_path(filepath: str) -> Any:
    """
    This function imports a module given a path to a python file.
    """
    module_name = os.path.basename(filepath)[:-3]
    spec = importlib.util.spec_from_file_location(module_name, filepath)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def __create_connector(configuration: Configuration):
    if configuration.use_rest:
        connector = ConnectorRest(
            host=configuration.host,
            port=configuration.port,
            user=configuration.username,
            token=configuration.token,
            password=configuration.password,
            use_ssl=configuration.use_ssl,
            ca_cert=configuration.ca_cert,
            verify_hostname=configuration.verify_hostname,
            config=configuration)
    else:
        connector = Connector(
            host=configuration.host,
            port=configuration.port,
            user=configuration.username,
            token=configuration.token,
            password=configuration.password,
            use_ssl=configuration.use_ssl,
            ca_cert=configuration.ca_cert,
            verify_hostname=configuration.verify_hostname,
            config=configuration)
    logger.debug(
        f"Created connector using: {configuration}. Will connect on query.")
    return connector


def _create_configuration_from_json(config: Union[Dict, str],
                                    name: Optional[str] = None, name_required: bool = False) -> Configuration:
    """
    **Read a database connection configuration from JSON.**

    Args:
        config (Dict or str): The configuration.

    Returns:
        Configuration: The database connection configuration.
    """
    if isinstance(config, str):
        try:
            config = json.loads(config)
        except json.JSONDecodeError as e:
            # Cannot print the JSON string because it may contain a password.
            assert False, f"problem decoding JSON config string: {e}"
    assert isinstance(
        config, dict), f"config must be a dict or a JSON object string: {type(config)}"

    config = dict(config)
    assert "host" in config, "host is required in the configuration"
    if config.get("token"):
        config.setdefault("username", None)
        config.setdefault("password", None)
    else:
        assert "username" in config, "username is required for password login"
        assert "password" in config, "password is required for password login"

    config.setdefault("port", None)

    if name is not None:
        config["name"] = name  # will overwrite the name in the config

    if name_required:
        assert "name" in config, "name is required in the configuration"
    elif 'name' not in config:
        config["name"] = "from_json"

    configuration = Configuration(**config)
    return configuration


def _get_colab_secret(name: str) -> Optional[str]:
    try:
        from google.colab import userdata
        return userdata.get(name)
    except ImportError:  # Not in Colab environment
        return None
    except AttributeError:  # In Colab environment but not in a notebook
        logger.debug(
            "In Colab environment but not in a notebook. Cannot read secrets.")
        return None
    except userdata.NotebookAccessError:  # Permission to access secrets not granted
        logger.debug(
            "Permission to access secrets not granted to this notebook.")
        return None
    except userdata.SecretNotFoundError:  # This secret does not exist
        logger.debug(
            f"Secret '{name}' not found in Google Colab.")
        return None
    except Exception as e:  # Unexpected error
        logger.error(
            f"Unexpected error while reading secret '{name}' from Google Colab: {e}")
        return None


def _get_dotenv_secret(name: str) -> Optional[str]:
    try:
        from dotenv import dotenv_values
        config = dotenv_values(".env")
        return config.get(name)
    except ImportError:  # dotenv not installed
        logger.warning(
            "dotenv not installed. Cannot read secrets from .env file.")
        return None


def _store_config(config: Configuration, name: str):
    logger.info(
        f"Storing and activating configuration '{name}' in the global configuration: {config}")

    from aperturedb.cli.configure import _config_file_path, _write_config
    path = _config_file_path(as_global=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        profiles = json.loads(path.read_text().strip() or "{}")
    except FileNotFoundError:
        profiles = {}
    profiles[name] = replace(config, name=name)
    profiles["active"] = name
    _write_config(path, profiles)


def create_connector(
    name: Optional[str] = None,
    key: Optional[str] = None,
    create_config_for_colab_secret=True,
) -> Connector:
    """
    **Create a connector to the database.**

    This function chooses a configuration in the folowing order:
    1. The configuration named by the `name` parameter or `key` parameter
    2. The configuration described in the `APERTUREDB_KEY` environment variable.
    3. The configuration described in the `APERTUREDB_KEY` Google Colab secret.
    4. The configuration described in the `APERTUREDB_JSON` environment variable.
    5. The configuration described in the `APERTUREDB_JSON` Google Colab secret.
    6. The configuration described in the `APERTUREDB_JSON` secret in a `.env` file.
    7. The configuration named by the `APERTUREDB_CONFIG` environment variable.
    8. The active configuration.

    If there are both global and local configurations with the same name, the global configuration is preferred.

    See [adb config](/python_sdk/cli/reference#adb-config) command-line tool for more information.

    Arguments:
        name (str, optional): The name of the configuration to use. Default is None.
        create_config_for_colab_secret (bool, optional): Whether to create a configuration from the Google Colab secret. Default is True.

    Returns:
        Connector: The connector to the database.

    Note about Google Colab secret: This secret is available in the context of a notebook running on Google Colab.  In particular, it is not available to the `adb` CLI tool running in a Colab notebook or any scripts run within a notebook.  To resolve this issue, a configuration is automatically created and activated in this case.  Use the `create_config_for_colab_secret` parameter to disable this behavior.
    """
    from aperturedb.cli.configure import ls
    _all_configs = None

    def get_all_configs():
        nonlocal _all_configs
        if _all_configs is None:
            _all_configs = ls(log_to_console=False)
        return _all_configs

    def lookup_config_by_name(name: str, source: str) -> Configuration:
        configs = get_all_configs()

        if "global" in configs and name in configs["global"]:
            return configs["global"][name]
        if "local" in configs and name in configs["local"]:
            return configs["local"][name]
        assert False, f"Configuration '{name}' not found ({source})."

    if key is not None:
        if name is not None:
            raise ValueError(
                "Specify only name or key when creating a connector")
        logger.info(f"Using configuration from key parameter")
        config = Configuration.reinflate(key)
    elif name is not None:
        logger.info(f"Using configuration '{name}' explicitly")
        config = lookup_config_by_name(name, "explicit")
    elif (data := os.environ.get("APERTUREDB_KEY")) is not None and data != "":
        logger.info(
            f"Using configuration from APERTUREDB_KEY environment variable")
        config = Configuration.reinflate(data)
    elif (data := _get_colab_secret("APERTUREDB_KEY")) is not None and data != "":
        logger.info(
            f"Using configuration from APERTUREDB_KEY Google Colab secret")
        config = Configuration.reinflate(data)
        if create_config_for_colab_secret:
            logger.info(
                f"Creating and activating configuration from APERTUREDB_KEY Google Colab secret")
            _store_config(config, 'google_colab')
    elif (data := os.environ.get("APERTUREDB_JSON")) is not None and data != "":
        logger.info(
            f"Using configuration from APERTUREDB_JSON environment variable")
        config = _create_configuration_from_json(data)
    elif (data := _get_colab_secret("APERTUREDB_JSON")) is not None and data != "":
        logger.info(
            f"Using configuration from APERTUREDB_JSON Google Colab secret")
        config = _create_configuration_from_json(data)
        if create_config_for_colab_secret:
            logger.info(
                f"Creating and activating configuration from APERTUREDB_JSON Google Colab secret")
            _store_config(config, 'google_colab')
    elif (data := _get_dotenv_secret("APERTUREDB_JSON")) is not None and data != "":
        logger.info(
            f"Using configuration from APERTUREDB_JSON secret in .env file")
        config = _create_configuration_from_json(data)
    elif (name := os.environ.get("APERTUREDB_CONFIG")) is not None and name != "":
        logger.info(
            f"Using configuration '{name}' from APERTUREDB_CONFIG environment variable")
        config = lookup_config_by_name(name, "envar")
    elif "active" in get_all_configs():
        name = get_all_configs()["active"]
        config = lookup_config_by_name(name, "active")
        logger.info(f"Using active configuration '{name}'")
    else:
        assert False, "No configuration found."
    logger.info(f"Configuration: {config}")
    return __create_connector(config)


@dataclass
class QueryBatch:
    """Input boundaries and results for a single parallel request."""
    inputs: list[QueryInput]
    set_index: Optional[int] = None
    failed: set[int] = field(default_factory=set)
    rejected_input: Optional[int] = None
    succeeded_commands: int = 0
    objects_existed: int = 0


def _blob_entities(name, detail):
    # Empty frame selections have zero-length entity ranges but no blobs_start.
    if "blobs_start" in detail or (
            name in ("FindVideo", "FindClip") and detail.get("returned") == 0):
        return detail.get("entities")
    return None


def response_blob_offsets(request, response, output, set_index=None, *, allow_missing=False):
    """Validate the complete response and return its command-to-blob boundaries."""
    def invalid(message):
        return QueryError({"info": message}, item=request, set_index=set_index)

    query = request.query
    if not isinstance(response, list):
        raise invalid("Expected a query response array.")
    if not isinstance(query, (list, tuple)) or len(response) != len(query):
        raise invalid(
            "The number of command results does not match the request.")
    offsets = [0]
    for index, (command, entry) in enumerate(zip(query, response)):
        try:
            name, detail = command_result(entry, index)
        except ValueError as exc:
            raise invalid(str(exc)) from exc
        if not isinstance(command, dict) or command.keys() != entry.keys():
            raise invalid(f"Unexpected command result at index {index}.")
        if detail is None:
            if not allow_missing:
                raise invalid(f"Missing result at index {index}.")
            offsets.append(offsets[-1])
            continue
        first = stop = offsets[-1]
        if "blobs_start" in detail:
            start = detail["blobs_start"]
            count = detail.get("returned")
            if (type(start) is not int or start != first
                    or type(count) is not int or count < 0):
                raise invalid(f"Invalid blob range in result {index}.")
            stop += count
        offsets.append(stop)
        entities = _blob_entities(name, detail)
        if entities is None:
            continue
        groups = entities.values() if isinstance(entities, dict) else (entities,)
        for rows in groups:
            if not isinstance(rows, list):
                raise invalid(f"Invalid entity group in result {index}.")
            for row in rows:
                if not isinstance(row, dict):
                    raise invalid(f"Invalid entity in result {index}.")
                if "_blobs_start" in row or "_blobs_count" in row:
                    offset = row.get("_blobs_start")
                    count = row.get("_blobs_count")
                    if "_blob_index" in row:
                        raise invalid(
                            f"Conflicting entity blob positions in result {index}.")
                elif "_blob_index" in row:
                    offset, count = row["_blob_index"], 1
                else:
                    continue
                if (type(offset) is not int or type(count) is not int
                        or count < 0 or offset < first or offset + count > stop):
                    raise invalid(
                        f"Invalid entity blob range in result {index}.")
    if offsets[-1] != len(output):
        raise invalid(
            "The number of output blobs does not match the command results.")
    return offsets


def response_slice(response, output, offsets, start, stop):
    """Pair a callback's results with its blobs, preserving the raw response."""
    first = offsets[start]
    group = response[start:stop]
    blobs = output[first:offsets[stop]]
    if not first:
        return group, blobs

    def local_entity(row):
        # Only entity metadata addresses the blob array. Properties can hold
        # arbitrary JSON, including keys that look like metadata.
        row = row.copy()
        for field in ("_blob_index", "_blobs_start"):
            if field in row:
                row[field] -= first
        return row

    for i, entry in enumerate(group):
        name, detail = next(iter(entry.items()))
        entities = _blob_entities(name, detail)
        if "blobs_start" not in detail and not entities:
            continue
        local = detail.copy()
        if "blobs_start" in local:
            local["blobs_start"] -= first
        if entities:
            if isinstance(entities, dict):
                local["entities"] = {key: [local_entity(row) for row in rows]
                                     for key, rows in entities.items()}
            else:
                local["entities"] = [local_entity(row) for row in entities]
        group[i] = {name: local}
    return group, blobs


def invoke_callback(strict, handler, *args):
    if handler is None:
        return
    try:
        handler(*args)
    except Exception:
        logger.exception("Query callback failed")
        if strict:
            raise


def execute_query(client: Connector, query: Commands, blobs: Optional[Blobs] = None,
                  success_statuses=(0,), response_handler: Optional[Callable] = None,
                  strict_response_validation: bool = False,
                  error_handler: Optional[Callable[[QueryError], None]] = None, *,
                  batch: Optional[QueryBatch] = None,
                  raise_on_error: bool = False) -> Tuple[int, CommandResponses, OutputBlobs]:
    """Execute one request, returning its result code, response and output blobs.

    The result is 0 for accepted command statuses, 1 for a request error and
    2 for unexpected command statuses or failed output blobs. Blob errors
    occupy their original positions in the output. A result code alone cannot
    tell you whether a write was saved.

    The error handler receives one QueryError per failure. The response
    handler receives the commands, input blobs, responses, output blobs and
    input index for each returned group. Parallel callers pass the original
    inputs so callbacks keep their positions even after filtering.
    """
    if blobs is None:
        blobs = []
    request_payload = query
    if isinstance(query, str):
        try:
            query = json.loads(query)
        except ValueError:
            query = []
    request = QueryInput(None, query, blobs)
    if batch is None:
        batch = QueryBatch([request])
    set_index = batch.set_index

    def report(error):
        logger.error("%s", error)
        invoke_callback(strict_response_validation, error_handler, error)
        if raise_on_error:
            raise error

    try:
        response, output = client.query(request_payload, blobs)
    except QueryError as error:
        batch.failed.update(item.index for item in batch.inputs)
        if error.query is None:
            error.query, error.blobs = request.query, request.blobs
        error.set_index = set_index
        report(error)
        raise
    except OSError as exc:
        batch.failed.update(item.index for item in batch.inputs)
        error = QueryError(
            {"info": "The database response was lost. Check your changes before retrying."},
            item=request, set_index=set_index)
        error.__cause__ = exc
        report(error)
        raise

    header = getattr(response, "header", None)
    failed = header is not None and header["status"] != 200
    try:
        if not failed or response or output:
            offsets = response_blob_offsets(request, response, output, set_index,
                                            allow_missing=failed)
    except QueryError as error:
        batch.failed.update(item.index for item in batch.inputs)
        report(error)
        return 1, response, output

    if failed:
        batch.failed.update(item.index for item in batch.inputs)
        errors = QueryError.request_errors(
            response, request, batch.inputs, set_index)
        # Only retry when the server confirms no writes survived.
        eligible = {"invalid_command": (422, -1), "unexpected_count": (409, 3),
                    "schema_error": (422, 5)}
        if (len(errors) == 1 and errors[0].command_index is not None
                and header["outcome"] in ("rejected", "failed", "rolled_back")
                and eligible.get(header["code"]) == (header["status"], errors[0].status)
                and errors[0].response.keys() == {"status", "info"}):
            batch.rejected_input = errors[0].input_index
        for error in errors:
            report(error)
        return 1, response, output

    result = 0

    def report_item(detail, item, index, start, blob_index=None):
        nonlocal result
        result = 2
        batch.failed.add(item.index)
        error = QueryError(detail, command_index=index, item=item, blob_index=blob_index,
                           input_command_index=index - start, set_index=set_index)
        report(error.with_header(header) if header else error)

    start = 0
    for item in batch.inputs:
        stop = start + len(item.query)
        for index in range(start, stop):
            entry = response[index]
            detail = next(iter(entry.values()))
            status = detail["status"]
            if is_error_status(status) or status not in success_statuses:
                report_item(detail, item, index, start)
            else:
                batch.succeeded_commands += 1
            batch.objects_existed += status == 2
            for position in range(offsets[index], offsets[index + 1]):
                blob = output[position]
                if isinstance(blob, dict):
                    report_item(blob, item, index, start, position)

        if start < stop and response_handler is not None:
            group, blobs = response_slice(
                response, output, offsets, start, stop)
            invoke_callback(strict_response_validation, response_handler,
                            item.query, item.blobs, group, blobs, item.index)
        start = stop

    return result, response, output


def issue_deprecation_warning(old_name, new_name):
    """
    Issue a deprecation warning for a function and class.
    """
    logger.warning(
        f"{old_name} is deprecated and will be removed in a future release. Use {new_name} instead.")
