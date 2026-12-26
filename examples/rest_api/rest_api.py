"""Use the SDK's HTTP connector and raw blob streaming.

Credentials come from the normal SDK profile/environment. A native profile
uses the usual HTTP(S) port unless --port is supplied. Run with --image to
upload a local image and stream its PNG response to --output-dir.
"""

import argparse
import json
from pathlib import Path
import tempfile
import uuid

from aperturedb.CommonLibrary import create_connector, execute_query
from aperturedb.ConnectorRest import ConnectorRest
from aperturedb.ServerCompatibility import is_legacy
from aperturedb.QueryError import IncompleteBlobError, QueryError, QueryInput, command_result


def create_http_connector(params):
    configured = create_connector()
    try:
        config = configured.config
        return ConnectorRest(
            host=config.host,
            port=params.port if params.port is not None else (
                config.port if config.use_rest else None),
            user=config.username, password=config.password, token=config.token,
            use_ssl=False if params.no_ssl else config.use_ssl,
            ca_cert=config.ca_cert,
            verify_hostname=False if params.no_verify_ssl else config.verify_hostname)
    finally:
        configured.close()


def add_image(client, image_path, identifier, class_name):
    command = {"properties": {"rest_api_example_id": identifier}}
    if not is_legacy(client):
        command["class"] = class_name
    with Path(image_path).open("rb") as source:
        _, response, _ = execute_query(
            client, [{"AddImage": command}], [source.read()], raise_on_error=True)
    return response


def download_image(client, identifier, class_name, output_dir):
    command = {"blobs": True, "as_format": "png",
               "constraints": ["$rest_api_example_id", "==", identifier],
               "results": {"all_properties": True}}
    if not is_legacy(client):
        command["with_class"] = class_name
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    pending = []
    try:
        request = QueryInput(None, [{"FindImage": command}], [])
        with client.query_stream(request.query) as response:
            if response.header["status"] != 200:
                raise QueryError.request_error(
                    response.json, request, [request])
            if not isinstance(response.json, list) or len(response.json) != 1:
                raise QueryError(
                    {"info": "Expected one FindImage result."}, item=request)
            try:
                name, result = command_result(response.json[0], 0)
            except ValueError as error:
                raise QueryError({"info": str(error)}, item=request) from error
            if name != "FindImage" or result is None:
                raise QueryError({"info": "Expected FindImage at command index 0."},
                                 item=request)
            if result["status"] != 0:
                raise QueryError(result, command_index=0, item=request,
                                 input_command_index=0).with_header(response.header)
            print(json.dumps(response.json, indent=2))
            # Exhaust the iterator to validate blob and HTTP completion before
            # publishing the downloaded files under their final names.
            for index, blob in enumerate(response.blobs):
                if isinstance(blob, dict):
                    print(f"Image {index} failed: {blob['info']}")
                    continue
                path = output_dir / f"image-{index}.png"
                try:
                    with tempfile.NamedTemporaryFile(dir=output_dir, suffix=".part",
                                                     delete=False) as destination:
                        temporary = Path(destination.name)
                        pending.append((temporary, path))
                        for chunk in blob.iter_chunks():
                            destination.write(chunk)
                except IncompleteBlobError as error:
                    temporary.unlink()
                    pending.pop()
                    print(f"Image {index} failed: {error}")
        for temporary, path in pending:
            temporary.replace(path)
        return [path for _, path in pending]
    finally:
        for temporary, _ in pending:
            temporary.unlink(missing_ok=True)


def main(params):
    client = create_http_connector(params)
    try:
        _, response, _ = execute_query(
            client, [{"GetStatus": {}}], raise_on_error=True)
        print(json.dumps(response, indent=2))
        if params.image:
            identifier = uuid.uuid4().hex
            print(json.dumps(add_image(client, params.image, identifier,
                                       params.class_name), indent=2))
            for path in download_image(client, identifier, params.class_name,
                                       params.output_dir):
                print(f"Wrote {path}: {path.stat().st_size} raw bytes")
    finally:
        client.close()


def get_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, help="HTTP(S) port override")
    parser.add_argument("--no-ssl", action="store_true", help="Use HTTP")
    parser.add_argument("--no-verify-ssl", action="store_true",
                        help="Disable TLS certificate/hostname verification for local testing")
    parser.add_argument("--image", type=Path,
                        help="Local image to upload and retrieve")
    parser.add_argument("--class-name", default="RestExampleImage")
    parser.add_argument("--output-dir", type=Path,
                        default=Path("rest-api-output"))
    return parser.parse_args()


if __name__ == "__main__":
    main(get_args())
