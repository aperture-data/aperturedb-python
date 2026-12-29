"""Verify the database selected by the package and the one serving the SDK tests."""
import argparse
from datetime import datetime
import re
import subprocess


NUMBER = r"(?:0|[1-9][0-9]*)"
IMAGE = re.compile(
    rf"aperturedata/occipital:(?P<version>[1-9][0-9]*\.{NUMBER}\.{NUMBER}"
    rf"(?:-rc\.{NUMBER})?)"
    r"-g(?P<commit>[0-9a-f]{40})-(?P<build>[1-9][0-9]{13})")
# Request only the release fields. Container settings can include credentials.
METADATA = ('{{range .Config.Env}}{{$key := index (split . "=") 0}}'
            '{{if or (eq $key "ATHENA_VERSION") (eq $key "ATHENA_COMMIT")}}'
            '{{println .}}{{end}}{{end}}')


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=30).rstrip("\n")


def check_image(image):
    match = IMAGE.fullmatch(image)
    if not match or len(image.partition(":")[2]) > 128:
        raise ValueError("Expected an official Occipital build tag")
    datetime.strptime(match["build"], "%Y%m%d%H%M%S")
    return match


def verify(project, image):
    build = check_image(image)
    container = docker("container", "ls", "--no-trunc", "--quiet",
                       "--filter", "label=com.docker.compose.project=" + project,
                       "--filter", "label=com.docker.compose.service=occipital")
    if not re.fullmatch("[0-9a-f]{64}", container):
        raise ValueError("Expected one running database service")
    running = docker("container", "inspect", "--format",
                     "{{.Config.Image}} {{.Image}}{{println}}" + METADATA, container)
    identity, *fields = running.splitlines()
    local_id = docker("image", "inspect", "--format", "{{.Id}}", image)
    if identity != f"{image} {local_id}":
        raise ValueError("Running database differs from the packaged image")
    values = dict(field.split("=", 1) for field in fields)
    if (len(fields) != 2 or values.get("ATHENA_VERSION") != build["version"]
            or values.get("ATHENA_COMMIT") != build["commit"]):
        raise ValueError(
            "Database version or commit does not match the release")
    print(f"Qualified {image}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image")
    parser.add_argument("--project")
    args = parser.parse_args()
    try:
        if args.project:
            verify(args.project, args.image)
        else:
            check_image(args.image)
    except ValueError as error:
        raise SystemExit(str(error)) from None
