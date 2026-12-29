"""Server images the golden VM image does not hold: the package carries each as
a docker archive, and every host loads it and checks its ID."""

import subprocess
from pathlib import Path
from typing import NamedTuple


class Shipped(NamedTuple):
    # The builder's cached image, by registry digest.
    reference: str
    # A loaded archive keeps the tag, not the registry digest.
    tag: str
    # The ID Docker gives the image: the image index with the containerd store,
    # the linux/amd64 configuration with the classic store. Both are content
    # hashes.
    ids: tuple
    # Relative to the package.
    archive: str


GARNET = Shipped(
    "ghcr.io/microsoft/garnet:2.2.15@sha256:"
    "f6d69d6a298794a98760f2e0fd06ab9f4787aea85a1058d78dd8946f9a68405f",
    "kv-garnet:2.2.15",
    ("sha256:f6d69d6a298794a98760f2e0fd06ab9f4787aea85a1058d78dd8946f9a68405f",
     "sha256:3446fb755a00a1bf742200656c15c16ca63d5c70b5c26975f54165be15bb2b33"),
    "runtime/images/garnet-server.tar")


def docker(*args, timeout=600):
    return subprocess.run(["docker", *map(str, args)], check=True, capture_output=True, text=True,
                          timeout=timeout).stdout.strip()


def package_archive(image):
    """Where `image` is in the package this file runs from."""
    return Path(__file__).resolve().parents[3] / image.archive


def save(image, archive):
    """Write the image into the package. The builder has it cached."""
    archive.parent.mkdir(parents=True, exist_ok=True)
    docker("tag", image.reference, image.tag)
    docker("save", "--output", archive, image.tag)


def ensure(image, archive=None):
    """The image under its tag on this host, loaded from the package; a run from
    a checkout, which has no archive, takes the builder's cached image."""
    archive = package_archive(image) if archive is None else archive
    if archive.is_file():
        docker("load", "--input", archive)
    else:
        docker("tag", image.reference, image.tag)
    found = docker("image", "inspect", "--format", "{{.Id}}", image.tag, timeout=60)
    if found not in image.ids:
        raise RuntimeError(f"{image.tag} is {found}, not the pinned server image")
    return found


def missing_images(stores, package):
    """Why the hosts of a fleet of `stores` would miss a server image: every
    image must be in the golden VM image or in `package`. Run before any VM."""
    import aerospike_store
    import gcp_image
    import local
    import store_trial

    golden = gcp_image.required_containers()
    problems = []
    for store in stores:
        kind = store_trial.STORES[store]["kind"]
        carried = {"garnet": GARNET.archive, "aerospike": aerospike_store.ARCHIVE}.get(kind)
        if carried is not None:
            if not (Path(package) / carried).is_file():
                problems.append(f"{store}: the package has no {carried}")
            continue
        names = {"kvrocks": ("kvrocks",), "tikv": ("tikv", "pd")}.get(kind, ())
        problems += [f"{store}: the golden image has no {local.IMAGES[name]}"
                     for name in names if local.IMAGES[name] not in golden]
    return problems
