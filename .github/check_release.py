"""Verify the sdist, wheel and installed package against a numeric release tag."""

import sys
import tarfile
import zipfile
from email.parser import BytesParser
from importlib.metadata import version
from pathlib import Path

from access.esmf_trace import __version__


def main(expected: str) -> None:
    dist = Path("dist")
    (wheel,) = dist.glob("*.whl")
    (source,) = dist.glob("*.tar.gz")
    with zipfile.ZipFile(wheel) as archive:
        (metadata,) = (name for name in archive.namelist() if name.endswith(".dist-info/METADATA"))
        wheel_info = BytesParser().parsebytes(archive.read(metadata))
    with tarfile.open(source) as archive:
        (pkg_info,) = (name for name in archive.getnames() if name.endswith("/PKG-INFO") and name.count("/") == 1)
        source_info = BytesParser().parsebytes(archive.extractfile(pkg_info).read())

    for label, actual in {
        "wheel": wheel_info["Version"],
        "sdist": source_info["Version"],
        "installed distribution": version("esmf-trace"),
        "access.esmf_trace.__version__": __version__,
    }.items():
        if actual != expected:
            raise SystemExit(f"{label} has version {actual!r}, expected {expected!r}")
        print(f"{label} matches {expected}")


if __name__ == "__main__":
    main(sys.argv[1])
