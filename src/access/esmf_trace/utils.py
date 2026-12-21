import fcntl
import os
import tarfile
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def output_lock(directory: Path, *, exclusive: bool = False):
    """Lock the stable output directory across processes, including read-only consumers.

    Results are replaced and the recovery marker is removed on success, so
    neither is a stable lock target. Closing the descriptor releases the lock.
    """
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
        yield
    finally:
        os.close(fd)


def output_name_to_index(p: str | Path) -> int | None:
    """
    'output003' -> 3
    """
    name = p.name if isinstance(p, Path) else str(p)
    if name.startswith("output"):
        try:
            return int(name.replace("output", ""))
        except ValueError:
            return None
    return None


def output_dir_to_index(p: Path) -> int | None:
    return output_name_to_index(p.name)


def _parse_indices(value: str, *, allow_step: bool) -> list[int]:
    """Validate each range before combining it with the other selections."""
    indices = set()
    for term in value.split(","):
        term = term.strip()
        if not term:
            continue
        first, dash, last = term.partition("-")
        start = int(first)
        if not dash:
            indices.add(start)
            continue

        step = 1
        if allow_step and ":" in last:
            last, stride = last.split(":", 1)
            step = int(stride)
            if step < 1:
                raise ValueError(f"Range step must be >= 1: {term!r}")
        end = int(last)
        if end < start:
            raise ValueError(f"Range end must be >= start: {term!r}")
        indices.update(range(start, end + 1, step))
    return sorted(indices)


def extract_index_list_from_str(s: str | None) -> list[int] | None:
    """Parse '0,2-4,9' -> [0,2,3,4,9]."""
    return _parse_indices(s, allow_step=False) if s else None


def extract_pets(pets_str: str | None) -> list[int] | None:
    """Expand PET ranges such as '0,24-311:48'. Blank or absent means all PETs."""
    if pets_str is None or not pets_str.strip():
        return None
    return _parse_indices(pets_str, allow_step=True)


def stream_file_archive_path(
    traceout_path: Path,
    prefix: str = "esmf_stream",
) -> Path:
    """
    Return the expected tar archive path
    """
    traceout_path = Path(traceout_path).expanduser().resolve()
    return traceout_path / f"{prefix}.tar"


def _stream_pet_index(name: str, prefix: str) -> int | None:
    """
    Extract a PET index from a stream file name like 'esmf_stream_0003' -> 3
    """
    if not name.startswith(f"{prefix}_"):
        return None

    try:
        return int(name.rsplit("_", 1)[-1])
    except ValueError:
        return None


def discover_pet_indices(traceout_path: Path, prefix: str) -> list[int]:
    """
    Discover pet indices from loose stream files and/or a stream tar archive
    """
    traceout_path = Path(traceout_path).expanduser().resolve()
    pets = set()

    # support loose stream files
    for path in traceout_path.glob(f"{prefix}_*"):
        pet = _stream_pet_index(path.name, prefix)
        if pet is not None:
            pets.add(pet)

    # support stream files consolidated by om3-scripts/archive_esmf_streams.py
    archive_path = stream_file_archive_path(traceout_path, prefix)
    if archive_path.is_file():
        with tarfile.open(archive_path, "r") as archive:
            for member in archive.getmembers():
                if not member.isfile():
                    continue

                pet = _stream_pet_index(member.name, prefix)
                if pet is not None:
                    pets.add(pet)

    return sorted(pets)


def construct_stream_paths(traceout_path: Path, pet_indices: list[int], prefix: str = "esmf_stream") -> list[Path]:
    """
    Build stream paths from traceout path and pet indices.
    """
    traceout_path = Path(traceout_path).expanduser().resolve()
    return [traceout_path / f"{prefix}_{p:04d}" for p in pet_indices]


def normalise_str_list(value: str | list[str] | None) -> list[str] | None:
    if value is None:
        return None
    if isinstance(value, list):
        return [str(v).strip() for v in value if str(v).strip()]
    return [s.strip() for s in str(value).split(",") if s.strip()]
