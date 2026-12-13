"""Extract the project dataset using only the Python standard library."""

import argparse
from pathlib import Path, PureWindowsPath
import re
import shutil
import stat
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZipFile


ROOT = Path(__file__).resolve().parents[1]
DATA_DIRS = ("raw", "reference", "clean")
PORTABLE_NAME = re.compile(r"[a-zA-Z0-9_.=-]+")


def unpack(archive_path: Path, destination: Path) -> None:
    destination.mkdir(parents=True, exist_ok=True)

    def require_empty_targets() -> None:
        for name in DATA_DIRS:
            target = destination / name
            if target.exists() or target.is_symlink():
                raise FileExistsError(f"Dataset path already exists: {target}")

    require_empty_targets()
    with TemporaryDirectory(prefix=".unpack-", dir=destination) as temp:
        staging = Path(temp)
        seen: set[str] = set()
        roots: set[str] = set()
        with ZipFile(archive_path) as archive:
            for entry in archive.infolist():
                parts = entry.orig_filename.split("/")
                file_type = stat.S_IFMT(entry.external_attr >> 16)
                if (
                    len(parts) < 2
                    or parts[0] not in DATA_DIRS
                    or file_type not in (0, stat.S_IFREG)
                    or any(
                        not PORTABLE_NAME.fullmatch(part)
                        or part.endswith(".")
                        or PureWindowsPath(part).is_reserved()
                        for part in parts
                    )
                ):
                    raise ValueError(f"Invalid dataset member: {entry.orig_filename!r}")

                key = entry.orig_filename.lower()
                if key in seen:
                    raise ValueError(f"Duplicate dataset member: {entry.orig_filename!r}")
                seen.add(key)
                roots.add(parts[0])
                target = staging.joinpath(*parts)
                target.parent.mkdir(parents=True, exist_ok=True)
                with archive.open(entry) as source, target.open("xb") as output:
                    shutil.copyfileobj(source, output, length=1024 * 1024)

        if roots != set(DATA_DIRS):
            raise ValueError("The ZIP must contain raw, reference and clean files.")

        require_empty_targets()
        moved = []
        try:
            for name in DATA_DIRS:
                (staging / name).rename(destination / name)
                moved.append(name)
        except OSError:
            for name in reversed(moved):
                (destination / name).rename(staging / name)
            raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", nargs="?", type=Path, default=ROOT / "bigdata-basic-data.zip")
    parser.add_argument("--data-dir", type=Path, default=ROOT / "docs" / "data")
    args = parser.parse_args()
    try:
        unpack(args.archive, args.data_dir)
    except (BadZipFile, OSError, RuntimeError, ValueError) as error:
        parser.exit(1, f"Extraction failed: {error}\n")
    print(f"Extracted dataset to {args.data_dir.resolve()}")


if __name__ == "__main__":
    main()
