"""Package PySpark streaming modules for AWS EMR Serverless submission."""

from __future__ import annotations

import shutil
import zipfile
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
SRC_DIR = ROOT_DIR / "src"
DIST_DIR = ROOT_DIR / "dist"

INCLUDED_PACKAGES = ("banking_core", "aws_sinks", "streaming")


def build_artifacts(output_dir: Path = DIST_DIR) -> tuple[Path, Path]:
    """Create dist/banking_pkg.zip and dist/banking_stream_job.py."""
    # Start from a clean dist/ folder so stale build files are never uploaded.
    if output_dir.exists():
        shutil.rmtree(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    # Bundle our Python packages into one zip file for EMR's --py-files argument.
    zip_path = output_dir / "banking_pkg.zip"
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for pkg in INCLUDED_PACKAGES:
            pkg_dir = SRC_DIR / pkg
            if not pkg_dir.exists():
                raise FileNotFoundError(f"Expected package directory missing: {pkg_dir}")
            for file_path in sorted(pkg_dir.rglob("*.py")):
                if "__pycache__" in file_path.parts:
                    continue
                arcname = file_path.relative_to(SRC_DIR)
                zf.write(file_path, arcname=str(arcname))

    # Copy the main Spark script alongside the zip as the EMR entrypoint.
    entrypoint_src = SRC_DIR / "streaming" / "banking_stream_job.py"
    entrypoint_dst = output_dir / "banking_stream_job.py"
    shutil.copy2(entrypoint_src, entrypoint_dst)

    print(f"Packaged: {zip_path}")
    print(f"Entrypoint: {entrypoint_dst}")
    return zip_path, entrypoint_dst


if __name__ == "__main__":
    build_artifacts()
