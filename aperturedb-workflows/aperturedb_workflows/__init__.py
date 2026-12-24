"""Runtime shared by ApertureDB workflow images."""
from importlib.metadata import version
from pathlib import Path

# A source checkout also works without installed distribution metadata.
_src = Path(__file__).resolve().parents[1] / "VERSION"
__version__ = _src.read_text().strip() if _src.is_file() else version(__name__)
