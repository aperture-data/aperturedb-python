from __future__ import annotations
import logging
from typing import Optional, Union

logger = logging.getLogger(__name__)

FLIP_MODES = ("horizontal", "vertical", "both")


def _flip_mode(value: Union[str, int, None]) -> str:
    """Return the flip mode for a mode name or a legacy OpenCV flip code."""
    if value in FLIP_MODES:
        return value
    try:
        code = int(value)
    except (TypeError, ValueError):
        raise ValueError(
            f"Unknown flip mode {value!r}; use one of {', '.join(FLIP_MODES)}.") from None
    mode = "vertical" if code == 0 else "horizontal" if code > 0 else "both"
    logger.warning(
        f"Flip code {value!r} is deprecated; use mode={mode!r} instead.")
    return mode


class Operations(object):
    """
    Build a list of operations to apply to images, videos or clips.

    [Supported operations](/query-reference/parameters/operations)
    """

    def __init__(self):

        self.operations_arr = []

    def get_operations_arr(self):
        return self.operations_arr

    def resize(self, width: Optional[int] = None, height: Optional[int] = None, scale: Optional[float] = None) -> Operations:

        if scale is not None:
            if width is not None or height is not None:
                raise ValueError(
                    "Provide either 'scale' or both 'width' and 'height', but not a mix.")
        else:
            if width is None or height is None:
                raise ValueError(
                    "Provide either 'scale' or both 'width' and 'height'.")

        op = {
            "type": "resize"
        }
        if width is not None:
            op["width"] = width
            op["height"] = height
        if scale is not None:
            op["scale"] = scale

        self.operations_arr.append(op)
        return self

    def rotate(self, angle: int, resize=False) -> Operations:

        op = {
            "type": "rotate",
            "angle": angle,
            "resize": resize,
        }

        self.operations_arr.append(op)
        return self

    def flip(self, mode: Union[str, int, None] = None,
             code: Union[str, int, None] = None) -> Operations:
        """
        Mirror the image or frames.

        Args:
            mode (str): "horizontal" mirrors left to right, "vertical" top to bottom,
                and "both" along both axes.
            code (int, optional): Deprecated OpenCV flip code, as accepted by servers
                before 0.19.13: 0 is vertical, positive is horizontal, and negative is both.
        """
        if code is not None:
            if mode is not None:
                raise ValueError("Provide either 'mode' or 'code', not both.")
            mode = code

        op = {
            "type": "flip",
            "mode": _flip_mode(mode),
        }

        self.operations_arr.append(op)
        return self

    def crop(self, x: int, y: int, width: int, height: int) -> Operations:

        op = {
            "type": "crop",
            "x": x,
            "y": y,
            "width": width,
            "height": height,
        }

        self.operations_arr.append(op)
        return self

    def interval(self, start: int, stop: int, step: int) -> Operations:
        """Select zero-based frame positions in range(start, stop, step).

        The start is included and the stop is excluded. Any positive step
        is valid, including one larger than the interval.
        """
        if any(type(value) is not int for value in (start, stop, step)):
            raise ValueError(
                "Frame intervals require integer positions and step")
        if not 0 <= start < stop:
            raise ValueError("Frame intervals require 0 <= start < stop")
        if step <= 0:
            raise ValueError("Frame interval step must be positive")

        op = {
            "type": "interval",
            "start": start,
            "stop": stop,
            "step": step
        }

        self.operations_arr.append(op)
        return self

    def frames(self, numbers: list[int]) -> Operations:
        """Select video or clip frames by their zero-based positions.

        Each position refers to the output of the preceding operation.
        The server returns each selected frame once, in video order.
        """
        self.operations_arr.append(
            {"type": "frames", "numbers": list(numbers)})
        return self

    def threshold(self, value: int) -> Operations:

        op = {
            "type": "threshold",
            "value": value,
        }

        self.operations_arr.append(op)
        return self
