"""Frame coordinates shared by observations and events."""

from pydantic import BaseModel


class Where(BaseModel):
    """A location as fractions of the frame: x grows right, y grows down, both in [0, 1]."""

    point: tuple[float, float] | None = None
    box: tuple[float, float, float, float] | None = None

    def box_pixels(self, width: int, height: int) -> tuple[int, int, int, int] | None:
        """The box in pixels of a ``width`` x ``height`` image."""
        if self.box is None:
            return None
        x0, y0, x1, y1 = self.box
        return round(x0 * width), round(y0 * height), round(x1 * width), round(y1 * height)

    def point_pixels(self, width: int, height: int) -> tuple[int, int] | None:
        """The point in pixels of a ``width`` x ``height`` image."""
        if self.point is None:
            return None
        return round(self.point[0] * width), round(self.point[1] * height)
