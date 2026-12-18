def test_where_to_pixels() -> None:
    from openwatch.client import Where

    where = Where(point=(0.5, 0.25), box=(0.1, 0.2, 0.3, 0.4))
    assert where.box_pixels(640, 360) == (64, 72, 192, 144)
    assert where.point_pixels(640, 360) == (320, 90)
    assert Where().box_pixels(640, 360) is None


def test_public_surface_uses_v2_only() -> None:
    import inspect

    import openwatch

    for name in ("Watch", "Session", "EventHub", "ExistingVideo", "GStreamerVp9Source"):
        assert not hasattr(openwatch, name)
    for method in (openwatch.OpenWatch.connect, openwatch.OpenWatch.create_stream):
        assert "fps" not in inspect.signature(method).parameters
