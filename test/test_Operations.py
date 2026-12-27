import pytest
from aperturedb.Operations import Operations


class TestOperations:
    def test_empty_operations(self):
        op = Operations()
        assert op.get_operations_arr() == []

    def test_resize_width_height(self):
        op = Operations().resize(width=100, height=200)
        assert op.get_operations_arr() == [
            {"type": "resize", "width": 100, "height": 200}]

    def test_resize_scale(self):
        op = Operations().resize(scale=0.5)
        assert op.get_operations_arr() == [{"type": "resize", "scale": 0.5}]

    def test_rotate(self):
        op = Operations().rotate(angle=90)
        assert op.get_operations_arr() == [
            {"type": "rotate", "angle": 90, "resize": False}]

    def test_rotate_resize(self):
        op = Operations().rotate(angle=90, resize=True)
        assert op.get_operations_arr() == [
            {"type": "rotate", "angle": 90, "resize": True}]

    @pytest.mark.parametrize("mode", ["horizontal", "vertical", "both"])
    def test_flip(self, mode):
        op = Operations().flip(mode)
        assert op.get_operations_arr() == [{"type": "flip", "mode": mode}]

    @pytest.mark.parametrize("code, mode", [
        (0, "vertical"), (1, "horizontal"), ("1", "horizontal"), (-1, "both")])
    def test_flip_legacy_code(self, code, mode):
        expected = [{"type": "flip", "mode": mode}]
        assert Operations().flip(code).get_operations_arr() == expected
        assert Operations().flip(code=code).get_operations_arr() == expected

    def test_flip_code_keyword_accepts_mode(self):
        op = Operations().flip(code="horizontal")
        assert op.get_operations_arr() == [
            {"type": "flip", "mode": "horizontal"}]

    @pytest.mark.parametrize("kwargs", [
        {}, {"mode": "sideways"}, {"mode": "horizontal", "code": 1}])
    def test_flip_rejects_invalid_arguments(self, kwargs):
        with pytest.raises(ValueError):
            Operations().flip(**kwargs)

    def test_crop(self):
        op = Operations().crop(x=10, y=20, width=100, height=200)
        assert op.get_operations_arr() == [
            {"type": "crop", "x": 10, "y": 20, "width": 100, "height": 200}]

    def test_interval(self):
        op = Operations().interval(start=0, stop=100, step=2)
        assert op.get_operations_arr() == [
            {"type": "interval", "start": 0, "stop": 100, "step": 2}]

    def test_interval_can_select_a_single_frame_with_a_large_step(self):
        op = Operations().interval(start=7, stop=8, step=100)
        assert op.get_operations_arr() == [
            {"type": "interval", "start": 7, "stop": 8, "step": 100}]

    @pytest.mark.parametrize("start, stop, step", [
        (0, 1, 0), (0, 1, -1), (0, 1, 1.5), (-1, 2, 1), (2, 2, 1), (3, 2, 1)])
    def test_interval_rejects_invalid_ranges_and_steps(self, start, stop, step):
        with pytest.raises(ValueError):
            Operations().interval(start, stop, step)

    def test_threshold(self):
        op = Operations().threshold(value=128)
        assert op.get_operations_arr() == [{"type": "threshold", "value": 128}]

    def test_frames_after_interval(self):
        # [0, 6) at step 2 yields frames 0, 2 and 4.
        op = Operations().interval(start=0, stop=6, step=2).frames([1, 2])
        assert op.get_operations_arr() == [
            {"type": "interval", "start": 0, "stop": 6, "step": 2},
            {"type": "frames", "numbers": [1, 2]}
        ]

    def test_chained_operations(self):
        op = Operations().resize(width=100, height=100).rotate(
            angle=90).crop(x=0, y=0, width=50, height=50)
        assert op.get_operations_arr() == [
            {"type": "resize", "width": 100, "height": 100},
            {"type": "rotate", "angle": 90, "resize": False},
            {"type": "crop", "x": 0, "y": 0, "width": 50, "height": 50}
        ]

    def test_resize_invalid_args(self):
        with pytest.raises(ValueError, match="Provide either 'scale' or both 'width' and 'height'"):
            Operations().resize()
        with pytest.raises(ValueError, match="Provide either 'scale' or both 'width' and 'height'"):
            Operations().resize(width=100)
        with pytest.raises(ValueError, match="Provide either 'scale' or both 'width' and 'height', but not a mix"):
            Operations().resize(width=100, height=100, scale=0.5)
