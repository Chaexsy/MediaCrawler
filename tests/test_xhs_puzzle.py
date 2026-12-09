"""Image geometry and conservative matching for circular and gap challenges."""
import cv2
import numpy as np
import pytest

from media_platform.xhs.puzzle import Puzzle, PuzzleUnavailable, match_rotation


def rotation_images(clockwise=90, scale=1, padding=12, full_height=False, ambiguous=False):
    height, width = 224, 320
    radius = 110 if full_height else 72
    side = round((radius + padding) * 2)
    center = (width / 2, height / 2)
    rows, columns = np.indices((height, width))
    angle = np.arctan2(rows - center[1], columns - center[0])
    rng = np.random.default_rng(17)
    background = np.full((height, width, 3), 128.0)
    # Different smooth color boundaries cross the circular seam at known angles.
    for frequency in range(2 if ambiguous else 1, 13, 2 if ambiguous else 1):
        phase = rng.uniform(0, 2 * np.pi, 3)
        background += 9 * np.sin(frequency * angle[:, :, None] + phase)
    background = np.clip(background, 0, 255).astype(np.uint8)
    start_x, start_y = round(center[0] - side / 2), round(center[1] - side / 2)
    piece = cv2.copyMakeBorder(background, padding, padding, padding, padding, cv2.BORDER_REFLECT)
    piece = piece[start_y + padding:start_y + padding + side, start_x + padding:start_x + padding + side]
    piece = cv2.cvtColor(piece, cv2.COLOR_BGR2BGRA)
    mask = np.zeros((side, side), np.uint8)
    cv2.circle(mask, (side // 2, side // 2), radius, 255, -1, cv2.LINE_AA)
    piece[:, :, 3] = mask
    transform = cv2.getRotationMatrix2D((side / 2, side / 2), -clockwise, 1)
    piece = cv2.warpAffine(piece, transform, (side, side))

    def png(image):
        return cv2.imencode('.png', cv2.resize(image, None, fx=scale, fy=scale))[1].tobytes()

    return png(background), png(piece), (center[0] * scale, center[1] * scale)


@pytest.mark.parametrize('clockwise', [0, 37, 90, 173, 271, 357])
@pytest.mark.parametrize('scale', [0.75, 1, 1.5])
def test_rotation_direction_scaling_and_transparent_padding(clockwise, scale):
    result = match_rotation(*rotation_images(clockwise, scale))
    expected = (360 - clockwise) % 360
    error = abs((result.distance - expected + 180) % 360 - 180)
    assert error <= 2


def test_rotation_full_height_circle_uses_visible_seam():
    result = match_rotation(*rotation_images(75, padding=2, full_height=True))
    assert abs(result.distance - 285) <= 2


@pytest.mark.parametrize('failure', ['invalid', 'flat', 'ambiguous', 'outside'])
def test_rotation_rejects_unreliable_candidates(failure):
    bg, piece, center = rotation_images(120, ambiguous=failure == 'ambiguous')
    if failure == 'invalid':
        piece = b'invalid'
    elif failure == 'flat':
        bg = cv2.imencode('.png', np.full((224, 320, 3), 128, np.uint8))[1].tobytes()
    elif failure == 'outside':
        center = (0, 0)
    with pytest.raises(PuzzleUnavailable):
        match_rotation(bg, piece, center)


def test_rotation_maps_angle_to_actual_track_and_requires_reset_handle():
    bg, piece, _ = rotation_images(90)
    puzzle = Puzzle(bg, piece,
        {'x': 20, 'y': 30, 'width': 320, 'height': 224},
        {'x': 96, 'y': 58, 'width': 168, 'height': 168},
        {'x': 20, 'y': 270, 'width': 52, 'height': 40},
        {'x': 20, 'y': 270, 'width': 320, 'height': 40}, 'fixture', kind='rotation')
    assert abs(puzzle.movement() - 201) <= 2
    puzzle.handle_box['x'] += 15
    with pytest.raises(PuzzleUnavailable):
        puzzle.movement()
