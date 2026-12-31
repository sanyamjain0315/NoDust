"""Render the NoDust explainer with Manim CE 0.20.1.

From the project root, with FFmpeg and Manim's system dependencies installed:
    uv run --no-project --python 3.13 --with manim==0.20.1 manim -qh \
        --media_dir "$RENDER_DIR" material/nodust_explainer.py Alerts Forecast
    python material/nodust_explainer.py \
        "$RENDER_DIR/videos/nodust_explainer/1080p60" material/nodust-explainer.mp4

The story uses illustrative sensor values, not a measured model accuracy result.
"""

import json
import subprocess
import sys
from fractions import Fraction
from pathlib import Path


# Run the stitcher without importing Manim (e.g. from the system Python).
def stitch(directory: Path, output: Path) -> None:
    alerts, forecast = (directory / name for name in ("Alerts.mp4", "Forecast.mp4"))
    dissolve = Fraction(1)
    probe = subprocess.check_output([
        "ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries",
        "stream=duration_ts,time_base", "-of", "json", str(alerts),
    ], text=True)
    stream, = json.loads(probe)["streams"]
    offset = stream["duration_ts"] * Fraction(stream["time_base"]) - dissolve
    subprocess.run([
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-y", "-i", str(alerts),
        "-i", str(forecast), "-filter_complex",
        f"[0:v][1:v]xfade=transition=fade:duration={float(dissolve)}:offset={float(offset):.6f}",
        "-an", "-c:v", "libx264", "-preset", "fast", "-crf", "17", "-pix_fmt",
        "yuv420p", "-movflags", "+faststart", str(output),
    ], check=True)


if __name__ == "__main__":
    stitch(Path(sys.argv[1]), Path(sys.argv[2]))
    sys.exit()


import numpy as np
from manim import (
    BOLD, DOWN, LEFT, UP, Circle, Create, DashedLine, Dot, FadeIn, FadeOut, GrowFromCenter,
    LaggedStart, Line, MoveAlongPath, Polygon, RoundedRectangle, Scene, Text, VGroup, VMobject,
    rate_functions,
)

MONO = "Menlo"
BG = "#121C1A"
PANEL = "#1A2824"
GRID = "#304840"
TRACK = "#57706A"
TEXT = "#F6F2E1"
MUTED = "#AFBFB6"
MINT = "#9CE5CB"
RED = "#FF9E91"
RED_BG = "#392925"
AMBER = "#F4CD82"
AMBER_BG = "#342F24"
LEFT_X, RIGHT_X = -6.53, 6.53
SITE_02_BEFORE, SITE_02_AFTER, SEVERE = 320, 460, 430


def point(x, y):
    return np.array([x, y, 0.0])


def text(string, x, y, *, size=26, color=TEXT, align="left", max_width=None, bold=False):
    style = {"weight": BOLD} if bold else {}
    label = Text(string, font=MONO, font_size=size, color=color, **style)
    if max_width and label.width > max_width:
        label.scale_to_fit_width(max_width)
    side = {"left": LEFT, "right": -LEFT, "center": np.zeros(3)}[align]
    return label.move_to(point(x, y), aligned_edge=side)


def card(x, y, w, h, *, fill=PANEL, stroke=GRID, radius=0.12):
    return RoundedRectangle(
        width=w, height=h, corner_radius=radius, stroke_color=stroke,
        stroke_width=1.5, fill_color=fill, fill_opacity=1,
    ).move_to(point(x + w / 2, y))


def line(a, b, color=TRACK, width=2):
    return Line(point(*a), point(*b), color=color, stroke_width=width)


def route(coords, color=TRACK, dashed=False):
    points = [point(*coord) for coord in coords]
    path = VMobject(stroke_width=2, color=color).set_points_as_corners(points)
    shaft = DashedLine(points[0], points[-1], color=color, dash_length=0.08) if dashed else path.copy()
    v = points[-1] - points[-2]
    unit = v / np.linalg.norm(v)
    cross = np.array([-unit[1], unit[0], 0])
    tip = Polygon(
        points[-1], points[-1] - .12 * unit + .065 * cross,
        points[-1] - .12 * unit - .065 * cross,
        fill_color=color, fill_opacity=1, stroke_width=0,
    )
    return VGroup(shaft, tip), path


def crane(x, y, heights):
    accent = MINT
    glyph = VGroup(
        line((-.44, -.25), (.42, -.25), TRACK, 2),
        line((-.25, -.25), (-.25, .33), accent, 2),
        line((-.39, .23), (.39, .23), accent, 2),
        line((-.39, .23), (-.25, .33), accent, 2),
        line((-.25, .33), (.39, .23), accent, 2),
        line((.37, .23), (.37, .04), accent, 2),
        line((.37, .04), (.32, .04), accent, 2),
    )
    for i, h in enumerate(heights):
        glyph.add(card(-.11 + .17 * i, -.25 + h / 2, .15, h, fill=GRID, radius=.02))
    for px, py, r in [(.11, .14, .016), (.19, .09, .02), (.26, .15, .012)]:
        glyph.add(Dot(point(px, py), radius=r, color=MUTED))
    return glyph.shift(point(x, y))


def site(x, y, name, value, heights):
    outline = card(x, y, 3.03, .96)
    label = text(name, x + 1.02, y + .195, size=23, bold=True)
    reading = text(f"{value} µg/m³", x + 1.02, y - .18, size=24, color=MINT, max_width=1.82)
    return VGroup(outline, crane(x + .56, y, heights), label, reading), outline


def step_label(index, title, x):
    return VGroup(
        text(index, x, 1.55, size=18, color=MINT, bold=True),
        text(title, x + .43, 1.55, size=20, color=MUTED),
    )


class Explainer(Scene):
    def frame(self, chapter, title, subtitle, *, reveal=True):
        self.camera.background_color = BG
        emblem = VGroup(
            Dot(point(LEFT_X + .06, 3.32), radius=.057, color=MINT),
            Dot(point(LEFT_X + .20, 3.39), radius=.036, color=MINT),
            Dot(point(LEFT_X + .21, 3.25), radius=.024, color=MINT),
        )
        self.subtitle = text(subtitle, LEFT_X, 1.99, size=25, color=MUTED, max_width=13.0)
        self.chapter = text(chapter, RIGHT_X, 3.32, size=19, color=MUTED, align="right")
        self.title = text(title, LEFT_X, 2.56, size=52, bold=True)
        self.add(
            emblem, text("NoDust", LEFT_X + .35, 3.32, size=27, bold=True),
            line((LEFT_X, 3.04), (RIGHT_X, 3.04), GRID),
            line((LEFT_X, -2.28), (RIGHT_X, -2.28), GRID),
            card(LEFT_X, -2.83, RIGHT_X - LEFT_X, .86),
            text("Illustrative scenario  /  NoDust currently uses simulated readings", LEFT_X, -3.47,
                 size=18, color=MUTED),
        )
        if reveal:
            self.add(self.chapter, self.title, self.subtitle)

    def say(self, string, *, first=False):
        note = text(string, LEFT_X + .27, -2.83, size=25, max_width=12.5)
        if first:
            self.add(note)
        else:
            self.play(FadeOut(self.note), run_time=.22)
            self.play(FadeIn(note), run_time=.33)
        self.note = note

    def send(self, *paths, color=MINT, duration=1.05):
        dots = [Dot(path.get_start(), radius=.067, color=color) for path in paths]
        self.add(*dots)
        self.play(*(MoveAlongPath(dot, path) for dot, path in zip(dots, paths)),
                  rate_func=rate_functions.linear, run_time=duration)
        self.remove(*dots)


class Alerts(Explainer):
    def construct(self):
        self.frame("01 / 02   ALERTS", "When dust gets too high", "10:15 AM  /  Sensors measure fine dust at three construction sites.")
        self.say("Each site sends a dust reading with its own site name.", first=True)
        self.wait(1.4)

        sites = [site(LEFT_X, y, name, value, heights) for y, name, value, heights in [
            (.91, "Site 01", 82, [.16, .26]),
            (-.26, "Site 02", SITE_02_AFTER, [.28, .38]),
            (-1.43, "Site 03", 94, [.37, .17]),
        ]]
        self.play(FadeIn(step_label("01", "ON SITE", LEFT_X)),
                  LaggedStart(*(FadeIn(group, shift=UP * .11) for group, _ in sites), lag_ratio=.24),
                  run_time=1.6)
        self.wait(1.6)
        self.say("The readings go to one shared inbox. NoDust keeps the sites separate.")
        inbox = VGroup(
            card(-2.76, -.26, 1.72, 1.63),
            text("INBOX", -1.90, .14, size=22, color=MINT, bold=True, align="center"),
            text("All site", -1.90, -.30, size=19, align="center"),
            text("readings", -1.90, -.58, size=19, align="center"),
        )
        incoming = [route([(-3.50, y), (-2.82, end_y)]) for y, end_y in [
            (.91, .23), (-.26, -.26), (-1.43, -.75),
        ]]
        self.play(FadeIn(inbox), *(Create(arrow) for arrow, _ in incoming), run_time=.8)
        self.send(*(path for _, path in incoming))
        self.wait(1.6)

        self.say("Site 02 reads 460. In NoDust, a reading of 430 or more triggers a severe alert.")
        compare_card = card(-.43, -.26, 2.58, 1.84)
        selected = sites[1][1]
        checker = VGroup(
            compare_card,
            text("NoDust checks", -.22, .39, size=22, bold=True, max_width=2.14),
            text("Site 02", -.22, .06, size=21, color=MUTED),
            text(f"{SITE_02_AFTER}  measured", -.22, -.34, size=22, color=MINT, max_width=2.14),
            text(f"{SEVERE}  severe mark", -.22, -.72, size=21, color=RED, max_width=2.14),
        )
        to_check, check_path = route([(-1.04, -.26), (-.49, -.26)])
        self.play(FadeIn(step_label("02", "CHECK", -.43)), FadeIn(checker), Create(to_check),
                  selected.animate.set_stroke(MINT, width=2.5), run_time=.75)
        self.send(check_path, duration=.65)
        self.wait(3.0)

        self.say("NoDust publishes a severe alert for Site 02 to its alert feed.")
        alert_box = VGroup(
            card(3.07, .64, 3.46, 1.05, stroke=RED, fill=RED_BG),
            text("Severe alert  /  Site 02", 3.31, .84, size=21, color=RED, bold=True, max_width=2.98),
            text("NoDust alert feed", 3.31, .45, size=21),
        )
        to_feed, feed_path = route([(2.15, -.26), (2.57, -.26), (2.57, .64), (3.02, .64)], RED)
        self.play(FadeIn(step_label("03", "SEND", 3.07)), Create(to_feed),
                  compare_card.animate.set_stroke(RED, width=2.6),
                  selected.animate.set_stroke(RED, width=2.6), run_time=.70)
        self.send(feed_path, color=RED, duration=1.05)
        self.play(FadeIn(alert_box, shift=LEFT * .12), run_time=.55)
        self.wait(2.3)

        self.say("A connected dashboard can pick up the alert and notify the safety officer.")
        to_dashboard, dash_path = route([(4.8, .09), (4.8, -.26)], AMBER, dashed=True)
        dashboard = VGroup(
            card(3.07, -.58, 3.46, .59, stroke=TRACK),
            text("Connected dashboard", 3.3, -.58, size=22, max_width=2.98),
            text("EXAMPLE", 6.5, -.16, size=18, color=AMBER, align="right"),
        )
        to_officer, officer_path = route([(4.8, -.90), (4.8, -1.29)], AMBER, dashed=True)
        officer = VGroup(
            card(3.07, -1.69, 3.46, .74, stroke=AMBER),
            text("Safety officer notified", 4.8, -1.69, size=21, color=AMBER,
                 bold=True, max_width=2.99, align="center"),
        )
        self.play(Create(to_dashboard), run_time=.45)
        self.send(dash_path, color=RED, duration=.45)
        self.play(FadeIn(dashboard), Create(to_officer), run_time=.55)
        self.send(officer_path, color=RED, duration=.45)
        self.play(FadeIn(officer, shift=UP * .08), run_time=.55)
        self.wait(4.5)
        # Stagger the text across the one-second dissolve so the titles do not overlap.
        self.play(FadeOut(self.chapter), FadeOut(self.title), FadeOut(self.subtitle),
                  FadeOut(self.note), run_time=.62)
        self.wait(.38)


class Forecast(Explainer):
    def construct(self):
        self.frame("02 / 02   FORECASTS", "Seeing a dust spike coming",
                   "10:00 AM  /  Back up 15 minutes at Site 02.", reveal=False)
        self.note = text("Could the team get a warning before dust gets too high?",
                         LEFT_X + .27, -2.83, size=25, max_width=12.5)
        self.wait(.65)
        self.play(FadeIn(self.chapter), FadeIn(self.title), FadeIn(self.subtitle),
                  FadeIn(self.note), run_time=.65)
        self.wait(2.0)

        axis_x, plot_right, baseline = -1.99, 4.35, -1.55
        times = [-1.54, .15, 1.84, 3.53]

        def y(value):
            return baseline + value / 500 * 2.63

        headings = VGroup(
            step_label("01", "MAKE A FORECAST", LEFT_X),
            step_label("02", "CHECK AGAINST REAL READINGS", -2.63),
        )
        plot = VGroup(
            text("Fine dust (µg/m³)", axis_x, 1.29, size=18, color=MUTED),
            line((axis_x, baseline), (axis_x, 1.08), TRACK),
            line((axis_x, baseline), (plot_right, baseline), TRACK),
            text("Time", 4.63, -1.88, size=19, color=MUTED),
        )
        for value in [0, 200, SEVERE, 500]:
            if value:
                plot.add(line((axis_x, y(value)), (plot_right, y(value)), GRID))
            plot.add(text(str(value), axis_x - .13, y(value), size=18, color=MUTED, align="right"))
        for x, clock in zip(times, ["9:30", "9:45", "10:00", "10:15"]):
            plot.add(line((x, baseline), (x, baseline - .08), TRACK))
            plot.add(text(clock, x, -1.88, size=19, color=MUTED, align="center"))

        p = [(x, y(value)) for x, value in zip(times, [255, 290, SITE_02_BEFORE, SITE_02_AFTER])]
        measured_key = VGroup(line((4.60, -.61), (4.98, -.61), MINT, 4),
                              text("Measured", 5.13, -.61, size=19, color=MINT))
        history = VMobject(color=MINT, stroke_width=5).set_points_as_corners([point(*q) for q in p[:3]])
        readings = VGroup(*(Dot(point(*q), radius=.05, color=MINT) for q in p[:3]))
        now_reading = text(str(SITE_02_BEFORE), times[2], y(SITE_02_BEFORE) + .23,
                           size=22, color=MINT, align="center", bold=True)
        severe_line = DashedLine(point(axis_x, y(SEVERE)), point(plot_right, y(SEVERE)),
                                 dash_length=.09, color=RED, stroke_width=2)
        severe_label = text("Severe from 430", 4.61, y(SEVERE), size=19, color=RED, max_width=1.90)
        past = VGroup(
            card(LEFT_X, .94, 3.41, .72),
            text("Past sensor readings", LEFT_X + .2, 1.06, size=21, bold=True, max_width=3.0),
            text("Teach the model", LEFT_X + .2, .80, size=19, color=MUTED),
        )
        inputs = VGroup(
            card(LEFT_X, -.31, 3.41, 1.30),
            text("Inputs at 10:00", LEFT_X + .2, .095, size=22, color=MINT, bold=True),
            text(f"Latest reading: {SITE_02_BEFORE}", LEFT_X + .2, -.25, size=20),
            text("Hour and day of week", LEFT_X + .2, -.60, size=20, max_width=3.0),
        )
        self.say("NoDust learns from earlier readings. The sensor now reads 320, below the alert limits.")
        self.play(FadeIn(headings), FadeIn(plot), FadeIn(past), run_time=.85)
        self.play(Create(history), FadeIn(readings), FadeIn(now_reading), FadeIn(measured_key),
                  Create(severe_line), FadeIn(severe_label), run_time=1.30)
        self.wait(2.4)
        self.say("The model uses the latest reading, the hour, and the day of the week.")
        past_arrow, _ = route([(-4.81, .56), (-4.81, .37)], MINT)
        self.play(Create(past_arrow), FadeIn(inputs, shift=UP * .09), run_time=.70)
        self.wait(2.6)

        self.say("The example forecast says Site 02 could reach the severe category by 10:15.")
        forecast_result = VGroup(
            card(LEFT_X, -1.62, 3.41, .84, fill=AMBER_BG, stroke=AMBER),
            text("10:15  /  Severe", LEFT_X + .2, -1.49, size=23, color=AMBER, bold=True),
            text("15 minutes of lead time", LEFT_X + .2, -1.81, size=18, max_width=3.0),
        )
        result_arrow, _ = route([(-4.81, -.98), (-4.81, -1.18)], AMBER)
        stripe = card(times[3] - .23, (y(500) + y(SEVERE)) / 2, .46, y(500) - y(SEVERE),
                      fill=AMBER_BG, stroke=AMBER, radius=.025)
        forecast_label = text("Forecast", times[3], 1.31, size=19, color=AMBER, align="center")
        forecast_key = VGroup(
            card(4.60, -.24, .36, .16, fill=AMBER_BG, stroke=AMBER, radius=.02),
            text("Forecast", 5.13, -.24, size=19, color=AMBER),
        )
        self.play(Create(result_arrow), FadeIn(forecast_result, shift=UP * .08), run_time=.77)
        self.play(GrowFromCenter(stripe), FadeIn(forecast_label), FadeIn(forecast_key), run_time=.82)
        self.wait(4.1)

        self.say("At 10:15 the sensor reads 460. That is severe, just as this example forecast predicted.")
        later = text("10:15 AM  /  The next reading arrives from Site 02.", LEFT_X, 1.99, size=25, color=MUTED)
        outcome = VGroup(
            line(p[2], p[3], MINT, 5), Dot(point(*p[3]), radius=.066, color=MINT),
        )
        actual = text(str(SITE_02_AFTER), 3.86, y(SITE_02_AFTER) + .035, size=21, color=MINT, bold=True)
        self.play(FadeOut(self.subtitle), FadeIn(later), Create(outcome[0]), run_time=1.45)
        self.play(GrowFromCenter(outcome[1]), FadeIn(actual), run_time=.40)
        self.wait(4.1)

        self.say("A forecast gives the site team time to get dust controls ready.")
        # The two chapter titles remain the only titles; the last beat compares their roles.
        main = VGroup(headings, plot, past, history, readings, now_reading, measured_key,
                      severe_line, severe_label, past_arrow, inputs, result_arrow,
                      forecast_result, stripe, forecast_label, forecast_key, *outcome, actual)
        takeaway = VGroup(
            line((0, 1.24), (0, -1.61), GRID, 3),
            text("ALERT", -5.79, .77, size=22, color=RED, bold=True),
            text("It's happening.", -5.79, -.03, size=38, bold=True, max_width=5.38),
            text("A sensor measured it.", -5.79, -.81, size=23, color=MUTED),
            text("FORECAST", .58, .77, size=22, color=AMBER, bold=True),
            text("It might happen.", .58, -.03, size=38, bold=True, max_width=5.38),
            text("The team can prepare.", .58, -.81, size=23, color=MUTED),
        )
        self.play(FadeOut(main), FadeIn(takeaway, shift=UP * .1), run_time=.85)
        self.wait(4.4)
