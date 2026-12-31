"""White-background NoDust explainer (Manim CE 0.20.1).

Download Exo[wght].ttf from https://github.com/google/fonts/tree/main/ofl/exo
and instantiate the Light face (300) with fontTools:
    uvx --from fonttools fonttools varLib.instancer 'Exo[wght].ttf' wght=300 \
        --update-name-table -o Exo-Light.ttf
From the project root, set EXO_LIGHT_TTF to the absolute path of that file:
    uv run --no-project --python 3.13 --with manim==0.20.1 manim -qh \
        --media_dir "$RENDER_DIR" material/nodust_explainer_white.py Alerts Forecast
    python3 material/nodust_explainer.py \
        "$RENDER_DIR/videos/nodust_explainer_white/1080p60" material/nodust-explainer-white.mp4

Readings and forecasts are illustrative. The project publishes to a feed;
dashboard notification is an example of what a downstream service can do.
"""

import os
from pathlib import Path

import manimpango
import numpy as np
from manim import (
    DOWN, UP, Circle, Create, DashedLine, Dot, FadeIn, FadeOut, GrowFromCenter,
    LaggedStart, Line, MoveAlongPath, Polygon, Rectangle, RoundedRectangle,
    Scene, Text, VGroup, VMobject, register_font, rate_functions,
)

WHITE = "#FFFFFF"
INK = "#172B35"
MUTED = "#415763"
HAIR = "#D5E0E5"
ICE = "#F2F6F8"
TEAL = "#007B7C"
TEAL_WASH = "#E7F6F3"
RED = "#B63237"
RED_WASH = "#FCEDEE"
GOLD = "#906018"
GOLD_WASH = "#FFF3DB"
BEFORE, AFTER, SEVERE = 320, 460, 430


def pt(x, y):
    return np.array([x, y, 0.0])


def segment(a, b, color=HAIR, width=2):
    return Line(pt(*a), pt(*b), stroke_color=color, stroke_width=width)


def path(*points, color=HAIR, width=3):
    return VMobject(stroke_color=color, stroke_width=width).set_points_as_corners(
        [pt(*p) for p in points]
    )


def box(x, y, w, h, fill=WHITE, outline=HAIR, radius=.18):
    return RoundedRectangle(
        width=w, height=h, corner_radius=radius, stroke_color=outline,
        stroke_width=2, fill_color=fill, fill_opacity=1,
    ).move_to(pt(x, y))


def disk(x, y, radius, fill, outline=None):
    return Circle(radius=radius, fill_color=fill, fill_opacity=1,
                  stroke_color=outline or fill, stroke_width=2).move_to(pt(x, y))


def arrow(x0, x1, y, color=HAIR, *, dashed=False):
    stop = x1 - .14
    shaft = (DashedLine(pt(x0, y), pt(stop, y), dash_length=.10, color=color)
             if dashed else segment((x0, y), (stop, y), color, 3))
    tip = Polygon(pt(x1, y), pt(stop - .02, y + .08), pt(stop - .02, y - .08),
                  stroke_width=0, fill_color=color, fill_opacity=1)
    return VGroup(shaft, tip), segment((x0, y), (x1, y), color)


def crane(x, y, variant=0):
    heights = ((.29, .46, .32), (.43, .24, .54), (.31, .36, .52))[variant]
    base = box(0, 0, 1.82, 1.25, ICE)
    frame = VGroup(
        segment((-.67, -.37), (.66, -.37), INK, 2.4),
        segment((-.45, -.37), (-.45, .43), INK, 3),
        path((-.62, .23), (-.45, .43), (.64, .23), (-.62, .23), color=INK),
        path((.61, .23), (.61, -.02), (.55, -.07), color=INK, width=2),
    )
    buildings = VGroup(*(box(-.23 + .19 * i, -.37 + h / 2, .15, h,
                            TEAL_WASH, TEAL, .025) for i, h in enumerate(heights)))
    sensor = disk(.69, .39, .059, TEAL)
    return VGroup(base, frame, buildings, sensor).shift(pt(x, y))


def waveform(x, y, color=TEAL):
    return path((-.63, 0), (-.33, 0), (-.19, .24), (.02, -.28), (.21, .14),
                (.32, 0), (.63, 0), color=color, width=4).shift(pt(x, y))


def warning(x, y, *, plate=True, forecast=False):
    color, fill = (GOLD, GOLD_WASH) if forecast else (RED, RED_WASH)
    glyph = VGroup(
        path((-.34, -.26), (0, .35), (.34, -.26), (-.34, -.26), color=color, width=4),
        segment((0, .12), (0, -.065), color, 4),
        Dot(pt(0, -.153), radius=.028, color=color),
    )
    if plate:
        glyph.add_to_back(disk(0, 0, .67, fill))
    return glyph.shift(pt(x, y))


def screen(x, y):
    return VGroup(
        box(0, .05, 2.10, 1.38, ICE, INK, .13),
        segment((-1.05, -.38), (1.05, -.38), HAIR),
        segment((0, -.64), (0, -.91), INK, 3),
        segment((-.33, -.91), (.33, -.91), INK, 3),
        warning(-.48, .15, plate=False).scale(.48),
        segment((-.12, .29), (.70, .29), RED, 3),
        segment((-.12, .06), (.43, .06), HAIR, 3),
    ).shift(pt(x, y))


def officer(x, y):
    return VGroup(
        disk(0, 0, .93, ICE),
        disk(0, .15, .29, WHITE, INK),
        path((-.49, -.52), (-.41, -.30), (-.22, -.23), (.22, -.23),
             (.41, -.30), (.49, -.52), color=INK),
        path((-.32, .29), (-.26, .46), (-.12, .54), (.12, .54), (.26, .46),
             (.32, .29), color=TEAL),
        segment((-.40, .29), (.40, .29), TEAL, 4),
        segment((0, .56), (0, .39), TEAL, 3),
    ).shift(pt(x, y))


def clock(x, y):
    return VGroup(disk(0, 0, .44, WHITE, GOLD),
                  path((0, .25), (0, 0), (.21, -.105), color=GOLD)).shift(pt(x, y))


def check(x, y):
    return VGroup(disk(x, y, .40, TEAL_WASH),
                  path((x - .17, y), (x - .045, y - .11), (x + .19, y + .13),
                       color=TEAL, width=4))


def skyline():
    street = -.96
    buildings = VGroup(segment((-5.45, street), (5.45, street), HAIR, 2.6))
    for x, width, height in [(-4.57, 1.05, 1.30), (-3.21, 1.31, 2.34),
                             (-1.85, 1.06, 1.79), (-.63, 1.12, 1.19),
                             (.66, 1.05, 1.56), (4.65, 1.02, 1.90)]:
        buildings.add(box(x, street + height / 2, width, height, ICE, HAIR, .09))
        for row in range(int(height / .37)):
            for side in (-1, 1):
                wx, wy = x + side * width / 4, street + .28 + row * .37
                buildings.add(box(wx, wy, .15, .11, HAIR, HAIR, .02))
    return buildings


class Explainer(Scene):
    def setup(self):
        self.camera.background_color = WHITE
        f = Path(os.environ["EXO_LIGHT_TTF"])
        self.font_registration = register_font(f)
        self.font_registration.__enter__()
        if "Exo" not in manimpango.list_fonts():
            raise RuntimeError(f"Pango did not register the Exo font: {f}")
        self.note = None
        self.max_text_lines = 0

    def update_mobjects(self, dt):
        super().update_mobjects(dt)
        living = {id(m): m for group in self.mobjects for m in group.get_family()
                  if isinstance(m, Text)}
        lines = sum(m.text.count("\n") + 1 for m in living.values())
        self.max_text_lines = max(self.max_text_lines, lines)
        if lines > 2:
            raise AssertionError(f"{lines} text lines at {self.time:.2f}s")

    def tear_down(self):
        print(f"{type(self).__name__}: at most {self.max_text_lines} live text lines")
        self.font_registration.__exit__(None, None, None)
        super().tear_down()

    @staticmethod
    def copy_line(string, y, *, size=40, color=INK):
        if "\n" in string:
            raise ValueError("Use a separate single-line label")
        label = Text(string, font="Exo", weight="LIGHT", font_size=size, color=color)
        if label.width > 12.0:
            label.scale_to_fit_width(12.0)
        return label.move_to(pt(0, y))

    def framing(self, chapter):
        self.add(segment((-6.44, 3.35), (6.44, 3.35)),
                 segment((-6.44, -3.38), (6.44, -3.38)))
        dots = [(-6.36, 3.58, .042), (-6.21, 3.63, .028), (-6.18, 3.53, .019)]
        self.add(*(Dot(pt(x, y), radius=r, color=INK) for x, y, r in dots))
        for i, x in enumerate((5.68, 6.09), 1):
            self.add(segment((x, 3.57), (x + .33, 3.57), TEAL if chapter == i else HAIR, 4))

    def title(self, chapter, title, symbol, color):
        kicker = self.copy_line(chapter, .25, size=28, color=color)
        headline = self.copy_line(title, -.57, size=66)
        self.play(FadeIn(symbol, shift=UP * .10), FadeIn(kicker),
                  FadeIn(headline, shift=UP * .10), run_time=.85)
        self.wait(2.15)
        self.play(FadeOut(symbol), FadeOut(kicker), FadeOut(headline), run_time=.5)

    def message_card(self, heading, detail, symbol, color, *, keep=False):
        heading_line = self.copy_line(heading, .04, size=67, color=color)
        detail_line = self.copy_line(detail, -.89, size=40)
        self.play(FadeIn(symbol, shift=UP * .10), FadeIn(heading_line, shift=UP * .10),
                  FadeIn(detail_line), run_time=.78)
        self.add_subcaption(f"{heading}. {detail}", duration=3.4)
        self.wait(3.4)
        if not keep:
            self.play(FadeOut(symbol), FadeOut(heading_line), FadeOut(detail_line), run_time=.52)

    def caption(self, string, *, color=INK, y=-2.73, size=39):
        if self.note is not None:
            self.clear_caption()
        self.note = self.copy_line(string, y, color=color, size=size)
        self.play(FadeIn(self.note, shift=UP * .055), run_time=.34)
        self.add_subcaption(string)

    def clear_caption(self):
        self.play(FadeOut(self.note), run_time=.22)
        self.note = None

    def send(self, route, color, duration=.82):
        bead = Dot(route.get_start(), radius=.075, color=color)
        self.play(MoveAlongPath(bead, route), run_time=duration, rate_func=rate_functions.linear)
        self.remove(bead)


class Alerts(Explainer):
    def introduction(self):
        city = skyline()
        site = crane(2.67, -.09, 1).scale(1.39)
        haze = VGroup(*(Dot(pt(x, y), radius=r, color=GOLD)
                        for x, y, r in [(-4.52, 1.39, .049), (-3.65, 1.82, .028),
                                        (-2.27, 1.55, .040), (-1.20, 1.28, .032),
                                        (.29, 1.37, .046), (1.09, 1.08, .038),
                                        (2.00, 1.46, .036), (2.77, 1.75, .048),
                                        (3.62, 1.40, .035), (4.81, 1.31, .048)])).set_opacity(.59)
        self.caption("When city air pollution climbs, where do we start?")
        self.play(FadeIn(city, shift=UP * .11), FadeIn(site, shift=UP * .11), run_time=.87)
        self.play(FadeIn(haze, shift=UP * .28), run_time=.80)
        self.wait(2.35)

        self.caption("Construction dust can worsen city air. Start by monitoring sites.")
        dust = VGroup(*(Dot(pt(x, y), radius=r, color=GOLD)
                        for x, y, r in [(-.39, .20, .044), (-.64, .42, .060), (-.41, .66, .041),
                                        (-.13, .53, .051), (-.18, .87, .034), (.15, .76, .039),
                                        (.33, .96, .027), (-.48, 1.06, .025)]))
        self.play(FadeOut(city), FadeOut(haze), site.animate.move_to(pt(0, .06)).scale(1.50), run_time=.80)
        self.play(FadeIn(dust, shift=UP * .37), run_time=.78)
        self.wait(2.55)
        self.clear_caption()
        self.play(FadeOut(site), FadeOut(dust), run_time=.52)

        product = VGroup(box(0, 1.41, 2.05, 1.18, TEAL_WASH, TEAL), waveform(0, 1.41))
        self.message_card("Introducing NoDust", "Pollution detection and forecasting for construction sites.",
                          product, TEAL)
        self.caption("Spot high pollution. Flag risks before air quality worsens.")
        signals = VGroup(warning(-1.50, .46), clock(1.50, .46).scale(1.48))
        self.play(LaggedStart(*(GrowFromCenter(icon) for icon in signals), lag_ratio=.27), run_time=.79)
        self.wait(2.75)
        self.clear_caption()
        self.play(FadeOut(signals), run_time=.45)

    def construct(self):
        self.framing(1)
        self.introduction()
        self.title("NoDust  /  01  /  Alerts", "When dust gets too high", warning(0, 1.46), RED)
        sites = [crane(-4.15, y, i) for i, y in enumerate((1.83, .27, -1.29))]
        self.caption("Sensors at three construction sites measure fine dust.")
        self.play(LaggedStart(*(FadeIn(site, shift=UP * .10) for site in sites), lag_ratio=.21),
                  run_time=1.10)
        self.wait(1.75)
        self.caption("Readings from each site flow into NoDust.")
        hub = VGroup(box(3.20, .27, 2.35, 1.61, TEAL_WASH, TEAL), waveform(3.20, .27))
        routes = [path((-3.23, y), (-2.04, y), (-1.37, end_y), (2.01, end_y))
                  for y, end_y in [(1.83, .70), (.27, .27), (-1.29, -.16)]]
        self.play(*(Create(route) for route in routes), FadeIn(hub), run_time=.72)
        dots = [Dot(route.get_start(), radius=.074, color=TEAL) for route in routes]
        self.play(LaggedStart(*(MoveAlongPath(dot, route, rate_func=rate_functions.linear)
                                 for dot, route in zip(dots, routes)), lag_ratio=.23), run_time=1.56)
        self.play(*(FadeOut(dot) for dot in dots), run_time=.26)
        self.wait(1.38)

        self.clear_caption()
        self.play(FadeOut(VGroup(*routes, sites[0], sites[2], hub)),
                  sites[1].animate.move_to(pt(-3.65, .48)).scale(1.42), run_time=.71)
        bottom, top = -1.28, 2.02

        def height(value):
            return (top - bottom) * value / 500

        gauge = box(.85, (top + bottom) / 2, .53, top - bottom, ICE, HAIR, .14)
        mark_y = bottom + height(SEVERE)
        threshold = DashedLine(pt(.26, mark_y), pt(4.28, mark_y), dash_length=.13, color=RED)
        threshold.set_z_index(2)
        measure = Rectangle(width=.31, height=height(BEFORE), stroke_width=0,
                            fill_color=TEAL, fill_opacity=1).move_to(pt(.85, bottom + height(BEFORE) / 2))
        self.caption("NoDust checks Site 02 against a high-pollution threshold.")
        self.play(FadeIn(gauge), FadeIn(measure), Create(threshold), run_time=.82)
        self.wait(2.10)
        self.caption("Dust at Site 02 rises above the threshold.")
        self.play(measure.animate.stretch_to_fit_height(height(AFTER), about_edge=DOWN).set_fill(RED),
                  run_time=1.08)
        self.caption("NoDust publishes a severe alert for Site 02.")
        alert = warning(3.47, .48)
        self.play(GrowFromCenter(alert), run_time=.55)
        self.wait(1.89)

        self.clear_caption()
        self.play(FadeOut(VGroup(gauge, measure, threshold, sites[1])),
                  alert.animate.move_to(pt(-4.36, .31)), run_time=.65)
        self.caption("For example, a connected dashboard can pick up the alert.")
        first_arrow, first_route = arrow(-3.59, -1.08, .31, RED, dashed=True)
        dashboard = screen(0, .31)
        self.play(Create(first_arrow), FadeIn(dashboard, shift=UP * .09), run_time=.83)
        self.send(first_route, RED)
        self.wait(1.43)
        self.caption("The dashboard can then notify the site’s safety officer.")
        next_arrow, next_route = arrow(1.14, 3.38, .31, RED, dashed=True)
        person = officer(4.40, .31)
        self.play(Create(next_arrow), FadeIn(person, shift=UP * .09), run_time=.73)
        self.send(next_route, RED)
        self.play(GrowFromCenter(warning(5.14, .99).scale(.54)), run_time=.42)
        self.wait(2.17)
        self.clear_caption()
        self.wait(1)


class Forecast(Explainer):
    def example_responses(self):
        early_warning = warning(-3.49, .34, forecast=True)
        link, route = arrow(-2.75, 2.18, .34, GOLD, dashed=True)
        site = crane(3.59, .34, 1).scale(1.41)
        sprinkler = VGroup(
            path((4.55, -.45), (4.55, .51), (4.38, .65), (4.16, .65), color=INK),
            box(4.10, .60, .25, .14, TEAL_WASH, TEAL, .05),
        )
        spray = VGroup(
            path((4.08, .54), (3.75, .79), (3.42, .85), (3.07, .78), (2.83, .59), color=TEAL),
            path((4.08, .54), (3.80, .62), (3.48, .59), (3.26, .44), color=TEAL),
            path((4.08, .54), (3.90, .47), (3.73, .31), (3.59, .14), color=TEAL),
        )
        self.caption("A connected system could turn on sprinklers to keep dust down.")
        self.play(FadeIn(early_warning), Create(link), FadeIn(site), FadeIn(sprinkler), run_time=.71)
        self.send(route, GOLD)
        self.play(LaggedStart(*(Create(stream) for stream in spray), lag_ratio=.24), run_time=.68)
        droplets = [Dot(stream.get_start(), radius=.046, color=TEAL) for stream in spray]
        self.play(LaggedStart(*(MoveAlongPath(drop, stream, rate_func=rate_functions.linear)
                                for drop, stream in zip(droplets, spray)), lag_ratio=.16), run_time=.7)
        self.play(*(FadeOut(drop, shift=DOWN * .12) for drop in droplets), run_time=.26)
        self.wait(1.8)

        self.caption("Or it could notify the site manager to take action.")
        manager = officer(3.61, .34)
        phone = box(4.36, -.13, .44, .74, WHITE, INK, .075)
        notice = warning(4.36, -.10, plate=False, forecast=True).scale(.43)
        self.play(FadeOut(VGroup(site, sprinkler, *spray)), FadeIn(manager), FadeIn(phone), run_time=.66)
        self.send(route, GOLD)
        self.play(GrowFromCenter(notice), run_time=.44)
        self.wait(2.65)
        self.clear_caption()
        self.play(FadeOut(VGroup(early_warning, link, manager, phone, notice)), run_time=.58)

    def construct(self):
        self.framing(2)
        self.wait(1)
        self.title("NoDust  /  02  /  Forecasts", "Seeing a dust spike coming", clock(0, 1.46).scale(1.35), GOLD)
        self.caption("Which sites could have high pollution an hour from now?")
        site = crane(-3.15, .36, 1).scale(1.34)
        horizon = clock(3.13, .36).scale(1.47)
        self.play(FadeIn(site, shift=UP * .10), FadeIn(horizon), run_time=.68)
        self.play(horizon[1].animate.rotate(-np.pi / 6, about_point=horizon[0].get_center()), run_time=.72)
        self.wait(2.30)

        self.caption("By the time the air quality index rises, the dust is already in the air.")
        dust = VGroup(*(Dot(pt(x, y), radius=r, color=GOLD)
                        for x, y, r in [(-2.15, .57, .050), (-2.39, .84, .046), (-1.81, .97, .034),
                                        (-1.56, .71, .039), (-2.11, 1.17, .028)]))
        self.play(FadeIn(dust, shift=UP * .30), run_time=.74)
        self.wait(2.55)
        self.caption("NoDust uses sensor readings to forecast dust levels before they rise.")
        model = VGroup(box(3.13, .36, 2.10, 1.45, TEAL_WASH, TEAL), waveform(3.13, .36))
        connector, sensor_route = arrow(-1.88, 1.98, .36)
        self.play(FadeOut(horizon), FadeOut(dust), FadeIn(model), Create(connector), run_time=.74)
        self.send(sensor_route, TEAL)
        self.wait(2.36)
        self.clear_caption()
        self.play(FadeOut(VGroup(model, connector, site)), run_time=.57)

        # Leave the chart unlabelled: one line of copy guides each successive reading.
        lo, hi, x0, x1, x2 = -1.40, 2.36, -4.27, .44, 4.19

        def level(value):
            return lo + (hi - lo) * value / 500

        mark = level(SEVERE)
        axis = path((x0, hi), (x0, lo), (4.91, lo), width=2.6)
        baseline = DashedLine(pt(x0, mark), pt(4.91, mark), dash_length=.15, color=RED, stroke_width=2.6)
        ticks = VGroup(*(segment((x, lo - .08), (x, lo + .08), MUTED)
                         for x in [-3.85, -1.70, x1, x2]))
        old_points = [(-3.85, level(250)), (-1.7, level(278)), (x1, level(BEFORE))]
        history = path(*old_points, color=TEAL, width=5)
        readings = VGroup(*(Dot(pt(x, y), radius=.071, color=TEAL) for x, y in old_points))
        self.caption("10:00 AM. Dust at Site 02 is below the threshold.")
        self.play(Create(axis), FadeIn(ticks), Create(baseline), run_time=.6)
        self.play(Create(history), FadeIn(readings), run_time=.83)
        self.wait(2.13)

        self.caption("One-hour forecast: Site 02 is likely to have high dust levels.", color=GOLD)
        band = box(x2, (hi + mark) / 2, 1.01, hi - mark, GOLD_WASH, GOLD, .08)
        future = DashedLine(pt(x2, lo), pt(x2, mark), dash_length=.11, color=GOLD, stroke_width=2)
        self.play(Create(future), GrowFromCenter(band), run_time=.91)
        self.wait(2.98)
        self.caption("If a spike looks likely, a connected service could send a warning.")
        early_warning = warning(x1, -.39, forecast=True).scale(.79)
        to_warning = DashedLine(pt(x1, level(BEFORE) - .11), pt(x1, .16), color=GOLD, dash_length=.09)
        self.play(Create(to_warning), GrowFromCenter(early_warning), run_time=.68)
        self.wait(2.8)
        self.caption("11:00 AM. One hour later, the sensor takes another reading.")
        actual = (x2, level(AFTER))
        rise = segment(old_points[-1], actual, TEAL, 5).set_z_index(1)
        last = Dot(pt(*actual), radius=.088, color=TEAL).set_z_index(2)
        matched = check(x2 + 1.36, level(AFTER))
        self.play(Create(rise), run_time=1.18)
        self.play(GrowFromCenter(last), run_time=.35)
        self.caption("In this example, dust crosses the threshold just as forecast.")
        self.play(FadeIn(matched), run_time=.38)
        self.wait(3.34)
        self.clear_caption()
        plot = VGroup(axis, ticks, baseline, history, readings, band, future, rise, last,
                      matched, early_warning, to_warning)
        self.play(FadeOut(plot), run_time=.60)
        self.example_responses()
        self.message_card("Alerts", "Detect high pollution so you can act right away.",
                          warning(0, 1.38), RED)
        self.message_card("Forecasts", "Act early to help protect air quality.",
                          clock(0, 1.38).scale(1.42), GOLD, keep=True)
