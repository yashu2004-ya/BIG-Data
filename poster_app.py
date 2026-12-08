from __future__ import annotations

import base64
from io import BytesIO
import re
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont
import streamlit as st


PROJECT_ROOT = Path(__file__).resolve().parent
VISUALIZATIONS = PROJECT_ROOT / "visualizations"
DPI = 300
PAGE_WIDTH_MM = 420
PAGE_HEIGHT_MM = 297
PAGE_WIDTH_PX = round(PAGE_WIDTH_MM * DPI / 25.4)
PAGE_HEIGHT_PX = round(PAGE_HEIGHT_MM * DPI / 25.4)
PAGE_WIDTH_PT = PAGE_WIDTH_MM / 25.4 * 72
PAGE_HEIGHT_PT = PAGE_HEIGHT_MM / 25.4 * 72
PX_PER_MM = DPI / 25.4

COLORS = {
    "background": "#F7F6EF",
    "paper": "#FFFEFA",
    "green": "#174B37",
    "green_dark": "#123B2D",
    "green_mid": "#39704E",
    "sage": "#E8EEE4",
    "ink": "#25352E",
    "muted": "#53645A",
    "border": "#BFCDBF",
    "white": "#FFFFFF",
}

FONT_REGULAR = Path(r"C:\Windows\Fonts\arial.ttf")
FONT_BOLD = Path(r"C:\Windows\Fonts\arialbd.ttf")

CHARTS = {
    "job_titles": {
        "path": "step6_2/top_15_job_titles.png",
    },
    "technical_skills": {
        "path": "step6_2/top_20_technical_skills.png",
    },
    "salary_by_role": {
        "path": "step6_3/median_salary_by_role.png",
    },
    "cities": {
        "path": "step6_4/top_10_physical_cities.png",
    },
    "work_mode": {
        "path": "step6_4/overall_work_mode_distribution.png",
    },
    "companies": {
        "path": "step6_5/top_10_companies_by_listings.png",
    },
}

WORKFLOW = [
    "Dataset verification",
    "Project environment setup",
    "Excel loading into PySpark",
    "Data cleaning and preprocessing",
    "Cleaned dataset validation",
    "Exploratory data analysis",
    "Job role and skills analysis",
    "Salary correction and analysis",
    "Location and work-mode analysis",
    "Company analysis",
    "Final findings and insights",
]


def _px(mm: float) -> int:
    return round(mm * PX_PER_MM)


def _font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    path = FONT_BOLD if bold else FONT_REGULAR
    if path.is_file():
        return ImageFont.truetype(str(path), size=size)
    return ImageFont.truetype("arialbd.ttf" if bold else "arial.ttf", size=size)


def _wrap(
    draw: ImageDraw.ImageDraw,
    text: str,
    font: ImageFont.FreeTypeFont | ImageFont.ImageFont,
    max_width: int,
) -> list[str]:
    lines: list[str] = []
    for paragraph in text.splitlines() or [""]:
        words = paragraph.split()
        if not words:
            lines.append("")
            continue
        line = words[0]
        for word in words[1:]:
            candidate = f"{line} {word}"
            if draw.textbbox((0, 0), candidate, font=font)[2] <= max_width:
                line = candidate
            else:
                lines.append(line)
                line = word
        lines.append(line)
    return lines


def _paragraph(
    draw: ImageDraw.ImageDraw,
    text: str,
    x: int,
    y: int,
    max_width: int,
    font: ImageFont.FreeTypeFont | ImageFont.ImageFont,
    fill: str,
    line_gap: int = 8,
) -> int:
    lines = _wrap(draw, text, font, max_width)
    line_height = font.size + line_gap
    for line in lines:
        draw.text((x, y), line, font=font, fill=fill, anchor="lt")
        y += line_height
    return y


def _section_header(
    draw: ImageDraw.ImageDraw,
    x: int,
    y: int,
    width: int,
    number: str,
    title: str,
) -> int:
    height = _px(5.2)
    draw.rounded_rectangle(
        (x, y, x + width, y + height),
        radius=_px(1.0),
        fill=COLORS["green"],
    )
    draw.text(
        (x + _px(2.2), y + _px(0.65)),
        number,
        font=_font(_px(2.35), bold=True),
        fill="#D9E8D6",
        anchor="lt",
    )
    draw.text(
        (x + _px(9.0), y + _px(0.55)),
        title.upper(),
        font=_font(_px(2.65), bold=True),
        fill=COLORS["white"],
        anchor="lt",
    )
    return y + height + _px(1.3)


def _section_border(
    draw: ImageDraw.ImageDraw,
    x: int,
    y: int,
    width: int,
    bottom: int,
) -> None:
    draw.rounded_rectangle(
        (x, y, x + width, bottom),
        radius=_px(1.0),
        outline=COLORS["border"],
        width=max(2, _px(0.18)),
    )


def _bullet(
    draw: ImageDraw.ImageDraw,
    text: str,
    x: int,
    y: int,
    max_width: int,
    font: ImageFont.FreeTypeFont | ImageFont.ImageFont,
    fill: str = COLORS["ink"],
    line_gap: int = 5,
) -> int:
    dot = _px(0.85)
    draw.ellipse(
        (x, y + _px(0.75), x + dot, y + _px(0.75) + dot),
        fill=COLORS["green_mid"],
    )
    return _paragraph(
        draw,
        text,
        x + _px(2.0),
        y,
        max_width - _px(2.0),
        font,
        fill,
        line_gap,
    )


def _workflow(
    draw: ImageDraw.ImageDraw,
    x: int,
    y: int,
    width: int,
) -> int:
    circle_size = _px(4.0)
    step_spacing = _px(8.6)
    number_font = _font(_px(1.9), bold=True)
    text_font = _font(_px(2.35))
    line_height = _px(3.0)
    center_x = x + circle_size // 2
    for index, label in enumerate(WORKFLOW):
        cell_y = y + index * step_spacing
        number = f"{index + 1:02d}"
        draw.ellipse(
            (x, cell_y, x + circle_size, cell_y + circle_size),
            fill=COLORS["sage"],
            outline=COLORS["border"],
            width=2,
        )
        draw.text(
            (x + _px(0.35), cell_y + _px(0.75)),
            number,
            font=number_font,
            fill=COLORS["green"],
            anchor="lt",
        )
        if index < len(WORKFLOW) - 1:
            line_top = cell_y + circle_size
            line_bottom = cell_y + step_spacing - _px(0.9)
            draw.line(
                (center_x, line_top, center_x, line_bottom),
                fill=COLORS["green_mid"],
                width=max(2, _px(0.18)),
            )
            arrow_half = _px(0.6)
            draw.polygon(
                [
                    (center_x - arrow_half, line_bottom - _px(0.65)),
                    (center_x + arrow_half, line_bottom - _px(0.65)),
                    (center_x, line_bottom),
                ],
                fill=COLORS["green_mid"],
            )
        text_x = x + _px(5.3)
        lines = _wrap(draw, label, text_font, width - _px(5.8))
        for line_num, line in enumerate(lines):
            draw.text(
                (text_x, cell_y + _px(0.25) + line_num * line_height),
                line,
                font=text_font,
                fill=COLORS["ink"],
                anchor="lt",
            )
    return y + (len(WORKFLOW) - 1) * step_spacing + circle_size + _px(1.0)


def _draw_chart(
    canvas: Image.Image,
    chart_key: str,
    x: int,
    y: int,
    max_width: int,
) -> int:
    chart_path = VISUALIZATIONS / CHARTS[chart_key]["path"]
    with Image.open(chart_path) as source:
        image = source.convert("RGB")
    scale = min(max_width / image.width, 1.0)
    display_size = (round(image.width * scale), round(image.height * scale))
    if display_size != image.size:
        image = image.resize(display_size, Image.Resampling.LANCZOS)
    chart_x = x + (max_width - image.width) // 2
    canvas.paste(image, (chart_x, y))
    return y + image.height + _px(0.3)


def _metric_card(
    draw: ImageDraw.ImageDraw,
    x: int,
    y: int,
    width: int,
    label: str,
    value: str,
) -> None:
    height = _px(12.5)
    draw.rounded_rectangle(
        (x, y, x + width, y + height),
        radius=_px(0.9),
        fill=COLORS["sage"],
        outline=COLORS["border"],
        width=2,
    )
    _paragraph(
        draw,
        label.upper(),
        x + _px(1.4),
        y + _px(1.0),
        width - _px(2.8),
        _font(_px(1.7), bold=True),
        COLORS["muted"],
        line_gap=2,
    )
    draw.text(
        (x + _px(1.4), y + _px(5.3)),
        value,
        font=_font(_px(3.55), bold=True),
        fill=COLORS["green_dark"],
        anchor="lt",
    )


def render_poster() -> Image.Image:
    missing = [
        chart["path"]
        for chart in CHARTS.values()
        if not (VISUALIZATIONS / chart["path"]).is_file()
    ]
    if missing:
        raise FileNotFoundError(
            "Required poster chart image(s) are missing: " + ", ".join(missing)
        )

    canvas = Image.new(
        "RGB",
        (PAGE_WIDTH_PX, PAGE_HEIGHT_PX),
        COLORS["background"],
    )
    draw = ImageDraw.Draw(canvas)
    margin = _px(5.5)
    gap = _px(3.4)
    column_width = (PAGE_WIDTH_PX - 2 * margin - 2 * gap) // 3
    column_x = [
        margin,
        margin + column_width + gap,
        margin + 2 * (column_width + gap),
    ]

    header_top = _px(4.2)
    header_bottom = _px(31.3)
    draw.rounded_rectangle(
        (margin, header_top, PAGE_WIDTH_PX - margin, header_bottom),
        radius=_px(1.5),
        fill=COLORS["paper"],
        outline=COLORS["border"],
        width=2,
    )
    draw.rectangle(
        (margin, header_top, PAGE_WIDTH_PX - margin, header_top + _px(1.7)),
        fill=COLORS["green"],
    )
    draw.text(
        (margin + _px(2.8), header_top + _px(2.6)),
        "BIG DATA ANALYTICS  |  ACADEMIC PROJECT",
        font=_font(_px(2.15), bold=True),
        fill=COLORS["green_mid"],
        anchor="lt",
    )
    title = "Indian IT Job Market Analysis and Skill Demand Insights Using PySpark"
    title_font_size = _px(7.5)
    title_font = _font(title_font_size, bold=True)
    max_title_width = PAGE_WIDTH_PX - 2 * margin - _px(5.6)
    while (
        draw.textbbox((0, 0), title, font=title_font)[2] > max_title_width
        and title_font_size > _px(5.4)
    ):
        title_font_size -= 2
        title_font = _font(title_font_size, bold=True)
    draw.text(
        (margin + _px(2.8), header_top + _px(6.4)),
        title,
        font=title_font,
        fill=COLORS["green_dark"],
        anchor="lt",
    )
    draw.text(
        (margin + _px(2.8), header_top + _px(15.1)),
        "Big Data Analytics – Academic Project",
        font=_font(_px(3.0)),
        fill=COLORS["muted"],
        anchor="lt",
    )
    draw.text(
        (margin + _px(2.8), header_top + _px(21.3)),
        "Student: [Your Name]    |    College: [College Name]    |    "
        "Department: [Department]    |    Academic year: [Academic Year]",
        font=_font(_px(2.15)),
        fill=COLORS["ink"],
        anchor="lt",
    )
    draw.rectangle(
        (margin, header_bottom - _px(0.45), PAGE_WIDTH_PX - margin, header_bottom),
        fill=COLORS["green"],
    )

    body_top = _px(34.0)
    body_bottom = _px(252.8)
    footer_top = _px(254.0)
    footer_bottom = PAGE_HEIGHT_PX - margin
    font_body = _font(_px(2.42))
    font_small = _font(_px(2.15))
    font_tiny = _font(_px(1.98))
    inner_x_pad = _px(2.1)
    inner_width = column_width - 2 * inner_x_pad
    image_width_mid = min(column_width - _px(5.0), _px(121.0))
    image_width_salary = min(column_width - _px(7.0), _px(121.0))
    image_width_right = min(column_width - _px(9.0), _px(119.5))
    column_ends: list[int] = []
    section_frames: list[tuple[int, int, int, int]] = []

    for x in column_x:
        draw.rounded_rectangle(
            (x, body_top, x + column_width, body_bottom),
            radius=_px(1.1),
            fill=COLORS["paper"],
            outline=COLORS["border"],
            width=2,
        )

    # Left column: project context, methods, validation, and the complete workflow.
    x = column_x[0] + inner_x_pad
    y = body_top + _px(1.2)
    frame_top = y
    y = _section_header(draw, x, y, inner_width, "01", "Abstract")
    y = _paragraph(
        draw,
        "This project uses local PySpark to describe 23,201 Indian IT job "
        "listings across 32 original fields. It examines roles, skill mentions, "
        "corrected advertised salaries, locations, work modes, and companies. "
        "Data Scientist is the largest broad role category, Python is the "
        "most frequent identified skill, and on-site listings dominate. "
        "Results describe this dataset snapshot only.",
        x + _px(1.4),
        y,
        inner_width - _px(2.8),
        font_body,
        COLORS["ink"],
        line_gap=_px(0.55),
    )
    section_frames.append((x, frame_top, inner_width, y + _px(0.7)))
    y += _px(1.4)

    frame_top = y
    y = _section_header(draw, x, y, inner_width, "02", "Introduction")
    y = _paragraph(
        draw,
        "Job listings can show which roles and skills are visible in a "
        "collected sample, alongside advertised pay, location, and work "
        "arrangements. Summarizing these fields helps students and job seekers "
        "compare opportunities and identify topics for further research.",
        x + _px(1.4),
        y,
        inner_width - _px(2.8),
        font_body,
        COLORS["ink"],
        line_gap=_px(0.55),
    )
    section_frames.append((x, frame_top, inner_width, y + _px(0.7)))
    y += _px(1.4)

    frame_top = y
    y = _section_header(draw, x, y, inner_width, "03", "Materials and methods")
    method_text = (
        "Dataset: indian_tech_jobs_2026.xlsx; main worksheet "
        "indian_tech_jobs_2026; 23,201 rows, 32 original columns, 8 sheets. "
        "Its embedded scrape timestamp is 10 June 2025; the filename does not "
        "prove collection in 2026."
    )
    y = _paragraph(
        draw,
        method_text,
        x + _px(1.4),
        y,
        inner_width - _px(2.8),
        font_body,
        COLORS["ink"],
        line_gap=_px(0.45),
    )
    y += _px(0.65)
    y = _paragraph(
        draw,
        "Tools: Python 3.14, PySpark 4.3.0, Java OpenJDK 21, Pandas, "
        "OpenPyXL, Matplotlib, and Seaborn. Spark ran locally on Windows.",
        x + _px(1.4),
        y,
        inner_width - _px(2.8),
        font_body,
        COLORS["ink"],
        line_gap=_px(0.45),
    )
    y += _px(0.65)
    y = _paragraph(
        draw,
        "Pandas/OpenPyXL read the workbook; PySpark performed validation, "
        "cleaning checks, grouping, counting, filtering, and salary summaries. "
        "Text whitespace was standardized; no rows were removed.",
        x + _px(1.4),
        y,
        inner_width - _px(2.8),
        font_body,
        COLORS["ink"],
        line_gap=_px(0.45),
    )
    y += _px(0.65)
    y = _paragraph(
        draw,
        "Listings were grouped by role, skill, city, work mode, and company; "
        "salary comparisons use valid corrected midpoints and group medians. "
        "These are descriptive summaries, not causal estimates.",
        x + _px(1.4),
        y,
        inner_width - _px(2.8),
        font_small,
        COLORS["muted"],
        line_gap=_px(0.45),
    )
    y += _px(1.0)
    draw.text(
        (x + _px(1.4), y),
        "PROJECT WORKFLOW",
        font=_font(_px(2.2), bold=True),
        fill=COLORS["green"],
        anchor="lt",
    )
    y += _px(3.4)
    y = _workflow(draw, x + _px(1.4), y, inner_width - _px(2.8))
    y += _px(0.8)
    draw.text(
        (x + _px(1.4), y),
        "VALIDATION NOTES",
        font=_font(_px(2.2), bold=True),
        fill=COLORS["green"],
        anchor="lt",
    )
    y += _px(3.2)
    y = _paragraph(
        draw,
        "All 23,201 rows and 32 columns were retained; no exact duplicate "
        "rows were found. There are 53 missing job URLs. The source also has "
        "90 reversed numeric experience ranges and 1,161 raw/numeric "
        "experience conflicts. Only 82 posted-date values parse as dates, "
        "and all are later than the embedded scrape timestamp.",
        x + _px(1.4),
        y,
        inner_width - _px(2.8),
        font_small,
        COLORS["muted"],
        line_gap=_px(0.5),
    )
    y += _px(0.75)
    draw.text(
        (x + _px(1.4), y),
        "SALARY CORRECTION CHECK",
        font=_font(_px(2.2), bold=True),
        fill=COLORS["green"],
        anchor="lt",
    )
    y += _px(3.2)
    y = _paragraph(
        draw,
        "The separate corrected analysis annualized 40 monthly records and "
        "fixed 36 mixed rupee/lakh ranges. It excluded 306 Unpaid listings, "
        "corrected 78 unit/endpoint conversions, recalculated 92 midpoint "
        "values, and left 0 disclosed records unresolved.",
        x + _px(1.4),
        y,
        inner_width - _px(2.8),
        font_small,
        COLORS["muted"],
        line_gap=_px(0.5),
    )
    section_frames.append((x, frame_top, inner_width, y + _px(1.0)))
    column_ends.append(y)

    # Middle column: role/skills results followed by salary results and chart.
    x = column_x[1] + inner_x_pad
    y = body_top + _px(1.2)
    frame_top = y
    y = _section_header(draw, x, y, inner_width, "04", "Job role and skill analysis")
    y = _paragraph(
        draw,
        "Data Scientist: 6,455 listings (27.82%). Data Engineer is the most "
        "frequent specific title (847).",
        x + _px(1.2),
        y,
        inner_width - _px(2.4),
        font_small,
        COLORS["ink"],
        line_gap=_px(0.45),
    )
    y += _px(0.25)
    y = _draw_chart(canvas, "job_titles", x + _px(0.5), y, image_width_mid)
    y = _paragraph(
        draw,
        "Python: 4,264 (18.38%)  ·  Data Analysis: 3,776 (16.28%)  ·  "
        "Machine Learning: 3,520 (15.17%)  ·  BI domain: 11,124 (47.95%).",
        x + _px(1.2),
        y,
        inner_width - _px(2.4),
        font_small,
        COLORS["ink"],
        line_gap=_px(0.45),
    )
    y += _px(0.4)
    y = _draw_chart(canvas, "technical_skills", x + _px(0.5), y, image_width_mid)
    section_frames.append((x, frame_top, inner_width, y + _px(0.7)))
    y += _px(1.3)

    frame_top = y
    y = _section_header(draw, x, y, inner_width, "05", "Salary analysis")
    card_gap = _px(1.2)
    card_width = (inner_width - 2 * card_gap) // 3
    metric_y = y
    _metric_card(draw, x, metric_y, card_width, "Valid corrected\nmidpoints", "2,459")
    _metric_card(
        draw,
        x + card_width + card_gap,
        metric_y,
        card_width,
        "Mean salary",
        "15.57 LPA",
    )
    _metric_card(
        draw,
        x + 2 * (card_width + card_gap),
        metric_y,
        card_width,
        "Median salary",
        "14.00 LPA",
    )
    y += _px(14.0)
    y = _paragraph(
        draw,
        "Data Scientist has the highest median disclosed salary: 18.75 LPA. "
        "Salary formats were corrected in separate analytical fields; "
        "original dataset fields were preserved. Salary is disclosed in "
        "11.93% of listings.",
        x + _px(1.2),
        y,
        inner_width - _px(2.4),
        font_small,
        COLORS["ink"],
        line_gap=_px(0.45),
    )
    y += _px(0.25)
    y = _draw_chart(
        canvas,
        "salary_by_role",
        x + _px(1.0),
        y,
        image_width_salary,
    )
    section_frames.append((x, frame_top, inner_width, y + _px(0.7)))
    column_ends.append(y)

    # Right column: city/work-mode and company results.
    x = column_x[2] + inner_x_pad
    y = body_top + _px(1.2)
    frame_top = y
    y = _section_header(draw, x, y, inner_width, "06", "Location and work mode")
    y = _paragraph(
        draw,
        "Top cities: Mumbai 3,271  ·  Bangalore 2,825  ·  Chennai 2,661.",
        x + _px(1.2),
        y,
        inner_width - _px(2.4),
        font_small,
        COLORS["ink"],
        line_gap=_px(0.4),
    )
    y += _px(0.25)
    y = _draw_chart(
        canvas,
        "cities",
        x + _px(1.0),
        y,
        image_width_right,
    )
    y = _draw_chart(
        canvas,
        "work_mode",
        x + _px(1.0),
        y,
        image_width_right,
    )
    y = _paragraph(
        draw,
        "On-site 80.47%  ·  Hybrid 10.12%  ·  Remote 9.22%.",
        x + _px(1.2),
        y,
        inner_width - _px(2.4),
        font_small,
        COLORS["ink"],
        line_gap=_px(0.4),
    )
    section_frames.append((x, frame_top, inner_width, y + _px(0.7)))
    y += _px(1.3)

    frame_top = y
    y = _section_header(draw, x, y, inner_width, "07", "Company analysis")
    y = _paragraph(
        draw,
        "6,993 distinct companies. TCS: 653 listings  ·  Accenture: 438  ·  "
        "EY: 340.",
        x + _px(1.2),
        y,
        inner_width - _px(2.4),
        font_small,
        COLORS["ink"],
        line_gap=_px(0.4),
    )
    y += _px(0.25)
    y = _draw_chart(
        canvas,
        "companies",
        x + _px(1.0),
        y,
        image_width_right,
    )
    section_frames.append((x, frame_top, inner_width, y + _px(0.7)))
    column_ends.append(y)

    if any(end > body_bottom - _px(1.0) for end in column_ends):
        raise ValueError(
            "Poster column content exceeds its A3 layout. "
            f"Column ends (px): {column_ends}; available bottom: {body_bottom}."
        )

    # Bottom row: the three required full-width poster sections.
    bottom_gap = _px(3.4)
    bottom_width = (PAGE_WIDTH_PX - 2 * margin - 2 * bottom_gap) // 3
    bottom_x = [
        margin,
        margin + bottom_width + bottom_gap,
        margin + 2 * (bottom_width + bottom_gap),
    ]
    bottom_inner = bottom_width - 2 * inner_x_pad
    footer_sections = [
        (
            "08",
            "Discussion",
            [
                "Data Scientist is the largest broad job category.",
                "Python is the most frequently identified technical skill.",
                "On-site jobs dominate this sample.",
                "Salary is disclosed in only 11.93% of listings.",
            ],
        ),
        (
            "09",
            "Conclusion and limitations",
            [
                "PySpark was used locally to validate, group, and summarize the listings.",
                "One scraped snapshot; this is not a time-series study.",
                "Salary disclosure is limited; some experience values conflict.",
                "Results describe this dataset, not the entire Indian IT job market.",
            ],
        ),
        (
            "10",
            "References",
            [
                "Dataset: indian_tech_jobs_2026.xlsx; worksheet: indian_tech_jobs_2026.",
                "The data_source field names naukri.com.",
                "Original publisher, publication year, and authoritative source URL were not verified.",
                "2026 in the filename is not evidence of the collection year.",
            ],
        ),
    ]
    footer_frames: list[tuple[int, int, int, int]] = []
    for x, (number, title, bullets) in zip(bottom_x, footer_sections):
        section_top = footer_top
        content_y = _section_header(
            draw,
            x + inner_x_pad,
            footer_top + _px(0.8),
            bottom_inner,
            number,
            title,
        )
        for text in bullets:
            content_y = _bullet(
                draw,
                text,
                x + inner_x_pad + _px(1.4),
                content_y,
                bottom_inner - _px(2.8),
                font_tiny,
                line_gap=_px(0.35),
            )
            content_y += _px(0.3)
        if content_y > footer_bottom:
            raise ValueError(
                f"Bottom section '{title}' exceeds the A3 page bounds."
            )
        footer_frames.append(
            (x + inner_x_pad, section_top, bottom_inner, content_y + _px(0.6))
        )

    for x, top, width, bottom in section_frames + footer_frames:
        _section_border(draw, x, top, width, bottom)
    for x in column_x:
        draw.rounded_rectangle(
            (x, body_top, x + column_width, body_bottom),
            radius=_px(1.1),
            outline=COLORS["border"],
            width=2,
        )
    return canvas


def _encode_poster_jpeg(poster: Image.Image) -> bytes:
    jpeg_buffer = BytesIO()
    poster.convert("RGB").save(
        jpeg_buffer,
        format="JPEG",
        quality=96,
        subsampling=0,
        optimize=True,
        dpi=(DPI, DPI),
    )
    return jpeg_buffer.getvalue()


def build_a3_pdf(poster: Image.Image, image_data: bytes | None = None) -> bytes:
    if image_data is None:
        image_data = _encode_poster_jpeg(poster)
    content = (
        f"q {PAGE_WIDTH_PT:.6f} 0 0 {PAGE_HEIGHT_PT:.6f} 0 0 cm "
        "/Poster Do Q"
    ).encode("ascii")
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        (
            f"<< /Type /Page /Parent 2 0 R /MediaBox "
            f"[0 0 {PAGE_WIDTH_PT:.6f} {PAGE_HEIGHT_PT:.6f}] "
            "/Resources << /XObject << /Poster 4 0 R >> >> "
            "/Contents 5 0 R >>"
        ).encode("ascii"),
        (
            f"<< /Type /XObject /Subtype /Image /Width {poster.width} "
            f"/Height {poster.height} /ColorSpace /DeviceRGB "
            f"/BitsPerComponent 8 /Filter /DCTDecode "
            f"/Length {len(image_data)} >>\nstream\n"
        ).encode("ascii")
        + image_data
        + b"\nendstream",
        (
            f"<< /Length {len(content)} >>\nstream\n".encode("ascii")
            + content
            + b"\nendstream"
        ),
    ]

    pdf = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets = [0]
    for index, obj in enumerate(objects, start=1):
        offsets.append(len(pdf))
        pdf.extend(f"{index} 0 obj\n".encode("ascii"))
        pdf.extend(obj)
        pdf.extend(b"\nendobj\n")
    xref_offset = len(pdf)
    pdf.extend(f"xref\n0 {len(objects) + 1}\n".encode("ascii"))
    pdf.extend(b"0000000000 65535 f \n")
    for offset in offsets[1:]:
        pdf.extend(f"{offset:010d} 00000 n \n".encode("ascii"))
    pdf.extend(
        (
            f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\n"
            f"startxref\n{xref_offset}\n%%EOF\n"
        ).encode("ascii")
    )
    result = bytes(pdf)
    validate_a3_pdf(result)
    return result


def validate_a3_pdf(pdf_data: bytes) -> None:
    page_count = len(re.findall(rb"/Type\s*/Page\b", pdf_data))
    if page_count != 1:
        raise ValueError(f"Expected a single-page PDF, found {page_count} pages.")

    media_box = re.search(
        rb"/MediaBox\s*\[\s*0\s+0\s+([0-9.]+)\s+([0-9.]+)\s*\]",
        pdf_data,
    )
    if media_box is None:
        raise ValueError("The PDF does not contain a valid page MediaBox.")
    width_pt, height_pt = (float(value) for value in media_box.groups())
    if (
        abs(width_pt - PAGE_WIDTH_PT) > 0.001
        or abs(height_pt - PAGE_HEIGHT_PT) > 0.001
    ):
        raise ValueError(
            f"PDF page is {width_pt:.3f} x {height_pt:.3f} pt, not A3 landscape."
        )
    if not pdf_data.startswith(b"%PDF-1.4") or not pdf_data.rstrip().endswith(b"%%EOF"):
        raise ValueError("The generated PDF is incomplete or malformed.")


def main() -> None:
    st.set_page_config(
        page_title="A3 Academic Poster | Indian IT Job Market",
        page_icon="📊",
        layout="wide",
        initial_sidebar_state="collapsed",
    )
    st.markdown(
        """
        <style>
        [data-testid="stHeader"], [data-testid="stSidebar"],
        [data-testid="stToolbar"], footer { display: none; }
        .block-container { max-width: 1900px; padding: 1rem 1.25rem 1.5rem; }
        [data-testid="stDownloadButton"] button {
            background: #174b37; color: white; border: 0;
            border-radius: 5px; font-weight: 650;
        }
        [data-testid="stDownloadButton"] button:hover {
            background: #286347; color: white;
        }
        .poster-preview { width: 100%; display: block; }
        .poster-preview img {
            display: block; width: 100%; max-width: 100%;
            height: auto; margin: 0 auto;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )

    try:
        poster = render_poster()
        jpeg_data = _encode_poster_jpeg(poster)
        pdf_data = build_a3_pdf(poster, jpeg_data)
    except (FileNotFoundError, OSError, ValueError) as error:
        st.error(f"Could not prepare the A3 poster: {error}")
        return

    st.download_button(
        "Export one-page A3 landscape PDF",
        data=pdf_data,
        file_name="indian_it_job_market_academic_poster_a3.pdf",
        mime="application/pdf",
        help="Exports the exact poster preview as a 300 DPI, single-page A3 landscape PDF.",
    )
    st.caption(
        "A3 landscape · 420 × 297 mm · 300 DPI · "
        "The preview below and exported PDF use the same poster image."
    )
    preview_data = base64.b64encode(jpeg_data).decode("ascii")
    st.markdown(
        '<div class="poster-preview">'
        f'<img src="data:image/jpeg;base64,{preview_data}" '
        'alt="Complete A3 landscape academic research poster" />'
        "</div>",
        unsafe_allow_html=True,
    )


if __name__ == "__main__":
    main()
