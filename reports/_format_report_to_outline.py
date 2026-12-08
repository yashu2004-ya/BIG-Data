from __future__ import annotations

import re
from pathlib import Path

from docx import Document
from docx.enum.table import WD_CELL_VERTICAL_ALIGNMENT, WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_BREAK
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor
from docx.text.paragraph import Paragraph


ROOT = Path(r"D:\big data")
SOURCE = ROOT / "reports" / "Indian_IT_Job_Market_Analysis_Project_Report.docx"
OUTPUT = ROOT / "reports" / "Indian_IT_Job_Market_Analysis_Project_Report_University_Format.docx"
TITLE = "INDIAN IT JOB MARKET ANALYSIS AND SKILL DEMAND INSIGHTS USING APACHE PYSPARK"
ABSTRACT_HEADING = "ABSTRACT"


def set_run(run, size=12, bold=False, italic=False, underline=False):
    run.font.name = "Times New Roman"
    run.font.size = Pt(size)
    run.font.bold = bold
    run.font.italic = italic
    run.font.underline = underline
    run.font.color.rgb = RGBColor(0, 0, 0)
    rpr = run._element.get_or_add_rPr()
    rfonts = rpr.rFonts
    if rfonts is None:
        rfonts = OxmlElement("w:rFonts")
        rpr.insert(0, rfonts)
    for key in ("ascii", "hAnsi", "eastAsia", "cs"):
        rfonts.set(qn(f"w:{key}"), "Times New Roman")


def format_paragraph(
    paragraph,
    alignment=WD_ALIGN_PARAGRAPH.JUSTIFY,
    line_spacing=1.5,
    before=0,
    after=6,
):
    paragraph.alignment = alignment
    paragraph.paragraph_format.line_spacing = line_spacing
    paragraph.paragraph_format.space_before = Pt(before)
    paragraph.paragraph_format.space_after = Pt(after)
    paragraph.paragraph_format.widow_control = True


def insert_paragraph_before(doc, anchor, text="", style=None):
    paragraph = doc.add_paragraph(style=style)
    anchor.addprevious(paragraph._p)
    paragraph.text = text
    return paragraph


def add_cover_paragraph(doc, anchor, text, size=12, bold=False, italic=False,
                        underline=False, before=0, after=5):
    paragraph = insert_paragraph_before(doc, anchor, text)
    format_paragraph(paragraph, WD_ALIGN_PARAGRAPH.CENTER, 1.15, before, after)
    for run in paragraph.runs:
        set_run(run, size, bold, italic, underline)
    return paragraph


def add_page_break(doc, anchor):
    paragraph = insert_paragraph_before(doc, anchor)
    paragraph.add_run().add_break(WD_BREAK.PAGE)
    paragraph.paragraph_format.space_after = Pt(0)
    paragraph.paragraph_format.line_spacing = 1
    return paragraph


def insert_table_before(doc, anchor, rows, columns):
    table = doc.add_table(rows=rows, cols=columns)
    table._tbl.getparent().remove(table._tbl)
    anchor.addprevious(table._tbl)
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.autofit = False
    return table


def set_cell_text(cell, text, size=12, bold=False, alignment=WD_ALIGN_PARAGRAPH.LEFT):
    cell.text = ""
    paragraph = cell.paragraphs[0]
    format_paragraph(paragraph, alignment, 1.0, 0, 0)
    run = paragraph.add_run(text)
    set_run(run, size=size, bold=bold)
    cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER


def set_page_border(section):
    sect_pr = section._sectPr
    old = sect_pr.find(qn("w:pgBorders"))
    if old is not None:
        sect_pr.remove(old)
    borders = OxmlElement("w:pgBorders")
    borders.set(qn("w:offsetFrom"), "page")
    borders.set(qn("w:display"), "allPages")
    for edge in ("top", "left", "bottom", "right"):
        border = OxmlElement(f"w:{edge}")
        border.set(qn("w:val"), "single")
        border.set(qn("w:sz"), "4")
        border.set(qn("w:space"), "18")
        border.set(qn("w:color"), "000000")
        borders.append(border)
    page_margin = sect_pr.find(qn("w:pgMar"))
    if page_margin is not None:
        page_margin.addnext(borders)
    else:
        sect_pr.append(borders)


if not SOURCE.is_file():
    raise FileNotFoundError(f"Existing report content not found: {SOURCE}")

doc = Document(SOURCE)

abstract = ""
keywords = "Keywords: PySpark; job listings; skills demand; salary analysis; data quality; Indian IT"
paragraphs = doc.paragraphs
for index, paragraph in enumerate(paragraphs):
    if paragraph.text.strip().upper() == ABSTRACT_HEADING:
        for later in paragraphs[index + 1:]:
            text = later.text.strip()
            if not text:
                continue
            if text.lower().startswith("keywords:"):
                keywords = text
                break
            abstract = text
            break
        break
if not abstract:
    raise ValueError("Could not locate the verified abstract in the existing report.")

body = doc._element.body
first_chapter = None
for child in body.iterchildren():
    if child.tag != qn("w:p"):
        continue
    paragraph = Paragraph(child, doc)
    if paragraph.style.name == "Heading 1" and paragraph.text.strip().startswith("CHAPTER 1"):
        first_chapter = child
        break
if first_chapter is None:
    raise ValueError("Could not find the start of Chapter 1 in the existing report.")

for child in list(body.iterchildren()):
    if child is first_chapter:
        break
    if child.tag != qn("w:sectPr"):
        body.remove(child)

section = doc.sections[0]
section.page_width = Inches(8.27)
section.page_height = Inches(11.69)
section.top_margin = Inches(0.78)
section.bottom_margin = Inches(0.72)
section.left_margin = Inches(0.9)
section.right_margin = Inches(0.9)
set_page_border(section)

normal_style = doc.styles["Normal"]
normal_style.font.name = "Times New Roman"
normal_style.font.size = Pt(12)
normal_style.font.color.rgb = RGBColor(0, 0, 0)
normal_style.paragraph_format.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
normal_style.paragraph_format.line_spacing = 1.5
normal_style.paragraph_format.space_after = Pt(6)

for style_name, size in (("Heading 1", 16), ("Heading 2", 14), ("Heading 3", 12)):
    style = doc.styles[style_name]
    style.font.name = "Times New Roman"
    style.font.size = Pt(size)
    style.font.bold = True
    style.font.color.rgb = RGBColor(0, 0, 0)
    style.paragraph_format.keep_with_next = True
    style.paragraph_format.line_spacing = 1.15
    style.paragraph_format.space_before = Pt(8 if style_name != "Heading 1" else 0)
    style.paragraph_format.space_after = Pt(5)

cover = [
    ("CHANAKYA UNIVERSITY", 18, True, False, 4, 4),
    ("Devanahalli, Bangalore-562129", 12, True, False, 0, 16),
    ("SCHOOL OF MATHEMATICS AND NATURAL SCIENCES", 16, True, False, 0, 22),
    ("A PROJECT REPORT", 16, True, False, 8, 3),
    ("ON", 14, True, False, 0, 4),
    (f"“{TITLE}”", 18, True, False, 0, 16),
    ("Submitted", 14, True, True, 4, 0),
    ("By", 14, True, True, 0, 4),
    ("[STUDENT NAME]", 14, True, False, 0, 2),
    ("[REGISTER NUMBER]", 14, True, False, 0, 12),
    ("Under the guidance of", 14, True, False, 0, 3),
    ("Dr. Bhanu K.N.", 12, True, False, 0, 1),
    ("School of Mathematics and Natural Sciences", 12, True, False, 0, 12),
    ("Towards", 14, True, False, 2, 8),
    ("M.Sc., Data Science/MCA – 3rd Semester", 14, True, False, 0, 7),
    ("Big Data Systems (DAT507)", 14, True, False, 0, 7),
    ("For the academic year 2026-2027", 12, False, False, 0, 0),
]
for text, size, bold, italic, before, after in cover:
    add_cover_paragraph(doc, first_chapter, text, size, bold, italic,
                        underline=text == "Towards", before=before, after=after)
add_page_break(doc, first_chapter)

heading = insert_paragraph_before(doc, first_chapter, "DECLARATION")
format_paragraph(heading, WD_ALIGN_PARAGRAPH.CENTER, 1.15, 0, 22)
for run in heading.runs:
    set_run(run, 16, bold=True)

declaration = (
    "I, [Student Name], hereby declare that this project work entitled "
    "“Indian IT Job Market Analysis and Skill Demand Insights Using Apache PySpark” "
    "is submitted in partial fulfilment for the award of the degree of "
    "M.Sc. Data Science/MCA of Chanakya University. I further declare that I have "
    "not submitted this project report either in part or in full to any other "
    "university for the award of any degree."
)
paragraph = insert_paragraph_before(doc, first_chapter, declaration)
format_paragraph(paragraph, WD_ALIGN_PARAGRAPH.JUSTIFY, 1.5, 0, 20)
for run in paragraph.runs:
    set_run(run, 12)

declaration_table = insert_table_before(doc, first_chapter, 2, 2)
declaration_table.autofit = False
for row in declaration_table.rows:
    row.cells[0].width = Inches(3.2)
    row.cells[1].width = Inches(3.2)
set_cell_text(declaration_table.cell(0, 0), "Date: ____________________", 12)
set_cell_text(declaration_table.cell(0, 1), "Student Name: [Student Name]", 12)
set_cell_text(declaration_table.cell(1, 0), "Place: Devanahalli", 12)
set_cell_text(declaration_table.cell(1, 1), "Reg. No.: [REGISTER NUMBER]", 12)
for row in declaration_table.rows:
    for cell in row.cells:
        for paragraph in cell.paragraphs:
            for run in paragraph.runs:
                run.font.color.rgb = RGBColor(0, 0, 0)
add_page_break(doc, first_chapter)

heading = insert_paragraph_before(doc, first_chapter, "ABSTRACT")
format_paragraph(heading, WD_ALIGN_PARAGRAPH.CENTER, 1.15, 0, 14)
for run in heading.runs:
    set_run(run, 16, bold=True)
paragraph = insert_paragraph_before(doc, first_chapter, abstract)
format_paragraph(paragraph, WD_ALIGN_PARAGRAPH.JUSTIFY, 1.5, 0, 8)
for run in paragraph.runs:
    set_run(run, 12)
paragraph = insert_paragraph_before(doc, first_chapter, keywords)
format_paragraph(paragraph, WD_ALIGN_PARAGRAPH.JUSTIFY, 1.5, 0, 0)
for run in paragraph.runs:
    set_run(run, 12)
add_page_break(doc, first_chapter)

heading = insert_paragraph_before(doc, first_chapter, "TABLE OF CONTENT")
format_paragraph(heading, WD_ALIGN_PARAGRAPH.CENTER, 1.15, 4, 22)
for run in heading.runs:
    set_run(run, 16, bold=True)

contents = [
    ("CHAPTER", "PAGE NO:"),
    ("1.  INTRODUCTION", "5"),
    ("2.  PROBLEM STATEMENT", "7"),
    ("3.  METHODOLOGY", "8"),
    ("4.  INSIGHTS AND ANALYSIS", "12"),
    ("5.  CONCLUSION", "23"),
    ("REFERENCES AND PROJECT EVIDENCE", "25"),
]
contents_table = insert_table_before(doc, first_chapter, len(contents), 2)
contents_table.style = "Table Grid"
contents_table.autofit = False
contents_table.alignment = WD_TABLE_ALIGNMENT.CENTER
for row in contents_table.rows:
    row.cells[0].width = Inches(3.25)
    row.cells[1].width = Inches(3.25)
for row_index, values in enumerate(contents):
    for column, value in enumerate(values):
        set_cell_text(
            contents_table.cell(row_index, column),
            value,
            size=14 if row_index == 0 else 12,
            bold=row_index == 0,
            alignment=WD_ALIGN_PARAGRAPH.CENTER if row_index == 0 or column == 1
            else WD_ALIGN_PARAGRAPH.LEFT,
        )
add_page_break(doc, first_chapter)

chapter_title_pattern = re.compile(r"^CHAPTER\s+(\d+)\s*[-–]\s*(.+)$", re.IGNORECASE)
for paragraph in list(doc.paragraphs):
    text = paragraph.text.strip()
    match = chapter_title_pattern.match(text)
    if paragraph.style.name == "Heading 1" and match:
        number, chapter_name = match.groups()
        paragraph.text = f"CHAPTER-{number}"
        paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
        paragraph.paragraph_format.space_before = Pt(0)
        paragraph.paragraph_format.space_after = Pt(2)
        paragraph.paragraph_format.line_spacing = 1.15
        for run in paragraph.runs:
            set_run(run, 16, bold=True)
        title_paragraph = doc.add_paragraph(chapter_name.upper(), style="Heading 1")
        paragraph._p.addnext(title_paragraph._p)
        title_paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
        title_paragraph.paragraph_format.space_before = Pt(0)
        title_paragraph.paragraph_format.space_after = Pt(14)
        for run in title_paragraph.runs:
            set_run(run, 16, bold=True)
    elif paragraph.style.name == "Heading 2":
        paragraph.paragraph_format.keep_with_next = True
        paragraph.paragraph_format.space_before = Pt(8)
        paragraph.paragraph_format.space_after = Pt(4)
        paragraph.paragraph_format.line_spacing = 1.15
        for run in paragraph.runs:
            set_run(run, 14, bold=True)

for paragraph in doc.paragraphs:
    if paragraph.style.name == "Heading 2" and paragraph.text.strip().startswith(
        "5.7 References and Project Evidence"
    ):
        paragraph.text = "REFERENCES AND PROJECT EVIDENCE"
        paragraph.style = doc.styles["Heading 1"]
        paragraph.paragraph_format.page_break_before = True
        paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
        paragraph.paragraph_format.space_before = Pt(0)
        paragraph.paragraph_format.space_after = Pt(14)
        for run in paragraph.runs:
            set_run(run, 16, bold=True)
        break

for paragraph in doc.paragraphs:
    if paragraph.text.startswith("The university outline PDF was not available"):
        paragraph.text = (
            "This report follows the supplied Chanakya University ProjectReport_Outline (1).pdf "
            "for its cover, declaration, chapter sequence, typography, and figure-numbering "
            "requirements. Project references below are limited to verified files and results; "
            "unverified publication details have not been added."
        )
        for run in paragraph.runs:
            set_run(run, 12)
        break

for paragraph in doc.paragraphs:
    if paragraph.style.name == "List Bullet" and paragraph.text.startswith("Implementation:"):
        reference = doc.add_paragraph(style="List Bullet")
        paragraph._p.addnext(reference._p)
        reference.add_run(
            "University formatting reference: ProjectReport_Outline (1).pdf (provided reference)."
        )
        reference.paragraph_format.line_spacing = 1.5
        reference.paragraph_format.space_after = Pt(6)
        for run in reference.runs:
            set_run(run, 12)
        break

for paragraph in doc.paragraphs:
    if paragraph.style.name == "Normal":
        paragraph.paragraph_format.line_spacing = 1.5
        paragraph.paragraph_format.space_after = Pt(6)
        for run in paragraph.runs:
            set_run(run, 12, bold=run.bold, italic=run.italic, underline=run.underline)
    if paragraph._p.xpath(".//w:drawing"):
        paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
        paragraph.paragraph_format.space_before = Pt(2)
        paragraph.paragraph_format.space_after = Pt(2)
    if paragraph.style.name == "Caption":
        paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
        paragraph.paragraph_format.keep_with_next = True
        for run in paragraph.runs:
            set_run(run, 9, italic=True)

for table_index, table in enumerate(doc.tables):
    if table is contents_table or table is declaration_table:
        continue
    for row in table.rows:
        for cell in row.cells:
            for paragraph in cell.paragraphs:
                for run in paragraph.runs:
                    set_run(run, 9, bold=run.bold, italic=run.italic)

footer = section.footer.paragraphs[0]
footer.alignment = WD_ALIGN_PARAGRAPH.RIGHT
for run in footer.runs:
    set_run(run, 9)

doc.core_properties.title = TITLE
doc.core_properties.subject = "Big Data Systems (DAT507) academic project report"
doc.core_properties.author = "[Student Name]"
doc.save(OUTPUT)

print(f"Created: {OUTPUT}")
print(f"Paragraphs: {len(doc.paragraphs)}; tables: {len(doc.tables)}; images: {len(doc.inline_shapes)}")
