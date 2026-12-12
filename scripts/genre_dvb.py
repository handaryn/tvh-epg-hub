#!/usr/bin/env python3
"""
Built-in Post-Processor: DVB Genre Mapper (io_format = xmltv)
Reads XMLTV from stdin, appends Tvheadend's exact DVB content_type category string
to each <programme>, and writes XMLTV to stdout.
"""
import sys
from lxml import etree

CATEGORY_MAP = {
    # Sports
    "sports": "Sports", "sport": "Sports", "soccer": "Sports", "football": "Sports",
    "rugby": "Sports", "cricket": "Sports", "golf": "Sports", "tennis": "Sports",
    "darts": "Sports", "boxing": "Sports", "motorsports": "Sports", "auto racing": "Sports",
    "cycling": "Sports", "snooker": "Sports", "basketball": "Sports", "baseball": "Sports",
    "hockey": "Sports", "wrestling": "Sports", "horse racing": "Sports", "athletics": "Sports",
    # Movie / Drama
    "movie": "Movie / drama", "film": "Movie / drama", "drama": "Movie / drama",
    "action": "Movie / drama", "thriller": "Movie / drama", "comedy": "Movie / drama",
    "horror": "Movie / drama", "sci-fi": "Movie / drama", "science fiction": "Movie / drama",
    "crime": "Movie / drama", "mystery": "Movie / drama", "romance": "Movie / drama",
    "fantasy": "Movie / drama", "adventure": "Movie / drama", "western": "Movie / drama",
    # News
    "news": "News / Current Affairs", "current affairs": "News / Current Affairs",
    "weather": "News / Current Affairs", "business": "News / Current Affairs",
    # Show / Game show
    "game show": "Show / Game show", "talk": "Show / Game show", "talk show": "Show / Game show",
    "reality": "Show / Game show", "entertainment": "Show / Game show", "variety": "Show / Game show",
    "quiz": "Show / Game show",
    # Children's
    "children": "Children's / Youth programs", "kids": "Children's / Youth programs",
    "animation": "Children's / Youth programs", "cartoon": "Children's / Youth programs",
    "family": "Children's / Youth programs",
    # Music
    "music": "Music / Ballet / Dance", "concert": "Music / Ballet / Dance",
    "dance": "Music / Ballet / Dance", "opera": "Music / Ballet / Dance",
    # Arts / Culture
    "arts": "Arts / Culture (without music)", "culture": "Arts / Culture (without music)",
    "art": "Arts / Culture (without music)", "theatre": "Arts / Culture (without music)",
    # Social / Political
    "politics": "Social / Political issues / Economics", "economics": "Social / Political issues / Economics",
    "public affairs": "Social / Political issues / Economics",
    # Education / Science / Factual
    "documentary": "Education / Science / Factual topics", "science": "Education / Science / Factual topics",
    "history": "Education / Science / Factual topics", "nature": "Education / Science / Factual topics",
    "education": "Education / Science / Factual topics", "factual": "Education / Science / Factual topics",
    "biography": "Education / Science / Factual topics", "wildlife": "Education / Science / Factual topics",
    # Leisure
    "cooking": "Leisure hobbies", "food": "Leisure hobbies", "travel": "Leisure hobbies",
    "gardening": "Leisure hobbies", "home": "Leisure hobbies", "lifestyle": "Leisure hobbies",
    "diy": "Leisure hobbies", "fishing": "Leisure hobbies", "motoring": "Leisure hobbies",
}


def main():
    raw = sys.stdin.buffer.read()
    parser = etree.XMLParser(recover=True, huge_tree=True)
    root = etree.fromstring(raw, parser=parser)
    mapped = 0
    for prog in root.findall("programme"):
        cats = [c.text.strip() for c in prog.findall("category") if c.text and c.text.strip()]
        existing_lower = {c.lower() for c in cats}
        dvb = None
        for c in cats:
            cl = c.lower()
            if cl in CATEGORY_MAP:
                dvb = CATEGORY_MAP[cl]
                break
            for kw, target in CATEGORY_MAP.items():
                if kw in cl:
                    dvb = target
                    break
            if dvb:
                break
        if dvb and dvb.lower() not in existing_lower:
            el = etree.SubElement(prog, "category")
            el.text = dvb
            mapped += 1
    sys.stderr.write(f"genre_dvb: mapped {mapped} programmes\n")
    sys.stdout.buffer.write(etree.tostring(root, xml_declaration=True, encoding="UTF-8"))


if __name__ == "__main__":
    main()
