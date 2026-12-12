from __future__ import annotations

import io
import re
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

from lxml import etree

from ..models import XmltvChannel, XmltvDocument, XmltvProgramme

# Exact 10 DVB content_type strings recognized by Tvheadend's XMLTV parser
DVB_CODE_TO_NAME: Dict[int, str] = {
    16: "Movie / drama",
    32: "News / Current Affairs",
    48: "Show / Game show",
    64: "Sports",
    80: "Children's / Youth programs",
    96: "Music / Ballet / Dance",
    112: "Arts / Culture (without music)",
    128: "Social / Political issues / Economics",
    144: "Education / Science / Factual topics",
    160: "Leisure hobbies",
}

_XMLTV_TS_RE = re.compile(r"^(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})(?:\s*([+-]\d{4}|Z))?$")


def iso_to_xmltv_time(ts: str) -> str:
    """Convert ISO8601 or existing XMLTV timestamp to canonical XMLTV format (YYYYMMDDHHMMSS +0000)."""
    s = ts.strip()
    if _XMLTV_TS_RE.match(s):
        m = _XMLTV_TS_RE.match(s)
        tz = m.group(7) or "+0000"
        if tz == "Z":
            tz = "+0000"
        return f"{m.group(1)}{m.group(2)}{m.group(3)}{m.group(4)}{m.group(5)}{m.group(6)} {tz}"
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    offset = dt.strftime("%z") or "+0000"
    return dt.strftime("%Y%m%d%H%M%S ") + offset


def xmltv_time_to_iso(ts: str) -> str:
    s = ts.strip()
    m = _XMLTV_TS_RE.match(s)
    if not m:
        return s
    tz = m.group(7) or "+0000"
    if tz == "Z":
        tz_iso = "Z"
    else:
        tz_iso = f"{tz[:3]}:{tz[3:]}"
    return f"{m.group(1)}-{m.group(2)}-{m.group(3)}T{m.group(4)}:{m.group(5)}:{m.group(6)}{tz_iso}"


def parse_xmltv(raw_bytes: bytes) -> XmltvDocument:
    """Stream-parse XMLTV bytes via lxml.etree.iterparse, freeing elements as we go."""
    doc = XmltvDocument()
    context = etree.iterparse(
        io.BytesIO(raw_bytes),
        events=("end",),
        tag=("channel", "programme"),
        recover=True,
        huge_tree=True,
    )
    for _, elem in context:
        if elem.tag == "channel":
            cid = elem.get("id")
            if cid:
                names = [n.text.strip() for n in elem.findall("display-name") if n.text and n.text.strip()]
                lcn_el = elem.find("lcn")
                lcn = lcn_el.text.strip() if (lcn_el is not None and lcn_el.text) else None
                icon_el = elem.find("icon")
                icon = icon_el.get("src") if icon_el is not None else None
                doc.channels[cid] = XmltvChannel(id=cid, display_names=names, lcn=lcn, icon=icon)
        elif elem.tag == "programme":
            ch = elem.get("channel")
            start = elem.get("start")
            if ch and start:
                prog = XmltvProgramme(
                    channel=ch,
                    start=start.strip(),
                    stop=elem.get("stop").strip() if elem.get("stop") else None,
                )
                for t in elem.findall("title"):
                    if t.text and t.text.strip():
                        prog.titles[t.get("lang") or "en"] = t.text.strip()
                for st in elem.findall("sub-title"):
                    if st.text and st.text.strip():
                        prog.subtitles[st.get("lang") or "en"] = st.text.strip()
                for d in elem.findall("desc"):
                    if d.text and d.text.strip():
                        prog.descs[d.get("lang") or "en"] = d.text.strip()
                for cat in elem.findall("category"):
                    if cat.text and cat.text.strip():
                        prog.categories.append(cat.text.strip())
                for ep in elem.findall("episode-num"):
                    sys_name = (ep.get("system") or "").lower()
                    if ep.text and ep.text.strip():
                        if sys_name == "xmltv_ns":
                            prog.episode_num_xmltv_ns = ep.text.strip()
                        elif sys_name == "onscreen":
                            prog.episode_num_onscreen = ep.text.strip()
                cred_el = elem.find("credits")
                if cred_el is not None:
                    for child in cred_el:
                        if child.text and child.text.strip():
                            entry = {"name": child.text.strip()}
                            if child.get("role"):
                                entry["role"] = child.get("role")
                            prog.credits.setdefault(child.tag, []).append(entry)
                for ic in elem.findall("icon"):
                    if ic.get("src"):
                        prog.images.append({"url": ic.get("src"), "type": "icon"})
                for im in elem.findall("image"):
                    if im.text and im.text.strip():
                        prog.images.append({"url": im.text.strip(), "type": im.get("type") or "poster"})
                rat = elem.find("rating")
                if rat is not None:
                    val = rat.find("value")
                    if val is not None and val.text:
                        prog.rating = {"system": rat.get("system") or "", "value": val.text.strip()}
                dt = elem.find("date")
                if dt is not None and dt.text:
                    prog.date = dt.text.strip()
                if elem.find("new") is not None:
                    prog.is_new = True
                if elem.find("previously-shown") is not None:
                    prog.previously_shown = True
                doc.programmes.append(prog)
        elem.clear()
        while elem.getprevious() is not None:
            del elem.getparent()[0]
    return doc


def parse_xmltv_channels_only(raw_bytes: bytes) -> Dict[str, XmltvChannel]:
    """Fast channel-only XMLTV parser: stops immediately when the first <programme> tag begins."""
    channels: Dict[str, XmltvChannel] = {}
    context = etree.iterparse(
        io.BytesIO(raw_bytes),
        events=("start", "end"),
        recover=True,
        huge_tree=True,
    )
    for event, elem in context:
        if event == "start" and elem.tag == "programme":
            break
        if event == "end" and elem.tag == "channel":
            cid = elem.get("id")
            if cid:
                names = [n.text.strip() for n in elem.findall("display-name") if n.text and n.text.strip()]
                lcn_el = elem.find("lcn")
                lcn = lcn_el.text.strip() if (lcn_el is not None and lcn_el.text) else None
                icon_el = elem.find("icon")
                icon = icon_el.get("src") if icon_el is not None else None
                channels[cid] = XmltvChannel(id=cid, display_names=names, lcn=lcn, icon=icon)
            elem.clear()
            while elem.getprevious() is not None:
                del elem.getparent()[0]
    return channels


def _build_tv_element(channels: Iterable[XmltvChannel], programmes: Iterable[XmltvProgramme]) -> bytes:
    root = etree.Element("tv", attrib={"generator-info-name": "TVH-EPG-Hub"})
    for ch in channels:
        c_el = etree.SubElement(root, "channel", id=ch.id)
        for dn in ch.display_names or [ch.id]:
            dn_el = etree.SubElement(c_el, "display-name")
            dn_el.text = dn
        if ch.lcn:
            l_el = etree.SubElement(c_el, "lcn")
            l_el.text = str(ch.lcn)
        if ch.icon:
            etree.SubElement(c_el, "icon", src=ch.icon)

    for p in programmes:
        attrib = {"channel": p.channel, "start": iso_to_xmltv_time(p.start)}
        if p.stop:
            attrib["stop"] = iso_to_xmltv_time(p.stop)
        p_el = etree.SubElement(root, "programme", attrib=attrib)
        for lang, txt in p.titles.items():
            el = etree.SubElement(p_el, "title", lang=lang)
            el.text = txt
        for lang, txt in p.subtitles.items():
            el = etree.SubElement(p_el, "sub-title", lang=lang)
            el.text = txt
        for lang, txt in p.descs.items():
            el = etree.SubElement(p_el, "desc", lang=lang)
            el.text = txt
        if p.credits:
            c_el = etree.SubElement(p_el, "credits")
            for role_tag, people in p.credits.items():
                for person in people:
                    pe = etree.SubElement(c_el, role_tag)
                    if person.get("role"):
                        pe.set("role", person["role"])
                    pe.text = person["name"]
        if p.date:
            d_el = etree.SubElement(p_el, "date")
            d_el.text = p.date
        seen_cats = set()
        for cat in p.categories:
            if cat and cat not in seen_cats:
                seen_cats.add(cat)
                cat_el = etree.SubElement(p_el, "category")
                cat_el.text = cat
        if p.episode_num_xmltv_ns:
            ep = etree.SubElement(p_el, "episode-num", system="xmltv_ns")
            ep.text = p.episode_num_xmltv_ns
        if p.episode_num_onscreen:
            ep = etree.SubElement(p_el, "episode-num", system="onscreen")
            ep.text = p.episode_num_onscreen
        for img in p.images:
            url = img.get("url")
            if not url:
                continue
            itype = img.get("type", "icon")
            if itype == "icon":
                etree.SubElement(p_el, "icon", src=url)
            else:
                im_el = etree.SubElement(p_el, "image", type=itype)
                im_el.text = url
                # Also emit <icon> for first poster so older TVH versions pick it up
                if itype == "poster":
                    etree.SubElement(p_el, "icon", src=url)
        if p.is_new:
            etree.SubElement(p_el, "new")
        if p.previously_shown:
            etree.SubElement(p_el, "previously-shown")
        if p.rating and p.rating.get("value"):
            r_attr = {"system": p.rating["system"]} if p.rating.get("system") else {}
            r_el = etree.SubElement(p_el, "rating", attrib=r_attr)
            v_el = etree.SubElement(r_el, "value")
            v_el.text = p.rating["value"]

    return etree.tostring(root, xml_declaration=True, encoding="UTF-8", pretty_print=False)


def write_xmltv(doc: XmltvDocument) -> bytes:
    return _build_tv_element(doc.channels.values(), doc.programmes)


def write_xmltv_batches(doc: XmltvDocument, batch_size: int = 50) -> List[bytes]:
    """Split XMLTV document into chunks of `batch_size` channels so TVH doesn't buffer everything at once."""
    channel_ids = list(doc.channels.keys())
    if not channel_ids:
        return []
    progs_by_ch: Dict[str, List[XmltvProgramme]] = {}
    for p in doc.programmes:
        progs_by_ch.setdefault(p.channel, []).append(p)
    batches: List[bytes] = []
    for i in range(0, len(channel_ids), max(1, batch_size)):
        chunk_ids = channel_ids[i : i + batch_size]
        ch_objs = [doc.channels[cid] for cid in chunk_ids]
        p_objs: List[XmltvProgramme] = []
        for cid in chunk_ids:
            p_objs.extend(progs_by_ch.get(cid, []))
        batches.append(_build_tv_element(ch_objs, p_objs))
    return batches


def doc_to_json_dict(doc: XmltvDocument) -> Dict[str, Any]:
    """Convert XmltvDocument into the hub's canonical JSON format (compatible with post-processors & endpoint 4)."""
    progs_by_ch: Dict[str, List[Dict[str, Any]]] = {}
    for p in doc.programmes:
        entry: Dict[str, Any] = {
            "start": xmltv_time_to_iso(p.start),
            "stop": xmltv_time_to_iso(p.stop) if p.stop else None,
            "title": p.titles,
            "subtitle": p.subtitles or None,
            "desc": p.descs or None,
            "genre": p.categories,
            "episode": {
                "xmltv_ns": p.episode_num_xmltv_ns,
                "onscreen": p.episode_num_onscreen,
            }
            if (p.episode_num_xmltv_ns or p.episode_num_onscreen)
            else None,
            "credits": p.credits or None,
            "images": p.images,
            "rating": p.rating,
            "date": p.date,
            "new": p.is_new,
            "previously_shown": p.previously_shown,
        }
        progs_by_ch.setdefault(p.channel, []).append(entry)

    channels_out = []
    for cid, ch in doc.channels.items():
        channels_out.append(
            {
                "id": cid,
                "display_names": ch.display_names,
                "lcn": ch.lcn,
                "icon": ch.icon,
                "programmes": progs_by_ch.get(cid, []),
            }
        )
    return {"channels": channels_out}


def doc_from_json_dict(data: Dict[str, Any]) -> XmltvDocument:
    """Convert canonical JSON dict back to XmltvDocument."""
    doc = XmltvDocument()
    for ch in data.get("channels", []):
        cid = ch.get("id") or ch.get("uuid")
        if not cid:
            continue
        doc.channels[cid] = XmltvChannel(
            id=cid,
            display_names=ch.get("display_names") or [cid],
            lcn=ch.get("lcn"),
            icon=ch.get("icon"),
        )
        for p in ch.get("programmes", []):
            titles = p.get("title") or {}
            if isinstance(titles, str):
                titles = {"en": titles}
            subtitles = p.get("subtitle") or {}
            if isinstance(subtitles, str):
                subtitles = {"en": subtitles}
            descs = p.get("desc") or {}
            if isinstance(descs, str):
                descs = {"en": descs}
            ep = p.get("episode") or {}
            xmltv_ns = ep.get("xmltv_ns")
            if not xmltv_ns and (ep.get("season") is not None or ep.get("episode") is not None):
                s = f"{int(ep['season']) - 1}" if ep.get("season") is not None else ""
                e = f"{int(ep['episode']) - 1}" if ep.get("episode") is not None else ""
                part = ""
                if ep.get("part") is not None:
                    part = f"{int(ep['part']) - 1}"
                    if ep.get("total_parts"):
                        part += f"/{int(ep['total_parts'])}"
                xmltv_ns = f"{s}.{e}.{part}"
            cats = list(p.get("genre") or [])
            for code in p.get("dvb_content") or []:
                name = DVB_CODE_TO_NAME.get(int(code))
                if name and name not in cats:
                    cats.append(name)
            doc.programmes.append(
                XmltvProgramme(
                    channel=cid,
                    start=iso_to_xmltv_time(p["start"]),
                    stop=iso_to_xmltv_time(p["stop"]) if p.get("stop") else None,
                    titles=titles,
                    subtitles=subtitles,
                    descs=descs,
                    categories=cats,
                    episode_num_xmltv_ns=xmltv_ns,
                    episode_num_onscreen=ep.get("onscreen"),
                    credits=p.get("credits") or {},
                    images=p.get("images") or [],
                    rating=p.get("rating"),
                    date=str(p["year"]) if p.get("year") else p.get("date"),
                    is_new=bool(p.get("new", False)),
                    previously_shown=bool(p.get("previously_shown", False)),
                )
            )
    return doc


def parse_xmltv_channels_only(raw_bytes: bytes) -> Dict[str, XmltvChannel]:
    """Fast channel-only XMLTV parser: stops immediately when the first <programme> tag begins."""
    channels: Dict[str, XmltvChannel] = {}
    context = etree.iterparse(
        io.BytesIO(raw_bytes),
        events=("start", "end"),
        recover=True,
        huge_tree=True,
    )
    for event, elem in context:
        if event == "start" and elem.tag == "programme":
            break
        if event == "end" and elem.tag == "channel":
            cid = elem.get("id")
            if cid:
                names = [n.text.strip() for n in elem.findall("display-name") if n.text and n.text.strip()]
                lcn_el = elem.find("lcn")
                lcn = lcn_el.text.strip() if (lcn_el is not None and lcn_el.text) else None
                icon_el = elem.find("icon")
                icon = icon_el.get("src") if icon_el is not None else None
                channels[cid] = XmltvChannel(id=cid, display_names=names, lcn=lcn, icon=icon)
            elem.clear()
            while elem.getprevious() is not None:
                del elem.getparent()[0]
    return channels
