from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field


@dataclass
class XmltvChannel:
    id: str
    display_names: List[str] = field(default_factory=list)
    lcn: Optional[str] = None
    icon: Optional[str] = None

    def primary_name(self) -> str:
        for n in self.display_names:
            if n and not n.strip().replace(".", "", 1).isdigit():
                return n.strip()
        return self.display_names[0].strip() if self.display_names else self.id

    def numeric_candidates(self) -> List[float]:
        nums: List[float] = []
        if self.lcn:
            try:
                nums.append(float(self.lcn.strip()))
            except ValueError:
                pass
        for n in self.display_names:
            s = n.strip()
            try:
                nums.append(float(s))
            except ValueError:
                pass
        return nums


@dataclass
class XmltvProgramme:
    channel: str
    start: str  # XMLTV format YYYYMMDDHHMMSS +0000 or ISO8601
    stop: Optional[str] = None
    titles: Dict[str, str] = field(default_factory=dict)       # lang -> text
    subtitles: Dict[str, str] = field(default_factory=dict)    # lang -> text
    descs: Dict[str, str] = field(default_factory=dict)        # lang -> text
    categories: List[str] = field(default_factory=list)
    episode_num_xmltv_ns: Optional[str] = None
    episode_num_onscreen: Optional[str] = None
    credits: Dict[str, List[Dict[str, str]]] = field(default_factory=dict)  # role -> [{name, role?}]
    images: List[Dict[str, str]] = field(default_factory=list)              # [{url, type}]
    rating: Optional[Dict[str, str]] = None                                 # {system, value}
    date: Optional[str] = None
    is_new: bool = False
    previously_shown: bool = False
    extra_xml: List[str] = field(default_factory=list)


@dataclass
class XmltvDocument:
    channels: Dict[str, XmltvChannel] = field(default_factory=dict)
    programmes: List[XmltvProgramme] = field(default_factory=list)


# --- Pydantic schemas for DeltaMikeCharlie JSON EPG Ingestion & API ---

class EpisodeInfo(BaseModel):
    season: Optional[int] = None
    episode: Optional[int] = None
    part: Optional[int] = None
    total_parts: Optional[int] = None
    onscreen: Optional[str] = None


class CreditPerson(BaseModel):
    name: str
    role: Optional[str] = None


class CreditsInfo(BaseModel):
    actor: List[CreditPerson] = Field(default_factory=list)
    director: List[str] = Field(default_factory=list)
    writer: List[str] = Field(default_factory=list)
    presenter: List[str] = Field(default_factory=list)
    producer: List[str] = Field(default_factory=list)


class ImageInfo(BaseModel):
    url: str
    type: str = "poster"


class RatingInfo(BaseModel):
    system: Optional[str] = None
    value: str


class JsonProgramme(BaseModel):
    start: str
    stop: Optional[str] = None
    title: Dict[str, str] | str
    subtitle: Optional[Dict[str, str] | str] = None
    desc: Optional[Dict[str, str] | str] = None
    episode: Optional[EpisodeInfo] = None
    genre: List[str] = Field(default_factory=list)
    dvb_content: List[int] = Field(default_factory=list)
    credits: Optional[CreditsInfo] = None
    images: List[ImageInfo] = Field(default_factory=list)
    rating: Optional[RatingInfo] = None
    year: Optional[int] = None
    new: bool = False
    previously_shown: bool = False


class JsonChannelPayload(BaseModel):
    uuid: str
    programmes: List[JsonProgramme] = Field(default_factory=list)


class JsonEpgPayload(BaseModel):
    channels: List[JsonChannelPayload]
    run_pipeline: bool = False
    dry_run: bool = False


class MatchRuleIn(BaseModel):
    tag_uuids: List[str] = Field(default_factory=list)
    keys: List[str] = Field(default_factory=lambda: ["tvg_id", "number", "name"])
    name_mode: str = "normalized"
    fuzzy_threshold: int = 88
    require_all: bool = False


class GrabberIn(BaseModel):
    name: str
    kind: str  # url | file | pipe
    target: str
    headers: Dict[str, str] = Field(default_factory=dict)
    cron: str = "0 */6 * * *"
    priority: int = 100
    enabled: bool = True
    timeout_s: int = 120
    match_rule: Optional[MatchRuleIn] = None


class PostProcIn(BaseModel):
    grabber_id: Optional[int] = None
    position: int = 0
    name: str
    cmd: str
    io_format: str = "xmltv"
    timeout_s: int = 60
    env: Dict[str, str] = Field(default_factory=dict)
    enabled: bool = True
    on_fail: str = "skip"
