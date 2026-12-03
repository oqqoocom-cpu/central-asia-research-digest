"""Conservative excerpts and reading preferences, never public-gate exemptions."""

from __future__ import annotations

import re


MECHANISM_READING_LENSES = (
    (
        "地方权威与非正式制度",
        r"\b(?:central[- ]local|cent(?:er|re)[- ]periphery|regional elites?|"
        r"local government|local governance|patronage|clientelism|kinship|"
        r"informal institutions?|mahallas?|zhuz|"
        r"north[- ]south (?:divid\w*|cleavage\w*|politic\w*|elite\w*))\b|"
        r"中央.{0,2}地方|地方权威|非正式制度|亲缘|玉兹|南北差异|"
        r"местн\w* управлен|неформальн\w* институт|патронаж|региональн\w* элит",
        "地方权威和正式、非正式制度如何影响政策执行与利益分配",
    ),
    (
        "财政金融与资源分配",
        r"\b(?:fiscal|public finance|taxation|budgets?|credit allocation|"
        r"state[- ]owned banks?|redistribution|resource rents?|rent[- ]seeking)\b|"
        r"财政|税收|预算|信贷配置|利益分配|бюджет\w*|налого\w*",
        "财政金融安排如何塑造资源分配和政策执行能力",
    ),
    (
        "土地水资源与治理执行",
        r"\b(?:land tenure|land reform|water allocation|water governance|"
        r"water users?|irrigation|resource governance)\b|"
        r"土地制度|土地权属|水资源分配|水资源治理|灌溉|"
        r"водораспредел\w*|земельн\w* реформ",
        "土地、水资源的权责和分配安排如何影响治理结果",
    ),
    (
        "产业劳动与社会保障",
        r"\b(?:industrial policy|state[- ]owned enterprises?|"
        r"labou?r (?:relations|markets?|migration)|remittances?|"
        r"social protection|informal economy)\b|"
        r"产业政策|国有企业|劳资关系|劳务移民|侨汇|社会保障|非正式经济|"
        r"трудов\w* миграц|денежн\w* перевод",
        "产业、劳动和社会保障制度如何传导到企业与家庭",
    ),
    (
        "教育语言与社会认同",
        r"\b(?:education|language policy|curricul\w*|historical memory|"
        r"national identity|civic activism|civil society|public services?)\b|"
        r"教育|语言政策|课程|历史记忆|国家认同|公民社会|公共服务|"
        r"образован\w*|языков\w* политик",
        "教育、语言、认同或社会组织如何参与国家与社会的互动",
    ),
    (
        "安全治理与国内约束",
        r"\b(?:security sector|border governance|border communities|"
        r"civil[- ]military|policing|foreign policy|foreign investment)\b|"
        r"安全部门|边境治理|边境社区|军政关系|外交决策|外资治理|"
        r"пограничн\w* сообществ|внешн\w* политик",
        "国内制度和行为体如何约束安全治理或对外政策",
    ),
)

_MECHANISM_RELATION = re.compile(
    r"\b(?:shap\w*|mediat\w*|constrain\w*|redistribut\w*|"
    r"allocat\w*|implement\w*|bargain\w*|reproduc\w*|"
    r"legitimi\w*|underpin\w*|reinforc\w*|undermin\w*|"
    r"explain\w*|influenc\w*|determinan\w*|enhanc\w*|"
    r"channels?|channelled|channeled)\b|"
    r"如何|通过.{2,40}(?:影响|改变|分配|落实)|塑造|制约|传导|再生产|"
    r"объясн\w*|опосред\w*|ограничива\w*|распределя\w*",
    re.I,
)
_MECHANISM_FINDING = re.compile(
    r"\b(?:(?:we|authors?|researchers?) (?:find|show|argue|demonstrate)|"
    r"(?:study|paper|article|report|research|analysis|findings|results|interviews?|"
    r"fieldwork|evidence) (?:shows?|suggests?|finds?|argues?|"
    r"demonstrates?|reveals?|indicates?|explains?))\b|"
    r"(?:研究|分析|访谈|调查|证据|作者)(?:发现|表明|显示|指出|认为)|"
    r"(?:исследование|анализ) показ\w*",
    re.I,
)
_MECHANISM_QUESTION = re.compile(
    r"\b(?:(?:this|the) (?:study|paper|article|report|brief|research) "
    r"(?:examines|explores|investigates|analyses|analyzes|contributes)|"
    r"we (?:experimentally )?(?:examine|explore|investigate|analy[sz]e|study))\b|"
    r"(?:本文|本研究|报告|文章)(?:考察|分析|探讨|研究)",
    re.I,
)
_QUALIFICATION_START = re.compile(
    r"^(?:However|Yet|But|Nevertheless|Instead|Rather|By contrast|In contrast|"
    r"(?:These|Our|The) (?:findings|results) (?:are limited|should|cannot))\b|"
    r"^(?:但是|然而|不过|但|这一发现仅|这些发现仅|Однако|Тем не менее)",
    re.I,
)


def mechanism_reading_evidence(text: str) -> dict:
    """Find a stated explanatory question/argument, not proof of causality.

    Topic, relation and research framing must share a sentence. A title, URL,
    source name or a bag of topic words is deliberately insufficient.
    """
    text = re.sub(r"\s+", " ", text or "").strip()[:12000]
    sentences = re.split(r"(?<=[.!?])\s+|(?<=[。！？])", text)
    candidates = []
    for index, sentence in enumerate(sentences):
        sentence = sentence.strip()
        if len(sentence) < 35 or not _MECHANISM_RELATION.search(sentence):
            continue
        kind = "argument" if _MECHANISM_FINDING.search(sentence) else "question"
        if kind == "question" and not _MECHANISM_QUESTION.search(sentence):
            continue
        for label, pattern, question in MECHANISM_READING_LENSES:
            if not re.search(pattern, sentence, re.I):
                continue
            passage = sentence
            if index + 1 < len(sentences):
                caveat = sentences[index + 1].strip()
                if _QUALIFICATION_START.search(caveat):
                    passage += " " + caveat
            # Do not truncate away a qualification in the audit excerpt.
            if len(passage) > 700:
                continue
            candidates.append({
                "focus": label,
                "reading_question": question,
                "evidence_kind": kind,
                "evidence_excerpt": passage,
                "ranking_bonus": 12 if kind == "argument" else 6,
            })
    return max(candidates, key=lambda value: value["ranking_bonus"], default={})


def research_abstract_excerpt(abstract: str, max_chars: int = 500) -> str:
    text = re.sub(r"\s+", " ", abstract or "").strip()
    if not text:
        return ""
    sentences = re.split(r"(?<=[.!?。！？])\s+", text)
    patterns = [
        r"\b(?:we (?:find|show|argue|demonstrate|conclude)|"
        r"(?:results|findings|analysis) (?:show|suggest|indicate|reveal|identify|highlight)|"
        r"(?:paper|article|study|report|brief) (?:argues|shows|finds|demonstrates)|"
        r"our findings)\b",
        r"\b(?:interviews?|ethnograph\w*|fieldwork|survey|based on|drawing on|case stud(?:y|ies))\b",
        r"\b(?:this (?:policy )?(?:paper|article|study|report|brief) "
        r"(?:examines|explores|investigates|analyses|analyzes)|we examine)\b",
    ]
    selected = []
    qualified_finding = False
    for pattern_index, pattern in enumerate(patterns):
        for index, sentence in enumerate(sentences):
            if re.search(pattern, sentence, re.I) and sentence not in selected:
                selected.append(sentence)
                if pattern_index == 0 and index + 1 < len(sentences):
                    qualification = sentences[index + 1]
                    if re.match(
                        r"(?:However|Yet|But|Nevertheless|Instead|Rather|By contrast|In contrast|"
                        r"(?:These|Our|The) (?:findings|results) "
                        r"(?:are limited|should|cannot))\b",
                        qualification, re.I,
                    ):
                        selected.append(qualification)
                        qualified_finding = True
                break
    if not selected:
        selected = sentences[:2]
    if qualified_finding and len(" ".join(selected[:2])) > max_chars:
        # Prefer the caveat to a finding whose qualification would be dropped.
        selected = selected[1:]
    excerpt = ""
    for sentence in selected:
        if len(excerpt) + len(sentence) + bool(excerpt) <= max_chars:
            excerpt = (excerpt + " " + sentence).strip()
        elif not excerpt:
            return sentence[:max(0, max_chars - 3)].rstrip(" ,;") + "..."
    return excerpt


def normalize_research_translation(text: str, original: str) -> str:
    # Keep the fix tied to the original academic sense, not student funding.
    if (
        re.search(r"\bexisting (?:academic )?scholarship\b", original or "", re.I)
        and not re.search(r"\bscholarship (?:fund|program|scheme|award)", original or "", re.I)
    ):
        text = re.sub(r"(?:现有|既有|现存)(?:的)?奖学金", "既有研究", text)
    if re.search(r"[\u4e00-\u9fff]", text or ""):
        text = re.sub(r"(?<![A-Za-z])mahallas?(?![A-Za-z])", "马哈拉社区", text, flags=re.I)
        text = _normalize_chinese_display(text)
    return text


# Machine translation often leaves leader names in Latin script inside Chinese
# sentences. Only names with one settled Chinese form are listed; relatives
# and namesakes (Mirziyoyeva, Rahmon Nabiyev, Saida ...) must stay untouched,
# so the guards are case-sensitive and reject neighbouring Latin name words.
_LATIN = "A-Za-z\u00c0-\u024f"
_NAME_BEFORE = rf"(?<![{_LATIN}0-9/_@.\-])"
_NO_NAME_WORD_BEFORE = rf"(?<![{_LATIN}]\s)"
_NAME_AFTER = rf"(?![{_LATIN}0-9'\u2019\-])"
_NO_NAME_WORD_AFTER = r"(?!\s+[A-Z])"
_LEADER_FULL_NAMES = (
    (r"Shavkat\s+Mirziyo?yev", "米尔济约耶夫"),
    (
        r"(?:Kass?ym|Kas\u0131m|Qasym)[-\s]+(?:Jomart|Zhomart|C(?:\u00f6|o)mert)\s+"
        r"(?:Tokayev|Tokaev|Toqaev)",
        "托卡耶夫",
    ),
    (r"Akylbek\s+(?:Japarov|Zhaparov)", "阿克尔别克·扎帕罗夫"),
    (r"Sadyr\s+(?:Japarov|Zhaparov|Caparov)", "扎帕罗夫"),
    (r"Kamchybek\s+Tashiev", "塔希耶夫"),
    (r"Emomali\s+Rahmon", "拉赫蒙"),
    (r"Gurbanguly\s+Berd[iy]mu(?:k)?ham{1,2}edov", "古尔班古力·别尔德穆哈梅多夫"),
    (r"Serdar\s+Berd[iy]mu(?:k)?ham{1,2}edov", "谢尔达尔·别尔德穆哈梅多夫"),
)
_LEADER_SURNAMES = (
    (r"Mirziyo?yev", "米尔济约耶夫"),
    (r"(?:Tokayev|Tokaev|Toqaev)", "托卡耶夫"),
    (r"(?:Japarov|Zhaparov)", "扎帕罗夫"),
    (r"Tashiev", "塔希耶夫"),
    (r"Rahmon", "拉赫蒙"),
    (r"Berd[iy]mu(?:k)?ham{1,2}edov", "别尔德穆哈梅多夫"),
)
_LEADER_NAME_RULES = tuple(
    (re.compile(_NAME_BEFORE + pattern + _NAME_AFTER), chinese)
    for pattern, chinese in _LEADER_FULL_NAMES
) + tuple(
    (
        re.compile(
            _NAME_BEFORE + _NO_NAME_WORD_BEFORE + pattern + _NAME_AFTER + _NO_NAME_WORD_AFTER
        ),
        chinese,
    )
    for pattern, chinese in _LEADER_SURNAMES
)


def _normalize_chinese_display(text: str) -> str:
    # Parenthesised originals such as "扎帕罗夫（Sadyr Japarov）" are kept.
    parts = re.split(r"([（(][^（）()]*[）)])", text)
    for index in range(0, len(parts), 2):
        for pattern, chinese in _LEADER_NAME_RULES:
            parts[index] = pattern.sub(chinese, parts[index])
    text = "".join(parts)
    text = re.sub(r"\s+([）》，。；：！？、])", r"\1", text)
    return re.sub(r"([（）《》，。；：！？、])\s+", r"\1", text)
