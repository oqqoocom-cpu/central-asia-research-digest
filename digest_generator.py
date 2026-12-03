import datetime
import hashlib
import json
import sys
import os
import re
import shutil
import time
import warnings
from html import unescape
from email.utils import parsedate_to_datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from threading import Lock

os.environ['PYTHONIOENCODING'] = 'utf-8'

try:
    import feedparser
except ImportError:
    sys.exit('feedparser not installed')

try:
    import requests
    from bs4 import BeautifulSoup, MarkupResemblesLocatorWarning
except ImportError:
    sys.exit('requests + beautifulsoup4 not installed')

from digest_core.extraction import (
    abstract_after_front_matter,
    excerpt,
    extract_main_text,
    extract_pdf_text,
    looks_like_journal_front_matter,
)
from digest_core.http_client import PoliteHttpClient, retry_after_seconds, MAX_INLINE_RETRY_WAIT
from digest_core.osce_academy import policy_brief_cards
from digest_core.research_text import (
    mechanism_reading_evidence,
    normalize_research_translation,
    research_abstract_excerpt,
)
from digest_core.runtime import RuntimeSettings
from digest_core.state import atomic_write_json, atomic_write_text

import urllib.request
import urllib.parse
import json as jsonmod
import urllib3
from urllib.parse import urljoin
warnings.filterwarnings("ignore", category=MarkupResemblesLocatorWarning)

PIPELINE_VERSION = '2.2.2'
GITHUB_REPOSITORY_URL = 'https://github.com/oqqoocom-cpu/central-asia-research-digest'
RUNTIME = RuntimeSettings.from_process()
if not RUNTIME.verify_tls:
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
OUT_DIR = RUNTIME.output_dir or Path(__file__).parent
OUT_DIR.mkdir(parents=True, exist_ok=True)
TODAY = RUNTIME.run_date
ARCHIVE_DIR = OUT_DIR / 'archive'
ROOT_DIGEST_RETENTION_DAYS = 7
OUTPUT_FILE = OUT_DIR / f'CentralAsia_Research_{TODAY}.md'
INTERNAL_REVIEW_FILE = OUT_DIR / f'CentralAsia_Internal_Review_{TODAY}.md'
CACHE_FILE = OUT_DIR / '.cache.json'
TRANSLATE_CACHE_FILE = OUT_DIR / '.translation_cache.json'
SOURCE_HEALTH_LOG = OUT_DIR / f'source_health_{TODAY}.log'
CANDIDATE_HEALTH_FILE = OUT_DIR / 'candidate_source_history.json'
SOURCE_MAINTENANCE_FILE = OUT_DIR / 'source_maintenance_state.json'
SOURCE_MAINTENANCE_LOG = OUT_DIR / f'source_maintenance_{TODAY}.log'
SEEN_HISTORY_FILE = OUT_DIR / 'seen_item_history.json'
DAILY_SELECTION_CACHE_FILE = OUT_DIR / f'.daily_selection_{TODAY}.json'
DAILY_RENDER_CACHE_FILE = OUT_DIR / f'.daily_render_{TODAY}.md'
RESCREEN_AUDIT_FILE = OUT_DIR / f'rescreen_audit_{TODAY}.json'
GOOGLE_NEWS_RESOLVE_CACHE_FILE = OUT_DIR / '.google_news_resolve_cache.json'
SELECTION_AUDIT_FILE = OUT_DIR / f'selection_audit_{TODAY}.json'
SINO_WATCH_FILE = OUT_DIR / f'Sino_CentralAsia_Watch_{TODAY}.md'
SINO_WATCH_JSON_FILE = OUT_DIR / f'sino_central_asia_watch_{TODAY}.json'
SINO_WATCH_HISTORY_FILE = OUT_DIR / 'sino_central_asia_watch_history.json'
SINO_WATCH_LEAD_POOL_FILE = OUT_DIR / f'Sino_CentralAsia_LeadPool_{TODAY}.md'
SINO_WATCH_LEAD_POOL_JSON_FILE = OUT_DIR / f'sino_central_asia_lead_pool_{TODAY}.json'
SINO_WATCH_LEAD_HISTORY_FILE = OUT_DIR / 'sino_central_asia_lead_history.json'
MAX_TRANSLATIONS_PER_RUN = 180 if RUNTIME.translation_enabled else 0
TRANSLATION_NETWORK_ALLOWED = not (RUNTIME.rescreen or RUNTIME.replay)
MAX_TRANSLATION_SECONDS_PER_RUN = 60
SOURCE_MAINTENANCE_MAX_PROBES = 6
SOURCE_MAINTENANCE_SKIP_INTERVAL_DAYS = 7
SOURCE_MAINTENANCE_DISCOVERY_INTERVAL_DAYS = 30
SOURCE_MAINTENANCE_STATE_VERSION = 2
MAX_ITEM_AGE_DAYS = 14
MAX_DEEP_ANALYSIS_AGE_DAYS = 30
MAX_SLOW_PUBLICATION_AGE_DAYS = 30
NEW_DISCOVERY_LOOKBACK_DAYS = 30
DURABLE_RESEARCH_MAX_AGE_DAYS = 3650
INTERNAL_FAST_SIGNAL_MAX_AGE_DAYS = 3
ACADEMIC_LOOKBACK_DAYS = 120
DURABLE_ACADEMIC_BACKFILL_DAYS = 3650
MAX_PUBLIC_ITEMS_PER_SOURCE = 2
MAX_PUBLIC_ACADEMIC_ITEMS = 3
MAX_PUBLIC_ITEMS_PER_ACADEMIC_VENUE = 2
MIN_PUBLIC_SOURCE_DIVERSITY = 6
PREGATE_MAX_ITEMS_PER_SOURCE = 2
PREGATE_POOL_SIZE = 80
PREGATE_RECOVERY_POOL_SIZE = 60
PREGATE_RECOVERY_MAX_ITEMS_PER_SOURCE = 4
MIN_PUBLIC_RECOMMENDATIONS = 8
TARGET_PUBLIC_RECOMMENDATIONS = 12
SHORTFALL_MAX_PUBLIC_ITEMS_PER_SOURCE = 3
PUBLIC_CONVERSION_SECTION_LIMIT = 5
# Keep history at least as long as the broadest eligibility window so a paper or
# deep report cannot reappear after the old 14-day history expires.
SEEN_HISTORY_DAYS = max(
    MAX_ITEM_AGE_DAYS,
    MAX_DEEP_ANALYSIS_AGE_DAYS,
    MAX_SLOW_PUBLICATION_AGE_DAYS,
    ACADEMIC_LOOKBACK_DAYS,
    DURABLE_RESEARCH_MAX_AGE_DAYS,
)
STABLE_MODE = RUNTIME.stable_mode
TEST_CANDIDATE_SOURCES = RUNTIME.test_candidate_sources
WECHAT_SAFE_MODE = True
DOUBAO_STYLE_PUBLIC = True
RESEARCHER_LINKLIST_PUBLIC = True
ENABLE_TELEGRAM_SOURCES = False
ENABLE_PDF_REPORT_SOURCES = True
ENABLE_MEETING_MINUTES_SOURCES = True
ENABLE_ACADEMIC_SOURCES = True
ENABLE_CHINA_PUBLISHER_SOURCES = False
ENABLE_GDELT_DISCOVERY = RUNTIME.enable_gdelt
ENABLE_SINO_WATCH = True
SINO_WATCH_LOOKBACK_DAYS = 14
SINO_WATCH_MAX_ITEMS = 8
SINO_WATCH_PRE_ENRICH_LIMIT = 36
SINO_WATCH_HISTORY_DAYS = 180
SINO_WATCH_LEAD_MAX_ITEMS = 20
SINO_WATCH_LEAD_PRE_ENRICH_LIMIT = 60
SINO_WATCH_LEAD_HISTORY_DAYS = 90
TRANSLATE_CALLS = 0
TRANSLATE_CACHE = {}
TRANSLATION_STARTED_AT = None
SOURCE_WARNINGS = []
SOURCE_MAINTENANCE_SUMMARY = {}

RESEARCH_TOPIC_PRIORITIES = [
    {
        'label': '政治经济与国家能力',
        'weight': 100,
        'terms': [
            'political economy', 'state capacity', 'state-owned enterprise',
            'public finance', 'fiscal', 'budget', 'taxation', 'central bank',
            'inflation', 'exchange rate', 'debt', 'banking sector', 'privatization',
            'industrial policy', 'economic reform', 'informal economy',
            '政治经济', '国家能力', '国有企业', '公共财政', '财政', '预算',
            '税收', '央行', '通胀', '汇率', '债务', '银行业', '私有化', '产业政策',
            'экономик', 'государственн', 'бюджет', 'налог', 'инфляц', 'долг',
            'банковск', 'приватизац',
        ],
    },
    {
        'label': '安全、防务与边境秩序',
        'weight': 98,
        'terms': [
            'military', 'defence', 'defense', 'armed forces', 'security sector',
            'defence reform', 'defense reform', 'border security', 'border governance',
            'csto', 'collective security', 'arms procurement', 'military doctrine',
            'counterterrorism', 'terrorism', 'extremism', 'afghanistan', 'taliban',
            '军事', '国防', '武装力量', '安全部门', '边境安全', '边境治理', '军备采购',
            '军事学说', '反恐', '极端主义', '阿富汗', '塔利班',
            'военн', 'оборона', 'вооруженн', 'безопасност', 'границ', 'террор',
            'экстрем', 'афганистан', 'талибан',
        ],
    },
    {
        'label': '治理改革与制度演进',
        'weight': 96,
        'terms': [
            'reform', 'constitution', 'election', 'parliament', 'judiciary',
            'authoritarianism', 'elite politics', 'political transition', 'civil service',
            'public administration', 'decentralization', 'local government', 'governance',
            'human rights', 'political rights', 'civil liberties', 'rule of law',
            'media freedom', 'press freedom',
            'informal institutions', 'informal governance', 'mahalla',
            '改革', '宪法', '选举', '议会', '司法', '威权', '精英政治', '政治转型',
            '公务员制度', '公共行政', '地方政府', '治理',
            'реформ', 'конституц', 'выбор', 'парламент', 'судебн', 'авторитар',
            'элит', 'государственн', 'децентрализац',
        ],
    },
    {
        'label': '大国关系与多向量外交',
        'weight': 94,
        'terms': [
            'china', 'russia', 'european union', 'united states',
            'u.s.', 'turkey', 'c5+1', 'sco', 'ots', 'turkic',
            'eaeu', 'csto', 'multi-vector', 'partnership', 'summit',
            '中国', '俄罗斯', '欧盟', '美国', '土耳其', '上合',
            '突厥', '欧亚经济联盟', '集安组织', '多向量', '峰会',
            'китай', 'росси', 'евросоюз', 'сша', 'турц', 'шанхай',
        ],
    },
    {
        'label': '水资源与气候约束',
        'weight': 84,
        'terms': [
            'water', 'water crisis', 'water dispute', 'irrigation', 'drought',
            'climate', 'glacier', 'hydropower', 'dam', 'aral sea',
            'amu darya', 'syr darya', 'water code',
            '水资源', '跨境水资源', '灌溉', '干旱', '气候', '冰川',
            '水电', '水库', '阿姆河', '锡尔河', '咸海',
            'вода', 'водн', 'засух', 'орошен', 'ледник', 'гидро',
        ],
    },
    {
        'label': '中间走廊与互联互通',
        'weight': 86,
        'terms': [
            'middle corridor', 'trans-caspian', 'titr', 'transport corridor',
            'corridor', 'transit', 'logistics', 'railway', 'seaport', 'port of', 'aktau',
            'kuryk', 'baku', 'alat', 'caspian',
            '中间走廊', '跨里海', '运输走廊', '过境运输', '物流',
            '铁路', '港口', '阿克套', '库雷克', '巴库',
            'коридор', 'транзит', 'логист', 'железн', 'порт',
        ],
    },
    {
        'label': '关键矿产与能源转型',
        'weight': 90,
        'terms': [
            'critical minerals', 'rare earth', 'uranium', 'copper', 'lithium',
            'gold', 'mining', 'nuclear', 'rosatom', 'cnnc', 'renewable',
            'electricity', 'power grid', 'data center', 'ai center',
            '关键矿产', '稀土', '铀', '铜', '锂', '黄金', '采矿',
            '核电', '新能源', '电力', '电网', '数据中心', '人工智能',
            'редкозем', 'уран', 'медь', 'литий', 'золото', 'добыч',
            'атом', 'электроэнерг', 'энергет',
        ],
    },
    {
        'label': '劳务移民与社会结构',
        'weight': 74,
        'terms': [
            'migration', 'labor migration', 'remittance', 'diaspora',
            'demographic', 'census', 'education', 'language policy',
            'women', 'youth', 'poverty', 'inequality',
            'mahalla', 'kinship', 'lineage', 'historical memory',
            'national identity', 'civic activism', 'islamic civil society',
            '非正式制度', '马哈拉', '亲缘网络', '历史记忆', '身份认同',
            'махалл', 'родствен', 'историческая память',
            '劳务移民', '移民', '侨汇', '人口', '普查', '教育',
            '语言政策', '女性', '青年', '贫困', '不平等',
            'миграц', 'денежн', 'перевод', 'перепис', 'образован',
        ],
    },
    {
        'label': '阿富汗关联与边境风险',
        'weight': 82,
        'terms': [
            'afghanistan', 'taliban', 'border', 'refugee', 'drug trafficking',
            'extremism', 'terrorism', 'border closure',
            '阿富汗', '塔利班', '边境', '难民', '贩毒', '极端主义',
            '恐怖主义',
            'афганистан', 'талибан', 'границ', 'бежен', 'наркот',
        ],
    },
]

RESEARCH_TOPIC_TERMS_LOWER = [
    {
        'label': topic['label'],
        'weight': topic['weight'],
        'terms': [term.lower() for term in topic['terms']],
    }
    for topic in RESEARCH_TOPIC_PRIORITIES
]

def load_cache():
    if CACHE_FILE.exists():
        with open(CACHE_FILE, encoding='utf-8') as f:
            return json.load(f)
    return {}

def load_translation_cache():
    if TRANSLATE_CACHE_FILE.exists():
        try:
            with open(TRANSLATE_CACHE_FILE, encoding='utf-8') as f:
                return json.load(f)
        except Exception:
            return {}
    return {}

def save_translation_cache():
    try:
        atomic_write_json(TRANSLATE_CACHE_FILE, TRANSLATE_CACHE)
    except Exception:
        pass

def parse_date_from_output_name(path):
    match = re.search(r'CentralAsia_(?:Research|Digest)_(\d{4}-\d{2}-\d{2})\.md$', path.name)
    if not match:
        return None
    try:
        return datetime.date.fromisoformat(match.group(1))
    except Exception:
        return None

def parse_internal_review_date_from_name(path):
    match = re.search(r'CentralAsia_Internal_Review_(\d{4}-\d{2}-\d{2})\.md$', path.name)
    if not match:
        return None
    try:
        return datetime.date.fromisoformat(match.group(1))
    except Exception:
        return None


GENERATED_FILE_DATE_RE = re.compile(
    r'^(?:CentralAsia_(?:Research|Digest|Internal_Review)|'
    r'Sino_CentralAsia_(?:Watch|LeadPool)|'
    r'sino_central_asia_(?:watch|lead_pool)|'
    r'\.daily_(?:render|selection)|selection_audit|rescreen_audit|source_health|source_maintenance|digest_run)_'
    r'(\d{4}-\d{2}-\d{2})(?:\.[^.]+)?$'
)


def generated_file_date(path):
    """Return the date embedded in a generated output filename, if any."""
    match = GENERATED_FILE_DATE_RE.match(path.name)
    if not match:
        return None
    try:
        return datetime.date.fromisoformat(match.group(1))
    except Exception:
        return None


def _archive_root():
    """Resolve the archive beside the active output directory."""
    configured = globals().get('ARCHIVE_DIR')
    if configured is not None and configured.parent == OUT_DIR:
        return configured
    return OUT_DIR / 'archive'


def find_output_file(path):
    """Find an output in the root or in the dated archive tree."""
    if path.exists():
        return path
    archive_root = _archive_root()
    if archive_root.exists():
        matches = sorted(
            candidate for candidate in archive_root.rglob(path.name)
            if candidate.is_file()
        )
        if matches:
            return matches[0]
    return path


def iter_output_files(pattern):
    """Iterate matching outputs in the root and archive without duplication."""
    seen = set()
    for path in OUT_DIR.glob(pattern):
        if path.is_file() and path not in seen:
            seen.add(path)
            yield path
    archive_root = _archive_root()
    if archive_root.exists():
        for path in archive_root.rglob(pattern):
            if path.is_file() and path not in seen:
                seen.add(path)
                yield path


def archive_old_outputs():
    """Move dated outputs older than the root retention window into archive/YYYY/MM."""
    cutoff = TODAY - datetime.timedelta(days=ROOT_DIGEST_RETENTION_DAYS)
    archive_root = _archive_root()
    moved = []
    for path in list(OUT_DIR.iterdir()):
        if not path.is_file():
            continue
        date_value = generated_file_date(path)
        if not date_value or date_value > TODAY or date_value > cutoff:
            continue
        destination = archive_root / str(date_value.year) / f'{date_value.month:02d}' / path.name
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists():
            try:
                if destination.read_bytes() == path.read_bytes():
                    path.unlink()
                    moved.append(destination)
            except OSError:
                pass
            continue
        try:
            shutil.move(str(path), str(destination))
            moved.append(destination)
        except OSError:
            # Keep a readable root copy if a platform-level move fails.
            continue
    return moved

def collect_history_keys_from_markdown(path):
    """Rebuild full history keys (incl. slug_sig/title_core_sig) from past digests."""
    keys = set()
    try:
        text = path.read_text(encoding='utf-8')
    except Exception:
        return keys
    current_title = ''
    for line in text.splitlines():
        stripped = line.strip()
        # Digest bullets look like: "- 原文链接：https://..."
        stripped = re.sub(r'^[-*•]\s+', '', stripped)
        if re.match(r'^\*\*\d+\.\s+.+\*\*$', stripped):
            title = re.sub(r'^\*\*\d+\.\s+', '', stripped)
            title = re.sub(r'\*\*$', '', title)
            current_title = title
            keys.update(title_history_keys(title))
            continue
        if stripped.startswith('原题｜') or stripped.startswith('原题：'):
            title = stripped.split('｜', 1)[-1] if '｜' in stripped else stripped.split('：', 1)[-1]
            title = title.strip()
            current_title = title
            keys.update(title_history_keys(title))
            continue
        if stripped.startswith('原文链接｜') or stripped.startswith('原文链接：'):
            link = stripped.split('｜', 1)[-1] if '｜' in stripped else stripped.split('：', 1)[-1]
            link = link.strip()
            # Full item keys so cross-publisher slug signatures are preserved.
            keys.update(item_history_keys({'title': current_title, 'link': link}))
            # Also key the raw English slug path even if title is Chinese.
            keys.update(link_history_keys(link))
            slug_sig = link_slug_signature_key(link)
            if slug_sig:
                keys.add(slug_sig)
            current_title = ''
            continue
        # Fallback: bare http(s) links under an item block.
        if stripped.startswith('http://') or stripped.startswith('https://'):
            link = stripped.split()[0].strip()
            keys.update(item_history_keys({'title': current_title, 'link': link}))
            slug_sig = link_slug_signature_key(link)
            if slug_sig:
                keys.add(slug_sig)
    return keys

def prune_seen_history(history):
    cutoff = TODAY - datetime.timedelta(days=SEEN_HISTORY_DAYS)
    pruned = {}
    for date_text, keys in history.items():
        try:
            date_value = datetime.date.fromisoformat(date_text)
        except Exception:
            continue
        if cutoff <= date_value <= TODAY:
            pruned[date_text] = sorted(set(keys))
    return pruned

def seed_seen_history_from_outputs(history):
    """Merge keys from past digests using CURRENT key algorithms.

    Always re-collect from markdown so upgraded signatures (slug_sig /
    title_core_sig) backfill older history that was saved under old formats.
    Existing keys are kept and merged to avoid losing in-run-only signals.
    """
    history = dict(history or {})
    for path in iter_output_files('CentralAsia_*_*.md'):
        date_value = parse_date_from_output_name(path)
        if not date_value or date_value == TODAY:
            continue
        if (TODAY - date_value).days > SEEN_HISTORY_DAYS:
            continue
        date_text = str(date_value)
        keys = set(history.get(date_text, []))
        keys.update(collect_history_keys_from_markdown(path))
        if keys:
            history[date_text] = sorted(keys)
    return prune_seen_history(history)

def load_seen_history():
    history = {}
    if SEEN_HISTORY_FILE.exists():
        try:
            history = json.loads(SEEN_HISTORY_FILE.read_text(encoding='utf-8'))
        except Exception:
            history = {}
    return seed_seen_history_from_outputs(history)

def collect_prior_internal_review_keys():
    keys = set()
    for path in iter_output_files('CentralAsia_Internal_Review_*.md'):
        date_value = parse_internal_review_date_from_name(path)
        if not date_value or date_value == TODAY:
            continue
        if (TODAY - date_value).days > SEEN_HISTORY_DAYS:
            continue
        keys.update(collect_history_keys_from_markdown(path))
    return keys

def prior_seen_keys(history):
    keys = set()
    today_text = str(TODAY)
    for date_text, date_keys in history.items():
        if date_text == today_text:
            continue
        keys.update(date_keys)
    return keys

def save_seen_history(history, published_items):
    history = prune_seen_history(history)
    # A rerun replaces today's digest. Do not permanently consume items that
    # appeared only in an earlier, superseded run of the same day's file.
    today_keys = set()
    for item in published_items:
        today_keys.update(item_history_keys(item))
    history[str(TODAY)] = sorted(today_keys)
    atomic_write_json(SEEN_HISTORY_FILE, history)

def load_daily_selection_cache(allow_pipeline_mismatch=False):
    """Keep qualified same-day reads stable across transient source failures."""
    cache_path = find_output_file(DAILY_SELECTION_CACHE_FILE)
    if not cache_path.exists():
        return []
    try:
        payload = json.loads(cache_path.read_text(encoding='utf-8'))
    except Exception:
        return []
    if not isinstance(payload, dict):
        return []
    if payload.get('date') != str(TODAY):
        return []
    pipeline_mismatch = payload.get('pipeline_version') != PIPELINE_VERSION
    if pipeline_mismatch and not allow_pipeline_mismatch:
        return []
    items = payload.get('items', [])
    loaded = [dict(item) for item in items if isinstance(item, dict)]
    if pipeline_mismatch:
        for item in loaded:
            item['stale_pipeline_cache'] = True
    return loaded

def save_daily_selection_cache(published_items):
    payload = {
        'date': str(TODAY),
        'pipeline_version': PIPELINE_VERSION,
        'items': list(published_items or []),
    }
    atomic_write_json(DAILY_SELECTION_CACHE_FILE, payload, default=str)


def replay_saved_render():
    """Restore the exact saved edition for a date without touching the network."""
    render_path = find_output_file(DAILY_RENDER_CACHE_FILE)
    if not render_path.exists():
        raise SystemExit(
            'No saved render is available for ' + str(TODAY) + ': '
            + str(render_path)
        )
    rendered_markdown = render_path.read_text(encoding='utf-8')
    atomic_write_text(OUTPUT_FILE, rendered_markdown)
    print('Replayed saved edition without network access: ' + str(OUTPUT_FILE))


def rescreen_saved_selection():
    global TRANSLATION_NETWORK_ALLOWED
    previous = TRANSLATION_NETWORK_ALLOWED
    TRANSLATION_NETWORK_ALLOWED = False
    try:
        _rescreen_saved_selection()
    finally:
        TRANSLATION_NETWORK_ALLOWED = previous


def _rescreen_saved_selection():
    global TRANSLATE_CACHE
    TRANSLATE_CACHE = load_translation_cache()
    cached_items = load_daily_selection_cache(allow_pipeline_mismatch=True)
    summary_mismatch_cleared = 0
    for item in cached_items:
        if summary_context_mismatch(item.get('title', ''), item.get('summary', '')):
            item['summary'] = ''
            item['summary_mismatch'] = True
            item['summary_enriched'] = False
            summary_mismatch_cleared += 1
        refresh_item_evidence(item)
    public_items = [
        item for item in cached_items
        if not is_publication_risky(item)
        and not is_public_low_value(item)
        and not is_public_simple_news(item)
        and not is_institute_soft_content(item)
        and is_research_grade_public_item(item)
    ]
    public_items.sort(key=research_selection_sort_key)
    public_items, same_run_skipped, _ = drop_history_duplicate_items(public_items, set())
    public_items = diversify_ranked_items(
        public_items,
        min(15, max(TARGET_PUBLIC_RECOMMENDATIONS, MIN_PUBLIC_RECOMMENDATIONS)),
        min_unique_sources=min(MIN_PUBLIC_SOURCE_DIVERSITY, len(public_items)),
        max_per_source=MAX_PUBLIC_ITEMS_PER_SOURCE,
        max_academic_items=MAX_PUBLIC_ACADEMIC_ITEMS,
    )
    cats = {
        'think_tank': [], 'pol_sec': [], 'econ': [], 'diplomacy': [],
        'news': [], 'ru': [], 'local': [], 'cn': [],
    }
    for item in public_items:
        cats[categorize_item(item)].append(item)
    audit_payload = {}
    try:
        audit_path = find_output_file(SELECTION_AUDIT_FILE)
        audit_payload = json.loads(audit_path.read_text(encoding='utf-8'))
    except Exception:
        audit_payload = {}
    funnel = audit_payload.get('funnel', {}) if isinstance(audit_payload, dict) else {}
    cross_day_skipped = int(funnel.get('cross_day_skipped', 0) or 0)
    deep_focus = [item for item in public_items if is_deep_item(item)]
    policy_focus = [item for item in public_items if is_policy_data_item(item)]
    lines, published_items = render_researcher_link_digest(
        public_items, deep_focus, policy_focus, cats,
        {}, {}, [], [], [], cross_day_skipped, [], [], [],
        rescreen_source_count=len(cached_items),
        sino_watch_stats=load_sino_watch_stats(),
    )
    rendered_markdown = '\n'.join(lines)
    atomic_write_text(OUTPUT_FILE, rendered_markdown)
    atomic_write_text(DAILY_RENDER_CACHE_FILE, rendered_markdown)
    atomic_write_json(RESCREEN_AUDIT_FILE, {
        'pipeline_version': PIPELINE_VERSION,
        'date': str(TODAY),
        'mode': 'offline_rescreen',
        'source_selection_cache_items': len(cached_items),
        'retained_public_items': len(published_items),
        'cross_day_skipped': cross_day_skipped,
        'same_run_skipped': same_run_skipped,
        'summary_mismatch_cleared': summary_mismatch_cleared,
        'items': [selection_audit_item(item, rank) for rank, item in enumerate(published_items, start=1)],
        'note': '本文件仅记录离线重筛结果，不覆盖正常联网运行的选择审计、历史去重和当日候选缓存。',
    })
    print('Rescreened saved same-day selection without network access: ' + str(OUTPUT_FILE))
    print('Retained public items: ' + str(len(published_items)))


def same_day_anchor_identity_keys(item):
    """Stable identities used only to preserve qualified selections on same-day reruns."""
    keys = set()
    link = normalize_history_link(item.get('link', ''))
    if link:
        keys.add('url:' + link)
    normalized = normalize_key(item)
    if normalized:
        keys.add('item:' + normalized)
    title_key = title_core_signature_key(item.get('title', ''))
    if title_key:
        keys.add(title_key)
    return keys


def mark_same_day_anchors(items, cached_items):
    """Mark live variants that correspond to the prior qualified same-day selection."""
    anchor_ranks = {}
    for rank, cached in enumerate(cached_items or []):
        for key in same_day_anchor_identity_keys(cached):
            anchor_ranks[key] = min(rank, anchor_ranks.get(key, rank))
    marked = 0
    for item in items or []:
        ranks = [
            anchor_ranks[key]
            for key in same_day_anchor_identity_keys(item)
            if key in anchor_ranks
        ]
        if not ranks:
            continue
        item['same_day_anchor'] = True
        item['same_day_anchor_rank'] = min(ranks)
        marked += 1
    return marked


def same_day_anchor_sort_key(item):
    if item.get('same_day_anchor'):
        return (0, int(item.get('same_day_anchor_rank', 9999) or 0))
    return (1, 9999)


def append_project_collaboration_note(lines):
    """Keep the open-source invitation visible without competing with readings."""
    lines.append('项目协作：本简报项目已在 GitHub 开源，欢迎研究者使用、反馈并贡献来源适配器、筛选规则和测试：['
                 + GITHUB_REPOSITORY_URL.rsplit('/', 1)[-1] + '](' + GITHUB_REPOSITORY_URL + ')。请勿上传文章原文、个人凭据、缓存或历史日报。')


def selection_quality_evidence(item):
    evidence = []
    if has_verifiable_publication_time(item):
        evidence.append('可核验发布时间或报告年份')
    if has_strong_central_asia_anchor(item):
        evidence.append('标题/摘要/正文含强中亚锚点')
    if item.get('enriched') or item.get('summary_enriched'):
        evidence.append('已抓取原文页面并富集摘要')
    if int(item.get('word_count', 0) or 0) >= 700:
        evidence.append('原文正文达到长文阈值')
    if item.get('source_type') == 'academic_paper' or item.get('academic_quality'):
        evidence.append('通过白名单学术论文门禁')
    if is_report_grade_item(item) or item.get('source_type') == 'institution_publication':
        evidence.append('机构报告/研究出版物形态')
    if item.get('access_status') == 'open':
        evidence.append('公开全文或正文可访问')
    if item.get('same_day_anchor'):
        evidence.append('同日合格选择锚点')
    return evidence


def selection_audit_item(item, rank):
    return {
        'rank': rank,
        'title': clean_text(item.get('title', '')),
        'source': clean_text(item.get('source', '')),
        'publisher': clean_text(item.get('publisher', '') or deep_discovery_publisher(item.get('source', ''))),
        'canonical_source': canonical_source_name(item.get('publisher', '') or item.get('source', '')),
        'link': clean_text(item.get('link', '')),
        'published': clean_text(item.get('published', '')),
        'publication_year': item.get('publication_year'),
        'date_precision': clean_text(item.get('date_precision', '')),
        'publication_authors': clean_text(item.get('publication_authors', '')),
        'source_type': clean_text(item.get('source_type', '')),
        'source_tier': int(item.get('source_tier', 3) or 3),
        'access_status': clean_text(item.get('access_status', 'unknown')),
        'content_type': clean_text(item.get('content_type', '')),
        'document_form': clean_text(item.get('document_form', '')),
        'evidence_type': clean_text(item.get('evidence_type', '')),
        'research_function': clean_text(item.get('research_function', '')),
        'geography_scope': list(item.get('geography_scope', []) or []),
        'tags': item_public_tags(item),
        'priority_topics': list(item.get('priority_topics', []) or []),
        'scores': {
            'priority': item.get('priority_score', 0),
            'depth': item.get('depth_score', 0),
            'research': item.get('research_score', 0),
            'policy_data': item.get('policy_data_score', 0),
            'central_asia': item.get('core_score', 0),
            'keywords': item.get('kw_score', 0),
        },
        'word_count': int(item.get('word_count', 0) or 0),
        'academic_venue': clean_text(item.get('academic_venue', '')),
        'academic_authors': list(item.get('academic_authors', []) or []),
        'same_day_anchor': bool(item.get('same_day_anchor')),
        'quality_evidence': selection_quality_evidence(item),
        'mechanism_reading': mechanism_reading_for_item(item),
    }


def write_selection_audit(
    published_items,
    *,
    all_items,
    relevant,
    deduped,
    internal_review_items,
    cross_day_skipped,
    same_run_skipped,
):
    payload = {
        'pipeline_version': PIPELINE_VERSION,
        'date': str(TODAY),
        'runtime': {
            'stable_mode': STABLE_MODE,
            'replay': RUNTIME.replay,
            'translation_enabled': RUNTIME.translation_enabled,
            'verify_tls': RUNTIME.verify_tls,
            'openalex_api_key_configured': bool(RUNTIME.openalex_api_key),
            'crossref_mailto_configured': bool(RUNTIME.crossref_mailto),
        },
        'funnel': {
            'fetched': len(all_items),
            'central_asia_relevant': len(relevant),
            'public_pool_after_gates': len(deduped),
            'published': len(published_items),
            'internal_review': len(internal_review_items),
            'cross_day_skipped': cross_day_skipped,
            'same_run_skipped': same_run_skipped,
        },
        'items': [selection_audit_item(item, index) for index, item in enumerate(published_items, start=1)],
    }
    atomic_write_json(SELECTION_AUDIT_FILE, payload, default=str)

def repair_mojibake(text):
    """Repair common UTF-8-as-Latin-1 corruption without touching valid text."""
    if not text or not isinstance(text, str):
        return text
    # Cyrillic UTF-8 decoded as Latin-1 typically contains repeated Ã/Ð/Ñ
    # markers. Require a clear density signal before attempting reversal.
    markers = sum(text.count(ch) for ch in ('Ã', 'Â', 'Ð', 'Ñ', 'â', '�'))
    if markers < 2:
        return text
    try:
        repaired = text.encode('latin1').decode('utf-8')
    except (UnicodeEncodeError, UnicodeDecodeError):
        return text
    # Accept only if the corruption markers materially decrease.
    new_markers = sum(repaired.count(ch) for ch in ('Ã', 'Â', 'Ð', 'Ñ', 'â', '�'))
    return repaired if new_markers < markers else text


def clean_text(text):
    if not text:
        return ''
    if isinstance(text, (list, tuple, set)):
        text = '; '.join(clean_text(value) for value in text if value)
    elif isinstance(text, dict):
        text = '; '.join(clean_text(value) for value in text.values() if value)
    else:
        text = str(text)
    text = repair_mojibake(text)
    text = BeautifulSoup(text, 'lxml').get_text(' ')
    text = unescape(text)
    # A few Drupal/search pages emit replacement characters for curly
    # apostrophes and en dashes even when the declared charset is UTF-8.
    text = re.sub(r'��(?=[st]\b)', "'", text)
    text = re.sub(r'(?<=\w)�C(?=\w)', '–', text)
    text = text.replace('�', '')
    text = re.sub(r'\s+', ' ', text).strip()
    return text

SOURCE_BOILERPLATE_PATTERNS = [
    r'\bThe Astana Times provides news and information from Kazakhstan and around the world\.?\s*',
    r'\bASTANA\b\s*[-–—:|?]\s*',
    # Strip publisher brand suffixes so "Central Asia-Caucasus Analyst" in titles
    # does not fake a Central Asia content anchor.
    r'\s*[-–—|]\s*Central Asia-Caucasus Analyst\b.*$',
    r'\s*[-–—|]\s*The Times Of Central Asia\b.*$',
    r'\s*[-–—|]\s*The Diplomat(?:\s*[–—-]\s*Asia-Pacific)?\b.*$',
    r'\s*[-–—|]\s*Eurasianet\b.*$',
    r'\s*[-–—|]\s*The Conversation\b.*$',
    r'\s*[-–—|]\s*Radio Free Europe(?:/Radio Liberty)?\b.*$',
]

def strip_source_boilerplate(text):
    text = clean_text(text)
    for pattern in SOURCE_BOILERPLATE_PATTERNS:
        text = re.sub(pattern, ' ', text, flags=re.IGNORECASE)
    return clean_text(text)

def link_relevance_text(link):
    parsed = urllib.parse.urlparse(link or '')
    path = urllib.parse.unquote(parsed.path or '')
    path = path.replace('-', ' ').replace('_', ' ')
    return clean_text(path)

def normalize_key(item):
    link = (item.get('link') or '').split('#')[0].split('?')[0].rstrip('/')
    title = re.sub(r'\W+', '', (item.get('title') or '').lower())
    return link or title

def normalize_history_link(link):
    return (link or '').strip().split('#')[0].split('?')[0].rstrip('/')

def normalize_title_key(title):
    return re.sub(r'\W+', '', clean_text(title or '').lower())

GENERIC_HISTORY_SLUGS = {
    'news', 'article', 'articles', 'analysis', 'publication', 'publications',
    'en', 'ru', 'uz', 'kz', 'kg', 'tj', 'tm', 'world', 'asia', 'index',
    'index.html', 'main',
}

HISTORY_TITLE_STOPWORDS = {
    'the', 'and', 'for', 'with', 'from', 'into', 'onto', 'about', 'over',
    'under', 'amid', 'after', 'before', 'this', 'that', 'will', 'has',
    'have', 'had', 'was', 'were', 'are', 'its', 'his', 'her', 'their',
    'president', 'minister', 'ministry', 'republic', 'official', 'news',
    'jan', 'january', 'feb', 'february', 'mar', 'march', 'apr', 'april',
    'may', 'jun', 'june', 'jul', 'july', 'aug', 'august', 'sep', 'sept',
    'september', 'oct', 'october', 'nov', 'november', 'dec', 'december',
    # Publisher / syndication brands that differ across reposts of the same piece.
    'eurasianet', 'eurasia', 'review', 'diplomat', 'conversation',
    'cacianalyst', 'analyst', 'cabar', 'novastan', 'jamestown',
    'analysis', 'commentary', 'op-ed', 'oped', 'feature',
    'times', 'astana', 'radio', 'liberty', 'google',
}

def link_history_keys(link):
    keys = set()
    normalized = normalize_history_link(link)
    if not normalized:
        return keys
    keys.add('url:' + normalized)
    parsed = urllib.parse.urlparse(normalized)
    domain = parsed.netloc.lower()
    if domain.startswith('www.'):
        domain = domain[4:]
    path = parsed.path.rstrip('/').lower()
    if domain and path:
        keys.add('url_path:' + domain + path)
        parts = [part for part in path.split('/') if part]
        if parts:
            slug = parts[-1]
            if len(slug) >= 4 and slug not in GENERIC_HISTORY_SLUGS:
                keys.add('url_slug:' + domain + '/' + slug)
    return keys

def strip_leading_date_from_title(title):
    text = clean_text(title or '').strip().lower()
    if not text:
        return ''
    month_pattern = '|'.join(MONTH_NAME_TO_NUMBER)
    text = re.sub(r'^\s*\d{1,2}\s+(' + month_pattern + r')\.?\s*[-–—:|]?\s+', '', text, flags=re.IGNORECASE)
    text = re.sub(r'^\s*(' + month_pattern + r')\.?\s+\d{1,2}\s*[-–—:|]?\s+', '', text, flags=re.IGNORECASE)
    text = re.sub(r'^\s*\d{1,2}\s*月\s*\d{0,2}\s*日?\s*[-–—:|]?\s*', '', text)
    text = re.sub(r'^\s*\d{4}[-/.]\d{1,2}[-/.]\d{1,2}\s*[-–—:|]?\s*', '', text)
    text = re.sub(r'^\s*\d{1,2}[-/.]\d{1,2}(?:[-/.]\d{2,4})?\s*[-–—:|]?\s*', '', text)
    return clean_text(text)

def clean_history_title(title):
    """Normalize titles for cross-publisher dedupe (strip dates and outlet brands)."""
    text = strip_source_boilerplate(title or '')
    text = strip_leading_date_from_title(text)
    # Drop trailing " - Publisher Name" / " | Publisher Name".
    text = re.sub(r'\s*[-–—|]\s*[A-Za-z][A-Za-z0-9 .,&/\-]{2,80}$', '', text)
    # Drop leading format labels.
    text = re.sub(r'^(news analysis|analysis|expert views|commentary|feature)\s*[:：\-]\s*', '', text, flags=re.I)
    return clean_text(text)

def title_signature_tokens(title):
    text = clean_history_title(title)
    if not text:
        return []
    tokens = re.findall(r'[a-zA-Z][a-zA-Z0-9-]{2,}|[А-Яа-яЁёӘәҒғҚқҢңӨөҰұҮүҺһІіЎўҲҳ]{3,}|[\u4e00-\u9fff]{2,}', text.lower())
    filtered = []
    for token in tokens:
        token = token.strip('-')
        if not token or token in HISTORY_TITLE_STOPWORDS or token.isdigit():
            continue
        # Split hyphenated compounds for more stable signatures.
        if '-' in token:
            parts = [p for p in token.split('-') if p and p not in HISTORY_TITLE_STOPWORDS and len(p) >= 3]
            filtered.extend(parts)
        else:
            filtered.append(token)
    # unique preserve semantic content; sort for stable key
    return sorted(set(filtered))

def title_signature_key(title):
    unique_tokens = title_signature_tokens(title)
    if len(unique_tokens) < 4:
        return ''
    return 'title_sig:' + ' '.join(unique_tokens[:14])

def title_core_signature_key(title):
    """Publisher-agnostic signature used to catch syndicated reposts."""
    unique_tokens = title_signature_tokens(title)
    if len(unique_tokens) < 4:
        return ''
    # Prefer the densest content tokens; ignore residual brand fragments.
    return 'title_core_sig:' + ' '.join(unique_tokens[:10])

def link_slug_signature_key(link):
    """Match same story when reposted on another domain with similar slug."""
    normalized = normalize_history_link(link)
    if not normalized:
        return ''
    parsed = urllib.parse.urlparse(normalized)
    path = urllib.parse.unquote(parsed.path or '').rstrip('/').lower()
    if not path:
        return ''
    slug = path.split('/')[-1]
    if not slug or slug in GENERIC_HISTORY_SLUGS:
        return ''
    slug = re.sub(r'^\d{6,8}-', '', slug)  # leading date like 16072026-
    slug = re.sub(r'^(news-analysis|analysis|expert-views|commentary)-', '', slug)
    slug = re.sub(r'-(analysis|commentary|feature|html?)$', '', slug)
    parts = [p for p in re.split(r'[-_]+', slug) if p and p not in HISTORY_TITLE_STOPWORDS and not p.isdigit() and len(p) >= 3]
    parts = sorted(set(parts))
    if len(parts) < 4:
        return ''
    return 'slug_sig:' + ' '.join(parts[:12])


def document_family_key(link):
    """Return a verified publisher-specific identity for language editions."""
    normalized = normalize_history_link(link).lower()
    if not normalized:
        return ''
    for marker, family in CROSS_LANGUAGE_DOCUMENT_FAMILIES.items():
        if marker in normalized:
            return 'family:' + family
    return ''


def title_history_keys(title):
    keys = set()
    cleaned = clean_history_title(title)
    title_key = normalize_title_key(cleaned or title)
    if title_key:
        keys.add('title:' + title_key)
    core_key = normalize_title_key(cleaned)
    if core_key and core_key != title_key and len(core_key) >= 8:
        keys.add('title_core:' + core_key)
    signature = title_signature_key(title)
    if signature:
        keys.add(signature)
    core_sig = title_core_signature_key(title)
    if core_sig:
        keys.add(core_sig)
    return keys

def item_history_keys(item):
    keys = set()
    family_key = document_family_key(item.get('link', ''))
    if family_key:
        keys.add(family_key)
    edition_id = clean_text(item.get('edition_id', ''))
    versioned_stable_url = item.get('versioned_stable_url') is True
    if edition_id and versioned_stable_url:
        normalized_link = normalize_history_link(item.get('link', ''))
        if normalized_link:
            keys.add('edition_url:' + normalized_link + ':' + edition_id.lower())
        title_key = normalize_title_key(item.get('title', ''))
        if title_key:
            keys.add('edition_title:' + edition_id.lower() + ':' + title_key)
    else:
        keys.update(link_history_keys(item.get('link', '')))
        keys.update(title_history_keys(item.get('title', '')))
    slug_sig = '' if versioned_stable_url else link_slug_signature_key(item.get('link', ''))
    if slug_sig:
        keys.add(slug_sig)
    return keys

def exact_history_link_keys(item):
    """Return only exact normalized URL identities for post-resolution checks."""
    edition_id = clean_text(item.get('edition_id', ''))
    if edition_id and item.get('versioned_stable_url') is True:
        normalized_link = normalize_history_link(item.get('link', ''))
        return ({'edition_url:' + normalized_link + ':' + edition_id.lower()}
                if normalized_link else set())
    return {
        key for key in link_history_keys(item.get('link', ''))
        if key.startswith('url:') or key.startswith('url_path:')
    }


def drop_history_duplicate_items(items, prior_keys, current_keys=None, skipped_sink=None, exact_link_only=False):
    """Drop items whose history keys collide with prior days or this pass.

    The initial pass uses title and slug signatures to catch syndicated copies.
    After Google News resolution, however, title cleaning can introduce broad
    fuzzy collisions. At that stage only an exact resolved URL is decisive.
    """
    current_keys = set(current_keys or [])
    kept = []
    skipped = 0
    for item in items or []:
        item_keys = exact_history_link_keys(item) if exact_link_only else item_history_keys(item)
        if item_keys & prior_keys or item_keys & current_keys:
            skipped += 1
            if skipped_sink is not None:
                skipped_sink.append(item)
            continue
        current_keys.update(item_keys)
        kept.append(item)
    return kept, skipped, current_keys


MONTH_NAME_TO_NUMBER = {
    'january': 1, 'jan': 1,
    'february': 2, 'feb': 2,
    'march': 3, 'mar': 3,
    'april': 4, 'apr': 4,
    'may': 5,
    'june': 6, 'jun': 6,
    'july': 7, 'jul': 7,
    'august': 8, 'aug': 8,
    'september': 9, 'sep': 9, 'sept': 9,
    'october': 10, 'oct': 10,
    'november': 11, 'nov': 11,
    'december': 12, 'dec': 12,
}

def safe_date(year, month, day):
    try:
        return datetime.date(int(year), int(month), int(day))
    except Exception:
        return None

def parse_date_text(text):
    text = clean_text(text)
    if not text:
        return None
    normalized = text.replace('年', '-').replace('月', '-').replace('日', ' ')
    iso_match = re.search(r'\b(20\d{2})[-/.](0?[1-9]|1[0-2])[-/.](0?[1-9]|[12]\d|3[01])(?=\D|$)', normalized)
    if iso_match:
        return safe_date(*iso_match.groups())
    path_match = re.search(r'/(20\d{2})/(0?[1-9]|1[0-2])/(0?[1-9]|[12]\d|3[01])(?:/|$)', normalized)
    if path_match:
        return safe_date(*path_match.groups())
    slash_date_match = re.search(r'\b(0?[1-9]|[12]\d|3[01])/(0?[1-9]|[12]\d|3[01])/(20\d{2})\b', normalized)
    if slash_date_match:
        first, second, year = slash_date_match.groups()
        day_first = safe_date(year, second, first)
        month_first = safe_date(year, first, second)
        plausible = [date for date in [day_first, month_first] if date and date <= TODAY + datetime.timedelta(days=1)]
        if len(plausible) == 1:
            return plausible[0]
        if plausible:
            # Archive/search pages normally lead with their newest material.
            return max(plausible)
    day_first_match = re.search(r'\b(0?[1-9]|[12]\d|3[01])[-.](0?[1-9]|1[0-2])[-.](20\d{2})\b', normalized)
    if day_first_match:
        day, month, year = day_first_match.groups()
        return safe_date(year, month, day)
    month_match = re.search(
        r'\b(' + '|'.join(MONTH_NAME_TO_NUMBER) + r')\.?\s+(0?[1-9]|[12]\d|3[01]),?\s+(20\d{2})\b',
        normalized,
        re.IGNORECASE,
    )
    if month_match:
        month_name, day, year = month_match.groups()
        return safe_date(year, MONTH_NAME_TO_NUMBER[month_name.lower().rstrip('.')], day)
    reverse_month_match = re.search(
        r'\b(0?[1-9]|[12]\d|3[01])\s+(' + '|'.join(MONTH_NAME_TO_NUMBER) + r')\.?,?\s+(20\d{2})\b',
        normalized,
        re.IGNORECASE,
    )
    if reverse_month_match:
        day, month_name, year = reverse_month_match.groups()
        return safe_date(year, MONTH_NAME_TO_NUMBER[month_name.lower().rstrip('.')], day)
    month_no_year_match = re.search(
        r'\b(' + '|'.join(MONTH_NAME_TO_NUMBER) + r')\.?\s+(0?[1-9]|[12]\d|3[01])\b',
        normalized,
        re.IGNORECASE,
    )
    if month_no_year_match:
        month_name, day = month_no_year_match.groups()
        return safe_date(TODAY.year, MONTH_NAME_TO_NUMBER[month_name.lower().rstrip('.')], day)
    reverse_month_no_year_match = re.search(
        r'\b(0?[1-9]|[12]\d|3[01])\s+(' + '|'.join(MONTH_NAME_TO_NUMBER) + r')\.?\b',
        normalized,
        re.IGNORECASE,
    )
    if reverse_month_no_year_match:
        day, month_name = reverse_month_no_year_match.groups()
        return safe_date(TODAY.year, MONTH_NAME_TO_NUMBER[month_name.lower().rstrip('.')], day)
    return None

def parse_item_published_date(item):
    published = clean_text(item.get('published', ''))
    if clean_text(item.get('date_precision', '')).lower() == 'month':
        month_match = re.fullmatch(r'(20\d{2})-(0[1-9]|1[0-2])', published)
        # Compare from the earliest possible day; never render an invented day.
        return safe_date(*month_match.groups(), 1) if month_match else None
    if published:
        try:
            return datetime.datetime.fromisoformat(published.replace('Z', '+00:00')).date()
        except Exception:
            pass
        try:
            return parsedate_to_datetime(published).date()
        except Exception:
            pass
        parsed = parse_date_text(published)
        if parsed:
            return parsed
    return parse_date_text(
        item.get('title', '') + ' ' +
        item.get('summary', '') + ' ' +
        item.get('link', '')
    )

def parse_item_publication_year(item):
    """Return a verified publication year without inventing a calendar date."""
    for key in ['publication_year', 'published_year']:
        raw = clean_text(item.get(key, ''))
        if re.fullmatch(r'20\d{2}', raw):
            year = int(raw)
            if 2000 <= year <= TODAY.year + 1:
                return year
    item_date = parse_item_published_date(item)
    return item_date.year if item_date else None

def has_verifiable_publication_time(item):
    return bool(parse_item_published_date(item) or parse_item_publication_year(item))

def item_age_days(item):
    """Comparable age for gates; year-only reports retain year precision."""
    item_date = parse_item_published_date(item)
    if item_date:
        return (TODAY - item_date).days
    year = parse_item_publication_year(item)
    if year is None:
        return None
    return (TODAY.year - year) * 365

def infer_date_from_context(*parts):
    return parse_date_text(' '.join(clean_text(part) for part in parts if part))


def publication_year_from_url(url):
    """Read an explicit archive year from a URL path without inventing a day."""
    path = urllib.parse.urlsplit(clean_text(url)).path
    matches = re.findall(r'/(20\d{2})(?:/|$)', path)
    if not matches:
        return None
    year = int(matches[-1])
    return year if 2000 <= year <= TODAY.year + 1 else None

def detect_lang(text, language_hint=''):
    if re.search(r'[\u4e00-\u9fff]', text or ''):
        return 'zh'
    hints = set((language_hint or '').lower().split('/')) & {'en', 'ru', 'kk', 'ky', 'uz', 'tg', 'tk', 'tr', 'fa'}
    if len(hints) == 1:
        return next(iter(hints))
    # Tajik shares ҳ/қ with Uzbek; its distinct letters and common words must
    # be checked first. Mixed source labels are constraints, never API codes.
    if re.search(r'[ҶҷӢӣӮӯ]|\b(?:дар|марзи|молҳо|ҳосили|сокинон)\b', text or '', re.I):
        return 'tg'
    if 'ky' in hints and re.search(r'[ҢңӨөҮү]', text or ''):
        return 'ky'
    if re.search(r'\b(o[ʻ’\'`]?zbekiston|toshkent|qarshi|islohot|qonun|vazir|prezidenti)\b', text or '', re.IGNORECASE):
        return 'uz'
    if re.search(r'[ЎўҲҳ]', text or ''):
        return 'uz'
    if re.search(r'\b(türk\w*|dünyas\w*|şahdamar\w*|asya\w*|kafkasya\w*|özbek\w*|diplomas\w*|cumhurbaşkan\w*|başkan\w*|güvenlik\w*|konsey\w*|değerlendir\w*|dönüşüm\w*|pozisyon\w*|ortaya\w*|çıkış\w*|ziyaret\w*|anlaşma\w*|zafer\w*|genişlet\w*)\b', text or '', re.IGNORECASE):
        return 'tr'
    if re.search(r'[ӘәҒғҚқҢңӨөҰұҮүҺһІі]', text or ''):
        return 'kk'
    if re.search(r'[\u0400-\u04ff]', text or ''):
        return 'ru'
    return 'en'

MANUAL_TRANSLATION_RULES = [
    (
        ['ankasam başkanı', 'güvenlik konseyi', 'değerlendirdi'],
        'ANKASAM主席Mehmet Seyfettin Erol教授在《Inbusiness.kz》评估了哈萨克斯坦安全委员会的转型及新关键职位的出现',
    ),
    (
        ['türk dünyasının yeni şahdamarı', 'genişletilmiş hazar havzası', 'özbek diplomasisinin'],
        '突厥世界的新生命线：从中亚延伸至高加索的扩展里海盆地与乌兹别克斯坦外交35周年的胜利',
    ),
    (
        ['контрольный выстрел', 'швейн', 'кыргызстан'],
        '补枪：俄罗斯如何压垮吉尔吉斯斯坦服装业',
    ),
    (
        ['төраға ауыстыру', 'жасылдар партия'],
        '更换主席、批评“阿迪列特”：绿党代表大会如何举行？',
    ),
    (
        ['ресейдегі нысандарға дрон', 'қазақстаннан'],
        '阿斯塔纳否认有关无人机从哈萨克斯坦飞向俄罗斯境内目标的报道',
    ),
    (
        ['ўзбекистоннинг коррупцияга қарши ислоҳоти'],
        '乌兹别克斯坦反腐改革正获得国际层面的评价',
    ),    (
        ['recommendations for scaling-up nature-based solutions', 'resilient landscapes', 'central asia'],
        '扩大中亚韧性景观中基于自然的解决方案应用：政策建议',
    ),
]

MANUAL_SUMMARY_TRANSLATION_RULES = [
    (
        ['central asia', 'urban map is changing fast', 'trade diversification'],
        '中亚的城市地图正在迅速变化。贸易多元化、年轻人口和快速数字化正在把主要城市转变为重要市场。塔什干、比什凯克和杜尚别正在现代化，奇姆肯特和撒马尔罕也在扩大其经济与文化作用。',
    ),
    (
        ['key takeaways', 'secondary sanctions threaten central asia', 'iran as a southern'],
        '报告指出，特朗普8月19日宣布的“经济D日”和美国财政部长贝森特8月24日宣布的“经济弃儿行动”带来的次级制裁，可能威胁中亚国家把伊朗作为南向通道的使用空间，并波及伊朗境内的公路、铁路、港口、保险和银行服务。',
    ),
    (
        ['настоящей работе', 'ранними браками', 'кыргызстане'],
        '本文对吉尔吉斯斯坦早婚状况进行了最新分析，讨论其成因、社会后果及相关政策应对。',
    ),
    (
        ['shrinking caspian', 'western kazakhstan', 'official media'],
        '文章把阿克套、阿特劳附近哈萨克斯坦浅水大陆架的里海萎缩与咸海灾难相比较，并指出官方媒体持续强调跨里海运输走廊，但港口仍需反复疏浚。西哈萨克斯坦作为石油出口和财政贡献地区，同时面临贫困、健康压力与国家关注不足等结构性问题。',
    ),
    (
        ['trans-caspian fiber-optic cable', "russia's grip on central asia's internet", 'commercial service'],
        '跨里海光纤电缆已完成阿塞拜疆与哈萨克斯坦之间难度最高的海底段，下一阶段将推进沿岸接入和陆上网络衔接，计划于2026年底投入商业运营。该项目将增强中亚网络连接的多元化，并减少区域互联网基础设施对俄罗斯通道的依赖。',
    ),
    (
        ['an assessment of president sadyr japarov', 'head of the security services', 'economic dependence on china'],
        '访谈评估萨德尔·扎帕罗夫执政时期的政治变化，重点讨论安全部门负责人被免职后的权力调整、2027年选举前景以及吉尔吉斯斯坦对华经济依赖上升等问题。',
    ),
    (
        ['2023 жылғы қаңтарда', 'kazakhstan futures', '2050'],
        '2023年1月，Oxus Society在美国驻哈萨克斯坦大使馆公共事务部门资助下启动为期一年的“哈萨克斯坦未来”项目，通过系列研讨分析到2050年该国可能面临的社会经济问题、发展机遇与未来情景。',
    ),
]

COUNTRY_TRANSLATION_EXPECTATIONS = [
    (['ўзбекистон', 'узбекистан', 'o‘zbekiston', 'oʻzbekiston', "o'zbekiston", 'uzbekistan'], '乌兹别克'),
    (['қазақстан', 'казахстан', 'kazakhstan'], '哈萨克'),
    (['қырғызстан', 'кыргызстан', 'киргизия', 'kyrgyzstan'], '吉尔吉斯'),
    (['тәжікстан', 'таджикистан', 'tajikistan'], '塔吉克'),
    (['түрікменстан', 'туркменистан', 'turkmenistan'], '土库曼'),
]

CHINA_ORIGINAL_TERMS = ['china', 'chinese', 'қытай', 'китай', 'хитой', '中国', '中國']

def manual_translation_override(text):
    lowered = clean_text(text).lower()
    for required_terms, translation in MANUAL_TRANSLATION_RULES:
        if all(term in lowered for term in required_terms):
            return translation
    return ''


def manual_summary_translation_override(text):
    lowered = clean_text(text).lower()
    for required_terms, translation in MANUAL_SUMMARY_TRANSLATION_RULES:
        if all(term in lowered for term in required_terms):
            return translation
    return ''

def violates_country_translation_sanity(translated, original):
    translated = translated or ''
    original_lowered = (original or '').lower()
    original_mentions_china = any(term in original_lowered for term in CHINA_ORIGINAL_TERMS)
    if '中国' not in translated or original_mentions_china:
        return False
    for original_terms, expected_chinese in COUNTRY_TRANSLATION_EXPECTATIONS:
        if any(term in original_lowered for term in original_terms) and expected_chinese not in translated:
            return True
    return False

def looks_like_source_mixture(translated, original):
    if not translated or not original or not re.search(r'[\u4e00-\u9fff]', translated):
        return False
    original_tokens = {
        token.lower()
        for token in re.findall(r'[^\W_]+', original, flags=re.UNICODE)
        if len(token) >= 3 and not token.isdigit()
    }
    if len(original_tokens) < 5:
        return False
    translated_lowered = translated.lower()
    preserved_tokens = sum(1 for token in original_tokens if token in translated_lowered)
    return preserved_tokens >= 4 and preserved_tokens / len(original_tokens) >= 0.5

def looks_translated(text, original):
    if not text:
        return False
    lowered = text.lower()
    if 'mymemory warning' in lowered or 'available free translations' in lowered:
        return False
    bad_translation_terms = [
        'please contact us', 'contact us for more details',
        '请联系我们', '联系我们了解更多详情',
    ]
    original_lowered = (original or '').lower()
    if any(term in lowered for term in bad_translation_terms) and not any(term in original_lowered for term in bad_translation_terms):
        return False
    if looks_like_source_mixture(text, original):
        return False
    # Transliteration can contain no original-script tokens at all. Preserve
    # acronyms and names, but reject runs of untranslated sentence words.
    for run in re.findall(r'[A-Za-z]+(?:[ \t]+[A-Za-z]+){3,}', text):
        if sum(word[0].islower() for word in run.split()) >= 2:
            return False
    if len(re.findall(r'[\u0400-\u04ff]', text)) >= 12:
        return False
    if (re.search(r'в\s+(?:три|3)\s+раза', original_lowered)
            and re.search(r'урез|сократ|сниз', original_lowered)
            and re.search(r'(?:三|3)次', text)):
        return False
    if violates_country_translation_sanity(text, original):
        return False
    if 'төраға' in original_lowered and '椅子' in text:
        return False
    if 'әділет' in original_lowered and '正义' in text:
        return False
    if 'контрольный выстрел' in original_lowered and '控制镜头' in text:
        return False
    if text.strip() == (original or '').strip():
        return False
    return bool(re.search(r'[\u4e00-\u9fff]', text))

def translation_budget_exhausted():
    if TRANSLATE_CALLS >= MAX_TRANSLATIONS_PER_RUN:
        return True
    if TRANSLATION_STARTED_AT is None:
        return False
    return (time.monotonic() - TRANSLATION_STARTED_AT) >= MAX_TRANSLATION_SECONDS_PER_RUN

def translate_text(text, target_lang='zh-cn', source_lang=''):
    global TRANSLATE_CALLS, TRANSLATION_STARTED_AT
    text = clean_text(text)
    if not text or len(text.strip()) == 0:
        return text
    manual_translation = manual_translation_override(text)
    if manual_translation:
        return manual_translation
    source_lang = detect_lang(text, source_lang)
    if source_lang == 'zh':
        return text
    cache_key = source_lang + '|' + text.strip()
    if cache_key in TRANSLATE_CACHE:
        cached_translation = TRANSLATE_CACHE[cache_key]
        if looks_translated(cached_translation, text):
            return cached_translation
        if TRANSLATION_NETWORK_ALLOWED:
            TRANSLATE_CACHE.pop(cache_key, None)
    if not TRANSLATION_NETWORK_ALLOWED:
        return text
    if TRANSLATION_STARTED_AT is None:
        TRANSLATION_STARTED_AT = time.monotonic()
    if translation_budget_exhausted():
        return text
    translated = ''
    try:
        encoded_text = urllib.parse.quote(text)
        url = 'https://api.mymemory.translated.net/get?q=' + encoded_text + '&langpair=' + source_lang + '|' + target_lang
        req = urllib.request.Request(url, data=None, headers={'User-Agent': 'Mozilla/5.0'})
        TRANSLATE_CALLS += 1
        time.sleep(0.2)
        with urllib.request.urlopen(req, timeout=5) as response:
            data = response.read().decode('utf-8')
            result = jsonmod.loads(data)
            if 'responseData' in result and result['responseData'].get('translatedText'):
                translated = clean_text(result['responseData']['translatedText'])
                if looks_translated(translated, text):
                    TRANSLATE_CACHE[cache_key] = translated
                    return translated
    except Exception:
        pass
    if translation_budget_exhausted():
        return text
    try:
        tl = 'zh-CN'
        params = urllib.parse.urlencode({
            'client': 'gtx',
            'sl': source_lang,
            'tl': tl,
            'dt': 't',
            'q': text,
        })
        url = 'https://translate.googleapis.com/translate_a/single?' + params
        req = urllib.request.Request(url, data=None, headers={'User-Agent': 'Mozilla/5.0'})
        TRANSLATE_CALLS += 1
        time.sleep(0.1)
        with urllib.request.urlopen(req, timeout=5) as response:
            data = response.read().decode('utf-8')
            result = jsonmod.loads(data)
            if result and result[0]:
                translated = clean_text(''.join(part[0] for part in result[0] if part and part[0]))
                if looks_translated(translated, text):
                    TRANSLATE_CACHE[cache_key] = translated
                    return translated
    except Exception:
        pass
    if translation_budget_exhausted():
        return text
    try:
        source = source_lang
        url = 'https://lingva.ml/api/v1/' + source + '/zh/' + urllib.parse.quote(text)
        req = urllib.request.Request(url, data=None, headers={'User-Agent': 'Mozilla/5.0'})
        TRANSLATE_CALLS += 1
        time.sleep(0.1)
        with urllib.request.urlopen(req, timeout=5) as response:
            data = response.read().decode('utf-8')
            result = jsonmod.loads(data)
            translated = clean_text(result.get('translation', ''))
            if looks_translated(translated, text):
                TRANSLATE_CACHE[cache_key] = translated
                return translated
    except Exception:
        pass
    return text

# ================================================================
#  一、中亚五国官方媒体 RSS
# ================================================================
FEEDS = {
    # 哈萨克斯坦
    'Kazinform': ['https://www.kazinform.kz/rss.xml'],
    'Informburo.kz': ['https://informburo.kz/rss.xml'],
    'Tengrinews.kz': ['https://tengrinews.kz/rss.php'],
    'Zakon.kz': ['https://www.zakon.kz/rss/feed.html'],
    'Aktualno.kz': ['https://aktualno.kz/rss'],
    'Nur.kz': ['https://nur.kz/rss/feed.json'],
    'Kazpravda': ['https://kazpravda.kz/rss'],
    'Turbina7.kz': ['https://turbina7.kz/rss'],
    'The Astana Times': ['https://astanatimes.com/feed/'],
    'Vlast.kz': ['https://vlast.kz/feed/'],
    'Kursiv Kazakhstan English': ['https://kz.kursiv.media/en/feed/'],
    # 乌兹别克斯坦
    'UzA': ['https://www.uzA.uz/rss'],
    'Gazeta.uz': ['https://gazeta.uz/uz/rss'],
    'Kun.uz': ['https://kun.uz/rss'],
    'Report.uz': ['https://report.uz/rss'],
    'Dunyoxabarlari.uz': ['https://dunyoxabarlari.uz/rss'],
    'XalqSozi': ['https://xalqsozi.uz/rss'],
    'Zonadaily.uz': ['https://zonadaily.uz/rss'],
    'Podrobno.uz': ['https://podrobno.uz/rss/'],
    'Spot.uz': ['https://www.spot.uz/en/rss/'],
    # 吉尔吉斯斯坦
    'Kabar KG': ['https://kabar.kg/rss'],
    '24.kg': ['https://24.kg/rss'],
    'KgNews': ['https://kgnews.kg/rss'],
    'Asiacenter.kg': ['https://asicenter.kg/rss'],
    'Arna.kg': ['https://arna.kg/rss'],
    'Kyrgyzstan Today': ['https://kgtoday.kg/rss'],
    'AKIpress': ['https://akipress.com/rss/en.rss'],
    'Kloop': ['https://kloop.kg/feed/'],
    # 塔吉克斯坦
    'Khovar TJ': ['https://khovar.tj/rss'],
    'Asia-Plus TJ': ['https://asiaplus.news/tg/feed/'],
    'Somon.tj': ['https://somon.tj/rss'],
    'Ziyo.net': ['https://ziyo.net/rss'],
    'Nahod.tj': ['https://nahod.tj/rss'],
    'Vazhnoe.tj': ['https://vazhnoe.tj/rss'],
    'Avesta TJ': ['https://avesta.tj/feed/'],
    # 土库曼斯坦
    # TDH migrated from tdh.tm to the official tdh.gov.tm domain; the old
    # endpoint consistently failed TLS negotiation, while the new RSS is live.
    'TDH TM': ['https://www.tdh.gov.tm/en/rss.xml'],
    'Tribune.TM': ['https://tribune.tm/rss'],
    'News-tm': ['https://news-tm.com/rss'],
    'Business Turkmenistan': ['https://business.com.tm/rss'],
    # 区域
    'Trend AZ': ['https://en.trend.az/rss.xml'],
    'Day.az': ['https://day.az/feeds/rss'],
}

# ================================================================
#  二、智库与深度分析
# ================================================================
FEEDS.update({
    'CABAR.asia': ['https://cabar.asia/en/feed'],
    'The Times of Central Asia': ['https://timesca.com/feed/'],
    'Carnegie Endowment Central Asia': ['https://carnegieendowment.org/search?search=&f[0]=program%3A1127'],
    'Eurasianet': [
        'https://eurasianet.org/feed',
        'https://www.eurasianet.org/feed',
    ],
    'Central Asia-Caucasus Analyst': ['https://www.cacianalyst.org/?format=feed&type=rss'],
    'Central Asia New Strategies': ['https://www.caspi.net/feed'],
    'Carnegie Endowment': ['https://carnegieendowment.org/feed?lang=en'],
    'CSIS Central Asia': ['https://www.csis.org/feeds/all.xml'],
    'Atlantic Council Central Asia': ['https://www.atlanticcouncil.org/about/feed/'],
    'Stimson Center Eurasia': ['https://www.stimson.org/rss.xml'],
    'Brookings Russia and Eurasia': ['https://www.brookings.edu/feed/'],
    'Chatham House Russia and Eurasia': ['https://www.chathamhouse.org/about-us/rss'],
    'RUSI Central Asia': ['https://www.rusi.org/rss/latest-publications.xml'],
    'ISW': ['https://www.understandingwar.org/rss'],
    'Lowy Interpreter': ['https://www.lowyinstitute.org/international/the-interpreter/rss'],
    'Eurasia Daily Monitor (Jamestown)': ['https://jamestown.org/feed/'],
    'Central Asia Program (Wilson Center)': ['https://www.wilsoncenter.org/blog-post/feed?taxonomy_term=1161'],
    'Central Asia Foundation': ['https://caf.kz/feed'],
    'Open Society Foundations (Central Asia)': ['https://www.soros.org/initiatives/central-asia/feed'],
    'SAIIA': ['https://www.saiia.org.za/?feed=rss2'],
    'RSIS Singapore': ['https://rsis.edu.sg/?feed=rss2'],
    'International Crisis Group Central Asia': ['https://www.crisisgroup.org/rss.xml'],
    'PONARS Eurasia': ['https://www.ponarseurasia.org/feed/'],
    'NISI Kyrgyzstan': ['https://nisi.gov.kg/en/feed/'],
    'Tajik CSR Analytical Articles': ['https://mts.tj/?cat=73&feed=rss2'],
    'Voices on Central Asia': ['https://voicesoncentralasia.org/feed/'],
    'Novastan English': ['https://novastan.org/en/feed/'],
    # P1 2026-07-18: Doubao-aligned deep/business discovery feeds
    'bne IntelliNews Central Asia': ['https://www.intellinews.com/rss/'],
    'Fergana News English': ['https://en.fergana.news/rss.php', 'https://fergana.agency/rss.php'],
    # Kapital.kz retired /rss; /feed is the current site-wide RSS endpoint.
    'Kapital.kz English': ['https://kapital.kz/feed'],
    'Eurasian Research Institute': ['https://www.eurasian-research.org/feed/'],
    'Global Voices Central Asia': ['https://globalvoices.org/-/world/central-asia/feed/'],
    'Caspian Policy Center RSS': ['https://www.caspianpolicy.org/rss.xml'],
    'Oxus Society': ['https://oxussociety.org/feed/'],
    'Central Asia Forum': ['https://www.centralasiaforum.org/feed'],
    'Afghanistan Analysts Network': ['https://www.afghanistan-analysts.org/en/feed/'],
    'ECFR': ['https://ecfr.eu/feed/'],
    'Human Rights Watch': ['https://www.hrw.org/rss'],
    'KAS Central Asia': ['https://www.kas.de/en/web/zentralasien/rss'],
    'GMF': ['https://www.gmfus.org/rss.xml'],
    'The Diplomat Central Asia': ['https://thediplomat.com/tag/central-asia/feed/'],
    'The Diplomat China-Central Asia': ['https://thediplomat.com/tag/china-central-asia/feed/'],
    'Riddle Russia': ['https://ridl.io/feed/'],
    'SWP Berlin': ['https://www.swp-berlin.org/en/publications/rss.xml'],
    'Clingendael': ['https://www.clingendael.org/rss.xml'],
    'EUISS': ['https://www.iss.europa.eu/rss.xml'],
    'OSW Central Asia': ['https://www.osw.waw.pl/en/rss.xml'],
    'EUCAM Policy Briefs RSS': ['https://eucentralasia.eu/category/research-publications/policy-briefs/feed/'],
    # 2026-07-16 deep-source expansion: verified stable RSS for institutes / specialist research outlets.
    'KISI KazISS RSS': ['https://kisi.kz/en/feed/'],
    'Central Asia Program RSS': ['https://centralasiaprogram.org/feed/'],
    'CAPS Unlock RSS': ['https://capsunlock.org/feed/'],
    'ECFR': ['https://ecfr.eu/feed/'],
    'Dialogue Earth': ['https://dialogue.earth/en/feed/'],
    # 2026-07-18 priority deep expansion
    'The Third Pole': ['https://www.thethirdpole.net/en/feed/', 'https://www.thethirdpole.net/feed/'],
    'IWPR Central Asia': ['https://iwpr.net/rss', 'https://iwpr.net/global/rss.xml'],
    'Oxus Society RSS': ['https://oxussociety.org/feed/'],
    'ISRS Uzbekistan': ['https://isrs.uz/en/rss', 'https://isrs.uz/rss'],
    'IISS Online Analysis': ['https://www.iiss.org/online-analysis/rss/', 'https://www.iiss.org/blogs/rss'],
    'The Loop ECPR': ['https://theloop.ecpr.eu/feed/'],
    'E-International Relations': ['https://www.e-ir.info/feed/'],
    'LSE International Development': ['https://blogs.lse.ac.uk/internationaldevelopment/feed/'],
})

# ================================================================
#  三、学术期刊
# ================================================================
FEEDS.update({
    'Central Asian Survey': ['https://www.tandfonline.com/rss/cci20.xml'],
    'Post-Soviet Affairs': ['https://www.tandfonline.com/rss/vpsa20.xml'],
    'Inner Asia': ['https://brill.com/view/journals/innr/innr-overview.xml'],
    'Kritika': ['https://muse.jhu.edu/rss_feed/kritika.xml'],
})

# ================================================================
#  四、国际主流媒体
# ================================================================
FEEDS.update({
    'The Diplomat': ['https://thediplomat.com/feed/'],
    'Foreign Policy': ['https://foreignpolicy.com/feed/'],
    'Foreign Affairs': ['https://www.foreignaffairs.com/rss.xml'],
    'Reuters World': ['https://feeds.reuters.com/reuters/worldNews'],
    'Al Jazeera': ['https://www.aljazeera.com/xml/rss/all.xml'],
    'BBC World': ['https://feeds.bbci.co.uk/news/world/rss.xml'],
    'DW English': ['https://rss.dw.com/xml/rss-all-en'],
    'The Guardian World': ['https://www.theguardian.com/world/rss'],
    'France 24 EN': ['https://www.france24.com/en/rss'],
    'Euronews': ['https://www.euronews.com/rss'],
    'AP News': ['https://rsshub.app/apnews/topics/world-news'],
    'Washington Post World': ['https://www.washingtonpost.com/rss/world/rss.xml'],
    'Le Monde': ['https://www.lemonde.fr/rss/une.xml'],
    'Financial Times World': ['https://www.ft.com/world?format=rss'],
    'Financial Times Asia': ['https://www.ft.com/asia-pacific?format=rss'],
    'The Economist Asia': ['https://www.economist.com/asia/rss.xml'],
    'The Economist Europe': ['https://www.economist.com/europe/rss.xml'],
    'New York Times World': ['https://rss.nytimes.com/services/xml/rss/nyt/World.xml'],
    'Nikkei Asia': ['https://asia.nikkei.com/rss/feed/nar'],
    'War on the Rocks': ['https://warontherocks.com/feed/'],
    'German Marshall Fund': ['https://www.gmfus.org/rss.xml'],
    'NDTV World': ['https://ndtvworld.feedspot.com/rss_fetch.php?rssfeed=ndtv'],
    'Al Arabiya English': ['https://english.alarabiya.net/feed/default.aspx'],
    'Middle East Eye': ['https://www.middleeasteye.org/rss.xml'],
})

# ================================================================
#  五、俄语媒体
# ================================================================
FEEDS.update({
    'Meduza': ['https://meduza.io/rss/en/all'],
    'TASS': ['https://tass.com/rss/v2.xml'],
    'RIA Novosti': ['https://ria.ru/export/rss2/archive/index.xml'],
    'Regnum Agency': ['https://regnum.ru/api/news/feed/country/14'],
    'Kavkaz.Realii': ['https://caucasusrealii.org/feed'],
    'Lenta.ru': ['https://lenta.ru/rss'],
    'Gazeta.ru': ['https://www.gazeta.ru/social/index.xml'],
    'Novaya Gazeta': ['https://novayagazeta.eu/feed/rss'],
    'Interfax': ['https://www.interfax.ru/rss.asp'],
    'RFE/RL Central Asia': ['https://www.rferl.org/api/'],
    'Azattyq (Kazakh)': ['https://www.azattyq.org/api/'],
    'Ozodi (Uzbek/Tajik)': ['https://www.ozodi.org/api/'],
    'Khronika.info': ['https://khronika.info/feed/'],
})

# ================================================================
#  六、中国来源
# ================================================================
FEEDS.update({
    'SCMP Asia': ['https://www.scmp.com/rss/3/feed/'],
    'Caixin Global': ['https://global.caixin.com/rss.xml'],
    'CGTN': ['https://www.cgtn.com/subscribe/rss/section/world.xml'],
    'China Daily': ['https://www.chinadaily.com.cn/rss/world_rss.xml'],
    'China-US Focus': ['https://www.china-usfocus.com/feed/'],
})

# ================================================================
#  网页抓取源
# ================================================================
WEB_SOURCES = {
    'Kazinform': 'https://www.kazinform.kz',
    'Informburo': 'https://informburo.kz',
    'Tengrinews': 'https://tengrinews.kz',
    'Zakon.kz': 'https://www.zakon.kz',
    'The Astana Times': 'https://astanatimes.com',
    'Vlast.kz': 'https://vlast.kz',
    'Orda.kz': 'https://orda.kz',
    'Kapital.kz': 'https://kapital.kz',
    'Kazpravda': 'https://kazpravda.kz/',
    'Nur.kz': 'https://www.nur.kz/',
    'UzA': 'https://www.uzA.uz',
    'Gazeta.uz': 'https://gazeta.uz',
    'Kun.uz': 'https://kun.uz',
    'Report.uz': 'https://report.uz',
    'XalqSozi': 'https://xs.uz/uz',
    'Daryo.uz': 'https://daryo.uz/en',
    'Podrobno.uz': 'https://podrobno.uz',
    'Spot.uz': 'https://www.spot.uz/en',
    'Kabar KG': 'https://kabar.kg',
    '24.kg': 'https://24.kg',
    'AKIpress': 'https://akipress.com',
    'Kloop': 'https://kloop.kg',
    'Khovar TJ': 'https://khovar.tj',
    'Asia-Plus TJ': 'https://asiaplus.news/tg/homepage-tj/',
    'Avesta TJ': 'https://avesta.tj',
    'TDH TM': 'https://www.tdh.gov.tm/en',
    'Turkmenportal': 'https://turkmenportal.com/en',
    'Orient TM': 'https://orient.tm/en',
    'Business Turkmenistan': 'https://business.com.tm',
    'Trend AZ': 'https://en.trend.az',
    'CABAR.asia': 'https://cabar.asia/en/',
    'The Times of Central Asia': 'https://timesca.com/',
    'Eurasianet': 'https://eurasianet.org/region/central-asia',
    'Caspian Policy Center': 'https://www.caspianpolicy.org/',
    'Oxus Society': 'https://oxussociety.org/',
    'IWPR Central Asia': 'https://iwpr.net/global-voices/central-asia',
    'The Third Pole': 'https://www.thethirdpole.net/en/',
    'ISRS Uzbekistan': 'https://isrs.uz/en/',
    'Dialogue Earth Web': 'https://dialogue.earth/en/',
    'Eurasian Development Bank': 'https://eabr.org/en/press/news/',
    'UNRCCA': 'https://unrcca.unmissions.org/en',
    'OSCE News': 'https://news.osce.org/',
    'ADB Central and West Asia': 'https://www.adb.org/news/regions/central-west-asia',
    'World Bank ECA': 'https://www.worldbank.org/en/region/eca/news',
    'International Crisis Group Central Asia': 'https://www.crisisgroup.org/europe-central-asia',
    'Human Rights Watch Central Asia': 'https://www.hrw.org/europe/central-asia',
    'UNDP Eurasia': 'https://www.undp.org/eurasia/news-centre',
    'OSW Central Asia': 'https://www.osw.waw.pl/en/publikacje?f%5B0%5D=obszary%3A399',
    # Official publication surfaces restored during the 2026-10-07 entrance
    # maintenance pass; their legacy RSS/search endpoints are not usable.
    'Central Asia Program (Wilson Center)': 'https://www.wilsoncenter.org/region/central-asia',
    'Eurasian Research Institute': 'https://eurasian-research.org/publications?category=ebulletin',
}

CANDIDATE_WEB_SOURCES = {
    # 官方与政策源
    'Akorda': 'https://www.akorda.kz/en',
    'Kazakhstan Government': 'https://www.gov.kz/memleket/entities/primeminister?lang=en',
    'Kazakhstan MFA': 'https://www.gov.kz/memleket/entities/mfa?lang=en',
    'National Bank of Kazakhstan': 'https://nationalbank.kz/en',
    'President of Uzbekistan': 'https://president.uz/en',
    'Uzbekistan Government': 'https://gov.uz/en',
    'Central Bank of Uzbekistan': 'https://cbu.uz/en/',
    'Statistics Agency Uzbekistan': 'https://stat.uz/en/',
    'President of Kyrgyzstan': 'http://president.kg/en',
    'Kyrgyz Cabinet': 'https://www.gov.kg/en',
    'Kyrgyz MFA': 'https://mfa.gov.kg/en',
    'National Bank Kyrgyzstan': 'https://www.nbkr.kg/index1.jsp?lang=ENG',
    'Kyrgyz Statistics': 'https://www.stat.gov.kg/en/',
    'Tajik MFA': 'https://mfa.tj/en/main',
    'National Bank Tajikistan': 'https://nbt.tj/en/',
    'Turkmenistan Official': 'https://turkmenistan.gov.tm/en',
    'Turkmenistan MFA': 'https://www.mfa.gov.tm/en',
    # 本地经济媒体与社会观察
    'Forbes Kazakhstan': 'https://forbes.kz/',
    'KISI KazISS Analytics': 'https://kisi.kz/en/category/analytics/',
    'Kaktus.media': 'https://kaktus.media/',
    'Your.tj': 'https://your.tj/',
    # 区域项目与深度分析
    'New Lines Central Asia': 'https://newlinesinstitute.org/?s=Central+Asia',
    'SpecialEurasia Central Asia': 'https://www.specialeurasia.com/?s=Central+Asia',
    'CAREC': 'https://www.carecprogram.org/',
    'IMF Central Asia': 'https://www.imf.org/en/search#q=Central%20Asia',
    'MERICS Central Asia Search': 'https://merics.org/en/search?search=Central%20Asia',
    'IDOS Central Asia Search': 'https://www.idos-research.de/en/search?search=Central%20Asia',
    'Carnegie Search Central Asia': 'https://carnegieendowment.org/regions/russia-eurasia/central-asia',
    'Brookings Search Central Asia': 'https://www.brookings.edu/topic/central-asia/',
    'CSIS Search Central Asia': 'https://www.csis.org/regions/russia-and-eurasia/central-asia',
    'Atlantic Council Search Central Asia': 'https://www.atlanticcouncil.org/?s=Central+Asia',
    'Stimson Search Central Asia': 'https://www.stimson.org/?s=Central+Asia',
    'Chatham House Search Central Asia': 'https://www.chathamhouse.org/search?search=Central%20Asia',
    'RUSI Search Central Asia': 'https://www.rusi.org/search?search=Central%20Asia',
    'SWP Search Central Asia': 'https://www.swp-berlin.org/en/publications',
    'Clingendael Search Central Asia': 'https://www.clingendael.org/search?keys=Central%20Asia',
    'EUISS Search Central Asia': 'https://www.iss.europa.eu/publications',
    'ECFR Search Central Asia': 'https://ecfr.eu/search/?q=Central%20Asia',
    'ORF Search Central Asia': 'https://www.orfonline.org/search?q=Central%20Asia',
    'Observer Research Foundation Central Asia': 'https://www.orfonline.org/tags/central-asia',
    'Manohar Parrikar IDSA Central Asia': 'https://www.idsa.in/searchresult/central%20asia',
    'Ankasam Central Asia': 'https://www.ankasam.org/?s=Central+Asia',
    'Valdai Search Central Asia': 'https://valdaiclub.com/search/?q=Central%20Asia',
    'RIAC Search Central Asia': 'https://russiancouncil.ru/en/search/index.php?q=Central%20Asia',
    'Russia in Global Affairs Central Asia': 'https://eng.globalaffairs.ru/?s=Central+Asia',
    'ORSAM Central Asia': 'https://orsam.org.tr/en/?s=Central+Asia',
    'Iran Eurasia Studies Central Asia': 'https://www.iras.ir/en/?s=Central+Asia',
    'IPIS Iran Central Asia': 'https://ipis.ir/en',
    'Afghan Institute for Strategic Studies Central Asia': 'https://www.aissonline.org/en?s=Central+Asia',
    'Ifri Central Asia': 'https://www.ifri.org/en/regions/russia-eurasia/central-asia',
    'IISS Search Central Asia': 'https://www.iiss.org/search/?query=Central%20Asia',
    'IISS Strategic Comments Central Asia': 'https://www.iiss.org/search/?query=Central%20Asia%20strategic%20comments',
    'MERICS China Central Asia': 'https://merics.org/en/topics/china-central-asia',
    'Kennan Cable Central Asia': 'https://www.wilsoncenter.org/publication-series/kennan-cable',
    'ISRS Publications': 'https://isrs.uz/en/',
    'IWPR Investigations Central Asia': 'https://iwpr.net/global-voices/central-asia',
    'The Third Pole Central Asia': 'https://www.thethirdpole.net/en/?s=Central+Asia',
}

CITATION_DERIVED_WEB_SOURCES = {
    # 来自高质量报告参考文献网络的候选源：先以候选源运行，必须继续通过深度、时效和中亚强相关门槛。
    'Wilson Center Search Central Asia': 'https://www.wilsoncenter.org/search?search=Central%20Asia',
    'Kennan Institute Search Central Asia': 'https://www.wilsoncenter.org/search?search=Central%20Asia%20Kennan',
    'Davis Center Harvard Central Asia': 'https://daviscenter.fas.harvard.edu/search?search=Central%20Asia',
    'FPRI Search Central Asia': 'https://www.fpri.org/?s=Central+Asia',
    'Foreign Policy Centre Search Central Asia': 'https://fpc.org.uk/?s=Central+Asia',
    'SIPRI Search Central Asia': 'https://www.sipri.org/search?keys=Central%20Asia',
    'RAND Search Central Asia': 'https://www.rand.org/search.html?query=Central%20Asia',
    'China Global South Central Asia': 'https://chinaglobalsouth.com/?s=Central+Asia',
    'CER Search Central Asia': 'https://www.cer.eu/search?search=Central%20Asia',
}

CANDIDATE_WEB_SOURCES.update(CITATION_DERIVED_WEB_SOURCES)

# This is an internal source-perspective registry, not a public digest category.
# It gives authoritative institutions in countries surrounding Central Asia the
# same publication-page treatment already used for major Western institutions.
NEIGHBORING_COUNTRY_PERSPECTIVE_SOURCES = {
    # Russia
    'Valdai Search Central Asia', 'RIAC Search Central Asia',
    'Russia in Global Affairs Central Asia',
    # Turkey
    'Ankasam Central Asia', 'ORSAM Central Asia',
    # Iran and Afghanistan
    'Iran Eurasia Studies Central Asia', 'IPIS Iran Central Asia',
    'Afghan Institute for Strategic Studies Central Asia',
    # India
    'ORF Search Central Asia', 'Observer Research Foundation Central Asia',
    'Manohar Parrikar IDSA Central Asia',
}

# Publisher-verified language/edition families. Keep this deliberately narrow.
CROSS_LANGUAGE_DOCUMENT_FAMILIES = {
    'oxussociety.org/publications/zhanatas': 'oxus:zhanatas-wind-farm-report',
}

# Search/archive pages from major research institutions are publication
# discovery channels, not ordinary news pages. Their unread reports and
# analyses remain eligible beyond the 30-day media window.
DURABLE_PRESTIGE_DISCOVERY_SOURCES = {
    'Carnegie Search Central Asia', 'Brookings Search Central Asia',
    'CSIS Search Central Asia', 'Atlantic Council Search Central Asia',
    'Stimson Search Central Asia', 'Chatham House Search Central Asia',
    'RUSI Search Central Asia', 'SWP Search Central Asia',
    'Clingendael Search Central Asia', 'EUISS Search Central Asia',
    'ECFR Search Central Asia', 'ORF Search Central Asia',
    'Observer Research Foundation Central Asia',
    'Manohar Parrikar IDSA Central Asia', 'Ifri Central Asia',
    'IISS Search Central Asia', 'IISS Strategic Comments Central Asia',
    'MERICS Central Asia Search', 'IDOS Central Asia Search',
    'Wilson Center Search Central Asia', 'Kennan Institute Search Central Asia',
    'Davis Center Harvard Central Asia', 'FPRI Search Central Asia',
    'Foreign Policy Centre Search Central Asia', 'SIPRI Search Central Asia',
    'RAND Search Central Asia', 'CER Search Central Asia',
    'KISI KazISS Analytics',
} | NEIGHBORING_COUNTRY_PERSPECTIVE_SOURCES

TIER_ONE_PRESTIGE_DISCOVERY_SOURCES = {
    'Carnegie Search Central Asia', 'Brookings Search Central Asia',
    'CSIS Search Central Asia', 'Chatham House Search Central Asia',
    'RUSI Search Central Asia', 'Ifri Central Asia',
    'IISS Search Central Asia', 'IISS Strategic Comments Central Asia',
    'Wilson Center Search Central Asia', 'Kennan Institute Search Central Asia',
    'Davis Center Harvard Central Asia', 'SIPRI Search Central Asia',
    'RAND Search Central Asia',
    'RIAC Search Central Asia', 'Valdai Search Central Asia',
    'IPIS Iran Central Asia',
}

TELEGRAM_SOURCES = {
    # 本地语种与区域深度渠道；通过 Telegram 公开预览页抓取，不需要登录。
    'Gazeta.uz Telegram': 'https://t.me/s/gazetauz',
    'Kun.uz Telegram': 'https://t.me/s/kunuzofficial',
    'Daryo Telegram': 'https://t.me/s/daryo_live',
    'Vlast.kz Telegram': 'https://t.me/s/vlastkz',
    'Orda.kz Telegram': 'https://t.me/s/orda_kz',
    'AKIpress Telegram': 'https://t.me/s/akipress',
    'Kloop Telegram': 'https://t.me/s/kloopnews',
    'Asia-Plus TJ Telegram': 'https://t.me/s/asiaplustj',
    'Your.tj Telegram': 'https://t.me/s/yourtj',
    'Orient TM Telegram': 'https://t.me/s/orienttm',
    'CABAR.asia Telegram': 'https://t.me/s/cabarasia',
    'Fergana Agency Telegram': 'https://t.me/s/fergananews',
    'Novastan Telegram': 'https://t.me/s/novastan',
}

PDF_REPORT_SOURCES = {
    'EDB Reports': 'https://eabr.org/en/analytics/special-reports/',
    'IEA Publications Central Asia': 'https://www.iea.org/search?q=Central%20Asia',
    'EBRD Publications': 'https://www.ebrd.com/publications',
    'World Bank ECA Publications': 'https://www.worldbank.org/en/region/eca/publication',
    'CAREC Publications': 'https://carecprogram.org/publications/?type=publications',
    'CAREC Institute Publications': 'https://www.carecinstitute.org/publications/',
    'ADB Publications': 'https://www.adb.org/publications',
    'OECD Eurasia Publications': 'https://www.oecd.org/eurasia/publications/',
    'UNDP Europe and Central Asia Publications': 'https://www.undp.org/eurasia/publications',
    # Updated official regional publication hubs (the former URLs returned 404).
    'IOM Central Asia Publications': 'https://eca.iom.int/publications',
    'UNODC Central Asia Publications': 'https://www.unodc.org/roca/en/our-work/information-centre-publication.html',
    'Central Asia Program Policy Briefs': 'https://centralasiaprogram.org/publications/central-asia-policy-forum/',
    'OSCE Academy Policy Briefs': 'https://osce-academy.net/research-publications/publications/academy-policy-briefs/',
    'EUCAM Policy Briefs': 'https://eucentralasia.eu/category/research-publications/policy-briefs/',
    'University of Central Asia Publications': 'https://ucentralasia.org/publications',
    'FES Central Asia Publications': 'https://centralasia.fes.de/publications',
    'CAPS Unlock Publications': 'https://capsunlock.org/publications/',
    'ISRS Analytical Materials': 'https://isrs.uz/en',
    'IISS Publications Central Asia': 'https://www.iiss.org/publications/?query=Central%20Asia',
    'MERICS Reports Central Asia': 'https://merics.org/en/search?search=Central%20Asia',
    'Silk Road Studies Publications': 'https://www.silkroadstudies.org/publications.html',
    'Ifri Papers Central Asia': 'https://www.ifri.org/en/regions/russia-eurasia/central-asia',
    'SIPRI Publications': 'https://www.sipri.org/publications',
    'EUCAM Research Publications': 'https://eucentralasia.eu/category/research-publications/',
    # IAI official RSS is empty; keep publications listing as soft report discovery entry.
    'IAI Publications': 'https://www.iai.it/en/pubblicazioni',
    # Dedicated institution publication adapters. These are not generic news
    # pages; each entry is treated as a report/paper discovery surface.
    'PONARS Eurasia Policy Memos': 'https://www.ponarseurasia.org/publications/',
    'Carnegie Russia-Eurasia Publications': 'https://carnegieendowment.org/russia-eurasia',
    'Brookings Central Asia Research': 'https://www.brookings.edu/topic/central-asia/',
    'CSIS Russia and Eurasia Publications': 'https://www.csis.org/regions/russia-and-eurasia',
    'Chatham House Russia-Eurasia Publications': 'https://www.chathamhouse.org/regions/russia-and-eurasia',
    'RUSI Russia-Eurasia Publications': 'https://www.rusi.org/explore-our-research/regions-and-country-groups/russia-and-eurasia',
    'PISM Central Asia Publications': 'https://www.pism.pl/publications',
    'Wilson Center Central Asia Publications': 'https://www.wilsoncenter.org/search?query=Central%20Asia',
    'Davis Center Central Asia Publications': 'https://daviscenter.fas.harvard.edu/insights',
    'FPRI Eurasia Publications': 'https://www.fpri.org/region/eurasia/',
    # Additional regional, national and university research publishers.
    'KazISS Analytical Publications': 'https://kisi.kz/en/analytics/',
    'IWEP Kazakhstan Publications': 'https://iwep.kz/',
    'Oxus Society Publications': 'https://oxussociety.org/publications/',
    'Central Asia-Caucasus Institute Publications': 'https://www.silkroadstudies.org/publications.html',
    'Central Asia Forum Publications': 'https://centralasiaforum.org/articles/',
    'KAS Central Asia Publications': 'https://www.kas.de/en/web/zentralasien',
    'Afghanistan Analysts Network': 'https://www.afghanistan-analysts.org/en/',
    'Human Rights Watch Central Asia': 'https://www.hrw.org/asia/central-asia',
    'ECFR Wider Europe Central Asia': 'https://ecfr.eu/search/?q=Central%20Asia',
    'GMF Central Asia Publications': 'https://www.gmfus.org/search?search_api_fulltext=Central%20Asia',
    'NHC Central Asia Reports': 'https://www.nhc.no/en/central-asia/',
    'UNESCAP Central Asia Publications': 'https://www.unescap.org/publications',
    'FAO Europe Central Asia Publications': 'https://www.fao.org/europe/en/',
    'UNICEF Europe Central Asia Reports': 'https://www.unicef.org/eca/research-and-reports',
    'ICG Central Asia Publications': 'https://www.crisisgroup.org/regions/asia/central-asia',
}

# Entrance audit 2026-09-03: these first-party pages are valuable discovery
# targets, but their archive pages currently return bot challenges, redirects,
# or unstable legacy paths to this runtime. Keep them in the source registry
# and discover their dated documents through targeted queries instead of
# producing a daily hard-fetch warning for a page that cannot be read.
REPORT_DISCOVERY_ONLY_SOURCES = {
    # 2026-12-03: repeated HTTP 403 throughout the 30-day audit window.
    'ADB Publications', 'Ifri Papers Central Asia', 'GMF Central Asia Publications',
    'EDB Reports',
    'OECD Eurasia Publications',
    'UNDP Europe and Central Asia Publications',
    'IOM Central Asia Publications',
    'UNESCAP Central Asia Publications',
    'UNICEF Europe Central Asia Reports',
    'Chatham House Russia-Eurasia Publications',
    'KAS Central Asia Publications',
    'Human Rights Watch Central Asia',
    'ICG Central Asia Publications',
    'ISRS Analytical Materials',
    'IWEP Kazakhstan Publications',
}

REPORT_SOURCE_ACCESS_MODE = {
    source: ('discovery-only' if source in REPORT_DISCOVERY_ONLY_SOURCES else 'direct-archive')
    for source in PDF_REPORT_SOURCES
}

# Explicit registry for institution-originated research publications. This
# metadata keeps formal reports separate from generic media discovery and lets
# the renderer explain why a source was included.
INSTITUTION_SOURCE_REGISTRY = {
    'ADB Publications': {'institution': 'Asian Development Bank', 'kind': 'research_report', 'tier': 1},
    'FAO Europe Central Asia Publications': {'institution': 'FAO Regional Office for Europe and Central Asia', 'kind': 'research_report', 'tier': 1},
    'Central Asia Forum Publications': {'institution': 'Central Asia Forum', 'kind': 'research_publication', 'tier': 1},
    'Central Asia Program Policy Briefs': {'institution': 'Central Asia Program', 'kind': 'policy_brief', 'tier': 1},
    'OSCE Academy Policy Briefs': {'institution': 'OSCE Academy', 'kind': 'policy_brief', 'tier': 1},
    'University of Central Asia Publications': {'institution': 'University of Central Asia', 'kind': 'research_publication', 'tier': 1},
    'CAPS Unlock Publications': {'institution': 'CAPS Unlock', 'kind': 'research_publication', 'tier': 1},
    'PONARS Eurasia Policy Memos': {'institution': 'PONARS Eurasia', 'kind': 'policy_memo', 'tier': 1},
    'Carnegie Russia-Eurasia Publications': {'institution': 'Carnegie Endowment', 'kind': 'analysis', 'tier': 1},
    'Brookings Central Asia Research': {'institution': 'Brookings Institution', 'kind': 'analysis', 'tier': 1},
    'CSIS Russia and Eurasia Publications': {'institution': 'CSIS', 'kind': 'analysis', 'tier': 1},
    'Chatham House Russia-Eurasia Publications': {'institution': 'Chatham House', 'kind': 'analysis', 'tier': 1},
    'RUSI Russia-Eurasia Publications': {'institution': 'RUSI', 'kind': 'analysis', 'tier': 1},
    'PISM Central Asia Publications': {'institution': 'Polish Institute of International Affairs', 'kind': 'policy_paper', 'tier': 1},
    'Wilson Center Central Asia Publications': {'institution': 'Wilson Center', 'kind': 'analysis', 'tier': 1},
    'Davis Center Central Asia Publications': {'institution': 'Harvard Davis Center', 'kind': 'research_publication', 'tier': 1},
    'FPRI Eurasia Publications': {'institution': 'Foreign Policy Research Institute', 'kind': 'analysis', 'tier': 1},
    'IISS Publications Central Asia': {'institution': 'IISS', 'kind': 'analysis', 'tier': 1},
    'SIPRI Publications': {'institution': 'SIPRI', 'kind': 'research_publication', 'tier': 1},
    'OSCE Academy Policy Briefs': {'institution': 'OSCE Academy', 'kind': 'policy_brief', 'tier': 1},
    'EUCAM Research Publications': {'institution': 'EUCAM', 'kind': 'research_publication', 'tier': 1},
    'FES Central Asia Publications': {'institution': 'Friedrich Ebert Stiftung', 'kind': 'policy_brief', 'tier': 2},
    'ISRS Analytical Materials': {'institution': 'Institute for Strategic and Regional Studies', 'kind': 'analysis', 'tier': 2},
    'MERICS Reports Central Asia': {'institution': 'MERICS', 'kind': 'analysis', 'tier': 1},
    'Silk Road Studies Publications': {'institution': 'Institute for Security and Development Policy', 'kind': 'research_publication', 'tier': 1},
    'Ifri Papers Central Asia': {'institution': 'French Institute of International Relations', 'kind': 'research_paper', 'tier': 1},
    'IAI Publications': {'institution': 'Istituto Affari Internazionali', 'kind': 'research_publication', 'tier': 1},
    'KazISS Analytical Publications': {'institution': 'Kazakhstan Institute for Strategic Studies', 'kind': 'analysis', 'tier': 1},
    'IWEP Kazakhstan Publications': {'institution': 'Institute of World Economy and Politics', 'kind': 'analysis', 'tier': 1},
    'Oxus Society Publications': {'institution': 'Oxus Society', 'kind': 'research_publication', 'tier': 1},
    'Central Asia-Caucasus Institute Publications': {'institution': 'Central Asia-Caucasus Institute', 'kind': 'research_publication', 'tier': 1},
    'Central Asia Forum Publications': {'institution': 'Central Asia Forum', 'kind': 'research_publication', 'tier': 1},
    'KAS Central Asia Publications': {'institution': 'Konrad Adenauer Stiftung', 'kind': 'analysis', 'tier': 2},
    'Afghanistan Analysts Network': {'institution': 'Afghanistan Analysts Network', 'kind': 'analysis', 'tier': 1},
    'Human Rights Watch Central Asia': {'institution': 'Human Rights Watch', 'kind': 'research_report', 'tier': 1},
    'ECFR Wider Europe Central Asia': {'institution': 'European Council on Foreign Relations', 'kind': 'analysis', 'tier': 1},
    'GMF Central Asia Publications': {'institution': 'German Marshall Fund', 'kind': 'analysis', 'tier': 1},
    'NHC Central Asia Reports': {'institution': 'Norwegian Helsinki Committee', 'kind': 'research_report', 'tier': 1},
    'UNESCAP Central Asia Publications': {'institution': 'UN ESCAP', 'kind': 'research_report', 'tier': 1},
    'FAO Europe Central Asia Publications': {'institution': 'FAO', 'kind': 'research_report', 'tier': 1},
    'UNICEF Europe Central Asia Reports': {'institution': 'UNICEF', 'kind': 'research_report', 'tier': 1},
    'ICG Central Asia Publications': {'institution': 'International Crisis Group', 'kind': 'analysis', 'tier': 1},
    'BTI Central Asia Country Reports': {'institution': 'Bertelsmann Stiftung Transformation Index', 'kind': 'research_report', 'tier': 1},
    'Freedom House Central Asia Country Reports': {'institution': 'Freedom House', 'kind': 'research_report', 'tier': 1},
    'Human Rights Watch Central Asia Country Chapters': {'institution': 'Human Rights Watch', 'kind': 'research_report', 'tier': 1},
}

INSTITUTION_ADAPTER_CONFIG = {
    'ADB Publications': {
        'selectors': ['a[href*="/publications/"]'],
        'allowed_paths': ['/publications/'],
        'exclude_terms': ['facebook', 'twitter', 'linkedin', 'corrigenda', 'ordering'],
        'alternate_urls': [
            'https://www.adb.org/publications/latest',
            'https://www.adb.org/publications/papers',
            'https://www.adb.org/publications/reports',
        ],
    },
    'Central Asia Program Policy Briefs': {
        'selectors': ['article a[href]', 'a[href*="/publications/"]', 'a[href*="/policy-"]'],
        'allowed_paths': ['/publications/', '/policy-'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'fellowship', 'scholarship', 'training', 'course'],
    },
    'Carnegie Russia-Eurasia Publications': {
        'selectors': ['a[href*="/russia-eurasia/"]'],
        'allowed_paths': ['/russia-eurasia/'],
        'exclude_terms': ['podcast', 'event', 'about'],
        'sitemap_urls': ['https://carnegieendowment.org/sitemap.xml'],
    },
    'Brookings Central Asia Research': {
        'selectors': ['a[href*="/articles/"]', 'a[href*="/research/"]'],
        'allowed_paths': ['/articles/', '/research/'],
        'exclude_terms': ['event', 'webinar', 'podcast'],
        'alternate_urls': ['https://www.brookings.edu/search/?q=Central%20Asia'],
        'sitemap_urls': ['https://www.brookings.edu/sitemap_index.xml'],
        'sitemap_max_documents': 20,
    },
    'CSIS Russia and Eurasia Publications': {
        'selectors': ['a[href*="/analysis/"]', 'a[href*="/reports/"]'],
        'allowed_paths': ['/analysis/', '/reports/'],
        'exclude_terms': ['event', 'webinar', 'podcast'],
        'alternate_urls': ['https://www.csis.org/regions/russia-and-eurasia'],
        'sitemap_urls': ['https://www.csis.org/sitemap.xml'],
        'sitemap_max_documents': 28,
    },
    'PONARS Eurasia Policy Memos': {
        'selectors': ['a[href*="/memos/"]', 'a[href*="policy-memos"]', 'a[href*="/perspectives/"]'],
        'allowed_paths': ['/memos/', 'policy-memos', '/perspectives/'],
        'exclude_terms': ['podcast', 'event', 'membership'],
        'alternate_urls': ['https://www.ponarseurasia.org/publications/'],
        'sitemap_urls': ['https://www.ponarseurasia.org/sitemap.xml'],
    },
    'Davis Center Central Asia Publications': {
        'selectors': ['a[href*="/insights/"]'],
        'allowed_paths': ['/insights/'],
        'exclude_terms': ['book review', 'journal issue', 'podcast', 'event', 'webinar', 'course', 'memoir'],
        'sitemap_urls': ['https://daviscenter.fas.harvard.edu/sitemap.xml'],
    },
    'FPRI Eurasia Publications': {
        'selectors': ['a[href*="/article/"]', 'a[href*="/analysis/"]'],
        'allowed_paths': ['/article/', '/analysis/'],
        'exclude_terms': ['event', 'webinar', 'podcast'],
    },
    'Wilson Center Central Asia Publications': {
        'selectors': ['a[href*="/publication/"]', 'a[href*="/research/"]', 'a[href*="/blog-post/"]'],
        'allowed_paths': ['/publication/', '/research/', '/blog-post/'],
        'exclude_terms': ['event', 'webinar', 'podcast'],
    },
    'Chatham House Russia-Eurasia Publications': {
        'selectors': ['article a[href]', 'a[href*="/2026/"]', 'a[href*="/2025/"]'],
        'allowed_paths': ['/research-papers/', '/research/', '/expert-comment/', '/2025/', '/2026/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'opinion'],
    },
    'RUSI Russia-Eurasia Publications': {
        'selectors': ['a[href*="/explore-our-research/"]', 'article a[href]'],
        'allowed_paths': ['/research/', '/commentary/', '/analysis/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'membership'],
        'alternate_urls': ['https://www.rusi.org/explore-our-research/publications'],
        'sitemap_urls': ['https://www.rusi.org/sitemap-index.xml'],
        'sitemap_max_documents': 3,
    },
    'PISM Central Asia Publications': {
        'selectors': ['article a[href]', 'a[href*="/publications/"]'],
        'allowed_paths': ['/publications/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'newsletter', 'book-review'],
        'alternate_urls': ['https://www.pism.pl/publikacje'],
    },
    'IISS Publications Central Asia': {
        'selectors': ['article a[href]', 'a[href*="/publications/"]'],
        'allowed_paths': ['/publications/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'membership'],
    },
    'SIPRI Publications': {
        'selectors': ['article a[href]', 'a[href*="/publications/"]'],
        'allowed_paths': ['/publications/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'yearbook'],
        'sitemap_urls': ['https://www.sipri.org/sitemap.xml'],
        'sitemap_max_documents': 20,
    },
    'OSCE Academy Policy Briefs': {
        'card_parser': 'osce_policy_briefs',
        'selectors': ['article .entry-content a[href$=".pdf"]'],
        'allowed_paths': ['/wp-content/uploads/', '/upload/file/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'training'],
    },
    'EUCAM Research Publications': {
        'selectors': ['article a[href]', 'a[href*="/category/research-publications/"]'],
        'allowed_paths': ['/research-publications/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'newsletter'],
    },
    'University of Central Asia Publications': {
        'selectors': ['article a[href]', 'a[href*="/publications/"]'],
        'allowed_paths': ['/publications/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'admission', 'course'],
    },
    'CAPS Unlock Publications': {
        'selectors': ['article a[href]', 'a[href*="/publication"]'],
        'allowed_paths': ['/publication'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'training'],
    },
    'FES Central Asia Publications': {
        'selectors': ['article a[href]', 'a[href*="/publications"]'],
        'allowed_paths': ['/publications'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'newsletter'],
    },
    'ISRS Analytical Materials': {
        'selectors': ['article a[href]', 'a[href*="/oz/"]', 'a[href*="/en/"]'],
        'allowed_paths': ['/oz/', '/en/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'news'],
        'alternate_urls': ['https://isrs.uz/oz', 'https://isrs.uz/en'],
    },
    'MERICS Reports Central Asia': {
        'selectors': ['article a[href]', 'a[href*="/en/report/"]', 'a[href*="/en/analysis/"]'],
        'allowed_paths': ['/en/report/', '/en/analysis/', '/en/publication/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'newsletter'],
        'alternate_urls': ['https://merics.org/en/search?search=Central%20Asia'],
    },
    'Silk Road Studies Publications': {
        'selectors': ['article a[href]', 'a[href*="/publications/"]'],
        'allowed_paths': ['/publications/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'newsletter'],
    },
    'Ifri Papers Central Asia': {
        'selectors': ['article a[href]', 'a[href*="/papers/"]'],
        'allowed_paths': ['/papers/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'newsletter'],
        'sitemap_urls': ['https://www.ifri.org/sitemap.xml'],
        'sitemap_max_documents': 13,
    },
    'IAI Publications': {
        'selectors': ['article a[href]', 'a[href*="/pubblicazioni/"]'],
        'allowed_paths': ['/pubblicazioni/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'newsletter'],
    },
    'KazISS Analytical Publications': {
        'selectors': ['article a[href]', 'a[href*="/analytics/"]'],
        'allowed_paths': ['/analytics/', '/en/analytics/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'news'],
    },
    'IWEP Kazakhstan Publications': {
        'selectors': ['article a[href]', 'a[href*="/en/"]', 'a[href*="/ru/"]'],
        'allowed_paths': ['/en/', '/ru/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'news'],
        'alternate_urls': ['https://iwep.kz/'],
    },
    'Oxus Society Publications': {
        'selectors': ['article a[href]', 'a[href*="/publications"]'],
        'allowed_paths': ['/publications'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'donate'],
    },
    'Central Asia-Caucasus Institute Publications': {
        'selectors': ['article a[href]', 'a[href*="/publications/silkroad-"]', 'a[href*="/publications/item/"]'],
        'allowed_paths': ['/publications/silkroad-', '/publications/item/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'tag', 'itemlist', 'center', 'centre', 'about'],
    },
    'Central Asia Forum Publications': {
        'selectors': ['article a[href]', 'a[href*="/articles/"]', 'a[href*="/issues/"]', 'a[href*="/publications"]'],
        'allowed_paths': ['/articles/', '/issues/', '/publications'],
        'exclude_terms': ['conference', 'speaker', 'event', 'webinar', 'podcast', 'course'],
        'alternate_urls': ['https://centralasiaforum.org/articles/', 'https://centralasiaforum.org/issues/'],
    },
    'KAS Central Asia Publications': {
        'selectors': ['article a[href]', 'a[href*="/publikationen"]', 'a[href*="/publication"]'],
        'allowed_paths': ['/publikationen', '/publication'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'newsletter'],
    },
    'Afghanistan Analysts Network': {
        'selectors': ['article a[href]', 'a[href*="/reports/"]', 'a[href*="/analysis/"]'],
        'allowed_paths': ['/reports/', '/analysis/', '/en/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'donate'],
    },
    'Human Rights Watch Central Asia': {
        'selectors': ['article a[href]', 'a[href*="/report/"]'],
        'allowed_paths': ['/report/', '/asia/central-asia'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'donate'],
    },
    'ECFR Wider Europe Central Asia': {
        'selectors': ['article a[href]', 'a[href*="/publication/"]'],
        'allowed_paths': ['/publication/', '/article/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'newsletter'],
        'sitemap_urls': ['https://ecfr.eu/sitemap.xml'],
        'sitemap_max_documents': 4,
    },
    'GMF Central Asia Publications': {
        'selectors': ['article a[href]', 'a[href*="/publications/"]', 'a[href*="/analysis/"]'],
        'allowed_paths': ['/publications/', '/analysis/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'newsletter'],
    },
    'NHC Central Asia Reports': {
        'selectors': ['article a[href]', 'a[href*="/publications/"]', 'a[href*="/reports/"]'],
        'allowed_paths': ['/publications/', '/reports/', '/central-asia/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'donate'],
    },
    'UNESCAP Central Asia Publications': {
        'selectors': ['article a[href]', 'a[href*="/resources/"]', 'a[href*="/publications/"]'],
        'allowed_paths': ['/resources/', '/publications/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'vacancy'],
    },
    'FAO Europe Central Asia Publications': {
        'selectors': ['article a[href]', 'a[href*="/publications/"]', 'a[href*="/resources/"]'],
        'allowed_paths': ['/publications/', '/resources/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'vacancy', 'procurement', 'audit', 'misconduct'],
        'alternate_urls': ['https://www.fao.org/europe/en/', 'https://www.fao.org/publications/en/'],
    },
    'UNICEF Europe Central Asia Reports': {
        'selectors': ['article a[href]', 'a[href*="/reports/"]', 'a[href*="/resources/"]', 'a[href*="/research-and-reports"]'],
        'allowed_paths': ['/reports/', '/resources/', '/research-and-reports'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'vacancy'],
        'alternate_urls': ['https://www.unicef.org/eca/research-and-reports'],
    },
    'ICG Central Asia Publications': {
        'selectors': ['article a[href]', 'a[href*="/content/"]', 'a[href*="/crisiswatch/"]'],
        'allowed_paths': ['/content/', '/crisiswatch/'],
        'exclude_terms': ['event', 'webinar', 'podcast', 'donate'],
    },
}

def institution_source_metadata(source_name):
    return INSTITUTION_SOURCE_REGISTRY.get(source_name, {
        'institution': source_name,
        'kind': 'report',
        'tier': 2,
    })

COUNTRY_ASSESSMENT_COUNTRIES = [
    {'country': '哈萨克斯坦', 'name': 'Kazakhstan', 'slug': 'kazakhstan', 'bti_code': 'KAZ'},
    {'country': '乌兹别克斯坦', 'name': 'Uzbekistan', 'slug': 'uzbekistan', 'bti_code': 'UZB'},
    {'country': '吉尔吉斯斯坦', 'name': 'Kyrgyzstan', 'slug': 'kyrgyzstan', 'bti_code': 'KGZ'},
    {'country': '塔吉克斯坦', 'name': 'Tajikistan', 'slug': 'tajikistan', 'bti_code': 'TJK'},
    {'country': '土库曼斯坦', 'name': 'Turkmenistan', 'slug': 'turkmenistan', 'bti_code': 'TKM'},
]

COUNTRY_ASSESSMENT_PROVIDERS = {
    'BTI Central Asia Country Reports': {
        'institution': 'Bertelsmann Stiftung Transformation Index',
        'kind': 'research_report',
        'tier': 1,
    },
    'Freedom House Central Asia Country Reports': {
        'institution': 'Freedom House',
        'kind': 'research_report',
        'tier': 1,
    },
    'Human Rights Watch Central Asia Country Chapters': {
        'institution': 'Human Rights Watch',
        'kind': 'research_report',
        'tier': 1,
        'urllib_fallback': True,
    },
}
COUNTRY_ASSESSMENT_SOURCE_NAMES = set(COUNTRY_ASSESSMENT_PROVIDERS)
DURABLE_PRESTIGE_DISCOVERY_SOURCES.update(COUNTRY_ASSESSMENT_SOURCE_NAMES)
TIER_ONE_PRESTIGE_DISCOVERY_SOURCES.update(COUNTRY_ASSESSMENT_SOURCE_NAMES)

def country_assessment_seed_records():
    """Build stable, first-party country-report entry points for all five states."""
    records = []
    for country in COUNTRY_ASSESSMENT_COUNTRIES:
        records.append({
            **country,
            'source': 'BTI Central Asia Country Reports',
            'url': 'https://bti-project.org/en/reports/country-report/' + country['bti_code'],
            'versioned_stable_url': True,
        })
        for edition_year in [TODAY.year, TODAY.year - 1]:
            records.append({
                **country,
                'source': 'Freedom House Central Asia Country Reports',
                'edition_year': edition_year,
                'url': (
                    'https://freedomhouse.org/country/' + country['slug']
                    + '/freedom-world/' + str(edition_year)
                ),
            })
            records.append({
                **country,
                'source': 'Human Rights Watch Central Asia Country Chapters',
                'edition_year': edition_year,
                'url': (
                    'https://www.hrw.org/world-report/' + str(edition_year)
                    + '/country-chapters/' + country['slug']
                ),
            })
    return records

# Research-information framework. The fields are orthogonal: one item may be
# a top-tier media investigation, a causal-analysis product, and a Kazakhstan-
# focused document at the same time.
RESEARCH_FRAMEWORK_VERSION = '2026-08'
SOURCE_TIER_DEFINITIONS = {
    1: '核心证据源：官方原始材料、顶级机构出版物、同行评议论文、顶级媒体深度报道',
    2: '专业补充源：区域专门机构、可信本地媒体、专题研究网络',
    3: '发现与线索源：聚合页、搜索结果、转载、一般新闻和待核验材料',
}
EVIDENCE_TYPE_DEFINITIONS = {
    'primary_official': '政府、议会、法律、统计和多边机构原始材料',
    'institutional_analysis': '智库、大学中心、研究机构报告与政策简报',
    'academic_paper': '同行评议论文、工作论文和学术专著章节',
    'media_investigation': '国际媒体调查、解释性长文、专题分析和数据报道',
    'local_observation': '中亚本地语种媒体、地方研究机构和社会观察',
    'data_dataset': '统计数据库、指标、调查数据和可复用数据集',
    'meeting_record': '会议纪要、联合声明、机制文件和议程材料',
    'discovery_lead': '用于发现，不直接作为最终证据的搜索或聚合线索',
}
DOCUMENT_FORM_DEFINITIONS = {
    'report': '研究报告/专题报告', 'policy_brief': '政策简报/政策备忘录',
    'working_paper': '工作论文', 'journal_article': '期刊论文',
    'deep_media': '媒体深度报道', 'dataset': '数据集/统计资料',
    'legal_text': '法律法规/判例/议会文件', 'meeting_record': '会议纪要/联合声明',
    'interview': '专家访谈', 'news': '一般新闻',
}
RESEARCH_FUNCTION_DEFINITIONS = {
    'situational_awareness': '事实与动态监测',
    'causal_analysis': '机制解释与因果分析',
    'policy_evaluation': '政策工具、执行与效果评估',
    'data_reference': '数据、指标与基线事实',
    'historical_context': '历史、制度与概念背景',
    'literature_review': '文献综述、理论与方法积累',
}
OUTPUT_CHANNEL_DEFINITIONS = {
    'daily_deep_digest': '日报深度阅读',
    'institution_library': '机构报告库',
    'academic_bibliography': '学术书目库',
    'data_watch': '数据与指标追踪',
    'primary_document_watch': '法律/政策原文追踪',
    'discovery_queue': '待核验发现队列',
}


REPORT_API_SOURCE_NAMES = {'World Bank Documents & Reports'}
WORLD_BANK_REPORT_QUERIES = [
    'Central Asia', 'Kazakhstan', 'Uzbekistan',
    'Kyrgyz Republic', 'Tajikistan', 'Turkmenistan',
    'Middle Corridor', 'Caspian', 'Aral Sea',
    'critical minerals Central Asia',
]
WORLD_BANK_ALLOWED_DOCUMENT_TYPES = {
    'brief', 'report', 'publication', 'working paper',
    'policy research working paper', 'research working paper',
    'economic & sector work', 'technical paper', 'sector report',
    'country economic memorandum', 'public expenditure review',
    'systematic country diagnostic',
}
WORLD_BANK_EXCLUDED_TITLE_TERMS = [
    'audited financial statement', 'audit report', 'procurement plan',
    'implementation status', 'disbursement', 'record of approval',
    'minutes', 'project information document', 'resettlement plan',
    'environmental and social commitment plan',
]

MEETING_MINUTES_SOURCES = {
    'SCO News': 'https://eng.sectsco.org/news/',
    'CICA Press Releases': 'https://www.s-cica.org/index.php?view=page&t=press_releases',
    'CAREC Events': 'https://carecprogram.org/?page_id=36',
    'UNRCCA Press Releases': 'https://unrcca.unmissions.org/en/press-releases',
}

ACADEMIC_QUERIES = [
    'Central Asia political economy governance state capacity',
    'Central Asia military security border Afghanistan',
    'Central Asia Russia China foreign policy relations',
    'Central Asia water allocation land tenure climate governance',
    'Middle Corridor Caspian transport logistics',
    'Central Asia labor migration remittances society',
    'Central Asia fiscal industrial policy labor institutions implementation',
    'Central Asia education language informal institutions historical memory',
]

# Crossref verifies and completes metadata for a compact set of the most
# Central-Asia-specific journals. OpenAlex handles the broader thematic search.
CROSSREF_DAILY_JOURNAL_KEYS = {
    'centralasiansurvey',
    'centralasianaffairs',
    'journalofeurasianstudies',
    'eurasiangeographyandeconomics',
    'postsovietaffairs',
    'europeasiastudies',
    'innerasia',
    'nationalitiespapers',
}
ACADEMIC_DAILY_TASK_COUNT = len(ACADEMIC_QUERIES) + 2

# Used only when the normal daily edition would otherwise be empty. These are
# not a rolling recap: they search for durable, previously unseen scholarship.
DURABLE_ACADEMIC_BACKFILL_QUERIES = [
    'Central Asia political economy fiscal industrial policy implementation',
    'Central Asia military security border governance',
    'Uzbekistan mahalla informal governance',
    'Kyrgyzstan civil society identity social structure',
    'Tajikistan local governance migration household',
    'Turkmenistan historical memory informal economy',
]

DEEP_DISCOVERY_QUERIES = [
    'Central Asia analysis report think tank',
    'Central Asia country assessment country profile political landscape',
    'Kazakhstan Uzbekistan Kyrgyzstan Tajikistan Turkmenistan country report governance society',
    'Central Asia human rights assessment media landscape state of democracy',
    'site:fpc.org.uk Kazakhstan Kyrgyzstan Uzbekistan Tajikistan Turkmenistan introduction rights governance',
    'site:bti-project.org/en/reports/country-report Central Asia',
    'site:freedomhouse.org/country Central Asia freedom world country report',
    'site:hrw.org/world-report country chapters Central Asia',
    'Central Asia political economy state capacity analysis report',
    'Central Asia ("central-local" OR "regional elites" OR patronage) (research OR analysis OR report)',
    'Kazakhstan (zhuz OR "informal institutions" OR "local governance") (research OR analysis OR report)',
    'Central Asia (fiscal OR "credit allocation" OR taxation) (institutions OR governance) (analysis OR report)',
    'Central Asia ("industrial policy" OR "state-owned enterprises" OR "labor relations") (institutions OR implementation) (analysis OR report)',
    'Central Asia military defense armed forces analysis report',
    'Central Asia security sector reform border security analysis',
    'Central Asia military procurement defense policy analysis',
    'Central Asia Afghanistan border security report',
    'Kazakhstan Uzbekistan Russia China security analysis think tank',
    'site:iiss.org Central Asia military defense security',
    'site:rusi.org Central Asia security defense analysis',
    'site:sipri.org Central Asia arms military security',
    'site:carnegieendowment.org Central Asia political economy governance',
    'site:chathamhouse.org Central Asia political economy security',
    'site:csis.org Central Asia security political economy',
    'Central Asia policy brief infrastructure energy water',
    'Uzbekistan (mahalla OR "informal institutions" OR "local governance") (research OR analysis OR report)',
    'Middle Corridor Central Asia analysis report',
    'Central Asia critical minerals energy transition analysis',
    'Central Asia ("water allocation" OR "land tenure" OR irrigation) (institutions OR governance) (analysis OR report)',
    'China Central Asia influence analysis think tank',
    'Russia Central Asia relations analysis report',
    'Central Asia labor migration remittances analysis',
    'Afghanistan Central Asia connectivity analysis',
    'Kyrgyzstan ("north-south" OR "regional elites" OR "civic activism") (research OR analysis OR report)',
    'Tajikistan ("local governance" OR "regional elites" OR "migrant households") (research OR analysis OR report)',
    'Central Asia (education OR "language policy" OR "historical memory") (institutions OR identity) (research OR analysis OR report)',
    'C5+1 Central Asia analysis policy brief',
    'EU Central Asia strategy analysis policy brief',
    'China-Central Asia infrastructure policy brief',
    'Russia Central Asia sanctions migration remittances analysis',
    'Kazakhstan critical minerals analysis report',
    'Kazakhstan political economy analysis report',
    'Uzbekistan economic reform analysis report',
    'Uzbekistan water governance policy brief',
    'Kyrgyzstan remittances migration analysis report',
    'Tajikistan hydropower water security analysis',
    'Turkmenistan ("informal economy" OR "resource distribution" OR "state capacity") (research OR analysis OR report)',
    'site:fpri.org Central Asia analysis',
    'site:centralasiaprogram.org Central Asia policy brief',
    'site:osce-academy.net Central Asia policy brief',
    'site:eucentralasia.eu Central Asia policy brief',
    'site:ucentralasia.org Central Asia report',
    'site:carecinstitute.org Central Asia policy brief',
    'site:silkroadstudies.org Central Asia report',
    'site:intellinews.com Central Asia analysis',
    'site:iwpr.net Central Asia analysis',
    'site:theconversation.com Central Asia Kazakhstan Uzbekistan analysis',
    'site:adb.org/publications Kazakhstan Uzbekistan Kyrgyzstan Tajikistan Turkmenistan report',
    'site:carnegieendowment.org/regions/russia-eurasia Central Asia commentary analysis',
    'site:csis.org/analysis Central Asia',
    'site:osw.waw.pl/en/publikacje Central Asia analysis',
    'site:ponarseurasia.org Central Asia policy memo',
    'site:jamestown.org Central Asia analysis',
    'site:eurasianet.org Central Asia analysis',
    'site:thediplomat.com Central Asia analysis',
    'site:cabar.asia Central Asia analysis',
    'site:timesca.com Central Asia analysis',
    'site:newlinesinstitute.org Central Asia analysis',
    'site:kisi.kz Central Asia analysis',
    'site:kisi.kz Kazakhstan strategic analysis report',
    'site:capsunlock.org Central Asia analysis',
    'site:eabr.org Central Asia report',
    'site:isrs.uz/en Uzbekistan Central Asia analysis report',
    'site:nisi.gov.kg/en Kyrgyzstan analysis report',
    'site:mts.tj Tajikistan analytical report',
    'site:centralasia.fes.de Central Asia publication',
    'site:wilsoncenter.org Central Asia analysis',
    'site:daviscenter.fas.harvard.edu Central Asia analysis',
    'site:fpc.org.uk Central Asia analysis',
    'site:sipri.org Central Asia analysis',
    'site:rand.org Central Asia report',
    'site:chinaglobalsouth.com Central Asia China analysis',
    'site:cer.eu Central Asia analysis',
    'site:pism.pl Central Asia analysis',
    'site:ispionline.it Central Asia analysis',
    'site:iai.it Central Asia analysis',
    'site:osw.waw.pl Central Asia analysis report',
    'Turkmenistan ("historical memory" OR "national identity" OR "informal economy") (research OR analysis OR report)',
    'site:swp-berlin.org Central Asia analysis',
    'site:clingendael.org Central Asia report',
    'site:iss.europa.eu Central Asia policy',
    'site:crisisgroup.org Central Asia report',
    # 2026-08-09 mainstream / major-institute discovery: these publishers
    # frequently expose Central Asia through broader Eurasia, Caspian,
    # transport, energy, or China/Russia framing rather than a CA section.
    'site:reuters.com Central Asia analysis report',
    'site:reuters.com Middle Corridor Caspian Kazakhstan Uzbekistan',
    'site:ft.com Central Asia analysis report',
    'site:ft.com Middle Corridor Caspian Central Asia',
    'site:economist.com Central Asia Kazakhstan Uzbekistan analysis',
    'site:nytimes.com Central Asia Kazakhstan Uzbekistan analysis',
    'site:brookings.edu Central Asia analysis report',
    'site:chathamhouse.org Central Asia report analysis',
    'site:crisisgroup.org Europe Central Asia analysis',
    'site:csis.org Central Asia Middle Corridor analysis',
    'site:foreignpolicy.com Central Asia analysis',
    'site:foreignaffairs.com Central Asia Eurasia analysis',
    # Google News RSS often ignores site: constraints. Keep publisher names
    # in the query as a second discovery path, then rely on publisher metadata
    # plus the normal deep/public gates to reject unrelated news.
    'Reuters Central Asia',
    'Reuters Kazakhstan Uzbekistan',
    'Financial Times Central Asia',
    'Financial Times Kazakhstan Uzbekistan',
    'The Economist Central Asia Kazakhstan Uzbekistan',
    'The New York Times Central Asia Kazakhstan Uzbekistan',
    'Brookings Central Asia',
    'Chatham House Central Asia',
    'Crisis Group Central Asia',
    'Carnegie Central Asia',
    'CSIS Central Asia',
    'ADB Central Asia report',
    'OECD Eurasia Central Asia publication',
    'IOM Central Asia report migration',
    'UNODC Central Asia report governance trafficking',
    'site:cacianalyst.org Central Asia analysis',
    'site:gmfus.org Central Asia Kazakhstan Uzbekistan analysis',
    # P1 2026-07-18: Doubao gap sources + expert authors (discovery only; still depth-gated)
    'site:intellinews.com Central Asia OR Kazakhstan OR Uzbekistan analysis',
    'site:iea.org Central Asia energy OR Kazakhstan OR Uzbekistan',
    'site:frontiersin.org Central Asia political OR geopolitics',
    'Bloomberg Central Asia analysis Kazakhstan Uzbekistan',
    'Anadolu Agency Central Asia analysis Kazakhstan Uzbekistan',
    'Alexander Cooley Central Asia analysis OR author',
    'Nargis Kassenova Central Asia analysis OR Kazakhstan',
    'Joanna Lillis Kazakhstan analysis Central Asia',
    'David Trilling Central Asia analysis Eurasianet',
    'Temur Umarov Central Asia Carnegie analysis',
    'site:carnegieendowment.org Temur Umarov Central Asia',
    'The Central Asia Brief analysis',
    'Central Asia Monitor analysis report',
    # Priority deep expansion 2026-07-18
    'site:iwpr.net Central Asia investigation OR analysis',
    'site:thethirdpole.net Central Asia OR Aral OR Amu Darya OR Syr Darya',
    'site:dialogue.earth Central Asia water OR climate OR energy',
    'site:isrs.uz Central Asia OR Uzbekistan analysis',
    'site:oxussociety.org Central Asia analysis',
    'site:capsunlock.org Central Asia analysis report',
    'site:iiss.org Central Asia strategic OR security analysis',
    'site:merics.org Central Asia China OR Belt and Road',
    'site:wilsoncenter.org Kennan Cable Central Asia',
    'Erica Marat Central Asia analysis OR security',
    'Marlene Laruelle Central Asia analysis OR ideology',
    'Sebastien Peyrouse Central Asia analysis',
    'Svante Cornell Central Asia analysis OR Caucasus',
    # Dedicated institution publication queries; these complement direct
    # publication-page adapters and catch items whose title omits "Central Asia".
    'PONARS Eurasia Central Asia policy memo',
    'Carnegie Russia Eurasia Central Asia publication',
    'Brookings Central Asia report',
    'CSIS Russia Eurasia Central Asia report',
    'Chatham House Russia Eurasia Central Asia paper',
    'RUSI Russia Eurasia Central Asia analysis',
    'PISM Central Asia policy paper',
    'Wilson Center Kennan Central Asia paper',
    'Davis Center Harvard Central Asia publication',
    'FPRI Eurasia Central Asia policy brief',
    # Country- and issue-led discovery: major institutions often omit the
    # phrase "Central Asia" from titles and instead foreground one state,
    # Eurasia, the Caspian, security, energy, or transport corridors.
    'site:csis.org/analysis Kazakhstan Uzbekistan Kyrgyzstan Tajikistan Turkmenistan Eurasia Caspian',
    'site:carnegieendowment.org/research Kazakhstan Uzbekistan Kyrgyzstan Tajikistan Turkmenistan Eurasia',
    'site:chathamhouse.org Kazakhstan Uzbekistan Kyrgyzstan Tajikistan Turkmenistan Caspian analysis',
    'site:rusi.org/explore-our-research Kazakhstan Uzbekistan Kyrgyzstan Tajikistan Turkmenistan Eurasia',
    'site:ecfr.eu/publication Kazakhstan Uzbekistan Kyrgyzstan Tajikistan Turkmenistan Caspian',
    'site:ifri.org/en/papers Kazakhstan Uzbekistan Kyrgyzstan Tajikistan Turkmenistan Caspian',
    'Kazakhstan governance political economy institutional reform think tank report',
    'Uzbekistan reform state capacity political economy think tank report',
    'Kyrgyzstan Tajikistan China security border governance research report',
    'Turkmenistan gas political economy governance research report',
    'Caspian energy security critical minerals policy report',
    'Eurasia railway corridor Kazakhstan Uzbekistan strategic analysis',
]

NEIGHBOR_DEEP_DISCOVERY_GROUPS = [
    {
        'source': 'Deep Discovery: Google News RU Neighbors',
        'hl': 'ru', 'gl': 'RU', 'ceid': 'RU:ru', 'lookback_days': 365,
        'queries': [
            '"Центральная Азия" анализ исследование доклад',
            'Казахстан Узбекистан Кыргызстан Таджикистан Туркменистан анализ',
            'site:russiancouncil.ru "Центральная Азия"',
            'site:valdaiclub.com "Центральная Азия"',
            'site:imemo.ru "Центральная Азия"',
            'site:globalaffairs.ru "Центральная Азия"',
        ],
    },
    {
        'source': 'Deep Discovery: Google News TR Neighbors',
        'hl': 'tr', 'gl': 'TR', 'ceid': 'TR:tr', 'lookback_days': 365,
        'queries': [
            '"Orta Asya" analiz rapor araştırma',
            'Kazakistan Özbekistan Kırgızistan Tacikistan Türkmenistan analiz',
            'site:ankasam.org "Orta Asya"',
            'site:orsam.org.tr "Orta Asya"',
            'site:avim.org.tr "Orta Asya"',
            'site:tepav.org.tr "Orta Asya"',
        ],
    },
    {
        'source': 'Deep Discovery: Google News FA Neighbors',
        'hl': 'fa', 'gl': 'IR', 'ceid': 'IR:fa', 'lookback_days': 365,
        'queries': [
            '"آسیای مرکزی" تحلیل گزارش پژوهش',
            'قزاقستان ازبکستان قرقیزستان تاجیکستان ترکمنستان تحلیل',
            'site:ipis.ir "آسیای مرکزی"',
            'site:iras.ir "آسیای مرکزی"',
        ],
    },
    {
        'source': 'Deep Discovery: Google News South Caspian Neighbors',
        'hl': 'en-IN', 'gl': 'IN', 'ceid': 'IN:en', 'lookback_days': 365,
        'queries': [
            'site:aissonline.org Central Asia analysis report',
            'site:areu.org.af Central Asia research report',
            'site:issi.org.pk Central Asia analysis',
            'site:ipripak.org Central Asia analysis',
            'site:aircenter.az Central Asia analysis',
            'site:idd.az Central Asia analysis',
            'site:icwa.in Central Asia issue brief',
            'site:vifindia.org Central Asia analysis',
            'site:idsa.in Central Asia issue brief',
            'site:orfonline.org Central Asia analysis',
            'site:aa.com.tr/en/analysis Central Asia',
            'site:tehrantimes.com Central Asia analysis',
            'site:dawn.com Central Asia analysis',
            'site:tolonews.com Central Asia analysis',
            'site:trend.az Central Asia analysis',
        ],
    },
]

DEEP_DISCOVERY_SOURCES = {
    'Deep Discovery: Google News': [
        'https://news.google.com/rss/search?q=' + urllib.parse.quote(query + ' when:30d') + '&hl=en-US&gl=US&ceid=US:en'
        for query in DEEP_DISCOVERY_QUERIES
    ]
}
for group in NEIGHBOR_DEEP_DISCOVERY_GROUPS:
    DEEP_DISCOVERY_SOURCES[group['source']] = [
        'https://news.google.com/rss/search?q='
        + urllib.parse.quote(query + ' when:' + str(group['lookback_days']) + 'd')
        + '&hl=' + group['hl'] + '&gl=' + group['gl'] + '&ceid=' + group['ceid']
        for query in group['queries']
    ]
DEEP_DISCOVERY_TOTAL_TASKS = sum(len(urls) for urls in DEEP_DISCOVERY_SOURCES.values())

SINO_WATCH_QUERY_GROUPS = [
    {
        'source': 'Sino Watch: Google News EN',
        'hl': 'en', 'gl': 'US', 'ceid': 'US:en',
        'queries': [
            'China Central Asia (protest OR pollution OR land OR labor OR debt OR corruption OR surveillance)',
            'Chinese company Kazakhstan (protest OR pollution OR workers OR jobs OR land OR dispute)',
            'Chinese investment Uzbekistan (controversy OR labor OR environment OR debt OR corruption)',
            'Chinese project Kyrgyzstan Tajikistan (protest OR pollution OR workers OR contract OR dispute)',
            'Xinjiang Central Asia families trade border rights investigation',
            'China Central Asia environmental conflict community opposition analysis',
            'China Central Asia debt contract transparency local backlash report',
            'China Central Asia surveillance digital governance rights report',
        ],
    },
    {
        'source': 'Sino Watch: Google News RU',
        'hl': 'ru', 'gl': 'RU', 'ceid': 'RU:ru',
        'queries': [
            'Китай Центральная Азия (протест OR загрязнение OR земля OR рабочие OR долг OR коррупция)',
            'китайская компания Казахстан (протест OR экология OR рабочие OR занятость OR конфликт)',
            'китайские инвестиции Узбекистан (скандал OR коррупция OR труд OR экология OR долг)',
            'Китай Кыргызстан Таджикистан (протест OR загрязнение OR контракт OR недовольство)',
            'Синьцзян Центральная Азия семьи граница права расследование',
            'Китай Центральная Азия слежка цифровое управление права',
        ],
    },
    {
        'source': 'Sino Watch: Google News TR/CA',
        'hl': 'tr', 'gl': 'TR', 'ceid': 'TR:tr',
        'queries': [
            'Çin Orta Asya (protesto OR çevre kirliliği OR işçi OR borç OR yolsuzluk)',
            'Çin şirketi Kazakistan (protesto OR işçiler OR çevre OR anlaşmazlık)',
            'Çin yatırımı Özbekistan (tartışma OR emek OR çevre OR borç)',
            'Қытай Қазақстан (наразылық OR экология OR жұмыс OR жер)',
            'Китай Казахстан (протест OR загрязнение OR рабочие OR коррупция)',
        ],
    },
]
SINO_WATCH_LOCAL_QUERY_GROUPS = [
    {
        'source': 'Sino Watch Local Search: Kazakhstan (kk)',
        'hl': 'kk', 'gl': 'KZ', 'ceid': 'KZ:kk',
        'queries': [
            'Қытай Қазақстан наразылық',
            'Қытай Қазақстан экология дау',
            'Қытай инвестициясы Қазақстан сын',
            'Қытай жұмысшылары Қазақстан еңбек дауы',
            'Шыңжаң Қазақстан қазақтар құқық',
        ],
    },
    {
        'source': 'Sino Watch Local Search: Uzbekistan (uz)',
        'hl': 'uz', 'gl': 'UZ', 'ceid': 'UZ:uz',
        'queries': [
            'Xitoy Oʻzbekiston norozilik',
            'Xitoy kompaniyasi Oʻzbekiston ekologiya',
            'Xitoy investitsiyasi Oʻzbekiston korrupsiya',
            'Xitoy ishchilari Oʻzbekiston mehnat nizosi',
            'Shinjon Oʻzbekiston huquqlar',
        ],
    },
    {
        'source': 'Sino Watch Local Search: Kyrgyzstan (ky)',
        'hl': 'ky', 'gl': 'KG', 'ceid': 'KG:ky',
        'queries': [
            'Кытай Кыргызстан нааразычылык',
            'Кытай компаниясы Кыргызстан экология',
            'Кытай долбоору Кыргызстан карыз',
            'Кытай жумушчулары Кыргызстан талаш',
            'Шинжаң Кыргызстан укук',
        ],
    },
    {
        'source': 'Sino Watch Local Search: Tajikistan (tg)',
        'hl': 'tg', 'gl': 'TJ', 'ceid': 'TJ:tg',
        'queries': [
            'Чин Тоҷикистон эътироз',
            'ширкати чинӣ Тоҷикистон баҳс',
            'сармоягузории Чин Тоҷикистон танқид',
            'коргарони чинӣ Тоҷикистон ихтилоф',
            'Синзян Тоҷикистон ҳуқуқ',
        ],
    },
    {
        'source': 'Sino Watch Local Search: Turkmenistan (tk)',
        'hl': 'tk', 'gl': 'TM', 'ceid': 'TM:tk',
        'queries': [
            'Hytaý Türkmenistan nägilelik',
            'Hytaý taslamasy Türkmenistan jedel',
            'Hytaý karzy Türkmenistan tankyt',
            'Hytaý işçileri Türkmenistan zähmet dawasy',
            'Şyngjan Türkmenistan hukuk',
        ],
    },
]
SINO_WATCH_QUERY_GROUPS.extend(SINO_WATCH_LOCAL_QUERY_GROUPS)
SINO_WATCH_DISCOVERY_SOURCES = {}
for group in SINO_WATCH_QUERY_GROUPS:
    SINO_WATCH_DISCOVERY_SOURCES[group['source']] = [
        'https://news.google.com/rss/search?q='
        + urllib.parse.quote(query + ' when:' + str(SINO_WATCH_LOOKBACK_DAYS) + 'd')
        + '&hl=' + group['hl'] + '&gl=' + group['gl'] + '&ceid=' + group['ceid']
        for query in group['queries']
    ]
SINO_WATCH_TOTAL_TASKS = sum(len(urls) for urls in SINO_WATCH_DISCOVERY_SOURCES.values())
# The five local-language query groups returned HTTP 200 with almost no items
# from 2026-10-25 to 10-31 (an index-coverage gap, not request failures), while
# the local source heads below already scan the same media daily. They now run
# once a week; the catalog above stays complete.
SINO_WATCH_LOCAL_QUERY_WEEKDAY = 0  # Monday
SINO_WATCH_LOCAL_QUERY_SOURCE_NAMES = {group['source'] for group in SINO_WATCH_LOCAL_QUERY_GROUPS}

def sino_watch_scheduled_discovery_sources(run_date=None):
    run_date = run_date or TODAY
    if run_date.weekday() == SINO_WATCH_LOCAL_QUERY_WEEKDAY:
        return dict(SINO_WATCH_DISCOVERY_SOURCES)
    return {
        source: urls
        for source, urls in SINO_WATCH_DISCOVERY_SOURCES.items()
        if source not in SINO_WATCH_LOCAL_QUERY_SOURCE_NAMES
    }

SINO_WATCH_LOCAL_FEEDS = {
    'Sino Watch Local: Kazakhstan (kk)｜Azattyq': 'https://www.azattyq.org/api/',
    'Sino Watch Local: Uzbekistan (uz)｜Gazeta.uz': 'https://gazeta.uz/uz/rss/',
    'Sino Watch Local: Uzbekistan (uz)｜UzA': 'https://uza.uz/oz/rss',
    'Sino Watch Local: Uzbekistan (uz)｜Kun.uz': 'https://kun.uz/news/rss?lang=uz',
    'Sino Watch Local: Kyrgyzstan (ky/ru)｜Kabar': 'https://kabar.kg/rss.xml',
    'Sino Watch Local: Kyrgyzstan (ky/ru)｜Kloop': 'https://kloop.kg/feed/',
    'Sino Watch Local: Kyrgyzstan (ky)｜Azattyk': 'https://www.azattyk.org/api/',
    'Sino Watch Local: Tajikistan (tg/ru)｜Ozodi': 'https://www.ozodi.org/api/',
    'Sino Watch Local: Tajikistan (tg)｜Asia-Plus': 'https://asiaplus.news/tg/feed/',
}
SINO_WATCH_LOCAL_WEB_SOURCES = {
    'Sino Watch Local: Kazakhstan (kk)｜Egemen Qazaqstan': 'https://egemen.kz/',
    'Sino Watch Local: Kazakhstan (kk)｜Aikyn': 'https://aikyn.kz/',
    'Sino Watch Local: Kazakhstan (ru/kk)｜Vlast.kz': 'https://vlast.kz/',
    'Sino Watch Local: Uzbekistan (uz)｜Daryo': 'https://daryo.uz/uz',
    'Sino Watch Local: Uzbekistan (uz)｜Spot': 'https://www.spot.uz/oz/',
    'Sino Watch Local: Kyrgyzstan (ky)｜Kloop': 'https://ky.kloop.asia/',
    'Sino Watch Local: Kyrgyzstan (ky/ru)｜Kaktus': 'https://kaktus.media/',
    'Sino Watch Local: Kyrgyzstan (ky/ru)｜24.kg': 'https://24.kg/',
    'Sino Watch Local: Tajikistan (tg/ru)｜Avesta': 'https://avesta.tj/',
    'Sino Watch Local: Turkmenistan (tk)｜Turkmenistan.gov.tm': 'https://turkmenistan.gov.tm/tk',
    'Sino Watch Local: Turkmenistan (tk)｜TDH': 'https://tdh.gov.tm/tk',
    'Sino Watch Local: Turkmenistan (tk)｜Orient': 'https://orient.tm/tk',
    'Sino Watch Local: Turkmenistan (ru)｜Turkmen.news': 'https://turkmen.news/',
}
SINO_WATCH_LOCAL_SOURCE_META = {
    'Sino Watch Local: Kazakhstan (kk)｜Azattyq': {'country': '哈萨克斯坦', 'language': 'kk', 'tier': 2},
    'Sino Watch Local: Kazakhstan (kk)｜Egemen Qazaqstan': {'country': '哈萨克斯坦', 'language': 'kk', 'tier': 2},
    'Sino Watch Local: Kazakhstan (kk)｜Aikyn': {'country': '哈萨克斯坦', 'language': 'kk', 'tier': 2},
    'Sino Watch Local: Kazakhstan (ru/kk)｜Vlast.kz': {'country': '哈萨克斯坦', 'language': 'ru/kk', 'tier': 2},
    'Sino Watch Local: Uzbekistan (uz)｜Gazeta.uz': {'country': '乌兹别克斯坦', 'language': 'uz', 'tier': 2},
    'Sino Watch Local: Uzbekistan (uz)｜UzA': {'country': '乌兹别克斯坦', 'language': 'uz', 'tier': 2},
    'Sino Watch Local: Uzbekistan (uz)｜Kun.uz': {'country': '乌兹别克斯坦', 'language': 'uz', 'tier': 2},
    'Sino Watch Local: Uzbekistan (uz)｜Daryo': {'country': '乌兹别克斯坦', 'language': 'uz', 'tier': 2},
    'Sino Watch Local: Uzbekistan (uz)｜Spot': {'country': '乌兹别克斯坦', 'language': 'uz', 'tier': 2},
    'Sino Watch Local: Kyrgyzstan (ky/ru)｜Kabar': {'country': '吉尔吉斯斯坦', 'language': 'ky/ru', 'tier': 2},
    'Sino Watch Local: Kyrgyzstan (ky/ru)｜Kloop': {'country': '吉尔吉斯斯坦', 'language': 'ky/ru', 'tier': 2},
    'Sino Watch Local: Kyrgyzstan (ky)｜Azattyk': {'country': '吉尔吉斯斯坦', 'language': 'ky', 'tier': 2},
    'Sino Watch Local: Kyrgyzstan (ky)｜Kloop': {'country': '吉尔吉斯斯坦', 'language': 'ky', 'tier': 2},
    'Sino Watch Local: Kyrgyzstan (ky/ru)｜Kaktus': {'country': '吉尔吉斯斯坦', 'language': 'ky/ru', 'tier': 2},
    'Sino Watch Local: Kyrgyzstan (ky/ru)｜24.kg': {'country': '吉尔吉斯斯坦', 'language': 'ky/ru', 'tier': 2},
    'Sino Watch Local: Tajikistan (tg/ru)｜Ozodi': {'country': '塔吉克斯坦', 'language': 'tg/ru', 'tier': 2},
    'Sino Watch Local: Tajikistan (tg)｜Asia-Plus': {'country': '塔吉克斯坦', 'language': 'tg', 'tier': 2},
    'Sino Watch Local: Tajikistan (tg/ru)｜Avesta': {'country': '塔吉克斯坦', 'language': 'tg/ru', 'tier': 2},
    'Sino Watch Local: Turkmenistan (tk)｜Turkmenistan.gov.tm': {'country': '土库曼斯坦', 'language': 'tk', 'tier': 2},
    'Sino Watch Local: Turkmenistan (tk)｜TDH': {'country': '土库曼斯坦', 'language': 'tk', 'tier': 2},
    'Sino Watch Local: Turkmenistan (tk)｜Orient': {'country': '土库曼斯坦', 'language': 'tk', 'tier': 2},
    'Sino Watch Local: Turkmenistan (ru)｜Turkmen.news': {'country': '土库曼斯坦', 'language': 'ru', 'tier': 2},
}
SINO_WATCH_LOCAL_SEARCH_META = {
    'Sino Watch Local Search: Kazakhstan (kk)': {'country': '哈萨克斯坦', 'language': 'kk', 'tier': 2},
    'Sino Watch Local Search: Uzbekistan (uz)': {'country': '乌兹别克斯坦', 'language': 'uz', 'tier': 2},
    'Sino Watch Local Search: Kyrgyzstan (ky)': {'country': '吉尔吉斯斯坦', 'language': 'ky', 'tier': 2},
    'Sino Watch Local Search: Tajikistan (tg)': {'country': '塔吉克斯坦', 'language': 'tg', 'tier': 2},
    'Sino Watch Local Search: Turkmenistan (tk)': {'country': '土库曼斯坦', 'language': 'tk', 'tier': 2},
}
SINO_WATCH_LOCAL_SOURCE_NAMES = (
    set(SINO_WATCH_LOCAL_FEEDS)
    | set(SINO_WATCH_LOCAL_WEB_SOURCES)
    | {group['source'] for group in SINO_WATCH_LOCAL_QUERY_GROUPS}
)

def sino_watch_local_meta(source_name):
    source_name = clean_text(source_name)
    base_name = source_name.split('｜', 1)[0]
    return (
        SINO_WATCH_LOCAL_SOURCE_META.get(source_name)
        or SINO_WATCH_LOCAL_SOURCE_META.get(base_name)
        or SINO_WATCH_LOCAL_SEARCH_META.get(source_name)
        or SINO_WATCH_LOCAL_SEARCH_META.get(base_name)
        or {}
    )

def annotate_sino_watch_local_item(item):
    metadata = sino_watch_local_meta(item.get('source', ''))
    if not metadata:
        return item
    item.update({
        'source_type': 'sino_watch_local',
        'source_tier': metadata.get('tier', 2),
        'local_country': metadata.get('country', ''),
        'local_language': metadata.get('language', ''),
    })
    return item

def compile_publisher_term_matcher(terms):
    """Match publisher names with the same boundary rule as count_terms.

    Plain ASCII names such as 'rand' or 'the diplomat' must match whole words, so
    'Brand Icon Image' or 'The Diplomatic Insight' no longer pass as trusted.
    Domain-like or non-ASCII terms such as 'kun.uz' or 'rfe/rl' stay substrings.
    """
    word_terms = set()
    substring_terms = set()
    for term in terms:
        term = str(term or '').strip().lower()
        if not term:
            continue
        if re.fullmatch(r'[a-z0-9][a-z0-9 -]*', term):
            word_terms.add(term)
        else:
            substring_terms.add(term)
    word_pattern = None
    if word_terms:
        alternatives = '|'.join(re.escape(term) for term in sorted(word_terms, key=len, reverse=True))
        word_pattern = re.compile(r'(?<![a-z0-9])(?:' + alternatives + r')(?![a-z0-9])')
    substring_terms = sorted(substring_terms)

    def matches(text):
        surface = clean_text(text).lower()
        if not surface:
            return False
        if word_pattern is not None and word_pattern.search(surface):
            return True
        return any(term in surface for term in substring_terms)

    return matches

DEEP_DISCOVERY_TRUSTED_PUBLISHERS = [
    'ifri', 'csis', 'center for strategic and international studies',
    'world economic forum', 'eurasia review', 'the diplomat',
    'fpri', 'foreign policy research institute', 'bne', 'intellinews', 'bne intellinews',
    'fergana', 'fergana news', 'iea', 'international energy agency', 'frontiers',
    'bloomberg', 'anadolu', 'anadolu agency',
    'iwpr', 'institute for war and peace reporting',
    'the third pole', 'third pole', 'dialogue earth',
    'oxus society', 'oxus', 'iiss', 'merics', 'kennan cable',
    'foundation for defense of democracies', 'carnegie', 'brookings',
    'chatham house', 'rusi', 'atlantic council', 'stimson',
    'observer research foundation', 'orfonline', 'east asia forum',
    'jamestown', 'central asia-caucasus analyst', 'cabar', 'eurasianet',
    'central asia program', 'osce academy', 'eucam',
    'university of central asia', 'carec institute',
    'kaziss', 'kisi', 'kazakhstan institute for strategic studies',
    'friedrich ebert', 'central asian policy studies', 'caps unlock',
    'silk road studies', 'central asia-caucasus institute',
    'wilson center', 'kennan institute', 'davis center', 'harvard',
    'foreign policy research institute', 'foreign policy centre',
    'sipri', 'stockholm international peace research institute',
    'rand', 'china global south', 'centre for european reform',
    'pism', 'polish institute of international affairs',
    'ispi', 'istituto affari internazionali', 'iai',
    'the times of central asia', 'the astana times',
    'new lines institute', 'the conversation',
    'international crisis group', 'wilson center', 'ponars', 'osw',
    'institute for strategic and regional studies', 'isrs',
    'national institute for strategic initiatives', 'nisi',
    'center for strategic research', 'mts.tj',
    'swp', 'clingendael', 'euiss', 'ecfr', 'merics', 'idos',
    'world bank', 'adb', 'asian development bank', 'oecd', 'undp',
    'reuters', 'financial times', 'the economist', 'new york times',
    'unicef', 'iom', 'unodc', 'rfe/rl', 'radio free europe',
    # Authoritative neighboring-country institutions and strict-gated media.
    'russian international affairs council', 'russiancouncil.ru',
    'valdai discussion club', 'valdaiclub.com', 'imemo',
    'russia in global affairs', 'globalaffairs.ru',
    'ankara crisis and policy research center', 'ankasam',
    'center for middle eastern studies', 'orsam',
    'center for eurasian studies', 'avim', 'tepav',
    'institute for political and international studies', 'ipis.ir',
    'institute for iran and eurasia studies', 'iras.ir',
    'afghan institute for strategic studies', 'aissonline.org',
    'afghanistan research and evaluation unit', 'areu.org.af',
    'institute of strategic studies islamabad', 'issi.org.pk',
    'islamabad policy research institute', 'ipripak.org',
    'center of analysis of international relations', 'aircenter.az',
    'institute for development and diplomacy', 'idd.az',
    'indian council of world affairs', 'icwa.in',
    'vivekananda international foundation', 'vifindia.org',
    'manohar parrikar institute', 'idsa.in', 'gateway house',
    'anadolu agency', 'tehran times', 'islamic republic news agency',
    'dawn', 'tolonews', 'trend news agency',
    # Domain-style publisher labels that whole-word matching would otherwise miss.
    'frontiersin.org', 'carnegieendowment.org', 'oxussociety.org', 'ponarseurasia.org',
]
DEEP_DISCOVERY_TRUSTED_LOWER = [term.lower() for term in DEEP_DISCOVERY_TRUSTED_PUBLISHERS]
DEEP_DISCOVERY_TRUSTED_MATCHER = compile_publisher_term_matcher(DEEP_DISCOVERY_TRUSTED_LOWER)

NEIGHBOR_INSTITUTION_PUBLISHER_GROUPS = {
    '俄罗斯': [
        'russian international affairs council', 'russiancouncil.ru',
        'valdai discussion club', 'valdaiclub.com', 'imemo',
        'russia in global affairs', 'globalaffairs.ru',
    ],
    '土耳其': [
        'ankara crisis and policy research center', 'ankasam',
        'center for middle eastern studies', 'orsam',
        'center for eurasian studies', 'avim', 'tepav',
    ],
    '伊朗': [
        'institute for political and international studies', 'ipis.ir',
        'institute for iran and eurasia studies', 'iras.ir',
    ],
    '阿富汗': [
        'afghan institute for strategic studies', 'aissonline.org',
        'afghanistan research and evaluation unit', 'areu.org.af',
    ],
    '巴基斯坦': [
        'institute of strategic studies islamabad', 'issi.org.pk',
        'islamabad policy research institute', 'ipripak.org',
    ],
    '南高加索': [
        'center of analysis of international relations', 'aircenter.az',
        'institute for development and diplomacy', 'idd.az',
    ],
    '印度': [
        'indian council of world affairs', 'icwa.in',
        'vivekananda international foundation', 'vifindia.org',
        'manohar parrikar institute', 'idsa.in',
        'observer research foundation', 'orfonline', 'gateway house',
    ],
}

def neighboring_perspective_region(publisher_text):
    surface = clean_text(publisher_text).lower()
    for region, terms in NEIGHBOR_INSTITUTION_PUBLISHER_GROUPS.items():
        if any(term in surface for term in terms):
            return region
    return ''


def is_neighbor_institution_publisher_text(publisher_text):
    return bool(neighboring_perspective_region(publisher_text))

NEIGHBOR_TIER_ONE_PUBLISHER_TERMS = [
    'russian international affairs council', 'russiancouncil.ru',
    'valdai discussion club', 'valdaiclub.com', 'imemo',
    'institute for political and international studies', 'ipis.ir',
    'afghan institute for strategic studies', 'aissonline.org',
    'afghanistan research and evaluation unit', 'areu.org.af',
    'institute of strategic studies islamabad', 'issi.org.pk',
    'center of analysis of international relations', 'aircenter.az',
    'indian council of world affairs', 'icwa.in',
    'manohar parrikar institute', 'idsa.in',
    'observer research foundation', 'orfonline',
]

def neighbor_institution_tier(publisher_text):
    surface = clean_text(publisher_text).lower()
    return 1 if any(term in surface for term in NEIGHBOR_TIER_ONE_PUBLISHER_TERMS) else 2

# Publisher names alone are insufficient when Google News ignores site filters.
# Frontiers remains discoverable, but receives lower priority and stricter topic
# alignment so unrelated medicine/education papers do not pass through.
DISCOVERY_LOW_PRIORITY_PUBLISHERS = {'frontiers', 'frontiersin.org'}
FRONTIERS_RELEVANCE_TERMS = {
    'politic', 'geopolit', 'governance', 'diplomac', 'migration', 'security',
    'institution', 'policy', 'international relation', 'conflict',
    'regional cooperation', 'state', 'regime', 'reform', 'central asia',
    'kazakhstan', 'uzbekistan', 'kyrgyzstan', 'tajikistan', 'turkmenistan',
}
FRONTIERS_COUNTRY_TERMS = {
    'central asia', 'kazakhstan', 'uzbekistan', 'kyrgyzstan',
    'tajikistan', 'turkmenistan',
}

DEEP_DISCOVERY_EXCLUDED_PUBLISHERS = [
    'travel and tour world', 'nomad lawyer', 'facebook', 'kabulnow',
    'tourism', 'aviation', 'airline', 'airport', 'pr newswire',
    'globe newswire', 'business wire', 'ein presswire', 'eventbrite',
    'linkedin', 'instagram', 'youtube',
]
DEEP_DISCOVERY_EXCLUDED_LOWER = [term.lower() for term in DEEP_DISCOVERY_EXCLUDED_PUBLISHERS]

SINO_WATCH_EXCLUDED_PUBLISHER_LOWER = set(DEEP_DISCOVERY_EXCLUDED_LOWER) | {
    'facebook', 'instagram', 'telegram', 'youtube', 'tiktok', 'reddit',
    'twitter', 'x.com', 'threads', 'linkedin', 'whatsapp',
}
SINO_WATCH_TRUSTED_PUBLISHER_TERMS = set(DEEP_DISCOVERY_TRUSTED_LOWER) | {
    'azattyq', 'azattyq.org', 'orda.kz', 'vlast.kz', 'kursiv', 'kloop',
    'cabar.asia', 'fergana', 'novastan', 'the times of central asia',
    'asia-plus', 'asiaplustj', '24.kg', 'akipress', 'gazeta.uz', 'kun.uz',
    'spot.uz', 'podrobno.uz', 'the astana times', 'inbusiness.kz',
    'orda', 'kaktus.media', 'radio azattyq',
    'associated press', 'ap news', 'bbc', 'the guardian', 'financial times',
    'reuters', 'bloomberg', 'the economist', 'new york times', 'al jazeera',
    'france 24', 'kommersant', 'interfax', 'ria novosti', 'tass',
    'international monetary fund', 'imf', 'european bank for reconstruction',
    'ebrd', 'food and agriculture organization', 'fao', 'osce',
    'carec', 'shanghai cooperation organisation', 'united nations',
    'unrcca', 'unescap', 'freedom house', 'bertelsmann', 'sipri', 'iiss',
    'human rights watch', 'crisis group', 'international crisis group',
    'open society', 'rsis', 'saia', 'south asian institute of international affairs',
}
SINO_WATCH_TRUSTED_PUBLISHER_LOWER = [term.lower() for term in SINO_WATCH_TRUSTED_PUBLISHER_TERMS]
SINO_WATCH_TRUSTED_MATCHER = compile_publisher_term_matcher(SINO_WATCH_TRUSTED_PUBLISHER_LOWER)

ACADEMIC_SOURCE_NAMES = {'Academic: Crossref', 'Academic: OpenAlex'}

# The main pipeline already checks a much wider international source network
# than the dedicated Sino-Central Asia discovery queries. Reuse those records
# in the controversy-watch sidecar instead of issuing a second request to the
# same publisher. This is a source scope, not a quality exemption: every
# reused item still passes the normal China/Central Asia/dispute/depth gates.
SINO_WATCH_INTERNATIONAL_MEDIA_SOURCES = {
    'Reuters World', 'AP News', 'BBC World', 'Financial Times World',
    'Financial Times Asia', 'The Economist Asia', 'The Economist Europe',
    'New York Times World', 'Washington Post World', 'Nikkei Asia',
    'The Guardian World', 'Al Jazeera', 'France 24 EN', 'DW English',
    'Euronews', 'Le Monde', 'Foreign Policy', 'Foreign Affairs',
    'The Diplomat', 'The Diplomat Central Asia',
    'The Diplomat China-Central Asia', 'Eurasianet',
    'The Times of Central Asia', 'CABAR.asia', 'IWPR Central Asia',
    'Fergana News English', 'New Lines Central Asia',
    'Global Voices Central Asia', 'The Third Pole', 'Dialogue Earth',
    'RFE/RL Central Asia', 'Kavkaz.Realii', 'Meduza', 'Riddle Russia',
    'Lowy Interpreter', 'Middle East Eye', 'NDTV World',
    'bne IntelliNews Central Asia', 'Anadolu Agency', 'Tehran Times',
    'Dawn', 'TOLOnews', 'Trend AZ',
}

SINO_WATCH_INTERNATIONAL_RESEARCH_SOURCES = {
    'Carnegie Endowment', 'Carnegie Endowment Central Asia',
    'Carnegie Russia-Eurasia Publications', 'Brookings Russia and Eurasia',
    'Brookings Central Asia Research', 'CSIS Central Asia',
    'CSIS Russia and Eurasia Publications', 'Atlantic Council Central Asia',
    'Stimson Center Eurasia', 'Chatham House Russia and Eurasia',
    'Chatham House Russia-Eurasia Publications', 'RUSI Central Asia',
    'RUSI Russia-Eurasia Publications', 'International Crisis Group Central Asia',
    'ICG Central Asia Publications', 'Human Rights Watch',
    'Human Rights Watch Central Asia', 'Human Rights Watch Central Asia Country Chapters',
    'Freedom House Central Asia Country Reports', 'BTI Central Asia Country Reports',
    'ECFR', 'ECFR Wider Europe Central Asia', 'EUISS', 'SWP Berlin',
    'Clingendael', 'Ifri Central Asia', 'Ifri Papers Central Asia',
    'SIPRI Publications', 'IISS Online Analysis', 'IISS Publications Central Asia',
    'RAND Search Central Asia', 'Wilson Center Search Central Asia',
    'Kennan Institute Search Central Asia', 'Davis Center Harvard Central Asia',
    'Davis Center Central Asia Publications', 'FPRI Search Central Asia',
    'FPRI Eurasia Publications', 'Foreign Policy Centre Search Central Asia',
    'GMF', 'GMF Central Asia Publications', 'German Marshall Fund',
    'MERICS Reports Central Asia', 'MERICS Central Asia Search',
    'IDOS Central Asia Search', 'PONARS Eurasia', 'PONARS Eurasia Policy Memos',
    'PISM Central Asia Publications', 'IAI Publications', 'Open Society Foundations (Central Asia)',
    'Central Asia Foundation', 'RSIS Singapore', 'SAIIA',
}

SINO_WATCH_INTERNATIONAL_MULTILATERAL_SOURCES = {
    'ADB Central and West Asia', 'ADB Publications', 'EBRD Publications',
    'EDB Reports', 'World Bank ECA', 'World Bank ECA Publications',
    'World Bank Documents & Reports', 'IMF Central Asia',
    'IEA Publications Central Asia', 'OECD Eurasia Publications',
    'UNDP Eurasia', 'UNDP Europe and Central Asia Publications',
    'UNESCAP Central Asia Publications', 'IOM Central Asia Publications',
    'UNODC Central Asia Publications', 'UNICEF Europe Central Asia Reports',
    'FAO Europe Central Asia Publications', 'OSCE News',
    'OSCE Academy Policy Briefs', 'UNRCCA', 'UNRCCA Press Releases',
    'CAREC', 'CAREC Publications', 'CAREC Institute Publications',
    'CAREC Events', 'SCO News', 'CICA Press Releases',
}

SINO_WATCH_INTERNATIONAL_NEIGHBOR_SOURCES = (
    set(NEIGHBORING_COUNTRY_PERSPECTIVE_SOURCES)
    | {
        'Russia in Global Affairs Central Asia', 'Ankasam Central Asia',
        'ORSAM Central Asia', 'Iran Eurasia Studies Central Asia',
        'IPIS Iran Central Asia', 'Afghan Institute for Strategic Studies Central Asia',
        'ORF Search Central Asia', 'Observer Research Foundation Central Asia',
        'Manohar Parrikar IDSA Central Asia', 'Valdai Search Central Asia',
        'RIAC Search Central Asia', 'OSW Central Asia', 'KAS Central Asia',
    }
)

SINO_WATCH_INTERNATIONAL_SOURCE_FAMILIES = {
    '国际媒体与区域专业媒体': SINO_WATCH_INTERNATIONAL_MEDIA_SOURCES,
    '国际智库与调查机构': SINO_WATCH_INTERNATIONAL_RESEARCH_SOURCES,
    '国际组织与多边机构': SINO_WATCH_INTERNATIONAL_MULTILATERAL_SOURCES,
    '周边国家与跨区域研究机构': SINO_WATCH_INTERNATIONAL_NEIGHBOR_SOURCES,
    '高质量学术来源': ACADEMIC_SOURCE_NAMES,
}

# Deep Discovery keys are Google News discovery surfaces whose publisher
# metadata identifies the actual outlet. They cover international publishers
# not always reachable through a stable first-party RSS or archive page.
SINO_WATCH_INTERNATIONAL_DISCOVERY_SOURCES = {
    source for source in DEEP_DISCOVERY_SOURCES
    if source.startswith('Deep Discovery: Google News')
}

SINO_WATCH_INTERNATIONAL_TIER_ONE_SOURCES = (
    SINO_WATCH_INTERNATIONAL_MEDIA_SOURCES
    | SINO_WATCH_INTERNATIONAL_RESEARCH_SOURCES
    | SINO_WATCH_INTERNATIONAL_MULTILATERAL_SOURCES
    | SINO_WATCH_INTERNATIONAL_NEIGHBOR_SOURCES
    | ACADEMIC_SOURCE_NAMES
)

SINO_WATCH_INTERNATIONAL_SOURCE_NAMES = (
    SINO_WATCH_INTERNATIONAL_MEDIA_SOURCES
    | SINO_WATCH_INTERNATIONAL_RESEARCH_SOURCES
    | SINO_WATCH_INTERNATIONAL_MULTILATERAL_SOURCES
    | SINO_WATCH_INTERNATIONAL_NEIGHBOR_SOURCES
    | SINO_WATCH_INTERNATIONAL_DISCOVERY_SOURCES
    | ACADEMIC_SOURCE_NAMES
    | set(DURABLE_PRESTIGE_DISCOVERY_SOURCES)
    | set(PDF_REPORT_SOURCES)
    | REPORT_API_SOURCE_NAMES
) - set(SINO_WATCH_LOCAL_SOURCE_NAMES)

ACADEMIC_REGIONAL_JOURNAL_WHITELIST = {
    'central asian survey', 'central asian affairs', 'post-soviet affairs',
    'europe-asia studies', 'eurasian geography and economics',
    'problems of post-communism', 'communist and post-communist studies',
    'journal of eurasian studies', 'inner asia', 'nationalities papers',
}

ACADEMIC_TOPICAL_JOURNAL_WHITELIST = {
    'Frontiers in Political Science',
    'asian survey', 'geopolitics', 'political geography', 'ethnopolitics',
    'european security', 'third world quarterly', 'international migration',
    'journal of ethnic and migration studies',
    'international journal of water resources development', 'water international',
    'climate and development', 'environmental science & policy',
    'world development', 'energy policy', 'resources policy', 'transport policy',
    # modest expansion: still quality journals, still require strong CA anchor
    'asian affairs', 'journal of contemporary asia', 'the china quarterly',
}

ACADEMIC_JOURNAL_WHITELIST = (
    ACADEMIC_REGIONAL_JOURNAL_WHITELIST | ACADEMIC_TOPICAL_JOURNAL_WHITELIST
)
ACADEMIC_QUALITY_TERMS = sorted(ACADEMIC_JOURNAL_WHITELIST)
ACADEMIC_QUALITY_LOWER = ACADEMIC_QUALITY_TERMS
ACADEMIC_MIN_ABSTRACT_CHARS = 180
ACADEMIC_TOPICAL_MIN_ABSTRACT_CHARS = 260
ACADEMIC_MIN_TITLE_CHARS = 18
ACADEMIC_REGIONAL_JOURNAL_KEYS = {
    normalize_title_key(name) for name in ACADEMIC_REGIONAL_JOURNAL_WHITELIST
}
ACADEMIC_TOPICAL_JOURNAL_KEYS = {
    normalize_title_key(name) for name in ACADEMIC_TOPICAL_JOURNAL_WHITELIST
}
ACADEMIC_JOURNAL_KEYS = ACADEMIC_REGIONAL_JOURNAL_KEYS | ACADEMIC_TOPICAL_JOURNAL_KEYS

# OpenAlex source IDs for whitelist journals (resolved 2026-07-24). Used for targeted pulls.
OPENALEX_ACADEMIC_SOURCE_IDS = {
    'centralasiansurvey': 'S87053992',
    'postsovietaffairs': 'S79712050',
    'europeasiastudies': 'S115434995',
    'eurasiangeographyandeconomics': 'S32191110',
    'problemsofpostcommunism': 'S8524894',
    'communistandpostcommuniststudies': 'S200446109',
    'journalofeurasianstudies': 'S198504937',
    'innerasia': 'S4210235700',
    'nationalitiespapers': 'S4210178631',
    'centralasianaffairs': 'S4210187618',
    'asiansurvey': 'S194011547',
    'geopolitics': 'S20737860',
    'politicalgeography': 'S202534398',
    'ethnopolitics': 'S44688107',
    'europeansecurity': 'S29557850',
    'thirdworldquarterly': 'S64122990',
    'journalofethnicandmigrationstudies': 'S149872823',
    'waterinternational': 'S201436551',
    'climateanddevelopment': 'S43379938',
    'environmentalscienceandpolicy': 'S39803240',
    'environmentalsciencepolicy': 'S39803240',
    'worlddevelopment': 'S85457386',
    'energypolicy': 'S175056054',
    'resourcespolicy': 'S194185345',
    'transportpolicy': 'S186558940',
    'frontiersinpoliticalscience': 'S4210231853',
    'internationaljournalofwaterresourcesdevelopment': 'S164882405',
    'asianaffairs': 'S162717021',
    'journalofcontemporaryasia': 'S182993579',
    'thechinaquarterly': 'S12189451',
}
ACADEMIC_JOURNAL_ISSN_L = {
    'centralasiansurvey': '0263-4937',
    'postsovietaffairs': '1060-586X',
    'europeasiastudies': '0966-8136',
    'eurasiangeographyandeconomics': '1538-7216',
    'problemsofpostcommunism': '1075-8216',
    'communistandpostcommuniststudies': '0967-067X',
    'journalofeurasianstudies': '1879-3665',
    'innerasia': '1464-8172',
    'nationalitiespapers': '0090-5992',
    'centralasianaffairs': '2214-2282',
    'asiansurvey': '0004-4687',
    'geopolitics': '1465-0045',
    'politicalgeography': '0962-6298',
    'ethnopolitics': '1744-9057',
    'europeansecurity': '0966-2839',
    'thirdworldquarterly': '0143-6597',
    'journalofethnicandmigrationstudies': '1369-183X',
    'waterinternational': '0250-8060',
    'climateanddevelopment': '1756-5529',
    'environmentalscienceandpolicy': '1462-9011',
    'environmentalsciencepolicy': '1462-9011',
    'worlddevelopment': '0305-750X',
    'energypolicy': '0301-4215',
    'resourcespolicy': '0301-4207',
    'transportpolicy': '0967-070X',
    'frontiersinpoliticalscience': '2673-3145',
    'internationaljournalofwaterresourcesdevelopment': '0790-0627',
    'asianaffairs': '0306-8374',
    'journalofcontemporaryasia': '0047-2336',
    'thechinaquarterly': '0009-4439',
}
OPENALEX_REGIONAL_SOURCE_IDS = sorted(set(
    sid for key, sid in OPENALEX_ACADEMIC_SOURCE_IDS.items()
    if key in ACADEMIC_REGIONAL_JOURNAL_KEYS
    or any(token in key for token in [
        'centralasiansurvey', 'centralasianaffairs', 'postsovietaffairs',
        'europeasiastudies', 'eurasiangeographyandeconomics',
        'problemsofpostcommunism', 'communistandpostcommuniststudies',
        'journalofeurasianstudies', 'innerasia', 'nationalitiespapers',
    ])
))
OPENALEX_TOPICAL_SOURCE_IDS = sorted(set(OPENALEX_ACADEMIC_SOURCE_IDS.values()) - set(OPENALEX_REGIONAL_SOURCE_IDS))
ACADEMIC_TOPIC_SEARCH_TERMS = [
    'Central Asia', 'Kazakhstan', 'Uzbekistan', 'Kyrgyzstan', 'Tajikistan', 'Turkmenistan',
    'Middle Corridor', 'Caspian', 'Aral',
]
ACADEMIC_FETCH_DIAG = {
    'api_results': 0,
    'pass': 0,
    'venue_not_whitelist': 0,
    'no_doi': 0,
    'no_authors': 0,
    'title_short': 0,
    'excluded_title': 0,
    'book_review': 0,
    'abstract_short': 0,
    'no_ca_anchor': 0,
    'no_date': 0,
    'errors': 0,
    'api_429_retry': 0,
    'api_success_after_429': 0,
    'api_final_429': 0,
}

def reset_academic_fetch_diag():
    for key in list(ACADEMIC_FETCH_DIAG.keys()):
        ACADEMIC_FETCH_DIAG[key] = 0

def note_academic_diag(reason):
    if reason in ACADEMIC_FETCH_DIAG:
        ACADEMIC_FETCH_DIAG[reason] += 1
ACADEMIC_EXCLUDED_TITLE_TERMS = [
    'book review', 'editorial', 'introduction to the special issue',
    'corrigendum', 'correction', 'erratum', 'retraction', 'obituary',
]
SPECIAL_SOURCE_WARNING_KINDS = {
    'TELEGRAM', 'PDF_REPORT', 'MEETING', 'ACADEMIC', 'ACADEMIC_BACKFILL', 'DEEP_DISCOVERY', 'SINO_WATCH',
    'SINO_WATCH_LOCAL',
    'SINO_WATCH_INTERNATIONAL',
    'COUNTRY_ASSESSMENT',
}
SPECIAL_DATE_REQUIRED_SOURCES = (
    set(TELEGRAM_SOURCES) |
    set(PDF_REPORT_SOURCES) |
    REPORT_API_SOURCE_NAMES |
    set(MEETING_MINUTES_SOURCES) |
    set(CITATION_DERIVED_WEB_SOURCES) |
    COUNTRY_ASSESSMENT_SOURCE_NAMES |
    ACADEMIC_SOURCE_NAMES |
    SINO_WATCH_LOCAL_SOURCE_NAMES
)

HEADERS = {'User-Agent': RUNTIME.user_agent}
HTTP_CLIENT = PoliteHttpClient(RUNTIME)

ACADEMIC_API_LOCKS = {
    'crossref': Lock(),
    'openalex': Lock(),
}
ACADEMIC_API_NEXT_ALLOWED = {
    'crossref': 0.0,
    'openalex': 0.0,
}
ACADEMIC_API_CACHE = {}
ACADEMIC_API_429_STREAK = {'crossref': 0, 'openalex': 0}
ACADEMIC_API_BLOCKED_UNTIL = {'crossref': 0.0, 'openalex': 0.0}
# An inactive or rejected key falls back to keyless requests for this run.
ACADEMIC_API_KEY_REJECTED = {'openalex': False}


def openalex_key_active():
    return bool(RUNTIME.openalex_api_key) and not ACADEMIC_API_KEY_REJECTED.get('openalex')


def academic_api_auth_headers(provider):
    if provider == 'openalex' and openalex_key_active():
        return {'Authorization': 'Bearer ' + RUNTIME.openalex_api_key}
    return {}


def academic_api_request_interval(response, provider):
    if provider != 'crossref':
        return 0.20 if openalex_key_active() else 0.75
    interval = 0.40 if RUNTIME.crossref_mailto else 1.05
    try:
        limit = float(response.headers.get('x-rate-limit-limit', ''))
        window = re.fullmatch(r'(\d+(?:\.\d+)?)s', response.headers.get('x-rate-limit-interval', '').strip())
        if limit > 0 and window:
            interval = max(interval, float(window.group(1)) / limit + 0.05)
    except (TypeError, ValueError):
        pass
    return interval


def academic_api_url(base_url, params, provider):
    """Use Crossref mailto; the OpenAlex key travels in a header, never a URL."""
    query = dict(params)
    provider = provider.lower()
    if provider == 'crossref' and RUNTIME.crossref_mailto:
        query['mailto'] = RUNTIME.crossref_mailto
    return base_url + '?' + urllib.parse.urlencode(query)

# Sites that routinely block automated list-page access. They remain discoverable
# through Google News / targeted search, but are not treated as hard-fetch sources.
DISCOVERY_ONLY_SOURCES = {
    'ADB Central and West Asia', 'OECD Eurasia Publications',
    'Chatham House Russia and Eurasia', 'Chatham House Search Central Asia',
    'Chatham House Russia-Eurasia Publications',
    'Clingendael Search Central Asia', 'IWPR Investigations Central Asia',
    'IWPR Central Asia',
    'The Third Pole Central Asia', 'The Third Pole',
    # Candidate archive/search pages with repeated 403/404 responses. Keep
    # the institutions discoverable through targeted queries and publication
    # adapters, but do not hard-fetch the blocked list pages every day.
    'IMF Central Asia', 'Ifri Central Asia', 'MERICS China Central Asia',
    'RIAC Search Central Asia', 'RUSI Search Central Asia',
    'Stimson Search Central Asia', 'Manohar Parrikar IDSA Central Asia',
} | REPORT_DISCOVERY_ONLY_SOURCES


def get_active_candidate_web_sources():
    """Return candidate pages that are still suitable for direct probing."""
    return {
        source: url for source, url in CANDIDATE_WEB_SOURCES.items()
        if source not in DISCOVERY_ONLY_SOURCES
    }

def request_academic_api(url, provider, timeout=30):
    """Polite provider adapter for APIs that enforce global per-client limits."""
    provider = provider.lower()
    lock = ACADEMIC_API_LOCKS.setdefault(provider, Lock())
    with lock:
        cached = ACADEMIC_API_CACHE.get(url)
        if cached is not None:
            return cached
        if time.monotonic() < ACADEMIC_API_BLOCKED_UNTIL.get(provider, 0.0):
            note_academic_diag('api_final_429')
            raise RuntimeError('academic API provider cooldown: ' + provider)
        last_response = None
        saw_429 = False
        for attempt in range(2):
            wait_for = ACADEMIC_API_NEXT_ALLOWED.get(provider, 0.0) - time.monotonic()
            if wait_for > 0:
                time.sleep(wait_for)
            try:
                auth_headers = academic_api_auth_headers(provider)
                if auth_headers:
                    response = request_url(url, timeout=timeout, retries=0, extra_headers=auth_headers)
                    if response.status_code in {401, 403}:
                        ACADEMIC_API_KEY_REJECTED[provider] = True
                        response = request_url(url, timeout=timeout, retries=0)
                else:
                    response = request_url(url, timeout=timeout, retries=0)
                last_response = response
                if response.status_code != 429:
                    response.raise_for_status()
                    interval = academic_api_request_interval(response, provider)
                    ACADEMIC_API_NEXT_ALLOWED[provider] = time.monotonic() + interval
                    ACADEMIC_API_429_STREAK[provider] = 0
                    ACADEMIC_API_CACHE[url] = response
                    if saw_429:
                        note_academic_diag('api_success_after_429')
                    return response
                saw_429 = True
                note_academic_diag('api_429_retry')
                delay = retry_after_seconds(response.headers.get('Retry-After', ''))
                if delay is None:
                    delay = 1.5 * (attempt + 1)
                deadline = time.monotonic() + delay
                ACADEMIC_API_NEXT_ALLOWED[provider] = deadline
                ACADEMIC_API_429_STREAK[provider] = ACADEMIC_API_429_STREAK.get(provider, 0) + 1
                if delay > MAX_INLINE_RETRY_WAIT or ACADEMIC_API_429_STREAK[provider] >= 2:
                    ACADEMIC_API_BLOCKED_UNTIL[provider] = max(deadline, time.monotonic() + 60.0)
                    break
            except Exception:
                if attempt >= 1:
                    raise
                ACADEMIC_API_NEXT_ALLOWED[provider] = time.monotonic() + 1.0
        if last_response is not None:
            if last_response.status_code == 429:
                note_academic_diag('api_final_429')
            last_response.raise_for_status()
        raise RuntimeError('academic API request failed: ' + provider)
seen_hashes = set()

DISABLED_FEED_SOURCES = {
    # 这些 RSS 地址长期返回 404/410/403，或实际是网页而非 RSS；对应网站仍尽量通过 WEB_SOURCES 抓取。
    'Kazinform', 'Informburo.kz', 'Tengrinews.kz', 'Zakon.kz', 'Kazpravda',
    'Nur.kz', 'Kun.uz', 'Somon.tj', 'Day.az', 'CSIS Central Asia',
    'Lowy Interpreter', 'Central Asia Program (Wilson Center)',
    'Central Asian Survey', 'Post-Soviet Affairs', 'Inner Asia',
    'RUSI Central Asia', 'Foreign Affairs', 'AP News', 'TASS',
    'Regnum Agency', 'RFE/RL Central Asia', 'Azattyq (Kazakh)',
    'Ozodi (Uzbek/Tajik)', 'Gazeta.ru', 'CGTN', 'China Daily',
}

STABLE_SKIP_FEED_SOURCES = {
    # 稳定模式：这些源在最近运行中频繁超时、403、SSL 失败或返回不稳定；先不主动抓 RSS。
    # 多数仍保留网页抓取或由其他稳定媒体覆盖，避免每日运行产生大量失败记录。
    'Aktualno.kz', 'Turbina7.kz', 'Dunyoxabarlari.uz', 'XalqSozi',
    'Zonadaily.uz', 'Report.uz', 'KgNews', 'Asiacenter.kg',
    'Kyrgyzstan Today', 'Arna.kg', 'Asia-Plus TJ', 'Nahod.tj',
    'Vazhnoe.tj', 'TDH TM', 'Tribune.TM', 'News-tm', 'Trend AZ',
    'UzA', 'Podrobno.uz', 'Business Turkmenistan', 'AKIpress',
    'Stimson Center Eurasia', 'Eurasianet', 'Chatham House Russia and Eurasia',
    'Kabar KG', 'RSIS Singapore', 'Central Asia New Strategies',
    'CABAR.asia', 'Gazeta.uz', 'Spot.uz', 'Ziyo.net',
    'Central Asia Foundation', 'Central Asia-Caucasus Analyst',
    'NDTV World', 'Reuters World', 'Al Arabiya English',
    'Eurasia Daily Monitor (Jamestown)', 'Meduza', 'Kavkaz.Realii',
    'SAIIA', 'Khovar TJ', 'Kritika', 'Middle East Eye', 'Caixin Global',
    'BBC World', 'China-US Focus', 'Novaya Gazeta', 'RIA Novosti',
    'Khronika.info', 'SCMP Asia', 'Washington Post World',
    'Al Jazeera', 'Ozodi (Uzbek/Tajik)',
    'Atlantic Council Central Asia', 'TASS',
    'International Crisis Group Central Asia', '24.kg', 'Lenta.ru',
    'Foreign Policy', 'Avesta TJ',
    'DW English',
}

STABLE_SKIP_WEB_SOURCES = {
    # 网页源中近期高频失败或被反爬的站点；保留可用 RSS 或其他替代来源。
    '24.kg', 'ADB Central and West Asia', 'Asia-Plus TJ', 'CABAR.asia',
    'Daryo.uz', 'Eurasian Development Bank', 'Gazeta.uz',
    'Human Rights Watch Central Asia', 'Kabar KG', 'Kapital.kz',
    'Kazinform', 'Khovar TJ', 'Orient TM', 'Podrobno.uz', 'Report.uz',
    'Spot.uz', 'TDH TM', 'Tengrinews', 'Trend AZ', 'UNRCCA', 'UzA',
    'World Bank ECA', 'Zakon.kz',
    'Informburo', 'XalqSozi', 'Turkmenportal', 'Eurasianet',
    'Avesta TJ',
    'OSCE News',
    'The Times of Central Asia', 'Orda.kz', 'Kazpravda',
    'Business Turkmenistan',
    'Kun.uz',
    'UNDP Eurasia',
}

RESTORED_FEED_SOURCES = {
    # 已替换为新 RSS/API，可在稳定模式中恢复尝试。
    'RUSI Central Asia', 'Foreign Affairs', 'Meduza',
    'RFE/RL Central Asia', 'Azattyq (Kazakh)',
    'SCMP Asia', 'CGTN', 'China Daily',
    'Eurasia Daily Monitor (Jamestown)',
    'Foreign Policy', 'International Crisis Group Central Asia',
    'BBC World', 'The Guardian World', 'Le Monde',
    # 2026-07-09 抽测可用：只恢复 RSS，不恢复网页抓取；仍受深度、时效、去重和公众号过滤约束。
    'CABAR.asia', 'Gazeta.uz', 'Podrobno.uz', 'Spot.uz',
    'UzA', 'AKIpress',
    # 2026-07-16 实测可用的智库/报告向 RSS：提高深度入口稳定性，不降低公开门槛。
    'OSW Central Asia', 'EUCAM Policy Briefs RSS',
    'SWP Berlin', 'Clingendael', 'EUISS',
    'Central Asia-Caucasus Analyst',
    'Caspian Policy Center RSS', 'The Diplomat Central Asia',
    # 2026-07-16 机制升级：专家媒体恢复尝试；失败会进入健康日志，不拖垮主流程。
    'CABAR.asia', 'The Times of Central Asia', 'Eurasianet',
    'The Diplomat China-Central Asia', 'Voices on Central Asia',
    # 2026-07-16 deep expansion: verified institute/specialist research RSS.
    'KISI KazISS RSS', 'Central Asia Program RSS', 'CAPS Unlock RSS',
    'NISI Kyrgyzstan', 'EUCAM Policy Briefs RSS', 'OSW Central Asia',
}

# Doubao-aligned S-tier: force daily check even in STABLE_MODE (failures logged, not auto-disabled).
S_TIER_DAILY_FEED_SOURCES = {
    'Eurasianet', 'The Times of Central Asia', 'Caspian Policy Center RSS',
    'International Crisis Group Central Asia', 'Central Asia Program RSS',
    'Central Asia Program (Wilson Center)', 'CSIS Central Asia',
    'Chatham House Russia and Eurasia', 'Reuters World',
    'TASS', 'RIA Novosti', 'Interfax', 'Regnum Agency',
    'Kazinform', 'Kabar KG', 'UzA', 'Khovar TJ', 'TDH TM',
    'Gazeta.uz', 'Kapital.kz English', 'Novastan English', 'CABAR.asia',
    'Central Asia-Caucasus Analyst', 'Azattyq (Kazakh)', 'Ozodi (Uzbek/Tajik)',
    'Fergana News English', 'bne IntelliNews Central Asia',
    'The Diplomat Central Asia', 'The Diplomat',
    'Dialogue Earth', 'The Third Pole', 'IWPR Central Asia',
    'Oxus Society RSS', 'CAPS Unlock RSS', 'ISRS Uzbekistan',
    'IISS Online Analysis',
}

S_TIER_DAILY_WEB_SOURCES = {
    'Eurasianet', 'The Times of Central Asia', 'Caspian Policy Center',
    'Gazeta.uz', 'Kapital.kz', 'Kazinform', 'Kabar KG', 'UzA',
    'Khovar TJ', 'TDH TM', 'CABAR.asia',
    'Oxus Society', 'IWPR Central Asia', 'The Third Pole',
    'ISRS Uzbekistan', 'Dialogue Earth Web',
}

# S-tier means the publisher must remain covered, not that a confirmed dead RSS
# URL must be requested forever. These publishers remain available through web,
# discovery, sitemap, search, or dedicated publication adapters.
KNOWN_DEAD_FEED_SOURCES = {
    'Eurasianet', 'CSIS Central Asia', 'Chatham House Russia and Eurasia',
    'Kabar KG', 'Kazinform', 'Reuters World', 'Oxus Society', 'Oxus Society RSS',
    'The Third Pole', 'IWPR Central Asia', 'IISS Online Analysis',
    'ISRS Uzbekistan', 'Clingendael', 'bne IntelliNews Central Asia',
    'Regnum Agency',
    # Repeated 404/403/SSL failures confirmed during the 2026-09-11—10-05
    # maintenance window. The institutions remain covered elsewhere.
    'Central Asia Program (Wilson Center)',
    'Eurasian Research Institute', 'Human Rights Watch', 'KAS Central Asia',
}

RESTORED_WEB_SOURCES = set(S_TIER_DAILY_WEB_SOURCES)

# Explicit maintenance holds take precedence over old S-tier/restored flags.
# TLS failures are retried weekly; they are not classified as dead URLs.
STABLE_MAINTENANCE_FEEDS = {'CABAR.asia', 'Tajik CSR Analytical Articles'}
STABLE_MAINTENANCE_WEB = {'CABAR.asia'}

def skipped_feed_sources():
    force = (set(S_TIER_DAILY_FEED_SOURCES) | set(RESTORED_FEED_SOURCES)) - KNOWN_DEAD_FEED_SOURCES
    if STABLE_MODE:
        skipped = (DISABLED_FEED_SOURCES | STABLE_SKIP_FEED_SOURCES) - force
        skipped |= STABLE_MAINTENANCE_FEEDS
    else:
        skipped = DISABLED_FEED_SOURCES - force
    skipped |= KNOWN_DEAD_FEED_SOURCES
    if not ENABLE_CHINA_PUBLISHER_SOURCES:
        skipped |= set(CN_SOURCES)
    return skipped

def get_active_web_sources():
    force_web = set(S_TIER_DAILY_WEB_SOURCES) | set(RESTORED_WEB_SOURCES)
    if STABLE_MODE:
        return {
            source: url for source, url in WEB_SOURCES.items()
            if source not in DISCOVERY_ONLY_SOURCES
            and source not in STABLE_MAINTENANCE_WEB
            and (source not in STABLE_SKIP_WEB_SOURCES or source in force_web)
        }
    return {source: url for source, url in WEB_SOURCES.items() if source not in DISCOVERY_ONLY_SOURCES}


def get_active_report_sources():
    return {source: url for source, url in PDF_REPORT_SOURCES.items()
            if REPORT_SOURCE_ACCESS_MODE.get(source) != 'discovery-only'}


def report_source_job_group(jobs):
    configured = len(PDF_REPORT_SOURCES) + len(REPORT_API_SOURCE_NAMES)
    direct = len(get_active_report_sources()) + len(REPORT_API_SOURCE_NAMES)
    return {
        'label': 'PDF/报告源', 'kind': 'PDF_REPORT', 'jobs': jobs,
        'total': direct, 'configured': configured,
        'skipped_direct': configured - direct,
        'note': '配置 ' + str(configured) + '；跳过直采 ' + str(configured - direct)
                + '；直采通道 ' + str(direct) + '；未返回条目不等于访问失败，失败见独立记录',
    }


# Source maintenance is deliberately conservative.  A confirmed-dead or
# discovery-only entry is not retried against its old URL merely because time
# has passed.  A new URL may be probed only after it has been recorded here as
# a verified public alternative during an explicit maintenance pass.  A
# stable-skip entry is different: it may receive a bounded, low-frequency
# check against its existing public endpoint.
SOURCE_MAINTENANCE_REPAIR_CANDIDATES = {
    'RSS|Kun.uz': [{
        'kind': 'RSS', 'url': 'https://kun.uz/news/rss?lang=uz',
        'verified_on': '2026-12-03', 'status': 200,
        'evidence': 'Official homepage RSS link; 15 parsed entries; former /rss returned 404.',
    }],
}

SOURCE_MAINTENANCE_COVERAGE_ALIASES = {
    'ADB Central and West Asia': ('ADB Publications',),
    'Chatham House Search Central Asia': ('Chatham House Russia-Eurasia Publications',),
    'Chatham House Russia and Eurasia': ('Chatham House Russia-Eurasia Publications',),
    'CSIS Central Asia': ('CSIS Russia and Eurasia Publications',),
    'Human Rights Watch': ('Human Rights Watch Central Asia',),
    'Human Rights Watch Central Asia': ('Human Rights Watch Central Asia',),
    'IISS Online Analysis': ('IISS Publications Central Asia',),
    'KAS Central Asia': ('KAS Central Asia Publications',),
    'MERICS China Central Asia': ('MERICS Reports Central Asia',),
    'Ifri Central Asia': ('Ifri Papers Central Asia',),
    'RUSI Search Central Asia': ('RUSI Russia-Eurasia Publications',),
}


def _maintenance_key(kind, source):
    return str(kind) + '|' + str(source)


def _maintenance_date(value):
    try:
        return datetime.date.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None


def _maintenance_interval_days(status):
    if status in {'stable-skip', 'paused'}:
        return SOURCE_MAINTENANCE_SKIP_INTERVAL_DAYS
    return SOURCE_MAINTENANCE_DISCOVERY_INTERVAL_DAYS


def _maintenance_status(kind, source):
    if kind == 'RSS':
        if source not in skipped_feed_sources():
            return 'active'
        if source in KNOWN_DEAD_FEED_SOURCES:
            return 'known-dead'
        if source in STABLE_SKIP_FEED_SOURCES | STABLE_MAINTENANCE_FEEDS:
            return 'stable-skip'
        return 'paused'
    if kind == 'WEB':
        if source in get_active_web_sources():
            return 'active'
        if source in DISCOVERY_ONLY_SOURCES:
            return 'discovery-only'
        if source in STABLE_SKIP_WEB_SOURCES:
            return 'stable-skip'
        return 'paused'
    if kind == 'CANDIDATE_WEB':
        if source in get_active_candidate_web_sources():
            return 'active'
        return 'discovery-only'
    return 'paused'


def source_maintenance_inventory():
    """Return paused source entries eligible for low-frequency maintenance.

    This inventory describes dispatch state, not source quality.  Active
    sources are intentionally omitted: their daily health is already recorded
    by the normal fetch jobs.
    """
    inventory = []
    skipped_feeds = skipped_feed_sources()
    active_web = get_active_web_sources()
    active_candidates = get_active_candidate_web_sources()
    for source, urls in FEEDS.items():
        if source in skipped_feeds:
            inventory.append({
                'key': _maintenance_key('RSS', source),
                'kind': 'RSS',
                'source': source,
                'urls': list(urls),
                'status': _maintenance_status('RSS', source),
            })
    for source, url in WEB_SOURCES.items():
        if source not in active_web:
            inventory.append({
                'key': _maintenance_key('WEB', source),
                'kind': 'WEB',
                'source': source,
                'urls': [url],
                'status': _maintenance_status('WEB', source),
            })
    for source, url in CANDIDATE_WEB_SOURCES.items():
        if source not in active_candidates:
            inventory.append({
                'key': _maintenance_key('CANDIDATE_WEB', source),
                'kind': 'CANDIDATE_WEB',
                'source': source,
                'urls': [url],
                'status': _maintenance_status('CANDIDATE_WEB', source),
            })
    for source, url in PDF_REPORT_SOURCES.items():
        if REPORT_SOURCE_ACCESS_MODE.get(source) == 'discovery-only':
            inventory.append({
                'key': _maintenance_key('PDF_REPORT', source), 'kind': 'PDF_REPORT',
                'source': source, 'urls': [url], 'status': 'discovery-only',
            })
    return inventory


def _maintenance_alternative_coverage(kind, source):
    """Describe an already active route that covers the same publisher."""
    coverage = []
    if kind == 'RSS' and source in WEB_SOURCES:
        if source in get_active_web_sources():
            coverage.append({'kind': 'WEB', 'url': WEB_SOURCES[source], 'mode': 'active-web'})
    if kind == 'WEB' and source in FEEDS:
        if source not in skipped_feed_sources():
            coverage.extend(
                {'kind': 'RSS', 'url': url, 'mode': 'active-rss'}
                for url in FEEDS[source]
            )
    report_names = SOURCE_MAINTENANCE_COVERAGE_ALIASES.get(source, (source,))
    for report_name in report_names:
        if (report_name in PDF_REPORT_SOURCES
                and REPORT_SOURCE_ACCESS_MODE.get(report_name) != 'discovery-only'):
            coverage.append({
                'kind': 'REPORT',
                'source': report_name,
                'url': PDF_REPORT_SOURCES[report_name],
                'mode': 'report-adapter',
            })
    return coverage


def _load_source_maintenance_state():
    try:
        if SOURCE_MAINTENANCE_FILE.exists():
            payload = json.loads(SOURCE_MAINTENANCE_FILE.read_text(encoding='utf-8'))
            if isinstance(payload, dict) and isinstance(payload.get('sources'), dict):
                return payload
    except (OSError, ValueError, TypeError):
        pass
    return {'version': SOURCE_MAINTENANCE_STATE_VERSION, 'sources': {}}


def _save_source_maintenance_state(state):
    state['version'] = SOURCE_MAINTENANCE_STATE_VERSION
    atomic_write_json(SOURCE_MAINTENANCE_FILE, state, default=str)


def _maintenance_due(record, today=None):
    today = today or TODAY
    due = _maintenance_date(record.get('next_due'))
    return due is None or due <= today


def _maintenance_next_due(today, status):
    return (today + datetime.timedelta(days=_maintenance_interval_days(status))).isoformat()


def _maintenance_probe_rss(url):
    response = request_url(url, timeout=10, retries=0)
    response.raise_for_status()
    parsed = feedparser.parse(response.text)
    count = sum(
        1 for entry in parsed.entries[:100]
        if entry.get('title') and entry.get('link')
        and parse_item_published_date({
            'published': entry.get('published') or entry.get('updated', ''),
        }) is not None
    )
    if count <= 0:
        raise RuntimeError('RSS returned no usable dated entries')
    return count


def _maintenance_probe_web(url, source_name=''):
    response = request_url(url, timeout=10, retries=0)
    response.raise_for_status()
    soup = BeautifulSoup(response.text, 'lxml')
    adapter = INSTITUTION_ADAPTER_CONFIG.get(source_name, {})
    selectors = SOURCE_WEB_SELECTORS.get(
        source_name, adapter.get('selectors') or DEFAULT_WEB_SELECTORS,
    )
    required_paths = SOURCE_WEB_REQUIRED_PATHS.get(source_name, adapter.get('allowed_paths', []))
    links = set()
    for selector in selectors:
        for element in soup.select(selector)[:100]:
            if element.find_parent(['nav', 'footer']):
                continue
            href = element.get('href', '')
            title = clean_web_title(element.get_text(' ', strip=True))
            if not href or not title or is_generic_title(title):
                continue
            href = urljoin(url, href).split('#')[0]
            if urllib.parse.urlparse(href).scheme not in {'http', 'https'} or is_generic_url(href):
                continue
            if required_paths and not any(path in href.lower() for path in required_paths):
                continue
            links.add(href)
    if not links:
        raise RuntimeError('web page returned no usable publication links')
    return len(links)


def _maintenance_probe(candidate):
    if candidate.get('kind') == 'RSS':
        return _maintenance_probe_rss(candidate['url'])
    if candidate.get('kind') == 'WEB':
        return _maintenance_probe_web(candidate['url'], candidate.get('source', ''))
    raise RuntimeError('unsupported maintenance candidate kind')


def run_source_maintenance(max_probes=SOURCE_MAINTENANCE_MAX_PROBES):
    """Run a bounded, low-frequency source maintenance pass.

    The pass never probes an old confirmed-dead or discovery-only URL by
    default.  It records whether an active alternative already covers the
    publisher, rechecks stable-skip endpoints at low frequency, and probes
    only URLs explicitly entered in SOURCE_MAINTENANCE_REPAIR_CANDIDATES for
    confirmed-dead/discovery-only entries.  Successful probes are evidence for
    a later adapter change, not an automatic promotion into the daily source
    pool.
    """
    state = _load_source_maintenance_state()
    source_state = state.setdefault('sources', {})
    inventory = source_maintenance_inventory()
    due = []
    summary = {
        'queued': len(inventory),
        'due': 0,
        'probed': 0,
        'success': 0,
        'failed': 0,
        'covered': 0,
        'awaiting_repair': 0,
        'promotable': 0,
        'records': [],
    }
    for entry in inventory:
        if not isinstance(source_state.get(entry['key']), dict):
            source_state.pop(entry['key'], None)
        record = source_state.setdefault(entry['key'], {
            'kind': entry['kind'],
            'source': entry['source'],
            'status': entry['status'],
            'created': str(TODAY),
            'next_due': str(TODAY),
            'attempts': 0,
            'successes': 0,
        })
        record.update({'kind': entry['kind'], 'source': entry['source'], 'status': entry['status']})
        # Early queue versions failed before issuing an HTTP request. Keep
        # the old logs, but do not make those dispatch errors wait a week.
        if record.get('last_error') == 'unsupported maintenance candidate kind':
            record['invalidated_dispatch_error'] = record.pop('last_error')
            record['last_error_type'] = 'dispatch-error'
            record['last_result'] = 'dispatch-error-invalidated'
            record['next_due'] = str(TODAY)
        if not isinstance(record.get('endpoint_checks'), dict):
            record['endpoint_checks'] = {}
            record['successes'] = 0
            record.pop('recommendation', None)
        if _maintenance_due(record):
            due.append((entry, record))
    summary['due'] = len(due)
    due.sort(key=lambda pair: (
        _maintenance_date(pair[1].get('next_due')) or datetime.date.min,
        0 if pair[0]['status'] == 'stable-skip' else 1,
        0 if pair[0]['status'] == 'known-dead' else 1,
        pair[0]['key'],
    ))
    probes_left = max(0, int(max_probes))
    for entry, record in due:
        key = entry['key']
        coverage = _maintenance_alternative_coverage(entry['kind'], entry['source'])
        candidates = [
            dict(candidate, source=entry['source'])
            for candidate in SOURCE_MAINTENANCE_REPAIR_CANDIDATES.get(key, [])
            if isinstance(candidate, dict) and candidate.get('kind') in {'RSS', 'WEB'}
            and urllib.parse.urlparse(candidate.get('url', '')).scheme in {'http', 'https'}
            and (entry['status'] == 'stable-skip' or candidate['url'] not in entry['urls'])
        ]
        # A stable-skip entry is not a confirmed dead link.  It may be
        # rechecked at low frequency on its existing public endpoint.  Known
        # dead and discovery-only entries require a newly verified alternative
        # before any probe is attempted.
        if not candidates and entry['status'] == 'stable-skip':
            candidates = [
                {'kind': entry['kind'], 'source': entry['source'],
                 'url': url, 'mode': 'existing-endpoint'}
                for url in entry.get('urls', [])
                if url
            ]
        record['last_evaluated'] = str(TODAY)
        record['coverage'] = coverage
        record['repair_candidates'] = candidates
        if coverage:
            record['last_result'] = 'covered-via-alternative'
            record['next_due'] = _maintenance_next_due(TODAY, entry['status'])
            summary['covered'] += 1
            summary['records'].append((entry, '已配置替代采集入口（不代表稳定或有独立贡献）'))
            continue
        if not candidates:
            record['last_result'] = 'awaiting-repair-path'
            record['next_due'] = _maintenance_next_due(TODAY, entry['status'])
            summary['awaiting_repair'] += 1
            summary['records'].append((entry, '待登记官方替代入口'))
            continue
        if probes_left <= 0:
            record['last_result'] = 'deferred-budget'
            summary['records'].append((entry, '本轮超出重测预算'))
            continue
        for candidate in candidates:
            if probes_left <= 0:
                break
            probes_left -= 1
            summary['probed'] += 1
            record['attempts'] = int(record.get('attempts', 0)) + 1
            endpoint_key = _maintenance_key(candidate['kind'], candidate['url'])
            endpoint = record['endpoint_checks'].setdefault(endpoint_key, {})
            try:
                count = _maintenance_probe(candidate)
                successes = int(endpoint.get('successes', 0))
                if endpoint.get('last_result') != 'success':
                    successes = 1
                elif endpoint.get('last_success_date') != str(TODAY):
                    successes += 1
                endpoint.update({
                    'successes': successes, 'last_result': 'success',
                    'last_success_date': str(TODAY), 'last_item_count': count,
                })
                record['successes'] = successes
                record['last_result'] = 'success'
                record.pop('last_error', None)
                record.pop('last_error_type', None)
                record.pop('recommendation', None)
                record['last_success_url'] = candidate.get('url', '')
                record['last_item_count'] = count
                record['next_due'] = _maintenance_next_due(TODAY, entry['status'])
                summary['success'] += 1
                if record['successes'] >= 2:
                    record['recommendation'] = 'ready-for-adapter-review'
                    summary['promotable'] += 1
                summary['records'].append((entry, '入口重测成功：' + str(count) + ' 条｜' + candidate['url']))
                break
            except Exception as exc:
                endpoint.update({'successes': 0, 'last_result': 'failure'})
                record['successes'] = 0
                record.pop('recommendation', None)
                record['last_result'] = 'failure'
                record['last_error'] = short_error(exc)
                record['last_error_type'] = classify_access_error(record['last_error'])
                record['next_due'] = _maintenance_next_due(TODAY, entry['status'])
                summary['failed'] += 1
                summary['records'].append((entry, '入口重测失败：' + record['last_error_type'] + '｜' + candidate['url']))
    _save_source_maintenance_state(state)
    lines = [
        '中亚研究每日简报 - 低频入口维护日志',
        '日期：' + str(TODAY),
        '',
        '维护原则：先确认公开替代入口，再重测；不盲目重试旧死链。',
        '维护队列：' + str(summary['queued']) + '；本轮到期：' + str(summary['due'])
        + '；实际重测：' + str(summary['probed']) + '；重测成功：' + str(summary['success'])
        + '；重测失败：' + str(summary['failed']) + '；替代入口覆盖：' + str(summary['covered'])
        + '；待登记替代入口：' + str(summary['awaiting_repair'])
        + '；达到适配器复核条件：' + str(summary['promotable']),
        '',
    ]
    for entry, result in summary['records']:
        lines.append('- [' + entry['kind'] + '] ' + entry['source'] + '｜' + result)
    atomic_write_text(SOURCE_MAINTENANCE_LOG, '\n'.join(lines) + '\n')
    return summary


def run_source_maintenance_safely():
    try:
        return run_source_maintenance()
    except Exception as exc:
        record_source_warning('SOURCE_MAINTENANCE', 'maintenance queue', '', exc)
        return {'error': short_error(exc)}

GENERIC_WEB_TITLES = {
    'central asia', 'europe and central asia', 'news', 'news centre',
    'press centre', 'publications', 'reports', 'events', 'home',
    'central asia center', 'central asia center roundup',
    'international research center', 'international research centre',
    'annual research conference', 'other imf events', 'country focus',
    'communiqués', 'communiques', 'banking laws', 'laws',
    'timeline of decisions', 'decision making schedule',
    '2015 – 2026 decision making schedule', '2015 - 2026 decision making schedule',
    'search', 'newsletter', 'subscribe', 'contact', 'about us',
    'press releases', 'read more', 'more',
}

GENERIC_TITLE_PATTERNS = [
    r'^\s*[-–—]\s*[\w\s]+laws?\s*$',
    r'^\s*\d{4}\s*[-–—]\s*\d{4}\s+decision making schedule\s*$',
    r'^\s*(all|latest)\s+(news|events|publications|reports)\s*$',
    r'^\s*(news|events|publications|reports|press releases)\s*$',
    r'^\s*(?:central asia[- ]caucasus institute|joint center|joint centre)\s*$',
    r'^\s*central\s*%?20asia\.html\s*$',
    r'^\s*(?:fellowship|scholarship|training|programme|program)\b',
]

GENERIC_URL_PARTS = [
    '/about', '/contact', '/privacy', '/cookies', '/terms',
    '/newsletter', '/subscribe', '/search', '/sitemap',
    '/news/sprolls/', '/news/seminars', '/news/country-focus',
    '/news/searchnews', '/laws/', '/rubrics/',
    '/category/central-asia-center/', '/workstream/cac-round-up/',
    '/category/international-research-center/',
    '/fellowships/', '/scholarships/', '/training/', '/courses/',
    '/itemlist/tag/', '/tag/',
]

def clean_web_title(text):
    text = clean_text(text)
    text = re.sub(r'\s*•\s*[A-Za-z][A-Za-z0-9 .,&/\-]{2,80}$', '', text).strip()
    text = re.sub(r'\bRead more\b\s*$', '', text, flags=re.IGNORECASE).strip()
    text = re.sub(r'^(?:Article|Report|Policy Brief|Working Paper)\s+', '', text, flags=re.IGNORECASE).strip()
    text = re.sub(
        r'^(Press Releases|News|Events|Reports|Publications)\s+(?=[A-ZА-ЯЁ0-9])',
        '',
        text,
        flags=re.IGNORECASE,
    ).strip()
    return text

def is_generic_title(title):
    normalized = clean_text(title).lower().strip(' -–—|:;')
    if not normalized:
        return True
    if normalized in GENERIC_WEB_TITLES:
        return True
    if len(normalized) < 8:
        return True
    if len(normalized.split()) <= 2 and not re.search(r'\d', normalized):
        return True
    return any(re.search(pattern, normalized, re.IGNORECASE) for pattern in GENERIC_TITLE_PATTERNS)

def is_generic_url(link):
    lowered = (link or '').lower()
    try:
        if urllib.parse.urlparse(link).path.rstrip('/') == '':
            return True
    except Exception:
        pass
    return any(part in lowered for part in GENERIC_URL_PARTS)

def is_generic_item(item):
    return is_generic_title(item.get('title', '')) or is_generic_url(item.get('link', ''))

LOCAL_KZ = {
    'Kazinform', 'Informburo', 'Informburo.kz', 'Tengrinews', 'Tengrinews.kz',
    'Zakon.kz', 'Aktualno.kz', 'Nur.kz', 'Kazpravda', 'Turbina7.kz',
    'The Astana Times', 'Vlast.kz', 'Orda.kz', 'Kapital.kz',
    'Kursiv Kazakhstan English',
    'Akorda', 'Kazakhstan Government', 'Kazakhstan MFA',
    'National Bank of Kazakhstan', 'Forbes Kazakhstan',
    'Vlast.kz Telegram', 'Orda.kz Telegram',
}

LOCAL_UZ = {
    'UzA', 'Gazeta.uz', 'Kun.uz', 'Report.uz', 'Dunyoxabarlari.uz',
    'XalqSozi', 'Zonadaily.uz', 'Daryo.uz', 'Podrobno.uz', 'Spot.uz',
    'President of Uzbekistan', 'Uzbekistan Government',
    'Central Bank of Uzbekistan', 'Statistics Agency Uzbekistan',
    'Gazeta.uz Telegram', 'Kun.uz Telegram', 'Daryo Telegram',
}

LOCAL_KG = {
    'Kabar KG', '24.kg', 'KgNews', 'Asiacenter.kg', 'Arna.kg',
    'Kyrgyzstan Today', 'AKIpress', 'Kloop',
    'President of Kyrgyzstan', 'Kyrgyz Cabinet', 'Kyrgyz MFA',
    'National Bank Kyrgyzstan', 'Kyrgyz Statistics', 'Kaktus.media',
    'NISI Kyrgyzstan',
    'AKIpress Telegram', 'Kloop Telegram',
}

LOCAL_TJ = {
    'Khovar TJ', 'Asia-Plus TJ', 'Somon.tj', 'Ziyo.net', 'Nahod.tj',
    'Vazhnoe.tj', 'Avesta TJ', 'Tajik MFA', 'National Bank Tajikistan',
    'Your.tj', 'Tajik CSR Analytical Articles',
    'Asia-Plus TJ Telegram', 'Your.tj Telegram',
}

LOCAL_TM = {
    'TDH TM', 'Tribune.TM', 'News-tm', 'Business Turkmenistan',
    'Turkmenportal', 'Orient TM', 'Turkmenistan Official',
    'Turkmenistan MFA', 'Orient TM Telegram',
}

REGIONAL_LOCAL = {'Trend AZ', 'Day.az', 'Fergana Agency Telegram'}

LOCAL_POLICY_INSTITUTE_SOURCES = {
    'NISI Kyrgyzstan', 'Tajik CSR Analytical Articles',
    # KISI RSS is mixed (analysis + institutional events). Keep analytics page as institute marker;
    # RSS itself stays in HIGH_SIGNAL / PRESTIGE without per-item page metadata fetch.
    'KISI KazISS Analytics',
}

THINK_TANK_SOURCES = {
    'CABAR.asia',
    'Carnegie Endowment Central Asia', 'Eurasianet',
    'Central Asia-Caucasus Analyst', 'Central Asia New Strategies',
    'Carnegie Endowment', 'CSIS Central Asia', 'Atlantic Council Central Asia',
    'Brookings Russia and Eurasia', 'Stimson Center Eurasia',
    'Chatham House Russia and Eurasia', 'RUSI Central Asia', 'ISW',
    'Lowy Interpreter', 'Eurasia Daily Monitor (Jamestown)',
    'Central Asia Program (Wilson Center)', 'Central Asia Foundation',
    'Open Society Foundations (Central Asia)', 'SAIIA', 'RSIS Singapore',
    'Central Asian Survey', 'Post-Soviet Affairs', 'Inner Asia', 'Kritika',
    'Caspian Policy Center', 'Oxus Society',
    'International Crisis Group Central Asia', 'Human Rights Watch Central Asia',
    'Eurasian Development Bank', 'UNRCCA', 'OSCE News',
    'ADB Central and West Asia', 'World Bank ECA', 'UNDP Eurasia',
    'New Lines Central Asia', 'SpecialEurasia Central Asia', 'CAREC',
    'IMF Central Asia',
    'KISI KazISS Analytics', 'KISI KazISS RSS', 'CAREC Institute Publications',
    'Central Asia Program Policy Briefs', 'Central Asia Program RSS', 'OSCE Academy Policy Briefs',
    'EUCAM Policy Briefs', 'EUCAM Policy Briefs RSS', 'EUCAM Research Publications', 'University of Central Asia Publications',
    'FES Central Asia Publications', 'CAPS Unlock Publications', 'CAPS Unlock RSS',
    'IAI Publications',
    'Silk Road Studies Publications',
    'Wilson Center Search Central Asia', 'Kennan Institute Search Central Asia',
    'Davis Center Harvard Central Asia', 'FPRI Search Central Asia',
    'Foreign Policy Centre Search Central Asia', 'SIPRI Search Central Asia',
    'RAND Search Central Asia', 'China Global South Central Asia',
    'CER Search Central Asia',
    'PONARS Eurasia', 'NISI Kyrgyzstan', 'Tajik CSR Analytical Articles', 'Voices on Central Asia', 'Novastan English',
    'Eurasian Research Institute', 'Global Voices Central Asia',
    'Caspian Policy Center RSS', 'The Diplomat Central Asia',
    'The Diplomat China-Central Asia', 'Riddle Russia',
    'OSW Central Asia', 'SWP Berlin', 'Clingendael',
    'EUISS', 'ECFR', 'Dialogue Earth', 'MERICS',
    'German Institute for Development and Sustainability',
    'The Loop ECPR', 'E-International Relations', 'LSE International Development',
    'Carnegie Search Central Asia', 'Brookings Search Central Asia',
    'CSIS Search Central Asia', 'Atlantic Council Search Central Asia',
    'Stimson Search Central Asia', 'Chatham House Search Central Asia',
    'RUSI Search Central Asia', 'SWP Search Central Asia',
    'Clingendael Search Central Asia', 'EUISS Search Central Asia',
    'ECFR Search Central Asia', 'ORF Search Central Asia',
    'Observer Research Foundation Central Asia', 'Manohar Parrikar IDSA Central Asia',
    'Ankasam Central Asia', 'Valdai Search Central Asia',
    'RIAC Search Central Asia', 'Ifri Central Asia',
    'IISS Search Central Asia', 'MERICS Central Asia Search', 'IDOS Central Asia Search',
    'Deep Discovery: Google News',
    'CABAR.asia Telegram', 'EDB Reports', 'EBRD Publications',
    'World Bank ECA Publications', 'CAREC Publications', 'ADB Publications',
    'OECD Eurasia Publications', 'UNDP Europe and Central Asia Publications',
    'IOM Central Asia Publications', 'UNODC Central Asia Publications',
    'Novastan Telegram', 'Academic: Crossref', 'Academic: arXiv',
}

DEEP_ANALYSIS_SOURCES = THINK_TANK_SOURCES | {
    'SIPRI Publications',
    'Ifri Papers Central Asia',
    'EUCAM Research Publications',
    'EUCAM Policy Briefs RSS',
    'KISI KazISS RSS', 'Central Asia Program RSS', 'CAPS Unlock RSS',
    'IAI Publications',
    'The Diplomat', 'Foreign Affairs', 'Foreign Policy', 'The Times of Central Asia',
    'Financial Times World', 'Financial Times Asia',
    'The Economist Asia', 'The Economist Europe', 'New York Times World',
    'Nikkei Asia',
    'Eurasianet', 'RFE/RL Central Asia', 'Azattyq (Kazakh)',
    'RUSI Central Asia', 'Carnegie Endowment', 'Carnegie Endowment Central Asia',
    'Brookings Russia and Eurasia', 'Chatham House Russia and Eurasia',
    'Eurasia Daily Monitor (Jamestown)', 'Central Asia-Caucasus Analyst',
    'New Lines Central Asia', 'SpecialEurasia Central Asia', 'Caspian Policy Center',
    'Oxus Society', 'International Crisis Group Central Asia',
    'PONARS Eurasia', 'NISI Kyrgyzstan', 'Tajik CSR Analytical Articles', 'Voices on Central Asia', 'Novastan English',
    'Eurasian Research Institute', 'Global Voices Central Asia',
    'Caspian Policy Center RSS', 'The Diplomat Central Asia',
    'The Diplomat China-Central Asia', 'Riddle Russia',
    'OSW Central Asia', 'SWP Berlin', 'Clingendael',
    'EUISS', 'ECFR', 'Dialogue Earth', 'MERICS',
    'German Institute for Development and Sustainability',
    'The Loop ECPR', 'E-International Relations', 'LSE International Development',
    'Carnegie Search Central Asia', 'Brookings Search Central Asia',
    'CSIS Search Central Asia', 'Atlantic Council Search Central Asia',
    'Stimson Search Central Asia', 'Chatham House Search Central Asia',
    'RUSI Search Central Asia', 'SWP Search Central Asia',
    'Clingendael Search Central Asia', 'EUISS Search Central Asia',
    'ECFR Search Central Asia', 'ORF Search Central Asia',
    'Observer Research Foundation Central Asia', 'Manohar Parrikar IDSA Central Asia',
    'Ankasam Central Asia', 'Valdai Search Central Asia',
    'RIAC Search Central Asia', 'Ifri Central Asia',
    'IISS Search Central Asia', 'MERICS Central Asia Search', 'IDOS Central Asia Search',
    'Deep Discovery: Google News',
    'War on the Rocks', 'German Marshall Fund',
    'CABAR.asia Telegram', 'EDB Reports', 'EBRD Publications',
    'World Bank ECA Publications', 'CAREC Publications', 'ADB Publications',
    'OECD Eurasia Publications', 'UNDP Europe and Central Asia Publications',
    'IOM Central Asia Publications', 'UNODC Central Asia Publications',
    'Novastan Telegram', 'Academic: Crossref', 'Academic: arXiv',
}

OFFICIAL_POLICY_SOURCES = {
    'Akorda', 'Kazakhstan Government', 'Kazakhstan MFA',
    'National Bank of Kazakhstan', 'President of Uzbekistan',
    'Uzbekistan Government', 'Central Bank of Uzbekistan',
    'Statistics Agency Uzbekistan', 'President of Kyrgyzstan',
    'Kyrgyz Cabinet', 'Kyrgyz MFA', 'National Bank Kyrgyzstan',
    'Kyrgyz Statistics', 'Tajik MFA', 'National Bank Tajikistan',
    'Turkmenistan Official', 'Turkmenistan MFA', 'UNDP Eurasia',
    'UNRCCA', 'OSCE News', 'Eurasian Development Bank', 'CAREC',
    'IMF Central Asia',
    'SCO News', 'CICA Press Releases', 'CAREC Events',
    'UNRCCA Press Releases',
    'EDB Reports', 'EBRD Publications', 'World Bank ECA Publications',
    'CAREC Publications', 'ADB Publications', 'OECD Eurasia Publications',
    'UNDP Europe and Central Asia Publications', 'IOM Central Asia Publications',
    'UNODC Central Asia Publications',
}

RU_SOURCES = {
    'Meduza', 'TASS', 'RIA Novosti', 'Regnum Agency', 'Kavkaz.Realii',
    'Lenta.ru', 'Gazeta.ru', 'Novaya Gazeta', 'Interfax',
    'Azattyq (Kazakh)', 'Ozodi (Uzbek/Tajik)', 'Khronika.info',
    'RFE/RL Central Asia', 'Riddle Russia', 'Fergana Agency Telegram',
}

CN_SOURCES = {'SCMP Asia', 'Caixin Global', 'CGTN', 'China Daily', 'China-US Focus'}

REGIONAL_POLICY_SOURCES = {
    'UNDP Eurasia', 'OSCE News', 'Eurasian Development Bank',
    'ADB Central and West Asia', 'World Bank ECA', 'IMF Central Asia',
}

CENTRAL_ASIA_POLICY_SOURCES = {'CAREC', 'UNRCCA', 'UNRCCA Press Releases'}

NATIONAL_OFFICIAL_SOURCES = OFFICIAL_POLICY_SOURCES - REGIONAL_POLICY_SOURCES - CENTRAL_ASIA_POLICY_SOURCES

CENTRAL_ASIA_SPECIALIST_SOURCES = {
    'CABAR.asia', 'Eurasianet',
    'Central Asia-Caucasus Analyst', 'Central Asia New Strategies',
    'Caspian Policy Center', 'Oxus Society',
    'International Crisis Group Central Asia', 'Human Rights Watch Central Asia',
    'Central Asia Program (Wilson Center)', 'Central Asia Foundation',
    'Open Society Foundations (Central Asia)',
    'Voices on Central Asia', 'Novastan English', 'Global Voices Central Asia',
    'Caspian Policy Center RSS', 'The Diplomat Central Asia',
    'The Diplomat China-Central Asia', 'OSW Central Asia',
    'Novastan Telegram', 'Fergana Agency Telegram',
    'New Lines Central Asia', 'SpecialEurasia Central Asia',
    'CAREC', 'UNRCCA', 'UNRCCA Press Releases',
    'KISI KazISS Analytics', 'KISI KazISS RSS', 'CAREC Institute Publications',
    'Central Asia Program Policy Briefs', 'Central Asia Program RSS', 'OSCE Academy Policy Briefs',
    'EUCAM Policy Briefs', 'University of Central Asia Publications',
    'FES Central Asia Publications', 'CAPS Unlock Publications', 'CAPS Unlock RSS',
    'Silk Road Studies Publications',
}

HIGH_SIGNAL_DEEP_SOURCES = {
    'SIPRI Publications',
    'Ifri Papers Central Asia',
    'EUCAM Research Publications',
    'EUCAM Policy Briefs RSS',
    'Carnegie Endowment Central Asia', 'Eurasianet', 'CABAR.asia',
    'Central Asia-Caucasus Analyst', 'Central Asia New Strategies',
    'New Lines Central Asia', 'SpecialEurasia Central Asia',
    'Caspian Policy Center', 'Oxus Society',
    'International Crisis Group Central Asia', 'PONARS Eurasia',
    'NISI Kyrgyzstan', 'Tajik CSR Analytical Articles',
    'Voices on Central Asia', 'Novastan English',
    'Eurasian Research Institute', 'Carnegie Endowment',
    'Caspian Policy Center RSS', 'The Diplomat Central Asia',
    'The Diplomat China-Central Asia', 'Riddle Russia',
    'OSW Central Asia',
    'Carnegie Search Central Asia', 'Brookings Search Central Asia',
    'CSIS Search Central Asia', 'Atlantic Council Search Central Asia',
    'Stimson Search Central Asia', 'Chatham House Search Central Asia',
    'RUSI Search Central Asia', 'SWP Search Central Asia',
    'Clingendael Search Central Asia', 'EUISS Search Central Asia',
    'ECFR Search Central Asia', 'ORF Search Central Asia',
    'Observer Research Foundation Central Asia', 'Manohar Parrikar IDSA Central Asia',
    'Ankasam Central Asia', 'Valdai Search Central Asia',
    'RIAC Search Central Asia', 'Ifri Central Asia',
    'IISS Search Central Asia', 'MERICS Central Asia Search', 'IDOS Central Asia Search',
    'Deep Discovery: Google News',
    'KISI KazISS Analytics', 'KISI KazISS RSS', 'CAREC Institute Publications',
    'Central Asia Program Policy Briefs', 'Central Asia Program RSS', 'OSCE Academy Policy Briefs',
    'EUCAM Policy Briefs', 'University of Central Asia Publications',
    'FES Central Asia Publications', 'CAPS Unlock Publications', 'CAPS Unlock RSS',
    'IAI Publications',
    'Silk Road Studies Publications',
    'Wilson Center Search Central Asia', 'Kennan Institute Search Central Asia',
    'Davis Center Harvard Central Asia', 'FPRI Search Central Asia',
    'Foreign Policy Centre Search Central Asia', 'SIPRI Search Central Asia',
    'RAND Search Central Asia', 'China Global South Central Asia',
    'CER Search Central Asia',
    'Foreign Affairs', 'Foreign Policy',
    'Financial Times World', 'Financial Times Asia',
    'The Economist Asia', 'The Economist Europe', 'New York Times World',
    'Nikkei Asia', 'War on the Rocks', 'German Marshall Fund',
}

PRESTIGE_LONGFORM_SOURCES = {
    'Dialogue Earth', 'The Third Pole', 'IWPR Central Asia',
    'Oxus Society RSS', 'Oxus Society', 'ISRS Uzbekistan',
    'IISS Online Analysis',
    'EUCAM Policy Briefs RSS',
    'KISI KazISS RSS',
    'Central Asia Program RSS',
    'CAPS Unlock RSS',
    'Caspian Policy Center RSS', 'Caspian Policy Center',
    'Central Asia-Caucasus Analyst', 'The Times of Central Asia',
    'Novastan English', 'Eurasianet', 'CABAR.asia',
    'bne IntelliNews Central Asia', 'Voices on Central Asia',
    'Ifri Papers Central Asia',
    'Carnegie Endowment Central Asia', 'Carnegie Endowment',
    'Carnegie Search Central Asia', 'CSIS Search Central Asia',
    'Ifri Central Asia', 'OSW Central Asia',
    'PONARS Eurasia', 'NISI Kyrgyzstan', 'Tajik CSR Analytical Articles',
    'FPRI Search Central Asia', 'Wilson Center Search Central Asia',
    'Kennan Institute Search Central Asia', 'Davis Center Harvard Central Asia',
    'RUSI Central Asia', 'RUSI Search Central Asia',
    'Chatham House Russia and Eurasia', 'Chatham House Search Central Asia',
    'SWP Berlin', 'SWP Search Central Asia', 'EUISS', 'EUISS Search Central Asia',
    'IISS Search Central Asia', 'SIPRI Search Central Asia',
    'RAND Search Central Asia', 'MERICS Central Asia Search',
    'IDOS Central Asia Search', 'Clingendael', 'Clingendael Search Central Asia',
    'ECFR', 'ECFR Search Central Asia',
    'Central Asia Program Policy Briefs', 'OSCE Academy Policy Briefs',
    'EUCAM Policy Briefs', 'University of Central Asia Publications',
}

PRESTIGE_DEEP_METADATA_TERMS = [
    'analysis', 'commentary', 'research', 'report', 'policy brief',
    'working paper', 'study', 'assessment', 'investigation', 'long read',
    'аналитика', 'анализ', 'исследование', 'доклад',
    'analiz', 'analizi', 'araştırma', 'araştırması', 'rapor', 'raporu', 'değerlendirme', 'inceleme',
    'تحلیل', 'پژوهش', 'گزارش', 'ارزیابی', 'بررسی',
]
PRESTIGE_DEEP_METADATA_LOWER = [term.lower() for term in PRESTIGE_DEEP_METADATA_TERMS]

BROAD_REGIONAL_DEEP_SOURCES = {
    'Caspian Policy Center RSS', 'Caspian Policy Center',
    'Riddle Russia', 'OSW Central Asia',
    'Financial Times World', 'Financial Times Asia',
    'The Economist Asia', 'The Economist Europe', 'New York Times World',
    'Nikkei Asia', 'War on the Rocks', 'German Marshall Fund',
    'SWP Berlin', 'Clingendael', 'EUISS', 'ECFR', 'Dialogue Earth',
    'Carnegie Search Central Asia', 'Brookings Search Central Asia',
    'CSIS Search Central Asia', 'Atlantic Council Search Central Asia',
    'Stimson Search Central Asia', 'Chatham House Search Central Asia',
    'RUSI Search Central Asia', 'SWP Search Central Asia',
    'Clingendael Search Central Asia', 'EUISS Search Central Asia',
    'ECFR Search Central Asia', 'ORF Search Central Asia',
    'Observer Research Foundation Central Asia', 'Manohar Parrikar IDSA Central Asia',
    'Ankasam Central Asia', 'Valdai Search Central Asia',
    'RIAC Search Central Asia', 'Ifri Central Asia',
    'IISS Search Central Asia', 'MERICS Central Asia Search', 'IDOS Central Asia Search',
    'Deep Discovery: Google News',
    'Silk Road Studies Publications', 'FES Central Asia Publications',
    'Wilson Center Search Central Asia', 'Kennan Institute Search Central Asia',
    'Davis Center Harvard Central Asia', 'FPRI Search Central Asia',
    'Foreign Policy Centre Search Central Asia', 'SIPRI Search Central Asia',
    'RAND Search Central Asia', 'China Global South Central Asia',
    'CER Search Central Asia',
}

THINK_TANK_SOURCES.update(NEIGHBORING_COUNTRY_PERSPECTIVE_SOURCES)
DEEP_ANALYSIS_SOURCES.update(NEIGHBORING_COUNTRY_PERSPECTIVE_SOURCES)
HIGH_SIGNAL_DEEP_SOURCES.update(NEIGHBORING_COUNTRY_PERSPECTIVE_SOURCES)
PRESTIGE_LONGFORM_SOURCES.update(NEIGHBORING_COUNTRY_PERSPECTIVE_SOURCES)
BROAD_REGIONAL_DEEP_SOURCES.update(NEIGHBORING_COUNTRY_PERSPECTIVE_SOURCES)

LOCAL_AND_OFFICIAL_SOURCES = (
    LOCAL_KZ | LOCAL_UZ | LOCAL_KG | LOCAL_TJ | LOCAL_TM |
    REGIONAL_LOCAL | OFFICIAL_POLICY_SOURCES
)

LOCAL_NEWS_CONTEXT_SOURCES = (
    LOCAL_KZ | LOCAL_UZ | LOCAL_KG | LOCAL_TJ | LOCAL_TM |
    REGIONAL_LOCAL | NATIONAL_OFFICIAL_SOURCES | CENTRAL_ASIA_POLICY_SOURCES
)

SOURCE_CONTEXT_SOURCES = LOCAL_AND_OFFICIAL_SOURCES | CENTRAL_ASIA_SPECIALIST_SOURCES

POLICY_DATA_TERMS = [
    'policy', 'strategy', 'decree', 'law', 'regulation', 'agreement',
    'statistics', 'data', 'indicator', 'survey', 'report', 'outlook',
    'forecast', 'budget', 'inflation', 'base rate', 'monetary',
    'central bank', 'gdp', 'trade', 'export', 'import', 'investment',
    'tariff', 'corridor', 'infrastructure', 'program', 'project',
    'approved', 'adopted', 'signed', 'meeting', 'summit', 'forum',
    '政策', '战略', '法令', '法律', '法规', '协议', '统计', '数据',
    '指标', '调查', '报告', '展望', '预测', '预算', '通胀', '基准利率',
    '央行', '贸易', '投资', '走廊', '基础设施', '项目', '批准', '签署',
    '会议', '峰会', '论坛',
    'политик', 'стратег', 'закон', 'статист', 'данн', 'отчет',
    'инфляц', 'ставк', 'инвестиц', 'торгов', 'соглаш',
]
POLICY_DATA_LOWER = [term.lower() for term in POLICY_DATA_TERMS]

EVENT_SIGNAL_TERMS = [
    'announced', 'launched', 'opened', 'met', 'held', 'discussed',
    'visited', 'signed', 'approved', 'adopted', 'presented', 'published',
    'briefing', 'statement', 'decision', 'consultation', 'roundtable',
    '宣布', '启动', '举行', '会见', '访问', '签署', '批准', '发布',
    '简报', '声明', '决定', '磋商', '圆桌',
]
EVENT_SIGNAL_LOWER = [term.lower() for term in EVENT_SIGNAL_TERMS]

def short_error(exc):
    text = str(exc)
    text = re.sub(r"""(?i)\b(api_key|mailto)=[^&\s#'"<>]+""", r'\1=<redacted>', text)
    text = re.sub(r"""(?i)\bBearer\s+[^\s'"<>]+""", 'Bearer <redacted>', text)
    for value in (RUNTIME.openalex_api_key, RUNTIME.crossref_mailto):
        if value and len(value) >= 6:
            for form in (urllib.parse.quote(value, safe=''), value):
                text = text.replace(form, '<redacted>')
    text = re.sub(r'\s+', ' ', text).strip()
    return text[:300]

FETCH_DIAG = {
    'requests': 0, 'ok': 0, 'status_403': 0, 'status_404': 0,
    'status_429': 0, 'status_5xx': 0, 'timeouts': 0, 'other_errors': 0,
}

def request_url(url, timeout=12, retries=1, extra_headers=None):
    try:
        FETCH_DIAG['requests'] += 1
        headers = dict(HEADERS)
        headers.setdefault('Accept', 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8')
        headers.setdefault('Accept-Language', 'en-US,en;q=0.8,zh-CN;q=0.5')
        if extra_headers:
            headers.update(extra_headers)
        response = HTTP_CLIENT.get(url, headers=headers, timeout=timeout, retries=retries)
        # Several institution sites omit or misstate UTF-8 in Content-Type.
        # Correct only the requests default/unknown case; explicit valid
        # charsets remain untouched.
        if not response.encoding or response.encoding.lower() in {'iso-8859-1', 'latin-1'}:
            apparent = (response.apparent_encoding or '').lower()
            if apparent in {'utf-8', 'utf_8'}:
                response.encoding = 'utf-8'
        if 200 <= response.status_code < 400:
            FETCH_DIAG['ok'] += 1
        elif response.status_code == 403:
            FETCH_DIAG['status_403'] += 1
        elif response.status_code == 404:
            FETCH_DIAG['status_404'] += 1
        elif response.status_code == 429:
            FETCH_DIAG['status_429'] += 1
        elif response.status_code >= 500:
            FETCH_DIAG['status_5xx'] += 1
        return response
    except Exception as exc:
        text = str(exc).lower()
        if 'timeout' in text or 'timed out' in text:
            FETCH_DIAG['timeouts'] += 1
        else:
            FETCH_DIAG['other_errors'] += 1
        raise

def request_url_with_urllib_fallback(url, timeout=12, retries=1):
    """Dedicated fallback for high-value pages that block requests but allow plain HTTP clients."""
    response = request_url(url, timeout=timeout, retries=retries)
    if response.status_code not in {403, 429}:
        return response
    request = urllib.request.Request(url, headers={
        'User-Agent': HEADERS['User-Agent'],
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.8',
    })
    with urllib.request.urlopen(request, timeout=timeout) as handle:
        body = handle.read()
        fallback = requests.Response()
        fallback.status_code = getattr(handle, 'status', 200)
        fallback.url = handle.geturl()
        fallback.headers = dict(handle.headers.items())
        fallback._content = body
        fallback.encoding = handle.headers.get_content_charset() or 'utf-8'
        if 200 <= fallback.status_code < 400:
            FETCH_DIAG['ok'] += 1
        return fallback

GOOGLE_NEWS_RESOLVE_CACHE = {}
GOOGLE_NEWS_RESOLVE_LOADED = False

def load_google_news_resolve_cache():
    global GOOGLE_NEWS_RESOLVE_CACHE, GOOGLE_NEWS_RESOLVE_LOADED
    if GOOGLE_NEWS_RESOLVE_LOADED:
        return
    GOOGLE_NEWS_RESOLVE_LOADED = True
    try:
        if GOOGLE_NEWS_RESOLVE_CACHE_FILE.exists():
            data = json.loads(GOOGLE_NEWS_RESOLVE_CACHE_FILE.read_text(encoding='utf-8'))
            if isinstance(data, dict):
                GOOGLE_NEWS_RESOLVE_CACHE.update({
                    str(k): str(v) for k, v in data.items()
                    if isinstance(k, str) and isinstance(v, str) and v.startswith('http')
                })
    except Exception:
        pass

def save_google_news_resolve_cache():
    try:
        # Keep cache bounded.
        items = list(GOOGLE_NEWS_RESOLVE_CACHE.items())
        if len(items) > 2000:
            items = items[-2000:]
        atomic_write_json(GOOGLE_NEWS_RESOLVE_CACHE_FILE, dict(items))
    except Exception:
        pass

def is_google_news_url(url):
    try:
        parsed = urllib.parse.urlparse(url or '')
        host = (parsed.hostname or '').lower()
        path = parsed.path or ''
        return host == 'news.google.com' and ('/articles/' in path or '/read/' in path)
    except Exception:
        return False

def google_news_article_id(url):
    try:
        path = urllib.parse.urlparse(url or '').path.rstrip('/')
        parts = path.split('/')
        if len(parts) >= 2 and parts[-2] in {'articles', 'read'}:
            return parts[-1]
    except Exception:
        return ''
    return ''

def resolve_google_news_url(url, timeout=12):
    """Resolve Google News article redirect URLs to publisher originals."""
    load_google_news_resolve_cache()
    url = clean_text(url or '')
    if not url:
        return ''
    if not is_google_news_url(url):
        return url
    if url in GOOGLE_NEWS_RESOLVE_CACHE:
        return GOOGLE_NEWS_RESOLVE_CACHE[url]
    article_id = google_news_article_id(url)
    if not article_id:
        GOOGLE_NEWS_RESOLVE_CACHE[url] = url
        return url
    resolved = ''
    try:
        # Prefer /articles/ page which exposes signature/timestamp attributes.
        page_urls = [
            'https://news.google.com/articles/' + article_id,
            'https://news.google.com/rss/articles/' + article_id,
        ]
        signature = ''
        timestamp = ''
        for page_url in page_urls:
            try:
                resp = request_url(page_url, timeout=timeout, retries=0)
                resp.raise_for_status()
                match_sg = re.search(r'data-n-a-sg="([^"]+)"', resp.text)
                match_ts = re.search(r'data-n-a-ts="([^"]+)"', resp.text)
                if match_sg and match_ts:
                    signature = match_sg.group(1)
                    timestamp = match_ts.group(1)
                    break
            except Exception:
                continue
        if signature and timestamp:
            payload = [
                'Fbv4je',
                (
                    '["garturlreq",[["X","X",["X","X"],null,null,1,1,"US:en",null,1,null,null,null,null,null,0,1],'
                    '"X","X",1,[1,1,1],1,1,null,0,0,null,0],"'
                    + article_id + '",' + str(timestamp) + ',"' + signature + '"]'
                ),
            ]
            post_headers = dict(HEADERS)
            post_headers['Content-Type'] = 'application/x-www-form-urlencoded;charset=UTF-8'
            post_headers['Referer'] = 'https://news.google.com/'
            post_resp = HTTP_CLIENT.request(
                'POST',
                'https://news.google.com/_/DotsSplashUi/data/batchexecute',
                headers=post_headers,
                data='f.req=' + urllib.parse.quote(json.dumps([[payload]])),
                timeout=timeout,
                retries=1,
            )
            post_resp.raise_for_status()
            body = post_resp.text
            # Primary parse path used by googlenewsdecoder.
            try:
                parsed = json.loads(body.split('\n\n', 1)[1])[:-2]
                candidate = json.loads(parsed[0][2])[1]
                if isinstance(candidate, str) and candidate.startswith('http') and 'news.google.com' not in candidate:
                    resolved = candidate
            except Exception:
                match = re.search(r'garturlres\",\"(https?:\\/\\/[^\\"]+)\"', body)
                if not match:
                    match = re.search(r'garturlres","(https?://[^"]+)"', body)
                if match:
                    candidate = match.group(1).replace('\\/', '/')
                    if candidate.startswith('http') and 'news.google.com' not in candidate:
                        resolved = candidate
    except Exception:
        resolved = ''
    final_url = resolved or url
    GOOGLE_NEWS_RESOLVE_CACHE[url] = final_url
    return final_url

def resolve_item_link(item):
    """In-place resolve Google News links; keep original for fallback display."""
    if not item:
        return item
    link = clean_text(item.get('link', ''))
    if not is_google_news_url(link):
        return item
    if item.get('link_resolved'):
        return item
    resolved = resolve_google_news_url(link)
    item['google_news_link'] = link
    if resolved and resolved != link and not is_google_news_url(resolved):
        item['link'] = resolved
        item['link_resolved'] = True
    else:
        item['link_resolved'] = False
        # Fallback search on publisher homepage domain when available.
        home = clean_text(item.get('publisher_home', ''))
        if home:
            host = urllib.parse.urlparse(home).netloc
            if host:
                query = clean_title(item.get('title', ''))
                item['publisher_search_link'] = (
                    'https://www.google.com/search?q='
                    + urllib.parse.quote(query + ' site:' + host)
                )
    return item

def resolve_item_links(items, label='links'):
    items = list(items or [])
    if not items:
        return items
    pending = [item for item in items if is_google_news_url(item.get('link', '')) and not item.get('link_resolved')]
    if not pending:
        return items
    print('  Resolving Google News ' + label + ': ' + str(len(pending)) + ' url(s)...')
    # Parallel but small pool to avoid rate limits.
    with ThreadPoolExecutor(max_workers=4) as executor:
        list(executor.map(resolve_item_link, pending))
    resolved_count = sum(1 for item in pending if item.get('link_resolved'))
    print('  Resolved ' + str(resolved_count) + '/' + str(len(pending)) + ' Google News links.')
    save_google_news_resolve_cache()
    return items


def clean_rss_summary_html(summary):
    text = clean_text(summary or '')
    if not text:
        return ''
    # Strip residual HTML and Google News boilerplate.
    text = re.sub(r'<[^>]+>', ' ', text)
    text = re.sub(r'\s+', ' ', text).strip()
    text = re.sub(r'^(View Full Coverage on Google News|Read more|Continue reading)[:\s-]*', '', text, flags=re.I)
    text = re.sub(r'\s*(?:Read more|Continue reading|阅读更多)\s*[»›].*$', '', text, flags=re.I)
    return clean_text(text)


SUMMARY_BOILERPLATE_TERMS = [
    'download report', 'download full report', 'download the report',
    'скачать отчет', 'скачать полный отчет', '下载报告', '下载完整报告',
    'read more from', 'view full coverage on google news',
    'subscribe to read', 'subscribe to continue', 'sign in to continue',
    'continue reading', 'read more', 'learn more', 'related content',
]
SUMMARY_BOILERPLATE_LOWER = [term.lower() for term in SUMMARY_BOILERPLATE_TERMS]

SUMMARY_AUTHOR_LABEL_RE = r'(?:authors?|авторы|автор(?:ы)?|作者)'
SUMMARY_MENTOR_LABEL_RE = r'(?:mentors?|mentor|ментор|导师)'
SUMMARY_DOWNLOAD_RE = r'(?:download(?:\s+(?:the|full))?\s+report|скачать(?:\s+полный)?\s+отчет|下载(?:完整)?报告)'
SUMMARY_SUBSTANTIVE_MARKER_RE = (
    r'(?:\|\s*|'
    r'\b(?:since|this|the|in this|the report|the study|this report|this study)\b|'
    r'\b(?:данная|настоящ|в настоящей|этот|это исследование)\w*\b|'
    r'(?:本文|本报告|本研究|该报告|该研究))'
)


def normalize_summary_display_text(summary, item=None):
    """Remove publisher-card metadata before a summary is translated/rendered."""
    text = clean_rss_summary_html(summary)
    if not text:
        return ''
    # Bounded caption signatures seen in publisher cards, not ordinary prose
    # about images. DOM captions are also removed during page extraction.
    text = re.sub(
        r'^.{0,300}?\bPhoto Credit:\s*[A-Z][A-Z0-9 &.-]{1,60}?(?=\s+[A-Z][a-z]+\s+(?:is|has|are|will|faces)\b)',
        '', text,
    ).strip()
    text = re.sub(r'^.{0,300}?\bImage:\s*(?:U\.S\.\s*)?[^.]{2,80}\.\s+', '', text)
    text = re.sub(r'^The Astana Times provides news and information from Kazakhstan and around the world\.\s*', '', text)
    title = clean_title((item or {}).get('title', ''))
    if len(title) >= 25:
        text = re.sub(r'\s+The post\s+' + re.escape(title[:25]) + r'.*$', '', text)

    # Academic feeds often prepend venue/author fields with pipe separators;
    # those fields are already rendered in dedicated bibliographic lines.
    text = re.sub(
        r'^\s*[^|]{2,120}\s*\|\s*(?=' + SUMMARY_AUTHOR_LABEL_RE + r'\s*[:：])',
        '', text, flags=re.I,
    )
    # Oxus and similar report cards may stack author, mentor and download
    # controls ahead of the first substantive sentence, without separators.
    for _ in range(4):
        previous = text
        text = re.sub(
            r'^\s*' + SUMMARY_AUTHOR_LABEL_RE + r'\s*[:：].*?(?=' + SUMMARY_SUBSTANTIVE_MARKER_RE + r')',
            '', text, flags=re.I,
        )
        text = re.sub(
            r'^\s*' + SUMMARY_MENTOR_LABEL_RE + r'\s*[:：].*?(?=' + SUMMARY_SUBSTANTIVE_MARKER_RE + r')',
            '', text, flags=re.I,
        )
        text = re.sub(r'^\s*' + SUMMARY_DOWNLOAD_RE + r'\s*[:：-]?\s*', '', text, flags=re.I)
        text = re.sub(r'^\s*(?:\|\s*)+', '', text)
        if text == previous:
            break

    # A title repeated at the head of an RSS description is not abstract text.
    title = clean_title((item or {}).get('title', ''))
    if title and text.lower().startswith(title.lower()):
        text = text[len(title):].lstrip(' :：-–—|')
    return clean_text(text)


def summary_has_terminal_punctuation(text):
    return bool(re.search(r'[。！？!?](?:["”’»)\]]*)\s*$', text or '')) or bool(
        re.search(r'\.(?:["”’»)\]]*)\s*$', text or '')
    )


def summary_needs_continuation_marker(source_summary):
    """Flag fixed-length/card excerpts that end before a complete sentence."""
    text = clean_text(source_summary)
    if not text:
        return False
    if re.search(r'(?:\.{2,}|…{1,3})\s*$', text):
        return True
    return len(text) >= 120 and not summary_has_terminal_punctuation(text)


def summary_is_boilerplate(summary):
    """Detect card/navigation residue that should not outrank article prose."""
    text = clean_rss_summary_html(summary)
    if not text:
        return True
    lowered = text.lower()
    if any(lowered.startswith(term) for term in SUMMARY_BOILERPLATE_LOWER):
        return True
    if len(text) < 120 and any(term in lowered for term in SUMMARY_BOILERPLATE_LOWER):
        return True
    return False


def summary_context_mismatch(title, summary):
    """Detect an obvious publisher-card summary from a different document.

    The check is deliberately conservative. It only rejects a summary when
    the title has a strong Central Asia anchor, the summary has none, and the
    two texts share no meaningful title tokens. Generic titles are untouched.
    """
    title_text = clean_text(title or '')
    summary_text = clean_text(summary or '')
    if not title_text or not summary_text:
        return False
    if not text_has_strong_ca_anchor(title_text.lower()):
        return False
    if text_has_strong_ca_anchor(summary_text.lower()):
        return False
    title_tokens = set(title_signature_tokens(title_text))
    summary_tokens = set(title_signature_tokens(summary_text))
    if not title_tokens or not summary_tokens:
        return False
    return not (title_tokens & summary_tokens)


def best_metadata_summary(metadata, *, prefer_body=False):
    """Choose a substantive body excerpt over publication-card boilerplate."""
    metadata = metadata or {}
    title = clean_text(metadata.get('title', ''))
    meta_summary = clean_rss_summary_html(metadata.get('summary', ''))
    body_summary = clean_rss_summary_html(metadata.get('body_summary', ''))
    if title and summary_context_mismatch(title, meta_summary):
        meta_summary = ''
    if title and summary_context_mismatch(title, body_summary):
        body_summary = ''
    if body_summary and not summary_is_boilerplate(body_summary):
        if (
            prefer_body
            or summary_is_boilerplate(meta_summary)
            or len(body_summary) >= len(meta_summary) + 80
        ):
            return body_summary
    return meta_summary or body_summary

def enrich_item_from_article(item):
    """Fetch original-page metadata after link resolution to improve clues and depth signals."""
    if not item or item.get('enriched'):
        return item
    link = clean_text(item.get('link', ''))
    if not link or is_google_news_url(link):
        item['enriched'] = False
        return item
    # Skip non-http and known low-value endpoints.
    if not link.startswith('http'):
        item['enriched'] = False
        return item
    try:
        metadata = fetch_article_metadata(link)
        # Publishers such as Frontiers expose a PDF URL in feeds while the
        # article landing page carries the usable title, abstract and date.
        # Journal PDFs that open with an editorial masthead also go there.
        pdf_front_matter = bool(metadata.get('pdf_front_matter'))
        if (not metadata.get('summary') or pdf_front_matter) and (
            link.lower().endswith('/pdf') or link.lower().endswith('.pdf')
        ):
            landing_link = re.sub(r'/pdf/?$', '', link, flags=re.I)
            landing_link = re.sub(r'\.pdf(?:\?.*)?$', '', landing_link, flags=re.I)
            if landing_link and landing_link != link:
                landing_metadata = fetch_article_metadata(landing_link)
                if landing_metadata.get('summary') or (
                    landing_metadata.get('published') and not metadata.get('summary')
                ):
                    item['link'] = landing_link
                    link = landing_link
                    metadata = landing_metadata
        item['enriched'] = True
        old_summary = clean_rss_summary_html(item.get('summary', ''))
        if summary_context_mismatch(item.get('title', ''), old_summary):
            old_summary = ''
            item['summary'] = ''
            item['summary_mismatch'] = True
            item['summary_enriched'] = False
        if looks_like_journal_front_matter(old_summary):
            # A stored masthead excerpt is not a summary and must not block a
            # real abstract through the length comparison below.
            old_summary = ''
            item['summary'] = ''
            item['summary_enriched'] = False
        prefer_body = (
            item.get('source_type') == 'institution_publication'
            or item.get('source') in (set(PDF_REPORT_SOURCES) | REPORT_API_SOURCE_NAMES)
        )
        new_summary = best_metadata_summary(metadata, prefer_body=prefer_body)
        if metadata.get('summary_mismatch'):
            item['summary_mismatch'] = True
        if (
            new_summary
            and '%pdf-' not in new_summary.lower()
            and not looks_like_journal_front_matter(new_summary)
            and len(new_summary) >= max(80, len(old_summary) + 20)
        ):
            item['summary'] = new_summary[:500]
            item['summary_enriched'] = True
        elif old_summary:
            item['summary'] = old_summary[:500]
        if metadata.get('content_type'):
            item['content_type'] = metadata.get('content_type')
        if metadata.get('word_count'):
            item['word_count'] = metadata.get('word_count')
        if metadata.get('access_status') and metadata.get('access_status') != 'unknown':
            item['access_status'] = metadata.get('access_status')
        # Light re-score using enriched text so display/reasoning improve.
        content = item_content_text(item)
        item['research_score'] = max(item.get('research_score', 0), count_terms(content, RESEARCH_LOWER))
        item['depth_term_score'] = max(item.get('depth_term_score', 0), count_terms(content, DEPTH_LOWER))
        topic_matches = research_topic_matches(item)
        if topic_matches:
            item['priority_topics'] = [match['label'] for match in topic_matches[:3]]
            item['priority_score'] = max(item.get('priority_score', 0), research_topic_score(item))
    except Exception:
        item['enriched'] = False
    return item

def enrich_items_for_output(items, label='candidates'):
    items = list(items or [])
    if not items:
        return items
    pending = [
        item for item in items
        if not item.get('enriched')
        and clean_text(item.get('link', '')).startswith('http')
        and not is_google_news_url(item.get('link', ''))
    ]
    if not pending:
        return items
    print('  Enriching article metadata for ' + label + ': ' + str(len(pending)) + ' item(s)...')
    with ThreadPoolExecutor(max_workers=4) as executor:
        list(executor.map(enrich_item_from_article, pending))
    ok = sum(1 for item in pending if item.get('summary_enriched'))
    print('  Enriched summaries: ' + str(ok) + '/' + str(len(pending)))
    return items

def summarize_near_misses(low_research_public_items, limit=8):
    """Explain why recent high-signal items did not enter the public digest."""
    rows = []
    ranked = sorted(
        low_research_public_items or [],
        key=lambda item: (
            -item.get('priority_score', 0),
            -item.get('research_score', 0),
            -item.get('depth_term_score', 0),
            -item.get('core_score', 0),
        )
    )
    for item in ranked[:40]:
        if not has_strong_central_asia_anchor(item):
            reason = '中亚强相关不足'
        elif is_thin_analytical_news(item):
            reason = '分析性新闻/快讯体裁'
        elif is_event_or_conference_announcement(item):
            reason = '会议/活动预告'
        elif is_official_activity_news(item):
            reason = '官方活动动态'
        elif is_news_aggregation_item(item):
            reason = '新闻聚合/综述'
        elif not has_verifiable_publication_time(item):
            reason = '无法确认发布时间'
        elif not is_recent_item(item):
            reason = '超出时效窗口'
        elif not is_strict_deep_public_item(item) and not is_substantive_policy_document(item):
            reason = '缺少深度体裁证据'
        else:
            reason = '未达公开深读综合门槛'
        rows.append({
            'title': clean_title(item.get('title', ''))[:120],
            'source': item.get('source', ''),
            'reason': reason,
            'date': clean_text(item.get('published', ''))[:32],
        })
        if len(rows) >= limit:
            break
    return rows

def write_near_miss_section(lines, near_misses):
    if not near_misses:
        lines.append('公开版近失样本：本期没有可展示的高信号近失条目。')
        return
    lines.append('公开版近失样本（有研究信号但未进公开版，便于判断门槛是否过严/过松）：')
    for index, row in enumerate(near_misses, start=1):
        lines.append(
            str(index) + '. [' + row['reason'] + '] '
            + row['source'] + '｜'
            + row['title']
            + (('｜' + row['date']) if row['date'] else '')
        )

def record_source_warning(kind, source_name, url, exc):
    SOURCE_WARNINGS.append({
        'kind': kind,
        'source': source_name,
        'url': url,
        'error': short_error(exc),
    })

def classify_access_error(error):
    text = clean_text(error).lower()
    if '403' in text or 'forbidden' in text or 'cloudflare' in text:
        return '403/反爬'
    if '404' in text or 'not found' in text or '410' in text:
        return '404/死链'
    if '429' in text or 'too many requests' in text:
        return '429/限流'
    if 'timeout' in text or 'timed out' in text:
        return '超时'
    if 'ssl' in text or 'ssleof' in text or 'connection' in text:
        return '连接/SSL'
    return '其他'

def warning_count(kinds):
    return sum(1 for warning in SOURCE_WARNINGS if warning['kind'] in kinds)

def update_candidate_history(candidate_web_jobs):
    if not TEST_CANDIDATE_SOURCES:
        return
    try:
        if CANDIDATE_HEALTH_FILE.exists():
            history = json.loads(CANDIDATE_HEALTH_FILE.read_text(encoding='utf-8'))
        else:
            history = {}
    except Exception:
        history = {}
    counts = dict(candidate_web_jobs)
    warning_sources = {
        warning['source']
        for warning in SOURCE_WARNINGS
        if warning['kind'] == 'CANDIDATE_WEB'
    }
    today = str(TODAY)
    for source in CANDIDATE_WEB_SOURCES:
        if source not in counts:
            continue
        records = [
            record for record in history.get(source, [])
            if record.get('date') != today
        ]
        records.append({
            'date': today,
            'items': counts.get(source, 0),
            'warning': source in warning_sources,
        })
        history[source] = records[-7:]
    atomic_write_json(CANDIDATE_HEALTH_FILE, history)

def jobs_with_items(jobs):
    return sum(1 for _, count in jobs if count > 0)

def sources_with_items(jobs):
    return len({source for source, count in jobs if count > 0})

def job_item_total(jobs):
    return sum(count for _, count in jobs)

def extra_source_scope_text(extra_source_jobs):
    parts = []
    for group in extra_source_jobs or []:
        unit = '查询任务' if group.get('kind') in {'DEEP_DISCOVERY', 'ACADEMIC', 'SINO_WATCH'} else '来源'
        parts.append(
            group['label'] + ' ' + str(jobs_with_items(group['jobs'])) + '/' + str(group['total'])
            + ' 个' + unit + '返回非空'
        )
    if not parts:
        return ''
    return '；' + '；'.join(parts)


def format_public_statistics_line(
    *,
    active_feed_sources=0,
    active_feed_count=0,
    total_feed_count=0,
    active_web_sources=0,
    active_web_count=0,
    total_web_count=0,
    candidate_text='',
    extra_text='',
    cross_day_skipped=0,
    public_candidate_count=0,
    published_count=0,
    compact=False,
    rescreen=False,
    rescreen_source_count=None,
):
    """Render public statistics from the same counts used by audit output."""
    if rescreen:
        source_count = public_candidate_count if rescreen_source_count is None else rescreen_source_count
        return (
            '检索诊断：本次未重新联网；读取当日已保存入选缓存 '
            + str(source_count) + ' 条，重新通过公开门禁 '
            + str(public_candidate_count) + ' 条，最终公开推荐 '
            + str(published_count) + ' 条；联网抓取统计见 source_health_'
            + str(TODAY) + '.log，本次重筛记录见 rescreen_audit_'
            + str(TODAY) + '.json。'
        )
    if compact:
        line = (
            '检索诊断：RSS 有效源 ' + str(active_feed_sources) + '/' + str(active_feed_count)
            + '，网页有效源 ' + str(active_web_sources) + '/' + str(active_web_count)
            + '，公开门禁候选 ' + str(public_candidate_count)
            + ' 条，最终公开推荐 ' + str(published_count)
            + ' 条，跨日重复排除 ' + str(cross_day_skipped) + ' 条'
        )
        if published_count == 0:
            line += '；0 条表示本轮没有新的合格公开材料'
        return line + '。'
    return (
        '本期抓取范围：启用 ' + str(active_feed_count) + '/' + str(total_feed_count)
        + ' 个 RSS 源、' + str(active_web_count) + '/' + str(total_web_count)
        + ' 个网页源；有效返回：RSS ' + str(active_feed_sources) + '/' + str(active_feed_count)
        + '，网页 ' + str(active_web_sources) + '/' + str(active_web_count)
        + candidate_text + extra_text
        + '；跨日重复排除 ' + str(cross_day_skipped)
        + ' 条；公开门禁候选 ' + str(public_candidate_count)
        + ' 条；最终公开推荐 ' + str(published_count) + ' 条。'
    )


def load_sino_watch_stats():
    """Load same-day Sino-Central Asia watch counters for rendering."""
    stats_path = find_output_file(SINO_WATCH_JSON_FILE)
    if not stats_path.exists():
        return None
    try:
        payload = json.loads(stats_path.read_text(encoding='utf-8'))
    except Exception:
        return None
    if not isinstance(payload, dict) or payload.get('date') != str(TODAY):
        return None
    stats = payload.get('stats')
    if not isinstance(stats, dict):
        return None
    stats = dict(stats)
    items = payload.get('items')
    if 'selected' not in stats and isinstance(items, list):
        stats['selected'] = len(items)
    return stats


def format_auxiliary_statistics_lines(internal_review_count, sino_watch_stats=None):
    """Render daily counts for the two non-public material entrances."""
    lines = [
        ('- 公众号稳妥版：内部备查保留 ' if WECHAT_SAFE_MODE else '- 内部备查：')
        + str(internal_review_count) + ' 条；详情见 ' + INTERNAL_REVIEW_FILE.name + '。',
    ]
    if sino_watch_stats is None:
        lines.append('- 涉华负面舆情旁路：未启用或当日统计文件不可用；详情见 ' + SINO_WATCH_FILE.name + '。')
        return lines
    stats = sino_watch_stats
    lines.append(
        '- 涉华负面舆情旁路：抓取 ' + str(stats.get('fetched', 0))
        + ' 条；信号通过 ' + str(stats.get('signal_pass', 0))
        + ' 条；基础预筛通过 ' + str(stats.get('prefiltered', 0))
        + ' 条；质量门槛通过 ' + str(stats.get('quality_pass', 0))
        + ' 条；跨日重复排除 ' + str(stats.get('history_skipped', 0))
        + ' 条；本轮重复排除 ' + str(stats.get('same_run_skipped', 0))
        + ' 条；今日新增 ' + str(stats.get('selected', 0))
        + ' 条；详情见 ' + SINO_WATCH_FILE.name + '。'
    )
    lead_stats = stats.get('lead_pool') or {}
    if lead_stats:
        lead_rejected = sum(int(value or 0) for value in (lead_stats.get('rejection_reasons') or {}).values())
        lines.append(
            '- 宽口径待核验线索：核心信号通过 ' + str(lead_stats.get('signal_pass', 0))
            + ' 条；进入候选 ' + str(lead_stats.get('prefiltered', 0))
            + ' 条；留池条目中严格门槛未通过 ' + str(lead_rejected)
            + ' 条；今日新增 ' + str(lead_stats.get('selected', 0))
            + ' 条；详情见 ' + SINO_WATCH_LEAD_POOL_FILE.name + '。'
        )
    return lines

def write_source_health_log(feed_jobs, web_jobs, active_feed_count, active_web_count, candidate_web_jobs=None, extra_source_jobs=None, near_misses=None):
    candidate_web_jobs = candidate_web_jobs or []
    extra_source_jobs = extra_source_jobs or []
    skipped_feeds = skipped_feed_sources()
    active_web_sources = set(get_active_web_sources())
    skipped_web_sources = set(WEB_SOURCES) - active_web_sources
    lines = []
    lines.append('中亚研究每日简报 - 数据源健康日志')
    lines.append('日期：' + str(TODAY))
    lines.append('')
    lines.append('稳定模式：' + ('开启' if STABLE_MODE else '关闭'))
    lines.append('S级出版方覆盖：' + str(len(S_TIER_DAILY_FEED_SOURCES)) + ' 个 RSS 配置 / '
                 + str(len(S_TIER_DAILY_WEB_SOURCES)) + ' 个网页配置；已知死 RSS '
                 + str(len(KNOWN_DEAD_FEED_SOURCES)) + ' 个改走网页、发现或专用适配器。')
    lines.append('RSS 源：启用 ' + str(active_feed_count) + ' / 总计 ' + str(len(FEEDS)) + '；跳过 ' + str(len(skipped_feeds)))
    lines.append('网页源：启用 ' + str(active_web_count) + ' / 总计 ' + str(len(WEB_SOURCES)) + '；跳过 ' + str(len(WEB_SOURCES) - active_web_count))
    lines.append('HTTP 访问诊断：请求 ' + str(FETCH_DIAG.get('requests', 0))
                 + '；成功 ' + str(FETCH_DIAG.get('ok', 0))
                 + '；403=' + str(FETCH_DIAG.get('status_403', 0))
                 + '；404=' + str(FETCH_DIAG.get('status_404', 0))
                 + '；429=' + str(FETCH_DIAG.get('status_429', 0))
                 + '；5xx=' + str(FETCH_DIAG.get('status_5xx', 0))
                 + '；超时=' + str(FETCH_DIAG.get('timeouts', 0)))
    active_candidate_sources = get_active_candidate_web_sources()
    lines.append('候选网页源：' + ('启用 ' + str(len(active_candidate_sources)) + ' / 配置 ' + str(len(CANDIDATE_WEB_SOURCES)) if TEST_CANDIDATE_SOURCES else '未启用'))
    maintenance = SOURCE_MAINTENANCE_SUMMARY or {}
    if maintenance.get('error'):
        lines.append('低频入口维护异常（未中断主采集）：' + maintenance['error'])
    elif maintenance:
        lines.append(
            '低频入口维护：队列 ' + str(maintenance.get('queued', 0))
            + '；本轮到期 ' + str(maintenance.get('due', 0))
            + '；实际重测 ' + str(maintenance.get('probed', 0))
            + '；成功 ' + str(maintenance.get('success', 0))
            + '；失败 ' + str(maintenance.get('failed', 0))
            + '；替代入口覆盖 ' + str(maintenance.get('covered', 0))
            + '；待修复 ' + str(maintenance.get('awaiting_repair', 0))
            + '；适配器复核 ' + str(maintenance.get('promotable', 0))
            + '；详情见 source_maintenance_' + str(TODAY) + '.log'
        )
    if extra_source_jobs:
        lines.append('专项补强源：' + '；'.join(group['label'] + ' 启用 ' + str(group['total']) for group in extra_source_jobs))
    lines.append('')
    lines.append(
        'RSS 返回非空：' + str(sources_with_items(feed_jobs)) + ' 个真实来源 / '
        + str(jobs_with_items(feed_jobs)) + ' 个 URL 任务；原始条目 ' + str(job_item_total(feed_jobs)) + ' 条（尚未过滤）'
    )
    lines.append(
        '网页返回非空：' + str(sources_with_items(web_jobs)) + ' 个来源；原始条目 '
        + str(job_item_total(web_jobs)) + ' 条（尚未过滤）'
    )
    if TEST_CANDIDATE_SOURCES:
        lines.append(
            '候选网页返回非空：' + str(sources_with_items(candidate_web_jobs)) + ' 个来源；原始条目 '
            + str(job_item_total(candidate_web_jobs)) + ' 条（含首页旧链接，尚未过滤）'
        )
    for group in extra_source_jobs:
        unit = '查询任务' if group.get('kind') in {'DEEP_DISCOVERY', 'ACADEMIC', 'SINO_WATCH'} else '来源'
        suffix = '；任务数不等于出版方数量' if unit == '查询任务' else ''
        if group.get('note'):
            suffix += '；' + group['note']
        lines.append(
            group['label'] + ' 返回非空' + unit + '：' + str(jobs_with_items(group['jobs']))
            + ' / ' + str(group['total']) + '；原始条目 ' + str(job_item_total(group['jobs'])) + ' 条' + suffix
        )
    lines.append('主源失败记录数：' + str(warning_count({'RSS', 'WEB'})))
    if ENABLE_ACADEMIC_SOURCES and any(ACADEMIC_FETCH_DIAG.values()):
        openalex_identity = '已配置' if RUNTIME.openalex_api_key else '未配置'
        if RUNTIME.openalex_api_key and ACADEMIC_API_KEY_REJECTED.get('openalex'):
            openalex_identity = '已配置但被拒（可能尚未激活或凭据失效），本次已改用无 key 模式'
        lines.append('学术 API 身份配置：OpenAlex API key=' + openalex_identity
                     + '；Crossref mailto=' + ('已配置' if RUNTIME.crossref_mailto else '未配置') + '。')
        lines.append('学术门禁诊断（OpenAlex/Crossref 抓取阶段）：'
                     + ' api_results=' + str(ACADEMIC_FETCH_DIAG.get('api_results', 0))
                     + ' pass=' + str(ACADEMIC_FETCH_DIAG.get('pass', 0))
                     + ' venue_not_whitelist=' + str(ACADEMIC_FETCH_DIAG.get('venue_not_whitelist', 0))
                     + ' abstract_short=' + str(ACADEMIC_FETCH_DIAG.get('abstract_short', 0))
                     + ' no_ca_anchor=' + str(ACADEMIC_FETCH_DIAG.get('no_ca_anchor', 0))
                     + ' book_review=' + str(ACADEMIC_FETCH_DIAG.get('book_review', 0))
                     + ' no_doi=' + str(ACADEMIC_FETCH_DIAG.get('no_doi', 0))
                     + ' errors=' + str(ACADEMIC_FETCH_DIAG.get('errors', 0))
                     + ' api_429_retry=' + str(ACADEMIC_FETCH_DIAG.get('api_429_retry', 0))
                     + ' api_success_after_429=' + str(ACADEMIC_FETCH_DIAG.get('api_success_after_429', 0))
                     + ' api_final_429=' + str(ACADEMIC_FETCH_DIAG.get('api_final_429', 0)))
        lines.append('学术时效窗口：近 ' + str(ACADEMIC_LOOKBACK_DAYS) + ' 天；白名单刊定向拉取已启用。')
    if TEST_CANDIDATE_SOURCES:
        lines.append('候选源失败记录数：' + str(warning_count({'CANDIDATE_WEB'})))
    if extra_source_jobs:
        lines.append('专项补强源失败记录数：' + str(warning_count(SPECIAL_SOURCE_WARNING_KINDS)))
    lines.append('')
    if skipped_feeds:
        lines.append('已跳过的 RSS 源：')
        for source in sorted(skipped_feeds):
            lines.append('- ' + source)
        lines.append('')
    if skipped_web_sources:
        lines.append('稳定模式已跳过的网页源：')
        for source in sorted(skipped_web_sources):
            lines.append('- ' + source)
        lines.append('')
    discovery_only = sorted(set(DISCOVERY_ONLY_SOURCES) & (set(WEB_SOURCES) | set(PDF_REPORT_SOURCES) | set(CANDIDATE_WEB_SOURCES)))
    if discovery_only:
        lines.append('反爬适配：以下来源改为 discovery-only，仅通过定向发现查询，不硬抓列表页：')
        for source in discovery_only:
            lines.append('- ' + source)
        lines.append('')
    if TEST_CANDIDATE_SOURCES and candidate_web_jobs:
        lines.append('候选网页源本次返回详情：')
        for source, count in sorted(candidate_web_jobs):
            lines.append('- ' + source + ': ' + str(count))
        lines.append('')
    for group in extra_source_jobs:
        if not group['jobs']:
            continue
        lines.append(group['label'] + '本次返回详情：')
        if group.get('reuse_only'):
            lines.append('- 说明：本组只复用主流程已经抓取的条目，不重复请求同一国际出版方。')
            family_counts = group.get('family_counts') or {}
            if family_counts:
                lines.append('- 来源门类：' + '；'.join(
                    str(key) + ' ' + str(value) + ' 条'
                    for key, value in sorted(family_counts.items(), key=lambda pair: (-pair[1], pair[0]))
                ))
        for source, count in sorted(group['jobs']):
            lines.append('- ' + source + ': ' + str(count))
        lines.append('')
    main_warnings = [warning for warning in SOURCE_WARNINGS if warning['kind'] in {'RSS', 'WEB'}]
    candidate_warnings = [warning for warning in SOURCE_WARNINGS if warning['kind'] == 'CANDIDATE_WEB']
    extra_warnings = [warning for warning in SOURCE_WARNINGS if warning['kind'] in SPECIAL_SOURCE_WARNING_KINDS]
    if main_warnings:
        lines.append('主源失败详情：')
        for warning in main_warnings:
            lines.append('- [' + warning['kind'] + '] ' + warning['source'] + ' | ' + warning['url'] + ' | ' + warning['error'])
        lines.append('')
    if candidate_warnings:
        lines.append('候选源失败详情：')
        for warning in candidate_warnings:
            lines.append('- [' + warning['kind'] + '] ' + warning['source'] + ' | ' + warning['url'] + ' | ' + warning['error'])
        lines.append('')
    if extra_warnings:
        lines.append('专项补强源失败详情：')
        for warning in extra_warnings:
            lines.append('- [' + warning['kind'] + '] ' + warning['source'] + ' | ' + warning['url'] + ' | ' + warning['error'])
    all_warnings = main_warnings + candidate_warnings + extra_warnings
    if all_warnings:
        error_counts = {}
        for warning in all_warnings:
            category = classify_access_error(warning.get('error', ''))
            error_counts[category] = error_counts.get(category, 0) + 1
        lines.append('访问失败分类：' + '；'.join(
            category + '=' + str(count)
            for category, count in sorted(error_counts.items(), key=lambda pair: (-pair[1], pair[0]))
        ))
    atomic_write_text(SOURCE_HEALTH_LOG, '\n'.join(lines))


def unique_item_count(items):
    return len({normalize_key(item) for item in items or [] if normalize_key(item)})


def distinct_source_count(items):
    return len({public_source_key(item) for item in items or []})


def canonical_source_distribution(items, limit=12):
    counts = {}
    for item in items or []:
        key = public_source_key(item)
        counts[key] = counts.get(key, 0) + 1
    ranked = sorted(counts.items(), key=lambda pair: (-pair[1], pair[0]))[:limit]
    return '；'.join(key.split(':', 1)[-1] + '=' + str(count) for key, count in ranked)


def source_performance_snapshot(
    all_items,
    relevant_items,
    history_deduped_items,
    public_eligible_items,
    published_items,
    limit=20,
):
    """Return a compact per-source funnel without changing selection behavior.

    The same document can surface more than once through RSS, discovery, or a
    publisher page. Count each source/document identity once per stage so the
    health log measures contribution rather than transport volume.
    """
    stages = (
        ('raw', all_items),
        ('relevant', relevant_items),
        ('candidate', history_deduped_items),
        ('eligible', public_eligible_items),
        ('published', published_items),
    )
    rows = {}
    for stage_name, items in stages:
        seen = set()
        for item in items or []:
            source = public_source_key(item) or clean_text(item.get('source', '')).lower()
            identity = normalize_key(item) or normalize_title_key(item.get('title', ''))
            if not source or not identity:
                continue
            identity_key = (source, identity)
            if identity_key in seen:
                continue
            seen.add(identity_key)
            row = rows.setdefault(source, {
                'source': source,
                'raw': 0,
                'relevant': 0,
                'candidate': 0,
                'eligible': 0,
                'published': 0,
            })
            row[stage_name] += 1
    ranked = sorted(
        rows.values(),
        key=lambda row: (
            -row['published'],
            -row['eligible'],
            -row['candidate'],
            -row['relevant'],
            -row['raw'],
            row['source'],
        ),
    )
    selected_sources = {row['source'] for row in ranked if row['published']}
    volume_sources = {row['source'] for row in ranked[:max(0, int(limit))]}
    keep_sources = selected_sources | volume_sources
    focused = [row for row in ranked if row['source'] in keep_sources]
    focused.sort(
        key=lambda row: (
            -row['published'],
            -row['eligible'],
            -row['candidate'],
            -row['relevant'],
            -row['raw'],
            row['source'],
        )
    )
    return focused[:max(0, int(limit))]


def format_source_performance_rows(rows):
    lines = []
    for row in rows or []:
        raw = int(row.get('raw', 0) or 0)
        published = int(row.get('published', 0) or 0)
        rate = (published / raw * 100) if raw else 0.0
        source = clean_text(row.get('source', '')).split(':', 1)[-1]
        lines.append(
            '- ' + source
            + ' | 原始 ' + str(raw)
            + ' / 相关 ' + str(row.get('relevant', 0))
            + ' / 候选 ' + str(row.get('candidate', 0))
            + ' / 门禁 ' + str(row.get('eligible', 0))
            + ' / 最终 ' + str(published)
            + ' | 原始到最终 ' + f'{rate:.1f}%'
        )
    return lines


def append_selection_funnel_to_health_log(
    all_items,
    relevant_items,
    history_deduped_items,
    public_eligible_items,
    internal_review_items,
    published_items,
    cross_day_skipped,
    same_run_skipped,
    low_value_count,
    low_research_count,
):
    try:
        lines = SOURCE_HEALTH_LOG.read_text(encoding='utf-8').splitlines() if SOURCE_HEALTH_LOG.exists() else []
        lines.append('')
        lines.append('筛选漏斗（以下才可用于解释“抓取很多、采用很少”）：')
        lines.append(
            '- 原始抓取：' + str(len(all_items)) + ' 条记录 / ' + str(unique_item_count(all_items))
            + ' 个链接或标题 / ' + str(distinct_source_count(all_items)) + ' 个规范化出版方'
        )
        lines.append(
            '- 中亚相关与基础信号通过：' + str(len(relevant_items)) + ' 条 / '
            + str(distinct_source_count(relevant_items)) + ' 个规范化出版方'
        )
        lines.append(
            '- 去重后研究候选：' + str(len(history_deduped_items)) + ' 条 / '
            + str(distinct_source_count(history_deduped_items)) + ' 个规范化出版方'
            + '（跨日排除 ' + str(cross_day_skipped) + '，同轮排除 ' + str(same_run_skipped) + '）'
        )
        lines.append(
            '- 公开门禁通过：' + str(len(public_eligible_items)) + ' 条 / '
            + str(distinct_source_count(public_eligible_items)) + ' 个规范化出版方'
        )
        lines.append(
            '- 内部备查：' + str(len(internal_review_items)) + ' 条；低价值排除 '
            + str(low_value_count) + ' 条；研究性或深度不足排除 ' + str(low_research_count) + ' 条'
        )
        lines.append(
            '- 最终公开采用：' + str(published_item_count(published_items)) + ' 条 / '
            + str(distinct_source_count(published_items)) + ' 个规范化出版方'
        )
        distribution = canonical_source_distribution(published_items)
        if distribution:
            lines.append('- 最终来源分布：' + distribution)
        atomic_write_text(SOURCE_HEALTH_LOG, chr(10).join(lines) + chr(10))
    except Exception:
        pass


def append_source_performance_to_health_log(
    all_items,
    relevant_items,
    history_deduped_items,
    public_eligible_items,
    published_items,
):
    """Append source contribution metrics for maintenance decisions."""
    try:
        rows = source_performance_snapshot(
            all_items,
            relevant_items,
            history_deduped_items,
            public_eligible_items,
            published_items,
        )
        if not rows:
            return
        lines = SOURCE_HEALTH_LOG.read_text(encoding='utf-8').splitlines() if SOURCE_HEALTH_LOG.exists() else []
        lines.append('')
        lines.append('来源绩效（按来源/文献身份去重；用于维护决策，不改变本轮筛选）：')
        lines.extend(format_source_performance_rows(rows))
        atomic_write_text(SOURCE_HEALTH_LOG, chr(10).join(lines) + chr(10))
    except Exception:
        pass

def fetch_feed(url, source_name, warning_kind='RSS'):
    results = []
    try:
        resp = request_url(url, timeout=12, retries=1)
        resp.raise_for_status()
        d = feedparser.parse(resp.text)
        for e in d.entries[:100]:
            link = e.get('link', '')
            link = link.replace('https://24.kg./', 'https://24.kg/')
            title = clean_text(e.get('title', ''))
            summary = clean_text(e.get('summary', e.get('description', '')))
            published = e.get('published', e.get('updated', ''))
            if not title or not link:
                continue
            item_source = source_name
            publisher_home = ''
            publisher_text = ''
            publisher = ''
            neighbor_region = ''
            if warning_kind in {'DEEP_DISCOVERY', 'SINO_WATCH'}:
                source_meta = e.get('source') or {}
                publisher = clean_text(source_meta.get('title', ''))
                publisher_home = clean_text(source_meta.get('href', ''))
                publisher_text = publisher.lower()
                item_text = (publisher + ' ' + title + ' ' + summary).lower()
                if warning_kind == 'DEEP_DISCOVERY':
                    if any(term in item_text for term in DEEP_DISCOVERY_EXCLUDED_LOWER):
                        continue
                    if not DEEP_DISCOVERY_TRUSTED_MATCHER(publisher_text):
                        continue
                else:
                    if not publisher or any(term in publisher_text for term in SINO_WATCH_EXCLUDED_PUBLISHER_LOWER):
                        continue
                if publisher:
                    item_source = source_name + '｜' + publisher
                neighbor_region = neighboring_perspective_region(publisher_text)
            metadata = {'content_type': '', 'word_count': 0}
            if source_name in LOCAL_POLICY_INSTITUTE_SOURCES:
                metadata = fetch_article_metadata(link)
                if metadata.get('published'):
                    published = metadata['published'].isoformat()
                if metadata.get('summary') and len(metadata['summary']) > len(summary):
                    summary = metadata['summary']
            results.append({
                'source': item_source, 'title': title, 'link': link,
                'summary': summary[:500], 'published': published,
                'content_type': metadata.get('content_type', ''),
                'word_count': metadata.get('word_count', 0),
                'source_type': (
                    'institution_publication'
                    if warning_kind in {'DEEP_DISCOVERY', 'SINO_WATCH'} and neighbor_region
                    else (
                        'top_tier_media_discovery'
                        if warning_kind in {'DEEP_DISCOVERY', 'SINO_WATCH'}
                        and any(name in publisher_text for name in TOP_TIER_MEDIA_PUBLISHERS)
                        else ('sino_watch_discovery' if warning_kind == 'SINO_WATCH' else ('discovery' if warning_kind == 'DEEP_DISCOVERY' else 'feed'))
                    )
                ),
                'source_tier': (
                    neighbor_institution_tier(publisher_text)
                    if warning_kind in {'DEEP_DISCOVERY', 'SINO_WATCH'} and neighbor_region
                    else (
                        1 if warning_kind == 'DEEP_DISCOVERY'
                        and any(name in publisher_text for name in TOP_TIER_MEDIA_PUBLISHERS)
                        else (
                            1 if warning_kind == 'SINO_WATCH'
                            and any(name in publisher_text for name in TOP_TIER_MEDIA_PUBLISHERS)
                            else (
                                2 if warning_kind == 'SINO_WATCH'
                                and SINO_WATCH_TRUSTED_MATCHER(publisher_text)
                                else (2 if warning_kind == 'DEEP_DISCOVERY' else 3)
                            )
                        )
                    )
                ),
                'publisher': publisher,
                'publisher_home': publisher_home,
                'institution': publisher if neighbor_region else '',
                'institution_publication_kind': 'research_analysis' if neighbor_region else '',
                'perspective_region': neighbor_region,
                'id': e.get('id', link + title),
            })
            if warning_kind == 'SINO_WATCH_LOCAL' or source_name in SINO_WATCH_LOCAL_SEARCH_META:
                annotate_sino_watch_local_item(results[-1])
    except Exception as exc:
        record_source_warning(warning_kind, source_name, url, exc)
    return results

def fetch_article_metadata(link, response_fetcher=None):
    metadata = {
        'title': '', 'summary': '', 'body_summary': '', 'published': None,
        'content_type': '', 'word_count': 0, 'access_status': 'unknown',
        'central_asia_fulltext_mentions': 0,
        'summary_mismatch': False,
    }
    try:
        fetcher = response_fetcher or request_url
        resp = fetcher(link, timeout=10, retries=0)
        resp.raise_for_status()
        content_type_header = (resp.headers.get('content-type', '') or '').lower()
        if 'application/pdf' in content_type_header or resp.content[:4] == b'%PDF':
            pdf_text = clean_text(extract_pdf_text(resp.content))
            if pdf_text:
                summary_text = excerpt(pdf_text, 500)
                if looks_like_journal_front_matter(pdf_text):
                    # The opening is an editorial masthead; use the abstract
                    # that follows it, or nothing, and let callers fall back.
                    summary_text = abstract_after_front_matter(pdf_text, 500)
                    metadata['pdf_front_matter'] = True
                metadata['summary'] = summary_text
                metadata['body_summary'] = summary_text
                metadata['content_type'] = 'PDF report'
                metadata['word_count'] = len(re.findall(r'\b[\w-]+\b', pdf_text, re.UNICODE))
                metadata['access_status'] = 'open'
            return metadata
        soup = BeautifulSoup(resp.text, 'lxml')
        page_surface = clean_text(soup.get_text(' ', strip=True)).lower()
        paywall_terms = [
            'subscribe to read', 'subscribe to continue', 'sign in to continue',
            'log in to continue', 'members only', 'full access', 'premium content',
            'continue reading', '订阅后阅读', '登录后阅读', '付费阅读',
        ]
        metadata['access_status'] = 'paywalled' if any(term in page_surface for term in paywall_terms) else 'open'
        date_value = None
        for selector in [
            'meta[property="article:published_time"]', 'meta[name="date"]',
            'meta[name="pubdate"]', 'meta[name="citation_publication_date"]',
            'meta[itemprop="datePublished"]', 'time[datetime]'
        ]:
            el = soup.select_one(selector)
            if not el:
                continue
            raw_date = el.get('content') or el.get('datetime') or el.get_text(' ', strip=True)
            date_value = parse_date_text(raw_date)
            if date_value:
                break
        if not date_value:
            for script in soup.select('script[type="application/ld+json"]'):
                try:
                    payload = json.loads(script.get_text(strip=True))
                    payloads = payload if isinstance(payload, list) else [payload]
                    for record in payloads:
                        if not isinstance(record, dict):
                            continue
                        raw_date = record.get('datePublished') or record.get('dateCreated') or record.get('dateModified')
                        date_value = parse_date_text(raw_date or '')
                        if date_value:
                            break
                    if date_value:
                        break
                except Exception:
                    continue
        page_title = ''
        if soup.title and soup.title.get_text():
            page_title = clean_text(soup.title.get_text(' ', strip=True))
        og_title_el = soup.select_one('meta[property="og:title"]')
        if og_title_el and og_title_el.get('content'):
            page_title = clean_text(og_title_el.get('content')) or page_title
        metadata['title'] = page_title[:240]
        meta_summary = ''
        for selector in ['meta[name="description"]', 'meta[property="og:description"]']:
            el = soup.select_one(selector)
            if el and el.get('content'):
                meta_summary = clean_text(el.get('content'))
                break
        content_type_parts = []
        for selector in [
            'meta[property="article:section"]', 'meta[name="parsely-section"]',
            'meta[name="type"]', 'meta[property="og:type"]',
            'meta[name="citation_keywords"]', '.content-type',
            '.publication-type', '.article-type', '.field--name-field-content-type',
        ]:
            el = soup.select_one(selector)
            if not el:
                continue
            value = el.get('content') or el.get_text(' ', strip=True)
            value = clean_text(value)
            if value and value.lower() not in [part.lower() for part in content_type_parts]:
                content_type_parts.append(value)
        for caption in soup.select('figcaption, .wp-caption-text, .photo-caption, .image-caption'):
            caption.decompose()
        paragraphs = [
            clean_text(p.get_text(' ', strip=True))
            for p in soup.select('article p, main p, .entry-content p, .post-content p, p')[:80]
        ]
        paragraph_boilerplate = [
            'share this via', 'more sharing options', 'sign up for updates',
            'subscribe to our newsletter', 'follow us on',
        ]
        paragraphs = [
            p for p in paragraphs
            if len(p) >= 60
            and not any(term in p.lower() for term in paragraph_boilerplate)
            and not (
                len(p) < 220
                and any(term in p.lower() for term in [
                    ' pictured ', ' photo of ', ' holding her ', ' holding his ',
                    ' seen in ', ' speaks during ', ' appears ', 'appears onscreen',
                    ' stands ', ' sits ', ' walks ', 'people walk', ' walk past ',
                    '©',
                ])
            )
        ]
        if meta_summary:
            meta_key = normalize_title_key(meta_summary)
            for paragraph_index, paragraph in enumerate(paragraphs):
                if normalize_title_key(paragraph) == meta_key:
                    paragraphs = paragraphs[paragraph_index:]
                    break
        body_summary = normalize_summary_display_text(' '.join(paragraphs[:2]))
        body_text = ' '.join(paragraphs)
        extracted_text = clean_text(extract_main_text(str(soup), link))
        if len(extracted_text) >= max(600, len(body_text) + 120):
            body_text = extracted_text
            extracted_summary = excerpt(normalize_summary_display_text(extracted_text), 500)
            structured_fields = re.findall(r'"[A-Za-z][^"\r\n]{0,40}"\s*:', extracted_summary)
            if len(structured_fields) < 3:
                body_summary = extracted_summary
        body_summary = clean_text(body_summary)
        if summary_context_mismatch(page_title, body_summary):
            body_summary = ''
            metadata['body_summary_mismatch'] = True
        metadata['body_summary'] = body_summary[:500]
        summary = normalize_summary_display_text(meta_summary)
        # Prefer body excerpt when meta description is missing, too short, or off-topic site boilerplate.
        if body_summary:
            meta_has_ca_anchor = text_has_strong_ca_anchor(summary.lower())
            caption_like_summary = (
                len(summary) < 220
                and any(term in summary.lower() for term in [
                    ' pictured ', ' photo of ', ' holding her ', ' holding his ',
                    ' seen in ', ' speaks during ', ' appears ', 'appears onscreen',
                    ' stands ', ' sits ', ' walks ', 'people walk', ' walk past ',
                    '©',
                ])
            )
            if not summary or (len(summary) < 80 and not meta_has_ca_anchor) or caption_like_summary:
                summary = body_summary
            else:
                title_tokens = set(re.findall(r'[a-zA-Z\u4e00-\u9fff]{4,}', (page_title or '').lower()))
                summary_tokens = set(re.findall(r'[a-zA-Z\u4e00-\u9fff]{4,}', summary.lower()))
                overlap = len(title_tokens & summary_tokens)
                generic_meta_terms = [
                    'official website', 'latest news', 'read more', 'learn more',
                    'homepage', 'welcome to', 'subscribe', 'sign up',
                ]
                if (
                    any(term in summary.lower() for term in generic_meta_terms)
                    or (
                        len(summary) < 120
                        and title_tokens
                        and overlap == 0
                        and len(body_summary) >= len(summary) + 120
                        and not meta_has_ca_anchor
                    )
                ):
                    summary = body_summary
        summary = clean_text(summary)
        summary_mismatch = summary_context_mismatch(page_title, summary)
        if summary_mismatch:
            # Some institutional pages expose a stale or unrelated global
            # meta-description. Never promote that text into the research
            # record; a valid body excerpt may still be used below.
            if body_summary and not summary_context_mismatch(page_title, body_summary):
                summary = body_summary
                summary_mismatch = False
            else:
                summary = ''
        # The flag describes the final usable evidence, not an intermediate
        # meta-description that was correctly discarded in favour of body text.
        metadata['summary_mismatch'] = bool(summary_mismatch and not summary)
        metadata['summary'] = summary[:500]
        if not date_value:
            date_patterns = [
                r'\b(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{1,2},\s+\d{4}\b',
                r'\b\d{1,2}\s+(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{4}\b',
            ]
            for pattern in date_patterns:
                match = re.search(pattern, page_surface, flags=re.I)
                if match:
                    date_value = parse_date_text(match.group(0))
                    if date_value:
                        break
        metadata['published'] = date_value
        metadata['content_type'] = ' | '.join(content_type_parts)[:240]
        metadata['word_count'] = len(re.findall(r'\b[\w-]+\b', body_text, re.UNICODE))
        lowered_body = body_text.lower()
        metadata['central_asia_fulltext_mentions'] = sum(
            lowered_body.count(term)
            for term in STRONG_CA_ANCHOR_LOWER
            if len(term) >= 5
        )
        if metadata['access_status'] == 'paywalled' and metadata['word_count'] >= 500:
            metadata['access_status'] = 'open'
    except Exception:
        pass
    return metadata

SOURCE_WEB_SELECTORS = {
    'CSIS Search Central Asia': ['a[href*="/analysis/"]'],
    'Ifri Central Asia': ['a[href*="/papers/"]'],
    'Central Asia Program (Wilson Center)': [
        'a[href*="/publication/"]', 'a[href*="/article/"]',
    ],
    'Eurasian Research Institute': ['a[href*="/publications/"]'],
}

SOURCE_WEB_REQUIRED_PATHS = {
    'CSIS Search Central Asia': ['/analysis/'],
    'Ifri Central Asia': ['/papers/'],
    'Central Asia Program (Wilson Center)': ['/publication/', '/article/'],
    'Eurasian Research Institute': ['/publications/'],
}

DEFAULT_WEB_SELECTORS = [
    'article a', '.post a', '.entry a', '.views-row a', '.card a',
    '.teaser a', '.news a', 'h1 a', 'h2 a', 'h3 a',
    'a[href*="/news/"]', 'a[href*="/articles/"]', 'a[href*="/analysis/"]',
]

def fetch_web(source_name, url, warning_kind='WEB'):
    results = []
    try:
        resp = request_url(url, timeout=12, retries=1)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, 'lxml')
        selectors = SOURCE_WEB_SELECTORS.get(source_name, DEFAULT_WEB_SELECTORS)
        seen_links = set()
        for sel in selectors:
            for el in soup.select(sel)[:12]:
                href = el.get('href', '')
                txt = clean_web_title(el.get_text(' ', strip=True))
                if not href or not txt or len(txt) < 8:
                    continue
                if is_generic_title(txt):
                    continue
                if not href.startswith('http'):
                    href = urljoin(url, href)
                required_paths = SOURCE_WEB_REQUIRED_PATHS.get(source_name, [])
                if required_paths and not any(path in href.lower() for path in required_paths):
                    continue
                if is_generic_url(href):
                    continue
                normalized = href.split('#')[0]
                if normalized in seen_links:
                    continue
                seen_links.add(normalized)
                parent_text = clean_text(el.parent.get_text(' ', strip=True) if el.parent else '')
                item_date = infer_date_from_context(txt, href, parent_text[:400])
                summary = ''
                if parent_text and parent_text != txt:
                    summary = parent_text.replace(txt, ' ', 1)
                    summary = clean_text(summary)[:500]
                metadata = {'content_type': '', 'word_count': 0, 'access_status': 'unknown'}
                title_lowered = txt.lower()
                needs_prestige_metadata = (
                    source_name in PRESTIGE_LONGFORM_SOURCES
                    and not any(term in title_lowered for term in STRICT_DEEP_FORMAT_LOWER)
                )
                needs_official_metadata = (
                    source_name in OFFICIAL_POLICY_SOURCES
                    and any(term in title_lowered for term in SUBSTANTIVE_POLICY_DOCUMENT_LOWER)
                )
                metadata_source = (
                    source_name in (DEEP_ANALYSIS_SOURCES | set(PDF_REPORT_SOURCES) | set(MEETING_MINUTES_SOURCES))
                    or source_name in DURABLE_PRESTIGE_DISCOVERY_SOURCES
                    or needs_official_metadata
                    or warning_kind == 'SINO_WATCH_LOCAL'
                )
                if metadata_source and (
                    not item_date or len(summary) < 120 or needs_prestige_metadata
                ):
                    metadata = fetch_article_metadata(href)
                    metadata_title = clean_web_title(metadata.get('title', ''))
                    if metadata_title and not is_generic_title(metadata_title):
                        txt = metadata_title
                    if metadata.get('published'):
                        item_date = metadata['published']
                    if metadata.get('summary') and len(metadata['summary']) > len(summary):
                        summary = metadata['summary']
                results.append({
                    'source': source_name, 'title': txt[:150], 'link': href,
                    'summary': summary, 'published': item_date.isoformat() if item_date else '',
                    'content_type': metadata.get('content_type', ''),
                    'word_count': metadata.get('word_count', 0),
                    'access_status': metadata.get('access_status', 'unknown'),
                    'source_type': (
                        'institution_publication'
                        if source_name in DURABLE_PRESTIGE_DISCOVERY_SOURCES
                        else 'web_discovery'
                    ),
                    'institution': source_name.replace(' Search Central Asia', '').replace(' Central Asia', ''),
                    'institution_publication_kind': 'research_analysis',
                    'source_tier': 1 if source_name in TIER_ONE_PRESTIGE_DISCOVERY_SOURCES else 2,
                    'id': source_name + ':' + href,
                })
                if warning_kind == 'SINO_WATCH_LOCAL':
                    annotate_sino_watch_local_item(results[-1])
                if len(results) >= 8:
                    break
            if len(results) >= 8:
                break
    except Exception as exc:
        record_source_warning(warning_kind, source_name, url, exc)
    return results

def fetch_telegram(source_name, url, warning_kind='TELEGRAM'):
    results = []
    try:
        resp = request_url(url, timeout=15, retries=1)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, 'lxml')
        messages = soup.select('.tgme_widget_message_wrap, .tgme_widget_message')
        seen_links = set()
        for msg in messages[-18:]:
            text_el = msg.select_one('.tgme_widget_message_text')
            text = clean_text(text_el.get_text(' ', strip=True) if text_el else '')
            if not text or len(text) < 20:
                continue
            date_el = msg.select_one('a.tgme_widget_message_date')
            link = date_el.get('href', '') if date_el else ''
            time_el = msg.select_one('time')
            published = ''
            if time_el:
                published = time_el.get('datetime') or time_el.get('title') or ''
            if not link:
                link = url
            normalized = normalize_history_link(link)
            if normalized in seen_links:
                continue
            seen_links.add(normalized)
            title = text.split('。')[0].split('.')[0].split('\n')[0]
            title = trim_text(title, 140)
            if is_generic_title(title):
                title = trim_text(text, 140)
            results.append({
                'source': source_name,
                'title': title,
                'link': link,
                'summary': text[:500],
                'published': published,
                'id': source_name + ':' + link + ':' + title,
            })
            if len(results) >= 10:
                break
    except Exception as exc:
        record_source_warning(warning_kind, source_name, url, exc)
    return results

REPORT_LINK_TERMS = [
    'report', 'publication', 'outlook', 'brief', 'working paper',
    'policy', 'analysis', 'study', 'pdf', 'download',
    '报告', '出版物', '展望', '简报', '研究', '白皮书',
    'rapor', 'raporu', 'yayın', 'araştırma', 'araştırması', 'analiz', 'analizi', 'inceleme',
    'گزارش', 'پژوهش', 'تحلیل', 'بررسی',
]
REPORT_LINK_LOWER = [term.lower() for term in REPORT_LINK_TERMS]

REPORT_CLASSIFICATION_TERMS = [
    'report', 'special report', 'policy brief', 'working paper',
    'white paper', 'discussion paper', 'research note', 'research brief',
    'briefing paper', 'study', 'publication', 'monograph',
    '报告', '专项报告', '政策简报', '工作论文', '白皮书', '讨论稿', '研究简报', '研究报告',
    'rapor', 'raporu', 'politika notu', 'araştırma', 'araştırması', 'inceleme', 'yayın',
    'گزارش', 'یادداشت سیاستی', 'پژوهش', 'بررسی',
]
REPORT_CLASSIFICATION_LOWER = [term.lower() for term in REPORT_CLASSIFICATION_TERMS]

STRICT_DEEP_FORMAT_TERMS = [
    'analysis', 'news analysis', 'expert views', 'expert view', 'commentary',
    'in-depth', 'deep dive', 'long read', 'longread',
    'investigation', 'investigative', 'policy brief', 'working paper',
    'research report', 'special report', 'white paper', 'discussion paper',
    'research note', 'briefing paper', 'study', 'assessment', 'outlook',
    '分析', '评论', '深度', '调查报道', '政策简报', '工作论文',
    '研究报告', '专题报告', '白皮书', '讨论报告', '评估报告',
    'анализ', 'исследование', 'доклад', 'аналитический обзор',
    'analiz', 'analizi', 'araştırma', 'araştırması', 'rapor', 'raporu', 'değerlendirme', 'politika notu', 'inceleme',
    'تحلیل', 'پژوهش', 'گزارش', 'ارزیابی', 'یادداشت سیاستی', 'بررسی',
]
STRICT_DEEP_FORMAT_LOWER = [term.lower() for term in STRICT_DEEP_FORMAT_TERMS]

THIN_ANALYTICAL_NEWS_TITLE_TERMS = [
    'makes progress', 'holds dialogue', 'held dialogue', 'calls for',
    'signed an agreement', 'signs deal', 'signs agreement', 'signs protocol',
    'officials hold', 'hold talks', 'holds talks', 'discusses closer',
    'tour marks', 'marks the', 'marks an emerging', 'marks a new',
    'will launch', 'to launch satellite', 'launches satellite',
    'enterprise advances', 'joint venture', 'ambassador urges',
    'ambassador calls', 'urges us-', 'urges u.s.',
    'round of talks', 'bilateral meeting', 'press release',
    '取得进展', '举行对话', '签署协议', '签署谅解备忘录', '呼吁',
    '巡演', '巡回访问', '企业取得进展', '卫星星座',
]
THIN_ANALYTICAL_NEWS_TITLE_LOWER = [term.lower() for term in THIN_ANALYTICAL_NEWS_TITLE_TERMS]

# Media-style publishers discovered via Google News need explicit deep framing.
MEDIA_STYLE_DEEP_PUBLISHERS = [
    'the times of central asia', 'times of central asia', 'eurasianet',
    'the diplomat', 'bne', 'intellinews', 'the astana times',
    'cabar', 'novastan', 'radio free europe', 'rfe/rl',
    'reuters', 'financial times', 'the economist', 'new york times',
    'foreign affairs', 'foreign policy', 'nikkei asia', 'bloomberg',
    'the guardian', 'washington post', 'wall street journal', 'al jazeera',
    'anadolu', 'tehran times', 'irna', 'dawn', 'tolonews',
    'trend news agency', 'azernews',
]
MEDIA_STYLE_DEEP_PUBLISHERS_LOWER = [term.lower() for term in MEDIA_STYLE_DEEP_PUBLISHERS]

TOP_TIER_MEDIA_PUBLISHERS = {
    'reuters', 'financial times', 'the economist', 'new york times',
    'foreign affairs', 'foreign policy', 'nikkei asia', 'bloomberg',
    'the guardian', 'washington post', 'wall street journal', 'al jazeera',
}

def is_top_tier_media_item(item):
    if item.get('source_type') == 'institution_publication':
        return False
    source = clean_text(item.get('source', '')).lower()
    publisher = clean_text(item.get('publisher', '')).lower()
    if is_deep_discovery_source(item.get('source', '')):
        publisher = deep_discovery_publisher(item.get('source', ''))
    surface = source + ' ' + publisher
    return any(name in surface for name in TOP_TIER_MEDIA_PUBLISHERS)

SUBSTANTIVE_POLICY_DOCUMENT_TERMS = [
    'strategy', 'concept', 'law', 'code', 'regulation', 'decree',
    'national report', 'annual report', 'statistical bulletin', 'dataset',
    'survey results', 'development plan', 'action plan', 'communiqué',
    'communique', 'joint statement', 'official data',
    '战略', '规划', '法典', '法律', '条例', '法令', '国家报告',
    '年度报告', '统计公报', '数据集', '调查结果', '行动计划', '联合声明',
    'стратегия', 'концепция', 'закон', 'кодекс', 'доклад',
]
SUBSTANTIVE_POLICY_DOCUMENT_LOWER = [term.lower() for term in SUBSTANTIVE_POLICY_DOCUMENT_TERMS]

OFFICIAL_ACTIVITY_TITLE_TERMS = [
    'meeting', 'met with', 'receives', 'received', 'visit', 'visited',
    'consultations', 'participated', 'participates', 'held talks',
    'forum', 'conference', 'delegation', 'congratulated',
    '会见', '接见', '访问', '出访', '磋商', '参加', '出席', '举行会议',
    '代表团', '论坛', '会议', '祝贺',
]
OFFICIAL_ACTIVITY_TITLE_LOWER = [term.lower() for term in OFFICIAL_ACTIVITY_TITLE_TERMS]

SITEMAP_RESEARCH_URL_TERMS = [
    'central-asia', 'central_asia', 'kazakhstan', 'uzbekistan', 'kyrgyzstan',
    'tajikistan', 'turkmenistan', 'caspian', 'aral', 'fergana', 'eurasia',
    'middle-corridor', 'middle_corridor', 'trans-caspian', 'transcaspian',
    'c5-1', 'c5+1', 'silk-road', 'silk_road',
]


def sitemap_research_url_signal(url):
    surface = urllib.parse.unquote(clean_text(url)).lower()
    return any(term in surface for term in SITEMAP_RESEARCH_URL_TERMS)


def sitemap_child_priority(url):
    surface = clean_text(url).lower()
    research_maps = [
        'research', 'publication', 'report', 'analysis', 'article',
        'post-type-post', 'insight', 'commentary', 'paper', 'policy',
    ]
    non_research_maps = [
        'event', 'in-the-media', 'in_the_media', 'person', 'author', 'topic',
        'tag', 'post_status', 'page-sitemap', 'post-type-page',
    ]
    parsed = urllib.parse.urlsplit(surface)
    filename = parsed.path.rsplit('/', 1)[-1]
    sequence_match = re.search(r'(\d+)(?=\.xml$)', filename)
    if not sequence_match:
        sequence_values = urllib.parse.parse_qs(parsed.query).get('page', [])
        sequence_match = re.match(r'\d+$', sequence_values[0]) if sequence_values else None
    sequence = int(sequence_match.group(0)) if sequence_match else -1
    if any(term in surface for term in non_research_maps):
        map_rank = 2
    elif any(term in surface for term in research_maps):
        map_rank = 0
    else:
        map_rank = 1
    return (
        map_rank,
        0 if sequence < 0 else 1,
        -sequence,
        surface,
    )


def sitemap_visit_key(url):
    """Preserve sitemap pagination queries such as sitemap.xml?page=9."""
    parsed = urllib.parse.urlsplit(clean_text(url))
    return urllib.parse.urlunsplit((
        parsed.scheme.lower(),
        parsed.netloc.lower(),
        parsed.path,
        parsed.query,
        '',
    ))


def discover_sitemap_research_urls(sitemap_urls, allowed_paths=None, max_documents=18, max_candidates=60):
    """Recursively turn institutional sitemap indexes into article candidates."""
    allowed_paths = list(allowed_paths or [])
    queue = [url for url in sitemap_urls or [] if url]
    visited = set()
    candidates = {}
    while queue and len(visited) < max_documents:
        sitemap_url = queue.pop(0)
        normalized = sitemap_visit_key(sitemap_url)
        if not normalized or normalized in visited:
            continue
        visited.add(normalized)
        try:
            response = request_url(sitemap_url, timeout=18, retries=1)
            response.raise_for_status()
            soup = BeautifulSoup(response.text, features='xml')
        except Exception:
            continue
        child_sitemaps = []
        for node in soup.find_all(['sitemap', 'url']):
            loc_node = node.find('loc')
            if not loc_node:
                continue
            loc = clean_text(loc_node.get_text(' ', strip=True))
            if not loc.startswith('http'):
                continue
            lastmod_node = node.find('lastmod')
            lastmod = clean_text(lastmod_node.get_text(' ', strip=True)) if lastmod_node else ''
            parsed = urllib.parse.urlparse(loc)
            looks_like_sitemap = (
                parsed.path.lower().endswith('.xml')
                or 'sitemap' in parsed.path.lower()
            )
            if looks_like_sitemap:
                if sitemap_visit_key(loc) not in visited and loc not in queue:
                    child_sitemaps.append(loc)
                continue
            path = parsed.path.lower()
            if allowed_paths and not any(term in path for term in allowed_paths):
                continue
            if not sitemap_research_url_signal(loc):
                continue
            candidates[normalize_history_link(loc)] = (loc, lastmod)
        if child_sitemaps:
            child_sitemaps.sort(key=sitemap_child_priority)
            queue = child_sitemaps + queue
    ranked = sorted(
        candidates.values(),
        key=lambda record: (parse_date_text(record[1]) or datetime.date.min, record[0]),
        reverse=True,
    )
    return ranked[:max_candidates]


def fetch_osce_policy_briefs(source_name, url, history_keys=None):
    """Adapt paragraph cards; normal enrichment and public gates still apply."""
    response = request_url(url, timeout=18, retries=1)
    response.raise_for_status()
    registry = institution_source_metadata(source_name)
    results = []
    seen = set(history_keys or [])
    for card in policy_brief_cards(response.content, url):
        abstract = clean_text(card['abstract'])
        month = card.get('publication_month')
        item = {
            'source': source_name,
            'title': card['title'],
            'link': card['link'],
            'summary': abstract[:500],
            'research_abstract': abstract[:12000],
            'published': f"{card['publication_year']}-{month:02d}" if month else '',
            'publication_year': card['publication_year'],
            'date_precision': 'month' if month else 'year',
            'publication_authors': card['publication_authors'],
            'content_type': 'policy brief',
            'source_type': 'institution_publication',
            'institution': registry['institution'],
            'institution_publication_kind': registry['kind'],
            'source_tier': registry['tier'],
            'access_status': 'unknown',
            'id': source_name + ':' + card['link'],
        }
        if len(abstract) < 120 or not has_strong_central_asia_anchor(item):
            continue
        keys = item_history_keys(item)
        if keys & seen:
            continue
        refresh_item_evidence(item)
        if not is_recent_item(item):
            continue
        seen.update(keys)
        results.append(item)
        if len(results) >= 10:
            break
    return results


def fetch_pdf_reports(source_name, url, warning_kind='PDF_REPORT', history_keys=None):
    # Known bot-challenged archives are covered by targeted discovery queries.
    # Do not hit them again from the report worker: repeated 403/404 noise hides
    # the health of the direct publication adapters that remain usable.
    if REPORT_SOURCE_ACCESS_MODE.get(source_name) == 'discovery-only':
        return []
    results = []
    history_keys = set(history_keys or [])
    try:
        seen_links = set()
        adapter = INSTITUTION_ADAPTER_CONFIG.get(source_name, {})
        if adapter.get('card_parser') == 'osce_policy_briefs':
            return fetch_osce_policy_briefs(source_name, url, history_keys=history_keys)
        adapter_selectors = adapter.get('selectors') or ['a[href]']
        adapter_paths = adapter.get('allowed_paths') or []
        adapter_excludes = [term.lower() for term in adapter.get('exclude_terms', [])]
        page_urls = [url] + [u for u in adapter.get('alternate_urls', []) if u and u != url]
        # Publication sitemaps often remain available when the visual archive
        # is JS-rendered or protected by a bot challenge. Treat them as a
        # discovery index, then verify each candidate through its landing page.
        sitemap_candidates = discover_sitemap_research_urls(
            adapter.get('sitemap_urls', []),
            allowed_paths=adapter_paths,
            max_documents=int(adapter.get('sitemap_max_documents', 18) or 18),
            max_candidates=int(adapter.get('sitemap_max_candidates', 60) or 60),
        )
        registry = institution_source_metadata(source_name)
        archive_mode = source_name in INSTITUTION_SOURCE_REGISTRY or adapter.get('durable_archive')
        for candidate_url, sitemap_lastmod in sitemap_candidates:
            if len(results) >= 10:
                break
            metadata = fetch_article_metadata(candidate_url)
            title = clean_web_title(metadata.get('title', ''))
            summary = best_metadata_summary(metadata, prefer_body=True)
            body_summary = clean_rss_summary_html(metadata.get('body_summary', ''))
            if not title or len(title) < 10 or is_generic_title(title):
                continue
            surface = (title + ' ' + summary + ' ' + body_summary + ' ' + candidate_url).lower()
            if adapter_excludes and any(term in surface for term in adapter_excludes):
                continue
            if not text_has_strong_ca_anchor(surface):
                continue
            title_link_surface = (title + ' ' + candidate_url).lower()
            title_link_anchor = text_has_strong_ca_anchor(title_link_surface)
            fulltext_mentions = int(metadata.get('central_asia_fulltext_mentions', 0) or 0)
            if not title_link_anchor and fulltext_mentions < 2:
                continue
            candidate_summary = summary
            summary_anchor_surface = (title + ' ' + summary + ' ' + candidate_url).lower()
            if body_summary and summary and body_summary.lower().startswith(summary.lower()) and len(body_summary) >= len(summary) + 120:
                candidate_summary = body_summary
            elif (
                body_summary
                and not text_has_strong_ca_anchor(summary_anchor_surface)
            ):
                # Put the body excerpt first so the Central Asia evidence is not
                # truncated behind a generic meta description.
                candidate_summary = clean_text(body_summary + ' ' + summary)
            metadata_date = metadata.get('published')
            sitemap_date = parse_date_text(sitemap_lastmod)
            url_year = publication_year_from_url(candidate_url)
            year_only = bool(not metadata_date and url_year)
            item_date = metadata_date or (datetime.date(url_year, 1, 1) if year_only else sitemap_date)
            if not item_date:
                continue
            age_days = (TODAY - item_date).days
            max_age = DURABLE_RESEARCH_MAX_AGE_DAYS if archive_mode else MAX_SLOW_PUBLICATION_AGE_DAYS
            if age_days < -1 or age_days > max_age:
                continue
            candidate_item = {
                'source': source_name,
                'title': title[:180],
                'link': candidate_url,
                'summary': candidate_summary[:500],
                'published': '' if year_only else item_date.isoformat(),
                'publication_year': url_year if year_only else item_date.year,
                'date_precision': 'year' if year_only else 'day',
                'content_type': metadata.get('content_type', ''),
                'word_count': metadata.get('word_count', 0),
                'central_asia_fulltext_mentions': fulltext_mentions,
                'access_status': metadata.get('access_status', 'unknown'),
                'source_type': 'institution_publication',
                'institution': registry['institution'],
                'institution_publication_kind': registry['kind'],
                'source_tier': registry['tier'],
                'id': source_name + ':' + candidate_url,
            }
            if history_keys and item_history_keys(candidate_item) & history_keys:
                continue
            refresh_item_evidence(candidate_item)
            if not is_research_grade_public_item(candidate_item):
                continue
            normalized_candidate = normalize_history_link(candidate_url)
            if normalized_candidate in seen_links:
                continue
            seen_links.add(normalized_candidate)
            results.append(candidate_item)
        visited_pages = set()
        exclude_path_terms = [
            'event', 'events', 'agenda', 'calendar', 'webinar', 'newsletter',
            'subscribe', 'contact', 'about', 'donation', 'career', 'job',
            'search', 'login', 'account', 'support-us', 'tags',
            'nuclear-sharing', 'press-release',
        ]
        required_path_terms = {
            'Ifri Papers Central Asia': ['/papers/'],
        }.get(source_name, [])
        max_pages = 6 if archive_mode else 3
        while page_urls and len(visited_pages) < max_pages and len(results) < 10:
            page_url = page_urls.pop(0)
            normalized_page = normalize_history_link(page_url)
            if normalized_page in visited_pages:
                continue
            visited_pages.add(normalized_page)
            resp = request_url(page_url, timeout=18, retries=1)
            resp.raise_for_status()
            page_content_type = (resp.headers.get('content-type', '') or '').lower()
            page_parser = 'xml' if 'xml' in page_content_type or resp.text.lstrip().startswith('<?xml') else 'lxml'
            soup = BeautifulSoup(resp.text, features=page_parser)

            # Follow only a small number of same-site pagination links so a
            # publication archive cannot turn one source into an unbounded crawl.
            for next_el in soup.select('a[rel~="next"], a.next, .pagination a[href], a[href*="page="]'):
                next_href = next_el.get('href', '')
                if not next_href:
                    continue
                next_url = urljoin(page_url, next_href)
                if urllib.parse.urlparse(next_url).netloc != urllib.parse.urlparse(url).netloc:
                    continue
                if normalize_history_link(next_url) not in visited_pages and next_url not in page_urls:
                    page_urls.append(next_url)
                if len(page_urls) + len(visited_pages) >= max_pages:
                    break

            link_elements = []
            for selector in adapter_selectors:
                link_elements.extend(soup.select(selector)[:80])
            seen_elements = set()
            for el in link_elements[:400]:
                if id(el) in seen_elements:
                    continue
                seen_elements.add(id(el))
                href = el.get('href', '')
                title = clean_web_title(el.get_text(' ', strip=True))
                title = re.sub(r'^(?:read more about|learn more about)\s+', '', title, flags=re.I).strip()
                if not href:
                    continue
                link = urljoin(page_url, href)
                path = urllib.parse.urlparse(link).path.lower()
                if adapter_paths and not any(term in path for term in adapter_paths):
                    continue
                if any(term in path for term in exclude_path_terms):
                    continue
                if required_path_terms and not any(term in path for term in required_path_terms):
                    continue
                parent_text = clean_text(el.parent.get_text(' ', strip=True) if el.parent else '')
                card = el.find_parent(['article', 'li'])
                card_text = clean_text(card.get_text(' ', strip=True)) if card else ''
                # Institution pages often have large navigation blocks in the
                # parent node. Prefer the article card to avoid false CA hits.
                context_parts = [card_text] if source_name in INSTITUTION_SOURCE_REGISTRY else [parent_text, card_text]
                context_text = trim_text(' '.join(part for part in context_parts if part), 700)
                lowered = (title + ' ' + link + ' ' + context_text).lower()
                if adapter_excludes and any(term in lowered for term in adapter_excludes):
                    continue
                is_pdf = '.pdf' in link.lower()
                looks_report = is_pdf or any(term in lowered for term in REPORT_LINK_LOWER)
                if (
                    source_name in INSTITUTION_SOURCE_REGISTRY
                    and len(title) >= 20
                    and not is_generic_title(title)
                    and any(allowed_path in path for allowed_path in [
                        '/article', '/articles/', '/analysis/', '/research/', '/publication',
                        '/policy-', '/policy_memo', '/policy-memos/', '/insights/', '/politika/',
                    ])
                ):
                    looks_report = True
                if not looks_report:
                    continue
                if not title or is_generic_title(title):
                    title = Path(urllib.parse.urlparse(link).path).name.replace('-', ' ').replace('_', ' ')
                    title = clean_web_title(title)
                if not title or len(title) < 10 or is_generic_title(title):
                    continue
                # Reject pure calendar/event titles with clock-like fragments.
                if re.search(r'\b\d{1,2}:\d{2}\b', title) or 'contested policy endures' in title.lower():
                    continue
                # Require Central Asia relevance in title/link/context, never via source-name alone.
                relevance = (title + ' ' + link + ' ' + context_text).lower()
                if source_name == 'Davis Center Central Asia Publications':
                    davis_title_surface = (title + ' ' + link).lower()
                    if not text_has_strong_ca_anchor(davis_title_surface):
                        continue
                    if any(term in davis_title_surface for term in [
                        'book review', 'book-review', 'review of', 'journal issue',
                        'spring 2026', 'fall 2026', 'winter 2026', 'summer 2026',
                        'newsletter', 'podcast', 'event', 'webinar', 'course',
                        'memoir', 'obituary',
                    ]):
                        continue
                if not text_has_strong_ca_anchor(relevance):
                    continue
                item_date = infer_date_from_context(title, link, context_text)
                metadata = {'title': '', 'summary': '', 'published': None, 'content_type': '', 'word_count': 0, 'access_status': 'unknown'}
                needs_title_cleanup = len(title) > 140 or any(term in title.lower() for term in [' michael ', ' wim ', ' author:', 'article '])
                if not is_pdf and (not item_date or needs_title_cleanup):
                    metadata = fetch_article_metadata(link)
                    if metadata.get('published'):
                        item_date = metadata['published']
                    metadata_title = clean_web_title(metadata.get('title', ''))
                    if metadata_title and not is_generic_title(metadata_title):
                        title = metadata_title
                if not item_date:
                    continue
                age_days = (TODAY - item_date).days
                # Future-dated calendar leftovers are not research reports.
                max_age = DURABLE_RESEARCH_MAX_AGE_DAYS if archive_mode else MAX_SLOW_PUBLICATION_AGE_DAYS
                if age_days < -1 or age_days > max_age:
                    continue
                normalized = normalize_history_link(link)
                if normalized in seen_links:
                    continue
                seen_links.add(normalized)
                # Do not put source names containing "Central Asia" into summary,
                # or has_strong_central_asia_anchor will false-positive later.
                snippet = best_metadata_summary(metadata, prefer_body=True)
                if not snippet and context_text:
                    snippet = trim_text(context_text, 280)
                if not snippet or len(snippet) < 40:
                    snippet = 'Institutional report/publication candidate with identifiable date.'
                registry = institution_source_metadata(source_name)
                candidate_item = {
                    'source': source_name,
                    'title': title[:180],
                    'link': link,
                    'summary': snippet,
                    'published': item_date.isoformat(),
                    'content_type': metadata.get('content_type', ''),
                    'word_count': metadata.get('word_count', 0),
                    'access_status': metadata.get('access_status', 'unknown'),
                    'source_type': 'institution_publication',
                    'institution': registry['institution'],
                    'institution_publication_kind': registry['kind'],
                    'source_tier': registry['tier'],
                    'access_status': metadata.get('access_status', 'unknown'),
                    'id': source_name + ':' + link,
                }
                # Archive pages commonly expose the same newest records every day.
                # Skip prior recommendations before applying the per-source cap so
                # pagination can continue into older, still-unread research.
                if history_keys and item_history_keys(candidate_item) & history_keys:
                    continue
                results.append(candidate_item)
                if len(results) >= 10:
                    break
    except Exception as exc:
        record_source_warning(warning_kind, source_name, url, exc)
    return results

def explicit_country_assessment_year(record, metadata):
    configured_year = record.get('edition_year')
    surface = ' '.join([
        clean_text(metadata.get('title', '')),
        clean_text(metadata.get('summary', ''))[:220],
        clean_text(record.get('url', '')),
    ])
    years = [
        int(value) for value in re.findall(r'(?<!\d)(20\d{2})(?!\d)', surface)
        if int(value) <= TODAY.year + 1
    ]
    if configured_year and int(configured_year) in years:
        return int(configured_year)
    if years:
        return max(years)
    return int(configured_year) if configured_year else None

def fetch_country_assessment(record, warning_kind='COUNTRY_ASSESSMENT'):
    """Fetch one first-party national assessment page with edition-aware metadata."""
    source_name = record['source']
    url = record['url']
    provider = COUNTRY_ASSESSMENT_PROVIDERS[source_name]
    try:
        fetcher = request_url_with_urllib_fallback if provider.get('urllib_fallback') else request_url
        metadata = fetch_article_metadata(url, response_fetcher=fetcher)
        title = clean_web_title(metadata.get('title', ''))
        title = re.sub(r'\s*\|\s*Freedom House\s*$', '', title, flags=re.I).strip()
        if not title:
            record_year = record.get('edition_year') or ''
            title = (
                (str(record_year) + ' ' if record_year else '')
                + record['name'] + ' Country Assessment'
            ).strip()
        summary = clean_text(metadata.get('summary', '')).replace('\ufffd', '').strip()
        body_summary = clean_text(metadata.get('body_summary', '')).replace('\ufffd', '').strip()
        if len(body_summary) >= 160:
            summary = body_summary
        if source_name == 'Human Rights Watch Central Asia Country Chapters':
            sentences = re.split(r'(?<=[.!?])\s+', summary)
            if (
                len(sentences) >= 2
                and len(sentences[0]) < 190
                and any(term in sentences[0].lower() for term in [
                    ' appears ', ' appears onscreen', ' holding ', ' pictured ',
                    ' stands ', ' sits ', ' speaks ', ' walks ', 'people walk',
                ])
            ):
                summary = ' '.join(sentences[1:])
        if len(summary) < 60:
            raise ValueError('country assessment page has no usable summary')
        publication_year = explicit_country_assessment_year(record, metadata)
        metadata_date = metadata.get('published')
        if not publication_year and metadata_date:
            publication_year = metadata_date.year
        if not publication_year:
            raise ValueError('country assessment edition year unavailable')

        # Stable report pages sometimes retain the launch date of an older site
        # record after the report edition itself has changed. Preserve the
        # verified edition year and never display an invented day/month.
        exact_date = (
            metadata_date
            if metadata_date
            and metadata_date.year == publication_year
            and metadata_date <= TODAY + datetime.timedelta(days=1)
            else None
        )
        published = exact_date.isoformat() if exact_date else ''
        edition_id = str(publication_year) + ':' + record['bti_code']
        return [{
            'source': source_name,
            'title': title[:180],
            'link': url,
            'summary': summary[:500],
            'published': published,
            'publication_year': publication_year,
            'date_precision': 'day' if exact_date else 'year',
            'edition_id': edition_id,
            'versioned_stable_url': record.get('versioned_stable_url') is True,
            'content_type': metadata.get('content_type', '') or 'country assessment',
            'word_count': int(metadata.get('word_count', 0) or 0),
            'access_status': metadata.get('access_status', 'open') or 'open',
            'source_type': 'institution_publication',
            'institution': provider['institution'],
            'institution_publication_kind': provider['kind'],
            'source_tier': provider['tier'],
            'country_assessment': True,
            'country_scope': record['country'],
            'id': source_name + ':' + edition_id + ':' + url,
        }]
    except Exception as exc:
        record_source_warning(warning_kind, source_name, url, exc)
        return []

def world_bank_abstract(document):
    abstract = document.get('abstracts', '')
    if isinstance(abstract, dict):
        abstract = abstract.get('cdata!', '') or abstract.get('abstract', '')
    return clean_text(abstract)

def fetch_world_bank_reports(warning_kind='PDF_REPORT'):
    source_name = 'World Bank Documents & Reports'
    results = []
    seen_links = set()
    try:
        from_date = TODAY - datetime.timedelta(days=MAX_SLOW_PUBLICATION_AGE_DAYS)
        for query in WORLD_BANK_REPORT_QUERIES:
            params = {
                'format': 'json',
                'qterm': query,
                'rows': 30,
                'os': 0,
                'strdate': str(from_date),
                'enddate': str(TODAY),
                'sort': 'docdt',
                'order': 'desc',
            }
            url = 'https://search.worldbank.org/api/v3/wds?' + urllib.parse.urlencode(params)
            resp = request_url(url, timeout=20, retries=1)
            resp.raise_for_status()
            documents = resp.json().get('documents', {})
            for document in documents.values():
                title = clean_text(document.get('display_title', ''))
                document_type = clean_text(document.get('docty', '')).lower()
                abstract = world_bank_abstract(document)
                published = clean_text(document.get('docdt', ''))
                item_date = parse_date_text(published)
                language = clean_text(document.get('lang', '')).lower()
                if not title or not item_date or language not in {'english', 'en'}:
                    continue
                if document_type not in WORLD_BANK_ALLOWED_DOCUMENT_TYPES:
                    continue
                title_lowered = title.lower()
                if any(term in title_lowered for term in WORLD_BANK_EXCLUDED_TITLE_TERMS):
                    continue
                if len(abstract) < 200:
                    continue
                relevance_text = (title + ' ' + abstract).lower()
                if not text_has_strong_ca_anchor(relevance_text):
                    continue
                guid = clean_text(document.get('guid', ''))
                link = clean_text(document.get('url', ''))
                if link.startswith('http://'):
                    link = 'https://' + link[len('http://'):]
                if not link and guid:
                    link = 'https://documents.worldbank.org/curated/en/' + guid
                if not link:
                    link = clean_text(document.get('pdfurl', ''))
                normalized = normalize_history_link(link)
                if not normalized or normalized in seen_links:
                    continue
                seen_links.add(normalized)
                results.append({
                    'source': source_name,
                    'title': title[:220],
                    'link': link,
                    'summary': ' '.join(re.split(r'(?<=[.!?])\\s+', abstract)[:2])[:380],
                    'published': item_date.isoformat(),
                    'report_type': document_type,
                    'id': source_name + ':' + (guid or normalized),
                })
        results.sort(key=lambda item: parse_item_published_date(item) or datetime.date.min, reverse=True)
        return results[:12]
    except Exception as exc:
        record_source_warning(warning_kind, source_name, 'World Bank Documents API', exc)
    return results
MEETING_LINK_TERMS = [
    'meeting', 'session', 'summit', 'forum', 'council',
    'consultation', 'roundtable', 'ministerial', 'statement',
    'communiqué', 'communique', 'press release', 'conference',
    '会议', '峰会', '论坛', '部长', '理事会', '磋商', '声明', '公报',
]
MEETING_LINK_LOWER = [term.lower() for term in MEETING_LINK_TERMS]

def fetch_meeting_minutes(source_name, url, warning_kind='MEETING'):
    results = []
    try:
        resp = request_url(url, timeout=18, retries=1)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, 'lxml')
        seen_links = set()
        for el in soup.select('article a, .news a, .views-row a, .item a, h2 a, h3 a, a[href]')[:220]:
            href = el.get('href', '')
            title = clean_web_title(el.get_text(' ', strip=True))
            if not href or not title or len(title) < 10:
                continue
            link = urljoin(url, href)
            lowered = (title + ' ' + link).lower()
            if not any(term in lowered for term in MEETING_LINK_LOWER):
                continue
            if is_generic_title(title) or is_generic_url(link):
                continue
            parent_text = clean_text(el.parent.get_text(' ', strip=True) if el.parent else '')
            item_date = infer_date_from_context(title, link, parent_text[:400])
            metadata = {'summary': '', 'published': None, 'content_type': '', 'word_count': 0}
            if not item_date:
                metadata = fetch_article_metadata(link)
                if metadata.get('published'):
                    item_date = metadata['published']
            if not item_date:
                continue
            age_days = (TODAY - item_date).days
            if age_days < -1 or age_days > MAX_ITEM_AGE_DAYS:
                continue
            normalized = normalize_history_link(link)
            if normalized in seen_links:
                continue
            seen_links.add(normalized)
            summary = metadata.get('summary') or trim_text(parent_text, 300)
            if not summary:
                summary = 'Meeting/minutes/statement item from ' + source_name
            results.append({
                'source': source_name,
                'title': title[:180],
                'link': link,
                'summary': summary,
                'published': item_date.isoformat(),
                'content_type': metadata.get('content_type', ''),
                'word_count': metadata.get('word_count', 0),
                'id': source_name + ':' + link,
            })
            if len(results) >= 10:
                break
    except Exception as exc:
        record_source_warning(warning_kind, source_name, url, exc)
    return results

def crossref_date(item):
    for key in ['published-print', 'published-online', 'published', 'issued']:
        parts = item.get(key, {}).get('date-parts', [])
        if parts and parts[0]:
            values = parts[0]
            year = values[0]
            month = values[1] if len(values) > 1 else 1
            day = values[2] if len(values) > 2 else 1
            return f'{year:04d}-{month:02d}-{day:02d}'
    return ''

def academic_author_names(authors, limit=4):
    names = []
    for author in authors or []:
        if isinstance(author, str):
            name = clean_text(author)
        else:
            given = clean_text(author.get('given', ''))
            family = clean_text(author.get('family', ''))
            name = clean_text(given + ' ' + family)
        if name and name not in names:
            names.append(name)
        if len(names) >= limit:
            break
    return names

def openalex_author_names(authorships, limit=4):
    names = []
    for authorship in authorships or []:
        name = clean_text((authorship.get('author') or {}).get('display_name', ''))
        if name and name not in names:
            names.append(name)
        if len(names) >= limit:
            break
    return names

def openalex_abstract(inverted_index):
    if not inverted_index:
        return ''
    positioned_words = []
    for word, positions in inverted_index.items():
        for position in positions or []:
            positioned_words.append((position, word))
    positioned_words.sort(key=lambda pair: pair[0])
    return clean_text(' '.join(word for _, word in positioned_words))

# Book reviews in T&F, Brill and CUP journals often reuse the reviewed book's
# title and are typed as ordinary articles. Signals below were calibrated on
# 2026-10-31 against whitelist-journal OpenAlex/Crossref records (344 book
# reviews, 803 articles): each one had zero false positives on gate-passing
# articles. Broader rules (": a review of", prices in abstracts, early title
# repeats) misfired on real research and are deliberately not used.
ACADEMIC_NON_RESEARCH_WORK_TYPES = {
    'book-review', 'editorial', 'erratum', 'letter', 'paratext', 'retraction',
}
BOOK_REVIEW_ISBN_RE = re.compile(r'\bISBN(?:-1[03])?\b', re.I)
BOOK_REVIEW_PAGES_RE = re.compile(r'\b\d{2,4}\s*pp\b\.?|\bpp\.\s*[ivxlc\d]', re.I)
BOOK_REVIEW_BINDING_RE = re.compile(
    r'\((?:hbk|pbk|hb|pb|hardback|paperback|hardcover|e-?book)\)'
    r'|\b(?:hardback|paperback|hardcover|open access e-?book)\b',
    re.I,
)
BOOK_REVIEW_PRICE_RE = re.compile(r'[£€]\s?\d+(?:[.,]\d{2})?|\bUS\$\s?\d+\.\d{2}\b|\$\d+\.\d{2}\b')
# Case-sensitive on purpose: "press, 2024" inside research prose is not an imprint.
# A year range ("Press, 1991-2020") is a period label, not a citation line.
BOOK_REVIEW_IMPRINT_RE = re.compile(
    r'\b(?:Press|Publishing|Publishers|Verlag|Routledge|Palgrave(?: Macmillan)?|Edward Elgar|Brill'
    r'|Springer(?: Nature)?(?: Switzerland)?|Bloomsbury(?: Academic)?|I\.\s?B\.\s?Tauris'
    r'|Lexington Books|Rowman (?:&|and) Littlefield|Zed Books|Hurst)\b[,.]?\s*(?:19|20)\d{2}\b'
    r'(?!\s*[-\u2013\u2014]\s*\d)'
)
BOOK_REVIEW_BYLINE_RE = re.compile(r',\s*(?:written|edited|translated|compiled)\s+by\s+\S', re.I)
_BOOK_REVIEW_ADJECTIVES = (
    r'(?:(?:new|edited|timely|important|excellent|welcome|rich|ambitious|essential|valuable'
    r'|insightful|comprehensive)[ ,]+){0,3}'
)
BOOK_REVIEW_OPENING_RE = re.compile(
    r'(?:^|[.!?]\s+)(?:this|the|the present)\s+' + _BOOK_REVIEW_ADJECTIVES
    + r'(?:book|volume|monograph|edited collection|collection of essays)\b(?![\s-]+of\b)(?!-)'
    + r'|\bis an?\s+' + _BOOK_REVIEW_ADJECTIVES
    + r'(?:book|volume|monograph|guidebook|edited collection)\b(?![\s-]+of\b)',
    re.I,
)

def _book_review_norm(text):
    return re.sub(r'[^a-z0-9]+', ' ', (text or '').lower()).strip()

def _book_review_citation_marks(text):
    patterns = (
        ('isbn', BOOK_REVIEW_ISBN_RE),
        ('pages', BOOK_REVIEW_PAGES_RE),
        ('binding', BOOK_REVIEW_BINDING_RE),
        ('price', BOOK_REVIEW_PRICE_RE),
        ('imprint', BOOK_REVIEW_IMPRINT_RE),
    )
    return {name for name, pattern in patterns if pattern.search(text or '')}

def academic_book_review_reason(title, abstract, subtitle='', work_type=''):
    """Return why metadata looks like a book review, or '' for research articles."""
    if (work_type or '').strip().lower() in ACADEMIC_NON_RESEARCH_WORK_TYPES:
        return 'work_type'
    title = clean_text(title)
    abstract = clean_text(abstract)
    subtitle = clean_text(subtitle)
    subtitle_marks = _book_review_citation_marks(subtitle)
    if 'isbn' in subtitle_marks or 'imprint' in subtitle_marks or len(subtitle_marks) >= 2:
        return 'subtitle_citation'
    title_marks = _book_review_citation_marks(title)
    if 'isbn' in title_marks or len(title_marks) >= 2:
        return 'title_citation'
    if BOOK_REVIEW_BYLINE_RE.search(title):
        return 'title_byline'
    norm_title = _book_review_norm(title)
    norm_abstract = _book_review_norm(abstract)
    if not norm_abstract:
        return ''
    if len(norm_title) >= 30 and (
        norm_abstract.startswith(norm_title) or norm_abstract.startswith('in ' + norm_title)
    ):
        return 'abstract_repeats_title'
    main_title = _book_review_norm(re.split(r'[:?;.]', title)[0])
    if len(main_title) >= 25 and len(main_title.split()) >= 4:
        if norm_abstract.startswith('in ' + main_title + ' '):
            return 'abstract_repeats_title'
        if re.match(r'^(?:[a-z]+ ){1,4}s ' + re.escape(main_title) + r'\b', norm_abstract):
            return 'abstract_names_author_title'
    if BOOK_REVIEW_OPENING_RE.search(abstract[:300]):
        return 'abstract_describes_book'
    return ''

def academic_quality_gate(title, abstract, venue, doi, authors, diagnose=False, subtitle='', work_type=''):
    """Whitelist journal + DOI/authors + abstract length + strong CA anchor.

    Topical journals: title OR abstract may carry the CA anchor (not title-only).
    Regional journals: title+abstract together must show CA relevance.
    Book reviews are rejected by metadata signals, not by title words alone.
    """
    title = clean_text(title)
    abstract = clean_text(abstract)
    venue_key = normalize_title_key(venue)
    title_lowered = title.lower()
    if venue_key not in ACADEMIC_JOURNAL_KEYS:
        if diagnose:
            note_academic_diag('venue_not_whitelist')
        return False
    if not doi:
        if diagnose:
            note_academic_diag('no_doi')
        return False
    if not authors:
        if diagnose:
            note_academic_diag('no_authors')
        return False
    if len(title) < ACADEMIC_MIN_TITLE_CHARS:
        if diagnose:
            note_academic_diag('title_short')
        return False
    if any(term in title_lowered for term in ACADEMIC_EXCLUDED_TITLE_TERMS):
        if diagnose:
            note_academic_diag('excluded_title')
        return False
    if academic_book_review_reason(title, abstract, subtitle=subtitle, work_type=work_type):
        if diagnose:
            note_academic_diag('book_review')
        return False
    minimum_abstract = (
        ACADEMIC_TOPICAL_MIN_ABSTRACT_CHARS
        if venue_key in ACADEMIC_TOPICAL_JOURNAL_KEYS
        else ACADEMIC_MIN_ABSTRACT_CHARS
    )
    if len(abstract) < minimum_abstract:
        if diagnose:
            note_academic_diag('abstract_short')
        return False
    full_text = (title + ' ' + abstract).lower()
    full_text_has_anchor = text_has_strong_ca_anchor(full_text)
    # Topical and regional both accept title-or-abstract anchors; topical still needs
    # longer abstracts (above) so generic World Development papers do not flood in.
    if not full_text_has_anchor:
        if diagnose:
            note_academic_diag('no_ca_anchor')
        return False
    if diagnose:
        note_academic_diag('pass')
    return True

def academic_summary(venue, authors, abstract):
    parts = [venue]
    if authors:
        parts.append('Authors: ' + ', '.join(authors))
    parts.append(abstract)
    return clean_text(' | '.join(part for part in parts if part))[:500]

def _academic_item_from_crossref(work, source_name='Academic: Crossref'):
    titles = work.get('title') or []
    title = clean_text(titles[0] if titles else '')
    doi = clean_text(work.get('DOI', ''))
    link = 'https://doi.org/' + doi if doi else ''
    venue = clean_text((work.get('container-title') or [''])[0])
    abstract = clean_text(work.get('abstract', ''))
    # Crossref abstracts often include JATS tags.
    if abstract:
        abstract = BeautifulSoup(abstract, 'lxml').get_text(' ')
        abstract = clean_text(abstract)
    authors = academic_author_names(work.get('author', []))
    published_date = crossref_date(work)
    item_date = parse_date_text(published_date)
    if not item_date:
        note_academic_diag('no_date')
        return None
    age_days = (TODAY - item_date).days
    if age_days < -1 or age_days > ACADEMIC_LOOKBACK_DAYS:
        note_academic_diag('no_date')
        return None
    note_academic_diag('api_results')
    if not academic_quality_gate(
        title, abstract, venue, doi, authors, diagnose=True,
        subtitle=work.get('subtitle') or '',
        work_type=work.get('type') or '',
    ):
        return None
    return {
        'source': source_name,
        'title': title[:220],
        'link': link,
        'summary': academic_summary(venue, authors, abstract),
        'academic_abstract': abstract[:12000],
        'published': published_date,
        'academic_quality': True,
        'source_type': 'academic_paper',
        'source_tier': 1,
        'access_status': 'unknown',
        'academic_venue': venue,
        'academic_authors': authors,
        'id': source_name + ':' + doi,
    }

def _academic_item_from_openalex(work, source_name='Academic: OpenAlex', durable_backfill=False):
    title = clean_text(work.get('display_name', ''))
    doi_url = clean_text(work.get('doi', ''))
    doi = doi_url.replace('https://doi.org/', '').replace('http://doi.org/', '')
    primary_location = work.get('primary_location') or {}
    source = primary_location.get('source') or {}
    venue = clean_text(source.get('display_name', ''))
    abstract = openalex_abstract(work.get('abstract_inverted_index'))
    authors = openalex_author_names(work.get('authorships', []))
    published_date = clean_text(work.get('publication_date', ''))
    item_date = parse_date_text(published_date)
    if not item_date:
        note_academic_diag('no_date')
        return None
    note_academic_diag('api_results')
    if not academic_quality_gate(
        title, abstract, venue, doi, authors, diagnose=True,
        work_type=work.get('type') or '',
    ):
        return None
    link = doi_url or clean_text(primary_location.get('landing_page_url', ''))
    if not link:
        return None
    return {
        'source': source_name,
        'title': title[:220],
        'link': link,
        'summary': academic_summary(venue, authors, abstract),
        'academic_abstract': abstract[:12000],
        'published': published_date,
        'academic_quality': True,
        'source_type': 'academic_paper',
        'source_tier': 1,
        'access_status': 'unknown',
        'academic_venue': venue,
        'academic_authors': authors,
        'cited_by_count': int(work.get('cited_by_count') or 0),
        'durable_backfill': bool(durable_backfill),
        'id': source_name + ':' + (doi or clean_text(work.get('id', ''))),
    }

ACADEMIC_BOOK_REVIEW_CHECK_BATCH = 20

def academic_item_doi(item):
    for value in (item.get('link', ''), item.get('id', '')):
        match = re.search(r'\b10\.\d{4,9}/\S+', value or '')
        if match:
            return match.group(0).rstrip('.').lower()
    return ''

def filter_academic_book_reviews(items):
    """Drop OpenAlex 'article' records whose Crossref metadata is a book review.

    OpenAlex omits the subtitle where T&F prints the reviewed book's citation
    (publisher, year, pages, ISBN). Crossref keeps it, so OpenAlex items are
    rechecked in small DOI batches. Fails open: if Crossref is unavailable the
    items stay and a source warning is recorded.
    """
    dois = sorted({
        doi for doi in (
            academic_item_doi(item) for item in items
            if item.get('source') == 'Academic: OpenAlex'
        )
        if doi and ',' not in doi
    })
    if not dois:
        return list(items)
    flagged = set()
    for start in range(0, len(dois), ACADEMIC_BOOK_REVIEW_CHECK_BATCH):
        chunk = dois[start:start + ACADEMIC_BOOK_REVIEW_CHECK_BATCH]
        try:
            params = {
                'filter': ','.join('doi:' + doi for doi in chunk),
                'select': 'DOI,title,subtitle',
                'rows': len(chunk),
            }
            url = academic_api_url('https://api.crossref.org/works', params, 'crossref')
            response = request_academic_api(url, 'crossref', timeout=20)
            for work in response.json().get('message', {}).get('items', []):
                titles = work.get('title') or []
                if academic_book_review_reason(
                    titles[0] if titles else '', '',
                    subtitle=work.get('subtitle') or '',
                ):
                    flagged.add(clean_text(work.get('DOI', '')).lower())
        except Exception as exc:
            note_academic_diag('errors')
            record_source_warning('ACADEMIC', 'Academic: Crossref', 'book-review-check', exc)
    if not flagged:
        return list(items)
    kept = []
    for item in items:
        if item.get('source') == 'Academic: OpenAlex' and academic_item_doi(item) in flagged:
            note_academic_diag('book_review')
            ACADEMIC_FETCH_DIAG['pass'] = max(0, ACADEMIC_FETCH_DIAG.get('pass', 0) - 1)
            continue
        kept.append(item)
    return kept

def fetch_crossref(query, warning_kind='ACADEMIC'):
    source_name = 'Academic: Crossref'
    results = []
    try:
        from_date = TODAY - datetime.timedelta(days=ACADEMIC_LOOKBACK_DAYS)
        params = {
            'query.bibliographic': query,
            'rows': 25,
            'sort': 'published',
            'order': 'desc',
            'filter': ','.join([
                'from-pub-date:' + str(from_date),
                'until-pub-date:' + str(TODAY),
                'type:journal-article',
            ]),
        }
        url = academic_api_url('https://api.crossref.org/works', params, 'crossref')
        resp = request_academic_api(url, 'crossref', timeout=20)
        data = resp.json()
        for work in data.get('message', {}).get('items', []):
            item = _academic_item_from_crossref(work, source_name=source_name)
            if not item:
                continue
            results.append(item)
            if len(results) >= 5:
                break
    except Exception as exc:
        note_academic_diag('errors')
        record_source_warning(warning_kind, source_name, query, exc)
    return results

def fetch_crossref_whitelist_issns(warning_kind='ACADEMIC'):
    """Target Crossref by whitelist ISSN instead of broad topical search."""
    source_name = 'Academic: Crossref'
    results = []
    seen = set()
    from_date = TODAY - datetime.timedelta(days=ACADEMIC_LOOKBACK_DAYS)
    issns = sorted({
        ACADEMIC_JOURNAL_ISSN_L[key]
        for key in CROSSREF_DAILY_JOURNAL_KEYS
        if key in ACADEMIC_JOURNAL_ISSN_L
    })
    for issn in issns:
        try:
            params = {
                'rows': 20,
                'sort': 'published',
                'order': 'desc',
                'filter': ','.join([
                    'issn:' + issn,
                    'from-pub-date:' + str(from_date),
                    'until-pub-date:' + str(TODAY),
                    'type:journal-article',
                ]),
            }
            url = academic_api_url('https://api.crossref.org/works', params, 'crossref')
            resp = request_academic_api(url, 'crossref', timeout=20)
            data = resp.json()
            for work in data.get('message', {}).get('items', []):
                item = _academic_item_from_crossref(work, source_name=source_name)
                if not item:
                    continue
                key = item.get('id') or item.get('link')
                if key in seen:
                    continue
                seen.add(key)
                results.append(item)
        except Exception as exc:
            note_academic_diag('errors')
            record_source_warning(warning_kind, source_name, 'issn:' + issn, exc)
    return results

def fetch_openalex(query, warning_kind='ACADEMIC'):
    source_name = 'Academic: OpenAlex'
    results = []
    try:
        from_date = TODAY - datetime.timedelta(days=ACADEMIC_LOOKBACK_DAYS)
        # Prefer whitelist venues inside the broad topical query.
        source_ids = sorted(set(OPENALEX_ACADEMIC_SOURCE_IDS.values()))
        source_filter = ''
        if source_ids:
            source_filter = 'primary_location.source.id:' + '|'.join(source_ids) + ','
        params = {
            'search': query,
            'filter': ''.join([
                source_filter,
                'from_publication_date:' + str(from_date) + ',',
                'to_publication_date:' + str(TODAY) + ',',
                'type:article,',
                'is_retracted:false',
            ]),
            'sort': 'publication_date:desc',
            'per-page': 25,
        }
        url = academic_api_url('https://api.openalex.org/works', params, 'openalex')
        resp = request_academic_api(url, 'openalex', timeout=20)
        data = resp.json()
        for work in data.get('results', []):
            item = _academic_item_from_openalex(work, source_name=source_name)
            if not item:
                continue
            results.append(item)
            if len(results) >= 5:
                break
    except Exception as exc:
        note_academic_diag('errors')
        record_source_warning(warning_kind, source_name, query, exc)
    return results

def fetch_durable_openalex_backfill(history_keys=None, warning_kind='ACADEMIC_BACKFILL'):
    """Find durable, unread scholarship only after a zero-result daily pass."""
    source_name = 'Academic: OpenAlex'
    results = []
    seen = set()
    history_keys = set(history_keys or [])
    try:
        from_date = TODAY - datetime.timedelta(days=DURABLE_ACADEMIC_BACKFILL_DAYS)
        until_date = TODAY - datetime.timedelta(days=ACADEMIC_LOOKBACK_DAYS + 1)
        source_ids = sorted(set(OPENALEX_ACADEMIC_SOURCE_IDS.values()))
        source_filter = (
            'primary_location.source.id:' + '|'.join(source_ids) + ','
            if source_ids else ''
        )
        for query in DURABLE_ACADEMIC_BACKFILL_QUERIES:
            params = {
                'search': query,
                'filter': ''.join([
                    source_filter,
                    'from_publication_date:' + str(from_date) + ',',
                    'to_publication_date:' + str(until_date) + ',',
                    'type:article,',
                    'is_retracted:false',
                ]),
                'sort': 'cited_by_count:desc',
                'per-page': 25,
            }
            url = academic_api_url('https://api.openalex.org/works', params, 'openalex')
            resp = request_academic_api(url, 'openalex', timeout=20)
            for work in resp.json().get('results', []):
                item = _academic_item_from_openalex(
                    work,
                    source_name=source_name,
                    durable_backfill=True,
                )
                if not item:
                    continue
                if history_keys and item_history_keys(item) & history_keys:
                    continue
                key = item.get('id') or item.get('link')
                if key in seen:
                    continue
                seen.add(key)
                results.append(item)
                if len(results) >= 24:
                    return results
    except Exception as exc:
        note_academic_diag('errors')
        record_source_warning(warning_kind, source_name, 'durable-unread-backfill', exc)
    return results

def fetch_openalex_whitelist_sources(warning_kind='ACADEMIC'):
    """Pull recent works from regional whitelist journals in one bounded request."""
    source_name = 'Academic: OpenAlex'
    results = []
    seen = set()
    from_date = TODAY - datetime.timedelta(days=ACADEMIC_LOOKBACK_DAYS)

    def pull(filter_parts, search=None, limit=20):
        nonlocal results
        params = {
            'filter': ','.join(filter_parts),
            'sort': 'publication_date:desc',
            'per-page': limit,
        }
        if search:
            params['search'] = search
        url = academic_api_url('https://api.openalex.org/works', params, 'openalex')
        resp = request_academic_api(url, 'openalex', timeout=20)
        data = resp.json()
        for work in data.get('results', []):
            item = _academic_item_from_openalex(work, source_name=source_name)
            if not item:
                continue
            key = item.get('id') or item.get('link')
            if key in seen:
                continue
            seen.add(key)
            results.append(item)

    # Regional journals are already CA-focused. Topical whitelist journals are
    # covered by the eight thematic OpenAlex searches below, so repeating six
    # extra searches here only burns provider budget and increases 429 risk.
    regional_ids = OPENALEX_REGIONAL_SOURCE_IDS or sorted(set(OPENALEX_ACADEMIC_SOURCE_IDS.values()))
    if regional_ids:
        try:
            pull([
                'primary_location.source.id:' + '|'.join(regional_ids),
                'from_publication_date:' + str(from_date),
                'to_publication_date:' + str(TODAY),
                'type:article',
                'is_retracted:false',
            ], search=None, limit=50)
        except Exception as exc:
            note_academic_diag('errors')
            record_source_warning(warning_kind, source_name, 'regional-whitelist', exc)
    return results
# ================================================================
#  关键词体系
# ================================================================
KEYWORDS = [
    # 五国名称
    'kazakhstan', 'kazakh', 'qazaq', 'qazaqstan',
    'kyrgyzstan', 'kyrgyz', 'kirghiz',
    'uzbekistan', 'uzbek', 'ozbekiston',
    'tajikistan', 'tajik', 'tojikiston',
    'turkmenistan', 'turkmen',
    # 地理
    'central asia', 'mid asia', 'caspian', 'aral sea', 'fergana valley', 'pamir', 'tian shan',
    'xinjiang', 'western china', 'altai',
    # 政治
    'tokayev', 'mirziyoyev', 'rahmon', 'berdimuhamedow', 'jeparov',
    'nazarbayev', 'akayev', 'kulmukhamotov',
    'parliamentary election', 'presidential election', 'constitution', 'opposition', 'reform',
    'security council', 'prime minister', 'akim', 'president', 'government', 'cabinet', 'minister',
    'corruption', 'judiciary', 'transparency',
    # 安全
    'terrorism', 'extremism', 'islamic state', 'hizb ut-tahrir',
    'border dispute', 'military exercise', 'arms deal', 'drug trafficking', 'narcotics',
    'cybersecurity', 'data localization',
    # 经济能源
    'gas export', 'oil production', 'pipeline', 'natural gas', 'mining', 'uranium', 'gold', 'lithium', 'copper',
    'rare earth', 'critical minerals', 'middle corridor', 'trans-caspian', 'titr', 'lapis lazuli corridor',
    'water dispute', 'irrigation', 'dam project', 'water crisis', 'drought', 'climate change',
    'labor migration', 'remittance', 'china investment', 'foreign direct investment',
    'gdp growth', 'inflation', 'currency', 'som', 'tenge', 'somoni', 'sum', 'manat',
    'banking', 'ebrd', 'world bank', 'aisdb',
    'trade', 'export', 'import', 'sanction',
    # 区域组织
    'shanghai cooperation', 'sco', 'cica', 'turkic council', 'oic',
    'eurasian economic union', 'eeu', 'eaeu', 'csto', 'collective security',
    # 阿富汗
    'afghanistan', 'taliban', 'herat', 'mazar', 'refugee', 'border closure', 'visa policy',
    # 大国关系
    'russia central asia', 'moscow', 'putin', 'post-soviet', 'eurasian',
    'eu central asia', 'strategy', 'partnership', 'us aid',
    'china central asia', 'beijing',
    # 社会文化
    'language policy', 'russian language', 'religion', 'mosque', 'hajj',
    'civil society', 'ngo', 'journalism', 'press freedom', 'women rights',
    # 俄语
    'средняя азия', 'казахстан', 'киргизия', 'кыргызстан', 'узбекистан', 'таджикистан', 'туркменистан',
    'каспий', 'араль', 'синьцзян', 'памир', 'фергана', 'шаоск',
    'афганистан', 'талибан', 'трудовая миграция',
    # 本地语种常见写法
    'markaziy osiyo', 'oʻzbekiston', 'ozbekiston', 'qozogʻiston', 'qozogiston',
    'qirgʻiziston', 'qirgiziston', 'tojikiston', 'turkmaniston',
    'suv', 'energiya', 'iqtisodiyot', 'investitsiya', 'savdo', 'transport',
    'saylov', 'parlament', 'hukumat', 'prezident', 'konstitutsiya', 'migratsiya',
    'қазақстан', 'қырғызстан', 'өзбекстан', 'тәжікстан', 'түрікменстан',
    'су ресурстары', 'энергетика', 'инвестиция', 'сайлау', 'парламент',
    'тоҷикистон', 'ӯзбекистон', 'қирғизистон', 'муҳоҷират',
    # 中文
    '中亚', '哈萨克斯坦', '吉尔吉斯斯坦', '乌兹别克斯坦', '塔吉克斯坦', '土库曼斯坦',
    '新疆', '上海合作组织', '一带一路', '阿富汗', '塔利班', '跨境水资源',
    '中间走廊', '跨里海', '关键矿产', '稀土', '欧亚经济联盟', '集安组织',
]
KW_LOWER = [k.lower() for k in KEYWORDS]

CORE_CA_TERMS = [
    'kazakhstan', 'kazakh', 'qazaq', 'qazaqstan', 'astana', 'almaty',
    'kyrgyzstan', 'kyrgyz republic', 'kyrgyz', 'kirghiz', 'bishkek',
    'uzbekistan', 'uzbek', 'tashkent', 'samarkand',
    'tajikistan', 'tajik', 'dushanbe',
    'turkmenistan', 'turkmen', 'ashgabat',
    'central asia', 'fergana', 'pamir', 'caspian', 'aral sea', 'tian shan',
    'middle corridor', 'trans-caspian',
    'tokayev', 'mirziyoyev', 'rahmon', 'jeparov', 'berdimuhamedow',
    'шымкент', 'алматы', 'астана', 'казахстан', 'кыргызстан', 'киргизия',
    'узбекистан', 'таджикистан', 'туркменистан', 'средняя азия',
    'markaziy osiyo', 'oʻzbekiston', 'ozbekiston', 'qozogʻiston', 'qozogiston',
    'qirgʻiziston', 'qirgiziston', 'tojikiston', 'turkmaniston',
    'қазақстан', 'қырғызстан', 'өзбекстан', 'тәжікстан', 'түрікменстан',
    'тоҷикистон', 'ӯзбекистон', 'қирғизистон',
    'orta asya', 'kazakistan', 'kırgızistan', 'özbekistan', 'tacikistan', 'türkmenistan',
    'آسیای مرکزی', 'قزاقستان', 'قرقیزستان', 'ازبکستان', 'تاجیکستان', 'ترکمنستان',
    '中亚', '哈萨克斯坦', '吉尔吉斯斯坦', '乌兹别克斯坦', '塔吉克斯坦', '土库曼斯坦',
]
CORE_CA_LOWER = [k.lower() for k in CORE_CA_TERMS]

RESEARCH_TERMS = [
    'water', 'energy', 'pipeline', 'gas', 'oil', 'uranium', 'mining',
    'rare earth', 'critical minerals', 'middle corridor', 'trans-caspian',
    'migration', 'remittance', 'sanction', 'transport corridor', 'trade',
    'security', 'border', 'taliban', 'afghanistan', 'sco', 'csto', 'eaeu',
    'election', 'constitution', 'reform', 'corruption', 'civil society',
    'democracy', 'human rights', 'political rights', 'civil liberties',
    'rule of law', 'media freedom', 'press freedom', 'political system',
    'state capacity', 'political landscape', 'media landscape',
    'climate', 'language policy', 'religion', 'china', 'russia', 'eu',
    'culture', 'education', 'archaeological', 'health', 'national bank',
    'business council', 'investment needs', 'transport', 'infrastructure',
    '中间走廊', '跨里海', '关键矿产', '稀土', '跨境水资源',
    'suv', 'energiya', 'iqtisodiyot', 'investitsiya', 'savdo', 'saylov',
    'parlament', 'hukumat', 'konstitutsiya', 'migratsiya',
    'инвестиция', 'сайлау', 'парламент', 'энергетика',
    'иқтисод', 'савдо', 'муҳоҷират',
    'güvenlik', 'ekonomi', 'dış politika', 'göç', 'enerji', 'sınır',
    'yönetişim', 'insan hakları', 'reform',
    'امنیت', 'اقتصاد', 'سیاست خارجی', 'مهاجرت', 'انرژی', 'مرز',
    'حکمرانی', 'حقوق بشر', 'اصلاحات',
]
RESEARCH_LOWER = [k.lower() for k in RESEARCH_TERMS]

DEPTH_TERMS = [
    'analysis', 'commentary', 'opinion', 'interview', 'long read',
    'report', 'brief', 'policy brief', 'white paper', 'working paper',
    'research', 'survey', 'outlook', 'forecast', 'assessment',
    'country report', 'country assessment', 'country profile', 'country overview',
    'freedom in the world', 'nations in transit', 'transformation index',
    'world report', 'political landscape', 'media landscape',
    'strategy', 'implications', 'why', 'how', 'explainer',
    '分析', '评论', '专访', '报告', '简报', '政策简报', '白皮书',
    '研究', '调查', '展望', '预测', '评估', '战略', '影响',
    'анализ', 'комментарий', 'доклад', 'исследование', 'прогноз',
    'analiz', 'analizi', 'yorum', 'rapor', 'raporu', 'araştırma', 'araştırması', 'değerlendirme', 'inceleme',
    'تحلیل', 'تفسیر', 'گزارش', 'پژوهش', 'ارزیابی', 'بررسی', 'مصاحبه',
]
DEPTH_LOWER = [term.lower() for term in DEPTH_TERMS]

ALWAYS_INCLUDE_SOURCES = (
    LOCAL_KZ | LOCAL_UZ | LOCAL_KG | LOCAL_TJ | LOCAL_TM | REGIONAL_LOCAL |
    {
        'Eurasianet', 'CABAR.asia', 'The Times of Central Asia',
        'Central Asia-Caucasus Analyst', 'Central Asia New Strategies',
        'Caspian Policy Center', 'Oxus Society',
        'Central Asian Survey', 'Post-Soviet Affairs',
        'International Crisis Group Central Asia', 'Human Rights Watch Central Asia',
        'Eurasian Development Bank', 'UNRCCA', 'UNDP Eurasia',
    }
)

COUNTRY_TAGS = {
    '哈萨克斯坦': ['kazakhstan', 'kazakh', 'qazaq', 'astana', 'almaty', 'tokayev', 'tenge', '哈萨克斯坦', 'казахстан', 'kazakistan', 'قزاقستان'],
    '乌兹别克斯坦': ['uzbekistan', 'uzbek', 'tashkent', 'samarkand', 'mirziyoyev', 'sum', '乌兹别克斯坦', 'узбекистан', 'özbekistan', 'ازبکستان'],
    '吉尔吉斯斯坦': ['kyrgyzstan', 'kyrgyz', 'kirghiz', 'bishkek', 'jeparov', 'som', '吉尔吉斯斯坦', 'кыргызстан', 'киргизия', 'kırgızistan', 'قرقیزستان'],
    '塔吉克斯坦': ['tajikistan', 'tajik', 'dushanbe', 'rahmon', 'somoni', '塔吉克斯坦', 'таджикистан', 'tacikistan', 'تاجیکستان'],
    '土库曼斯坦': ['turkmenistan', 'turkmen', 'ashgabat', 'berdimuhamedow', 'manat', '土库曼斯坦', 'туркменистан', 'türkmenistan', 'ترکمنستان'],
    '阿富汗关联': ['afghanistan', 'taliban', 'herat', 'mazar', '阿富汗', '塔利班', 'афганистан', 'талибан'],
}

TOPIC_TAGS = {
    '政治治理': [
        'election', 'constitution', 'reform', 'government', 'minister',
        'president', 'akim', 'corruption', 'human rights', 'political rights',
        'civil liberties', 'rule of law', 'media freedom', 'press freedom',
        'democracy', 'political system', 'political landscape', 'media landscape',
    ],
    '安全防务': ['security', 'terrorism', 'extremism', 'border', 'military', 'csto', 'collective security'],
    '经济能源': ['gas', 'oil', 'pipeline', 'uranium', 'mining', 'trade', 'investment', 'banking', 'national bank', 'ebrd', 'sanction'],
    '水资源气候': ['water', 'irrigation', 'dam', 'drought', 'climate', 'aral'],
    '外交关系': ['summit', 'partnership', 'sco', 'china', 'russia', 'eu ', 'beijing', 'moscow'],
    '社会文化': ['migration', 'remittance', 'language', 'religion', 'civil society', 'journalism', 'education', 'culture', 'archaeological'],
}

PUBLIC_TAG_LABELS = {
    '政治治理': '治理动态',
    '安全防务': '区域稳定',
    '外交关系': '对外关系',
    '阿富汗关联': '南向邻近地区',
}

def format_public_tags(tags):
    return [PUBLIC_TAG_LABELS.get(tag, tag) for tag in tags]

PUBLIC_RESEARCH_TOPIC_LABELS = {
    '阿富汗关联与边境风险': '南向邻近地区与边境治理',
}

def public_research_topic_label(label):
    return PUBLIC_RESEARCH_TOPIC_LABELS.get(label, label)

def public_research_topic_labels(labels):
    return [public_research_topic_label(label) for label in labels]

def tag_item(item):
    text = clean_text(item.get('title', '') + ' ' + item.get('summary', '') + ' ' + item.get('source', '')).lower()
    tags = []
    for label, terms in COUNTRY_TAGS.items():
        if count_terms(text, [term.lower() for term in terms]) > 0:
            tags.append(label)
    for label, terms in TOPIC_TAGS.items():
        if count_terms(text, [term.lower() for term in terms]) == 0:
            continue
        if label == '安全防务':
            benign_security_contexts = ['food security', 'energy security', 'water security', 'economic security']
            hard_security_terms = [
                'terrorism', 'extremism', 'border', 'military', 'csto',
                'collective security', 'conflict', 'war', 'attack', 'unrest',
                'drug trafficking', 'security role', 'security policy',
            ]
            if (
                any(term in text for term in benign_security_contexts)
                and not any(term in text for term in hard_security_terms)
            ):
                continue
        tags.append(label)
    return tags[:6]

NEGATIVE_KEYWORDS = [
    'israel', 'palestinian', 'west bank', 'jerusalem', 'tel aviv',
    'portugal', 'ronaldo', 'world cup', 'football', 'soccer', 'nba', 'tennis', 'olympic',
    'ebola', 'kenya', 'montreal', 'australia', 'one nation', 'dettol', 'fuel rebate',
    'australian politics', 'melbourne', 'toronto', 'canada', 'usa election',
    'trump', 'biden', 'zelenskyy', 'putin ukraine', 'ukraine war',
    'bangladesh', 'nepal', 'sri lanka',
    'boxing academy', 'world cup', 'horror film', 'celebrity',
    'storm approaching', 'magnitude 3 earthquake',
    'chocolate', 'raffaello', 'family park', 'no electricity',
    'golden globes', 'tribute gala', 'film and television',
    'vacancy', 'job opening', 'job vacancies', 'project evaluator',
    'happy new year', 'new year greeting', 'horse racing championship',
    'horse beauty contest',
    'не будет света', 'конфет', 'шоколада', 'вакансия', 'вакансии',
]
NEG_KW_LOWER = [k.lower() for k in NEGATIVE_KEYWORDS]

PUBLICATION_RISK_TERMS = [
    'attack', 'attacks', 'killed', 'violence', 'violent', 'war',
    'prisoner of war', 'prisoners of wars', 'ukraine', 'russia-ukraine',
    'taliban', 'terrorism', 'terrorist', 'extremism', 'extremist',
    'afghanistan', 'afghan',
    'islamic state', 'hizb ut-tahrir', 'drug trafficking', 'narcotics',
    'money laundering', 'sanction', 'sanctions', 'arms deal',
    'military exercise', 'border dispute', 'border clash', 'unrest',
    'protest', 'opposition', 'detention', 'prisoner', 'prison',
    'court', 'trial', 'threat', 'pressure', 'abuse', 'xinjiang',
    'corruption', 'fraud', 'crime', 'overthrown',
    'islam', 'religion', 'religious', 'mosque', 'hajj',
    '袭击', '遇袭', '被杀', '死亡', '暴力', '战争', '战俘', '乌克兰',
    '阿富汗', '塔利班', '恐怖', '极端主义', '贩毒', '毒品', '洗钱', '制裁',
    '军演', '军售', '边境冲突', '抗议', '骚乱', '反对派', '拘留',
    '冲突', '虐待', '新疆', '腐败', '犯罪', '囚犯', '法院', '审判',
    '威胁', '施压', '伊斯兰', '宗教', '清真寺', '朝觐',
    'напад', 'убит', 'войн', 'украин', 'талиб', 'террор',
    'экстрем', 'наркот', 'санкц', 'коррупц', 'протест',
    'оппози', 'заключ', 'суде', 'суд', 'угроз', 'давлен',
    'фаталь', 'сверг', 'ислам', 'религи', 'мечет',
]
PUBLICATION_RISK_LOWER = [term.lower() for term in PUBLICATION_RISK_TERMS]

# Hard risk: keep out of public body almost always (WeChat + scholarly prudence).
# Soft risk: war/afghanistan/sanctions etc. may appear in legitimate deep analysis;
# those pieces can still enter public if they pass research-grade deep gates.
HARD_PUBLICATION_RISK_TERMS = [
    'attack', 'attacks', 'killed', 'violence', 'violent',
    'terrorism', 'terrorist', 'extremism', 'extremist',
    'islamic state', 'hizb ut-tahrir',
    'drug trafficking', 'narcotics', 'money laundering',
    'unrest', 'protest', 'opposition',
    'detention', 'prisoner', 'prison', 'court', 'trial',
    'abuse', 'xinjiang', 'corruption', 'fraud', 'crime', 'overthrown',
    'islam', 'religion', 'religious', 'mosque', 'hajj',
    '袭击', '攻击', '杀害', '暴力', '恐怖', '极端', '毒品', '洗钱',
    '抗议', '反对派', '拘押', '监狱', '法庭', '审判', '腐败', '欺诈',
    '新疆', '政变', '宗教', '清真寺', '朝觐',
]
HARD_PUBLICATION_RISK_LOWER = [term.lower() for term in HARD_PUBLICATION_RISK_TERMS]


PUBLICATION_RISK_SOURCES = {
    'Kloop', 'RFE/RL Central Asia', 'Azattyq (Kazakh)',
    'Ozodi (Uzbek/Tajik)', 'Khronika.info',
}

PUBLIC_LOW_VALUE_TERMS = [
    'weather', 'forecast', 'weekend', 'rain', 'snow',
    'dollar traded', 'tomatoes', 'cucumbers',
    'concert', 'birthday', 'anniversary celebration',
    # thin transport / personnel / deal blurbs never belong in public deep digest
    'direct flight', 'launch direct flight', 'launches flight', 'airline',
    'airport', 'air route', 'air link', 'flights between',
    'appointed', 'appointment of', 'named akim', 'as akim',
    'keeps building', 'expands ties', 'expand ties with',
    'signed a series of', 'signs a series of', 'signed agreements',
    'humanitarian aid', 'medical cooperation and trade talks',
    '航班', '直飞', '通航', '航线', '任命', '出任', '州长',
    'egypt', 'byzantine', 'grocery delivery', 'delivery service',
    'grandmother', 'chose to fly', 'comic-con', 'comic con',
    'netflix', 'one piece', 'actress', 'anime',
    'akhal-teke', 'filly', 'horse', 'opera legend',
    '100 years of opera', 'new book', 'ten words one journey',
    'weekly media highlights', 'headlines from the caspian',
    'quick primer', 'headline news', 'latest headlines',
    'discuss closer economic ties', 'closer economic ties',
    'does not rule out visa-free travel', 'visa-free travel to schengen',
    'please contact us', 'contact us for more details',
    'love sushi', 'sushi', 'hidden risks', 'health experts issue warning',
    'empire state building',
    'annual security conference', 'hosted annual', 'hosted the annual',
    'launches institute', 'launches g-index', 'research base for women',
    'commemorative coin', 'commemorative coins', 'donkey meat',
    'banana', 'bananas', 'tropical fruit', 'sign language proposal',
    '天气', '预报', '周末', '降雨', '降雪',
    '美元交易', '汇率', '证券交易所', '平均价格',
    '西红柿', '黄瓜', '埃及', '拜占庭', '杂货配送',
    '配送服务', '祖母', '动漫展', 'Netflix', '海贼王',
    '演员', '马匹', '小马', '歌剧传奇', '诞辰100周年',
    '新书', '每周媒体', '头条新闻', '新闻集锦',
    '寿司', '联系我们', '更多详情', '帝国大厦',
    '年度安全会议', '举办年度', '成立研究所', '女性创业研究基地',
    '纪念币', '驴肉', '香蕉', '热带水果', '手语求婚',
    'погода', 'выходные', 'доллар', 'бирж', 'помидор',
    'огурц', 'египт', 'византий', 'доставк', 'бабушк',
]
PUBLIC_LOW_VALUE_LOWER = [term.lower() for term in PUBLIC_LOW_VALUE_TERMS]

TRANSPORT_SAFETY_NEWS_TITLE_TERMS = [
    'aviation incident investigation', 'aviation safety', 'flight safety',
    'transport accident investigation', 'air accident investigation',
    '航空事故调查', '航空安全', '运输事故调查',
]
TRANSPORT_SAFETY_NEWS_TITLE_LOWER = [term.lower() for term in TRANSPORT_SAFETY_NEWS_TITLE_TERMS]

NON_RESEARCH_FEATURE_TITLE_TERMS = [
    'photographing', 'photographer', 'photography', 'photo essay',
    'visual essay', 'photo exhibition', 'gallery exhibition',
    'relevant past policy memos', 'relevant past ponars eurasia policy memos',
    '摄影', '摄影师', '摄影展', '照片随笔', '视觉随笔',
]
NON_RESEARCH_FEATURE_TITLE_LOWER = [term.lower() for term in NON_RESEARCH_FEATURE_TITLE_TERMS]
NON_RESEARCH_FEATURE_URL_TERMS = [
    '/gallery/', '/galleries/', '/photo-essay', '/photo_essay',
    '/album/', '/albums/', '/photos/',
]
NON_RESEARCH_PROJECT_TITLE_TERMS = [
    'launches long-term monitoring', 'launch long-term monitoring',
    'launches a monitoring project', 'launch a monitoring project',
    'launches monitoring project', 'launch monitoring project',
    'research project launched', 'research project begins',
    'project launched', 'project begins', 'project kicks off',
    '启动长期监测', '启动监测项目', '研究项目启动', '项目启动',
    '开始长期监测', '开展监测项目',
]

NON_RESEARCH_NOTICE_TITLE_TERMS = [
    'vacancy', 'vacant position', 'job opening', 'job vacancy', 'job vacancies',
    'recruitment', 'recruiting', 'apply for the position',
    'competition for the vacant', 'head of the department',
    'call for applications', '招聘', '招聘公告', '空缺职位', '竞聘',
    '申请职位', 'вакансия', 'вакансии', 'конкурс на замещение вакантной должности',
]
NON_RESEARCH_NOTICE_URL_TERMS = [
    '/vacan', '/job', '/career', '/careers', '/recruit', '/employment',
]
NON_RESEARCH_NOTICE_TITLE_LOWER = [term.lower() for term in NON_RESEARCH_NOTICE_TITLE_TERMS]

def is_non_research_notice(item):
    title = item_title_text(item)
    link = clean_text(item.get('link', '')).lower()
    if any(term in title for term in NON_RESEARCH_NOTICE_TITLE_LOWER):
        return True
    return any(term in link for term in NON_RESEARCH_NOTICE_URL_TERMS)

def is_transport_safety_news(item):
    title = item_title_text(item)
    if not any(term in title for term in TRANSPORT_SAFETY_NEWS_TITLE_LOWER):
        return False
    return not is_report_grade_item(item)

def is_non_research_feature(item):
    title = item_title_text(item)
    link_path = urllib.parse.urlparse(item.get('link', '') or '').path.lower()
    if any(term in link_path for term in NON_RESEARCH_FEATURE_URL_TERMS):
        return True
    if (
        any(term in title for term in NON_RESEARCH_PROJECT_TITLE_TERMS)
        and not any(term in title for term in STRICT_DEEP_FORMAT_LOWER)
    ):
        return True
    if not any(term in title for term in NON_RESEARCH_FEATURE_TITLE_LOWER):
        return False
    return not any(term in title for term in STRICT_DEEP_FORMAT_LOWER)

# Admissions, degree and course-promotion pages are useful as source
# discovery signals but are not research outputs for the public digest.
# Keep this separate from the general low-value list so a substantive paper
# about higher education is not rejected merely for mentioning a master's
# programme in its body.
EDUCATION_PROMOTION_TITLE_TERMS = [
    'master programme', 'master program', "master's program", "master's programme",
    'masters program', 'masters programme', 'msc in ', 'ma in ', 'mba in ',
    'graduate studies', 'graduate programme', 'graduate program',
    'academic program', 'academic programmes', 'degree program', 'degree programme',
    'admissions', 'admission open', 'apply now', 'enrol', 'enrollment',
    '硕士课程', '硕士项目', '硕士学位', '研究生课程', '研究生项目', '招生', '申请入学',
    'scholarship', 'scholarships', 'fellowship', 'fellowships', 'grant application',
    'research grant', 'research grants', 'grant programme', 'grant program',
    'fundraising', 'fund-raising', 'case summit',
    '奖学金', '奖助学金', '研究资助', '补助金', '筹款', ' fellowship计划',
]
EDUCATION_PROMOTION_URL_TERMS = [
    '/admissions', '/admission', '/masters', '/master-', '/graduate-studies',
    '/graduate-program', '/academic-program', '/degree-program', '/apply',
    '/programs/masters', '/programmes/masters', '/programs/graduate',
    '/programmes/graduate',
    '/scholarship', '/scholarships', '/fellowship', '/fellowships',
    '/grants', '/grant-application', '/events/', '/event/',
]
EDUCATION_PROMOTION_BODY_TERMS = [
    'tuition fee', 'application deadline', 'how to apply', 'entry requirements',
    '120 ects', 'two-year programme', 'two-year program', 'study programme',
    'study program', '学费', '申请截止', '入学要求', '招生简章', '两年制',
    'application deadline', 'eligibility criteria', 'funding opportunity',
    '奖学金申请', '申请资格', '资助机会',
]

def is_education_promotion(item):
    """Return True for admissions/course marketing pages, not research."""
    title = item_title_text(item)
    summary = clean_text(item.get('summary', '')).lower()
    link_path = urllib.parse.urlparse(item.get('link', '') or '').path.lower()
    research_frame = any(term in title for term in STRICT_DEEP_FORMAT_LOWER)
    # URL evidence is decisive for dedicated admissions/programme pages.
    if any(term in link_path for term in EDUCATION_PROMOTION_URL_TERMS) and not research_frame:
        return True
    if any(term in title for term in EDUCATION_PROMOTION_TITLE_TERMS):
        # A title explicitly framed as a report/study/analysis remains eligible.
        if not research_frame:
            return True
    body_hits = sum(1 for term in EDUCATION_PROMOTION_BODY_TERMS if term in summary)
    return body_hits >= 2 and not any(term in title for term in STRICT_DEEP_FORMAT_LOWER)

PUBLIC_NEWS_AGGREGATION_TERMS = [
    'news digest', 'weekly digest', 'daily digest', 'roundup', 'media roundup',
    'foreign media on', 'top stories', 'latest news', 'in brief', 'briefly',
    '新闻摘要', '新闻综述', '媒体摘要', '一周新闻', '简讯', '快讯',
]
PUBLIC_NEWS_AGGREGATION_LOWER = [term.lower() for term in PUBLIC_NEWS_AGGREGATION_TERMS]

PUBLIC_DEEP_SIGNAL_TERMS = [
    'analysis', 'analyst', 'commentary', 'opinion', 'interview', 'investigation',
    'long read', 'deep dive', 'report', 'study', 'policy brief', 'working paper',
    'explainer', 'how ', 'why ', 'what lies beneath', 'implications', 'strategy',
    '分析', '评论', '访谈', '调查', '深度', '报告', '研究', '政策简报',
    '解释', '为什么', '如何', '影响', '战略',
]
PUBLIC_DEEP_SIGNAL_LOWER = [term.lower() for term in PUBLIC_DEEP_SIGNAL_TERMS]

INTERNAL_LOW_VALUE_NEWS_TERMS = [
    'detained in', 'drug trafficking detained', 'suspects in', 'viral',
    'marriage proposal', 'social media', 'video of', 'heartfelt',
    'regular meeting', 'met with', 'receives the minister',
    'consul', 'consulate', 'commemorative coin', 'commemorative coins',
    'donkey meat', 'banana', 'bananas', 'tropical fruit',
    'narcotic', 'narcotics', 'psychotropic', 'prison sentence',
    'courtesy call', 'courtesy meeting', 'paid a visit',
    'heat record', 'temperature record', 'record heat', 'record high',
    'heatwave', 'heat wave', 'weather forecast', 'air temperature',
    'working visit', 'state visit', 'official visit', 'arrived in',
    'pays a visit', 'on a visit to', 'visit to china', 'visit to russia',
    'is visiting', 'left for', 'departed for', 'holds talks with',
    '被拘留', '嫌疑人', '贩毒', '走红', '求婚', '社交媒体', '例会', '会见',
    '领事', '总领事', '纪念币', '驴肉', '香蕉', '热带水果',
    '麻醉药品', '精神药物', '礼节性', '拜会', '获刑', '入狱',
    '高温纪录', '气温纪录', '创纪录高温', '热浪', '天气预报', '气温达到',
    '工作访问', '国事访问', '正式访问', '抵达', '出访', '正在访问',
    'консул', 'генконсул', 'соотечественник', 'памятные монеты',
    'банан', 'наркотичес', 'психотроп', 'осужден',
    'температура', 'жара', 'рекорд', 'рабочий визит', 'государственный визит',
    'аптап', 'ауа температурасы', 'жұмыс сапары', 'мемлекеттік сапар',
]
INTERNAL_LOW_VALUE_NEWS_LOWER = [term.lower() for term in INTERNAL_LOW_VALUE_NEWS_TERMS]

STRICT_INTERNAL_LOW_VALUE_TERMS = [
    'consul', 'consulate', 'commemorative coin', 'commemorative coins',
    'donkey meat', 'banana', 'bananas', 'tropical fruit',
    'marriage proposal', 'sign language proposal', 'proposal went viral',
    'goes viral', 'viral on social media',
    'narcotic', 'narcotics', 'psychotropic',
    'regular meeting', 'receives the minister', 'met with the minister',
    'hosted the regular meeting', 'meeting of the minister',
    'heat record', 'temperature record', 'record heat', 'record high',
    'heatwave', 'heat wave', 'weather forecast', 'air temperature',
    'working visit', 'state visit', 'official visit',
    'esek', 'esektin', 'etin satqandar', 'есек', 'есект',
    '领事', '总领事', '纪念币', '驴肉', '香蕉', '热带水果',
    '手语求婚', '求婚', '风靡一时', '走红', '麻醉药品', '精神药物',
    '例会', '会见部长', '部长会晤',
    '高温纪录', '气温纪录', '创纪录高温', '热浪', '天气预报',
    '工作访问', '国事访问', '正式访问', '出访',
    'консул', 'генконсул', 'памятные монеты', 'банан',
    'наркотичес', 'психотроп',
    'температура', 'жара', 'рабочий визит', 'государственный визит',
    'аптап', 'ауа температурасы', 'жұмыс сапары', 'мемлекеттік сапар',
]
STRICT_INTERNAL_LOW_VALUE_LOWER = [term.lower() for term in STRICT_INTERNAL_LOW_VALUE_TERMS]

PUBLIC_CONVERSION_EXCLUDE_TERMS = [
    'flight', 'flights', 'airline', 'airlines', 'airport', 'direct flight',
    'xinjiang', 'urumqi',
    'attack', 'killed', 'violence', 'war', 'prison', 'jail', 'detention',
    'detained', 'convicted', 'coup', 'corruption', 'fraud', 'drug',
    'narcotics', 'terror', 'extremism', 'foreign agent', 'spying', 'spy',
    'surveillance', 'protest', 'opposition', 'religion', 'islam',
    'domestic violence', 'abuse', 'blocked', 'hacked', 'instagram',
    '袭击', '被杀', '暴力', '战争', '监禁', '拘留', '判刑', '政变',
    '腐败', '欺诈', '毒品', '恐怖', '极端', '外国代理人', '间谍',
    '监控', '抗议', '反对派', '宗教', '伊斯兰', '家暴', '封锁',
]
PUBLIC_CONVERSION_EXCLUDE_LOWER = [term.lower() for term in PUBLIC_CONVERSION_EXCLUDE_TERMS]

PUBLIC_CONVERTIBLE_INTERNAL_SOURCES = {
    'Kursiv Kazakhstan English', 'The Diplomat', 'Vlast.kz',
    'The Times of Central Asia', 'The Astana Times',
    'Caspian Policy Center RSS', 'Eurasian Research Institute',
}

NORMALIZED_PUBLIC_CONVERSION_TAGS = {'经济能源', '水资源气候'}
NORMALIZED_PUBLIC_CONVERSION_TOPICS = {
    '中间走廊与互联互通',
    '关键矿产与能源转型',
}
NORMALIZED_PUBLIC_CONVERSION_TERMS = [
    'trade', 'investment', 'deal pipeline', 'banking cooperation',
    'transport', 'corridor', 'logistics', 'rail', 'railway', 'port',
    'energy', 'renewable', 'green power', 'critical minerals', 'mining',
    '贸易', '投资', '银行合作', '交通', '走廊', '物流', '铁路', '港口',
    '能源', '可再生能源', '绿色电力', '关键矿产', '矿产',
]
NORMALIZED_PUBLIC_CONVERSION_LOWER = [term.lower() for term in NORMALIZED_PUBLIC_CONVERSION_TERMS]

def is_durable_research_grade(item):
    """Stricter gate for older material admitted through the long horizon."""
    age_days = item_age_days(item)
    if age_days is None:
        return False
    if age_days <= MAX_SLOW_PUBLICATION_AGE_DAYS:
        return True
    if item.get('source_tier', 3) > 2:
        return False
    if item.get('access_status') in {'paywalled', 'blocked'}:
        return False
    if is_public_simple_news(item) or is_institute_soft_content(item) or is_public_low_value(item):
        return False
    if not has_strong_central_asia_anchor(item):
        return False
    source_type = clean_text(item.get('source_type', '')).lower()
    content_type = clean_text(item.get('content_type', '')).lower()
    durable_forms = (
        'institution' in source_type or 'report' in source_type or
        'academic' in source_type or 'working paper' in content_type or
        'research' in content_type or 'policy' in content_type or
        'report' in content_type or 'journal' in content_type
    )
    if not durable_forms:
        return False
    summary = clean_text(item.get('summary', ''))
    word_count = int(item.get('word_count', 0) or 0)
    return len(summary) >= 120 or word_count >= 500


def is_long_term_research_item(item):
    """Return True for material outside the daily 30-day publication window."""
    age_days = item_age_days(item)
    return age_days is not None and age_days > MAX_SLOW_PUBLICATION_AGE_DAYS

def is_recent_item(item):
    source = item.get('source', '')
    age_days = item_age_days(item)
    if age_days is None:
        return source not in SPECIAL_DATE_REQUIRED_SOURCES
    if age_days < -1:
        return False
    if source in ACADEMIC_SOURCE_NAMES:
        # Daily academic discovery stays recent, but on an otherwise empty day
        # a previously unseen, peer-reviewed article may enter through the
        # durable backfill path below.
        max_age = (
            DURABLE_ACADEMIC_BACKFILL_DAYS
            if item.get('durable_backfill')
            else ACADEMIC_LOOKBACK_DAYS
        )
    elif source in DURABLE_PRESTIGE_DISCOVERY_SOURCES or item.get('source_type') == 'institution_publication':
        # Institutional archives are discovery surfaces, but the daily edition
        # still limits their materials to the current 30-day research window.
        max_age = DURABLE_RESEARCH_MAX_AGE_DAYS
    elif source in (set(PDF_REPORT_SOURCES) | REPORT_API_SOURCE_NAMES):
        # Institutional reports remain useful beyond the daily news cycle;
        # history/strategy/governance studies may be surfaced until they have
        # appeared in the digest or reached the durable-research horizon.
        max_age = DURABLE_RESEARCH_MAX_AGE_DAYS
    elif source in HIGH_SIGNAL_DEEP_SOURCES or is_deep_discovery_source(source):
        max_age = MAX_DEEP_ANALYSIS_AGE_DAYS
    else:
        max_age = MAX_ITEM_AGE_DAYS
    if age_days > max_age:
        return False
    if age_days > MAX_SLOW_PUBLICATION_AGE_DAYS and not is_durable_research_grade(item):
        return False
    return True

def is_new_discovery_item(item):
    """Material newly discovered in the rolling window, not necessarily published today."""
    if clean_text(item.get('date_precision', '')).lower() in {'year', 'month'}:
        return False
    item_date = parse_item_published_date(item)
    if not item_date:
        return False
    age_days = (TODAY - item_date).days
    return -1 <= age_days <= NEW_DISCOVERY_LOOKBACK_DAYS

def item_content_text(item):
    return strip_source_boilerplate(
        item.get('title', '') + ' ' +
        item.get('summary', '') + ' ' +
        link_relevance_text(item.get('link', ''))
    ).lower()

STRONG_CA_ANCHOR_TERMS = [
    'central asia', 'kazakhstan', 'uzbekistan', 'kyrgyzstan', 'kyrgyz republic', 'tajikistan',
    'turkmenistan', 'astana', 'almaty', 'tashkent', 'bishkek', 'dushanbe',
    'ashgabat', 'tokayev', 'mirziyoyev', 'rahmon', 'japarov',
    'middle corridor', 'trans-caspian', 'transcaspian', 'caspian corridor', 'caspian sea',
    'titr', 'fergana', 'aral sea', 'amu darya', 'syr darya',
    '中亚', '哈萨克斯坦', '乌兹别克斯坦', '吉尔吉斯斯坦', '塔吉克斯坦', '土库曼斯坦',
    '中间走廊', '跨里海',
    'казахстан', 'узбекистан', 'кыргызстан', 'киргизия', 'таджикистан', 'туркменистан',
    'средний коридор', 'транскаспий',
    'қазақстан', 'өзбекстан', 'қырғызстан', 'тәжікстан', 'түрікменстан',
    'астана', 'алматы', 'ташкент', 'бішкек', 'душанбе', 'ашхабад',
    'qozogʻiston', "qozog'iston", 'qozogiston', 'oʻzbekiston', "o'zbekiston", 'ozbekiston',
    'qirgʻiziston', "qirg'iziston", 'qirgiziston', 'tojikiston', 'turkmaniston',
    'toshkent', 'bishkek', 'dushanbe', 'ashxobod',
    'Казакстан', 'Кыргызстан', 'Тажикстан', 'Түркмөнстан', 'Бишкек',
    'Қазоқистон', 'Ӯзбекистон', 'Қирғизистон', 'Тоҷикистон', 'Туркманистон',
    # Uzbek Cyrillic names (Ў, not the Tajik Ӯ above) and Tajik "Узбекистон".
    # Before 2026-11-01 "Тошкент" anchored only through the bare "ош" substring.
    'Тошкент', 'Ўзбекистон', 'Қозоғистон', 'Тожикистон', 'Фарғона', 'Узбекистон',
    'Gazagystan', 'Özbegistan', 'Gyrgyzystan', 'Täjigistan', 'Aşgabat',
]
# Uzbek Latin writes the o'/g' letters with U+02BB, a straight quote, curly
# quotes or U+02BC depending on the site; Spot and Kun.uz use U+2018.
UZBEK_APOSTROPHE_CHARS = ('\u02bb', "'", '\u2018', '\u2019', '\u02bc')

def with_apostrophe_variants(terms):
    """Append every apostrophe spelling of terms that contain one.

    Existing entries, including duplicates, are kept in place because the
    full-text mention counter sums over this list.
    """
    expanded = list(terms)
    present = set(expanded)
    for term in terms:
        marks = [mark for mark in UZBEK_APOSTROPHE_CHARS if mark in term]
        if not marks:
            continue
        for variant_mark in UZBEK_APOSTROPHE_CHARS:
            variant = term
            for mark in marks:
                variant = variant.replace(mark, variant_mark)
            if variant not in present:
                expanded.append(variant)
                present.add(variant)
    return expanded

STRONG_CA_ANCHOR_LOWER = with_apostrophe_variants([term.lower() for term in STRONG_CA_ANCHOR_TERMS])
# "Ош" (Osh) is too short for substring matching: "ошибки", "отношения" and
# "хорошо" contain it. It must stand alone, optionally with a Russian or Kyrgyz
# case ending or the adjective "ошский". Tajik/Uzbek "ош" (food, pilaf) still
# matches; that ambiguity is accepted.
CA_ANCHOR_OSH_RE = re.compile(
    r'(?<!\w)ош(?:а|у|е|ем|ом|ко|то|ту|тон|тун|тогу|ск\w*)?(?!\w)',
    re.UNICODE,
)

def text_has_strong_ca_anchor(text):
    """Shared Central Asia anchor test for already lowercased text."""
    text = text or ''
    return (
        any(term in text for term in STRONG_CA_ANCHOR_LOWER)
        or bool(CA_ANCHOR_OSH_RE.search(text))
    )

def has_strong_central_asia_anchor(item):
    # Uses the shared lowercased table. The former private copy compared
    # mixed-case entries ("Бишкек", "Тоҷикистон") with lowercased text, so
    # they never matched. Broad "Eurasia + Iran/Afghanistan" or Caucasus-only
    # framing is still not enough: only named Central Asian places, leaders,
    # corridors or the region itself count.
    return text_has_strong_ca_anchor(item_content_text(item))

HIGH_VALUE_LOCAL_ECON_TERMS = [
    'critical mineral', 'rare earth', 'tungsten', 'uranium', 'copper', 'lithium',
    'gold', 'mining', 'mine', 'deposit', 'processing plant', 'supply chain',
    'middle corridor', 'trans-caspian', 'caspian', 'transport corridor',
    'railway', 'pipeline', 'port', 'logistics', 'hydropower', 'water',
    'wind farm', 'renewable energy', 'solar', 'oil', 'gas', 'exports to',
    'sanctions', 'remittance', 'labor migration', 'eaeu', 'sco',
    '关键矿产', '稀土', '钨', '铀', '铜', '锂', '黄金', '矿', '供应链',
    '中间走廊', '跨里海', '运输走廊', '铁路', '管道', '港口', '水电',
    '风电', '可再生能源', '石油', '天然气', '劳务移民', '侨汇',
]
HIGH_VALUE_LOCAL_ECON_LOWER = [term.lower() for term in HIGH_VALUE_LOCAL_ECON_TERMS]

def has_high_value_local_econ_signal(item):
    text = item_content_text(item)
    for term in HIGH_VALUE_LOCAL_ECON_LOWER:
        if re.fullmatch(r'[a-z0-9]+', term):
            if re.search(r'\b' + re.escape(term) + r'\b', text):
                return True
        elif term in text:
            return True
    return False

def count_terms(text, terms):
    count = 0
    for term in terms:
        term = str(term or '').strip().lower()
        if not term:
            continue
        if re.fullmatch(r'[a-z0-9][a-z0-9 -]*', term):
            if re.search(r'(?<![a-z0-9])' + re.escape(term) + r'(?![a-z0-9])', text):
                count += 1
        elif term in text:
            count += 1
    return count

COUNTRY_ASSESSMENT_EXPLICIT_TERMS = [
    'country assessment', 'country report', 'country profile', 'country overview',
    'national assessment', 'political landscape', 'media landscape',
    'human rights assessment', 'state of democracy', 'state of human rights',
    'freedom in the world', 'nations in transit', 'transformation index',
    'world report', 'retreating rights', 'rights in retreat',
    '综合国情', '国家形势', '国情评估', '国家评估', '国家概况',
    '政治图景', '媒体生态', '人权评估', '民主状况', '权利状况',
    'страновой доклад', 'обзор страны', 'политический ландшафт',
]
COUNTRY_ASSESSMENT_BREADTH_TERMS = [
    'political system', 'political change', 'governance', 'democracy',
    'human rights', 'civil liberties', 'rule of law', 'media freedom',
    'civil society', 'state capacity', 'economy', 'society', 'transformation',
    'current situation', '政治制度', '政治变迁', '治理', '民主', '人权',
    '公民自由', '法治', '媒体自由', '公民社会', '国家能力', '经济', '社会',
]

def item_country_labels(item):
    text = item_content_text(item)
    labels = []
    for label, terms in COUNTRY_TAGS.items():
        if label == '阿富汗关联':
            continue
        if count_terms(text, [term.lower() for term in terms]) > 0:
            labels.append(label)
    return labels

def is_country_assessment_item(item):
    """Recognize single-country panoramic research beyond title format labels."""
    if not has_strong_central_asia_anchor(item):
        return False
    if item.get('country_assessment') is True or item.get('source') in COUNTRY_ASSESSMENT_SOURCE_NAMES:
        return True
    countries = item_country_labels(item)
    if len(countries) != 1:
        return False
    text = item_content_text(item)
    title = item_title_text(item)
    if count_terms(text, COUNTRY_ASSESSMENT_EXPLICIT_TERMS) > 0:
        return True
    introductory_title = (
        'introduction' in title or 'introducing ' in title
        or 'spotlight on' in title or '聚焦' in title or '导论' in title
    )
    breadth = count_terms(text, COUNTRY_ASSESSMENT_BREADTH_TERMS)
    return introductory_title and breadth >= 2

def research_topic_matches(item):
    text = item_content_text(item)
    matches = []
    for topic in RESEARCH_TOPIC_TERMS_LOWER:
        hit_count = count_terms(text, topic['terms'])
        if hit_count > 0:
            matches.append({
                'label': topic['label'],
                'weight': topic['weight'],
                'hits': hit_count,
            })
    matches.sort(key=lambda match: (-match['weight'], -match['hits'], match['label']))
    return matches

def research_topic_score(item):
    matches = research_topic_matches(item)
    if not matches:
        return 0
    score = 0
    for index, match in enumerate(matches[:3]):
        score += max(0, match['weight'] - index * 12) + min(match['hits'], 4) * 4
    return score

def text_contains_risk_term(text, term):
    if re.fullmatch(r'[a-z0-9][a-z0-9 -]*', term):
        return bool(re.search(r'(?<![a-z0-9])' + re.escape(term) + r'(?![a-z0-9])', text))
    return term in text

def publication_risk_terms(item):
    text = item_content_text(item)
    return [term for term in PUBLICATION_RISK_LOWER if text_contains_risk_term(text, term)]

def is_high_grade_risk_research(item):
    """Allow substantive political/security research through the public gate.

    Risk vocabulary describes a subject, not its scholarly value. This keeps
    formal reports, peer-reviewed work and verified long-form analysis while
    continuing to reject incident reporting and sensational event copy.
    """
    if is_public_low_value(item) or is_public_simple_news(item):
        return False
    if is_thin_analytical_news(item) or is_event_or_conference_announcement(item):
        return False
    source = item.get('source', '')
    source_tier = int(item.get('source_tier', 3) or 3)
    credible_form = (
        source in (set(PDF_REPORT_SOURCES) | REPORT_API_SOURCE_NAMES | ACADEMIC_SOURCE_NAMES)
        or item.get('source_type') in {'institution_publication', 'academic_paper', 'top_tier_media_discovery'}
        or is_top_tier_media_item(item)
        or is_trusted_deep_discovery_item(item)
    )
    if not credible_form or source_tier > 2:
        return False
    evidence_length = max(
        int(item.get('word_count', 0) or 0),
        len(clean_text(item.get('summary', ''))),
    )
    if evidence_length < 160:
        return False
    return (
        is_strict_deep_public_item(item)
        or is_substantive_policy_document(item)
        or (is_academic_item(item) and item.get('academic_quality') is True)
    )

def is_publication_risky(item):
    if not WECHAT_SAFE_MODE:
        return False
    risk_terms = publication_risk_terms(item)
    high_grade_research = is_high_grade_risk_research(item)
    # Outlet identity is never a blanket exclusion. A source with a strong
    # research product is assessed by document quality, not by its beat.
    if item.get('source') in PUBLICATION_RISK_SOURCES and not high_grade_research:
        return True
    if not risk_terms:
        return False
    if item.get('source') in REPORT_API_SOURCE_NAMES and set(risk_terms) <= {'threat', 'pressure'}:
        return False
    hard_terms = [term for term in risk_terms if term in HARD_PUBLICATION_RISK_LOWER]
    soft_terms = [term for term in risk_terms if term not in HARD_PUBLICATION_RISK_LOWER]
    # High-grade analysis can address difficult subjects. The public gate is
    # concerned with research form and evidentiary depth, not topic avoidance.
    if high_grade_research:
        return False
    # Incident-driven or sensational hard-risk material stays out.
    if hard_terms:
        return True
    # Soft risk (war/afghanistan/sanctions/etc.): allow research-grade deep items,
    # and trusted discovery long-form once original page evidence is available.
    # Non-deep soft-risk news remains internal.
    if soft_terms:
        try:
            if is_research_grade_public_item(item):
                return False
            if (
                is_trusted_deep_discovery_item(item)
                and is_deep_item(item)
                and not is_thin_analytical_news(item)
                and has_strong_central_asia_anchor(item)
                and item.get('core_score', 0) >= 1
                and (
                    item.get('word_count', 0) >= 900
                    or len(clean_text(item.get('summary', ''))) >= 160
                )
                and (
                    item.get('research_score', 0)
                    + item.get('depth_term_score', 0)
                    + item.get('policy_data_score', 0)
                ) >= 2
            ):
                return False
        except Exception:
            pass
        return True
    return False

def is_public_low_value(item):
    text = item_content_text(item)
    if is_non_research_notice(item):
        return True
    if is_non_research_feature(item):
        return True
    if is_generic_item(item):
        return True
    if is_education_promotion(item):
        return True
    if is_news_aggregation_item(item):
        return True
    # Short English tokens need word boundaries so "rain" does not hit "constraints".
    for term in PUBLIC_LOW_VALUE_LOWER:
        if text_contains_risk_term(text, term):
            return True
    return False

def is_event_preview_or_diplomatic_blurb(item):
    """Congress previews, visit/partnership statements, UN agency press releases."""
    title = item_title_text(item)
    summary = clean_text(item.get('summary', ''))
    surface = (title + ' ' + summary[:500]).lower()
    link = (item.get('link') or '').lower()
    source = item.get('source', '') or ''
    publisher = deep_discovery_publisher(source) if is_deep_discovery_source(source) else clean_text(source).lower()

    # Explicit research framing can still pass later gates.
    if any(term in title for term in STRICT_DEEP_FORMAT_LOWER):
        if not re.search(r'\b(congress|conference|exhibition|expo|forum)\b.*\b(to |will )', title, flags=re.I):
            # Keep true analyses even if partnership appears in body.
            if '/press-release' not in link and '/press_releases' not in link:
                return False

    # UN / IFI press-release pages are almost never research-grade for this digest.
    if '/press-release' in link or '/press_releases' in link or '/media-centre/' in link:
        return True
    if any(term in publisher for term in ['unicef', 'undp', 'unhcr', 'who ', 'world health organization']):
        return True

    event_patterns = [
        r'\b(congress|conference|summit|forum|exhibition|expo|roundtable)\b.*\b(to |will |highlights?|to be held|opens?|opening|set to)\b',
        r'\b(to highlight|will highlight|set to host|to be held|will host|to convene)\b',
        r'\b(mining congress|metallurgy congress|amm 20\d{2}|business forum)\b',
        r'\b(leaders?|presidents?|prime ministers?|ministers?)\b.*\b(to attend|attend|attending|participate|take part)\b.*\b(summit|conference|forum)\b',
        r'\b(to attend|attend|attending)\b.*\b(summit|conference|forum)\b',
        r'大会|展览会|论坛将|将于.*举行|将强调|开幕在即',
    ]
    diplomatic_patterns = [
        r'\bcommit(s|ted)? to (developing |expanding )?(a )?(strategic )?partnership\b',
        r'\b(strategic partnership|mutual political trust|joint statement|issued a statement)\b',
        r'\b(on a visit|working visit|state visit|official visit)\b',
        r'\b(president|minister|premier)\b.*\b(visits?|visited|meets?|met|holds talks|held talks)\b',
        r'\b(visits?|visited|meets?|met|holds talks|held talks)\b.*\b(president|minister|premier)\b',
        r'承诺.*伙伴|发展战略伙伴|建立.*伙伴关系|发表.*声明|工作访问|国事访问|举行会谈',
    ]
    for pattern in event_patterns + diplomatic_patterns:
        if re.search(pattern, surface, flags=re.I):
            # Explanatory long-read titles may still be research.
            if re.search(r'\b(why|how|implications?|limits of|double game|vulnerability|what .* means)\b', title, flags=re.I):
                continue
            if '?' in title and len(title) > 40:
                continue
            return True
    return False

def is_public_simple_news(item):
    """Plain news/deal/visit/personnel blurbs that must not fill the public digest."""
    if is_public_low_value(item) or is_news_aggregation_item(item):
        return True
    if is_thin_analytical_news(item) or is_official_activity_news(item) or is_institute_soft_content(item):
        return True
    # Event previews / diplomatic statements never fill public, even from specialist outlets.
    if is_event_preview_or_diplomatic_blurb(item):
        return True
    if is_transport_safety_news(item):
        return True
    # Specialist CA research outlets: substantive pieces are not simple news.
    if specialist_relaxed_longform_ok(item):
        return False
    title = item_title_text(item)
    text_all = item_content_text(item)
    # Explicit research framing survives.
    if any(term in title for term in STRICT_DEEP_FORMAT_LOWER):
        return False
    simple_title_patterns = [
        r'\b(signs?|signed)\b.*\b(deal|agreement|protocol|mou|memorandum)\b',
        r'\b(expands?|expanding|expanded)\b.*\b(ties|relations|cooperation)\b',
        r'\b(keeps? building|builds?|building)\b.*\b(trade|connection|link|ties)\b',
        r'\b(appointed|appointment|named|nominated)\b',
        r'\b(launch|launches|launched)\b.*\b(flight|route|service)\b',
        r'\b(direct flight|air route|air link)\b',
        r'\b(working visit|state visit|official visit|on a visit)\b',
        r'\b(holds? talks?|held talks?|trade talks)\b',
        r'\b(aid|medicine|medical cooperation)\b.*\b(trade talks|talks)\b',
        r'\bcommit(s|ted)? to\b.*\bpartnership\b',
        r'\b(congress|conference|exhibition)\b.*\b(to highlight|will|to be held)\b',
        r'任命|出任|直飞|通航|签署.*协议|扩大.*关系|工作访问|国事访问|发展战略伙伴',
    ]
    for pattern in simple_title_patterns:
        if re.search(pattern, title, flags=re.I):
            return True
    # Media-style discovery/news outlets: require strict deep signals for public.
    source = item.get('source', '')
    publisher = deep_discovery_publisher(source) if is_deep_discovery_source(source) else source.lower()
    is_media = (
        item.get('source_type') != 'institution_publication'
        and any(term in publisher for term in MEDIA_STYLE_DEEP_PUBLISHERS_LOWER)
    )
    if is_media:
        summary_len = len(clean_text(item.get('summary', '')))
        has_format = any(term in title + ' ' + clean_text(item.get('summary', '')).lower() for term in STRICT_DEEP_FORMAT_LOWER)
        explanatory = bool(re.search(r'\b(why|how|what|implications?|highlights?|exposes?|vulnerable|contest|double game|limits of)\b', title, flags=re.I)) or '?' in title
        longform = item.get('word_count', 0) >= 1200 and summary_len >= 160
        if not (has_format or (explanatory and summary_len >= 160) or longform):
            # Short deal/event blurbs from media discovery stay out of public.
            if item.get('research_score', 0) < 2 or summary_len < 180:
                return True
    # Pure personnel/local appointment blurbs.
    if any(term in title for term in ['akim', 'minister of', 'deputy prime', 'governor']):
        if item.get('research_score', 0) < 2 and item.get('depth_term_score', 0) < 1:
            return True
    return False

def is_news_aggregation_item(item):
    title = clean_title(item.get('title', '')).lower()
    text = item_content_text(item)
    if re.search(r'\bazatnews\b|/azatnews-', title + ' ' + item.get('link', ''), re.I):
        return True
    # Programme descriptions often concatenate several unrelated headlines.
    segments = re.split(r'[|｜]', clean_text(item.get('summary', '')))
    bibliographic_fields = re.search(r'\b(?:authors?|mentors?)\s*[:：]|\babstract\b',
                                     item.get('summary', ''), re.I)
    if (not is_academic_item(item) and not bibliographic_fields
            and int(item.get('word_count', 0) or 0) < 200
            and sum(len(segment.strip()) >= 15 for segment in segments) >= 3):
        return True
    return any(term in title or term in text for term in PUBLIC_NEWS_AGGREGATION_LOWER)

def has_public_deep_signal(item):
    text = item_content_text(item)
    if any(term in text for term in PUBLIC_DEEP_SIGNAL_LOWER):
        return True
    if item.get('depth_term_score', 0) >= 1:
        return True
    if item.get('research_score', 0) >= 2:
        return True
    if item.get('source') in (set(PDF_REPORT_SOURCES) | REPORT_API_SOURCE_NAMES | set(MEETING_MINUTES_SOURCES) | ACADEMIC_SOURCE_NAMES):
        return True
    return False

def is_deep_discovery_source(source):
    return (source or '').startswith('Deep Discovery: Google News')

INSTITUTION_PUBLICATION_HOSTS = {
    (urllib.parse.urlparse(url).hostname or '').removeprefix('www.')
    for source, url in PDF_REPORT_SOURCES.items() if source in INSTITUTION_SOURCE_REGISTRY
}


def is_report_grade_item(item):
    source = item.get('source', '')
    if source in COUNTRY_ASSESSMENT_SOURCE_NAMES or is_country_assessment_item(item):
        return has_strong_central_asia_anchor(item)
    if source in (set(PDF_REPORT_SOURCES) | REPORT_API_SOURCE_NAMES):
        # PDF/report sources still need title/link-level Central Asia relevance.
        title_link = (item_title_text(item) + ' ' + link_relevance_text(item.get('link', ''))).lower()
        if source in REPORT_API_SOURCE_NAMES:
            return True
        return text_has_strong_ca_anchor(title_link)
    link_path = urllib.parse.urlparse(item.get('link', '')).path.lower()
    formal_publication_paths = ['/papers/', '/policy-brief', '/working-paper', '/reports/']
    if source in (DEEP_ANALYSIS_SOURCES | CENTRAL_ASIA_SPECIALIST_SOURCES) or is_deep_discovery_source(source):
        text = item_content_text(item)
        host = (urllib.parse.urlparse(item.get('link', '')).hostname or '').removeprefix('www.')
        # Institutional RSS may lack source_type metadata. A first-party host
        # plus a publication-series label preserves those original briefs.
        primary_series = host in INSTITUTION_PUBLICATION_HOSTS and re.search(
            r'\b(?:policy brief|working paper|research paper|annual report|country report)\b',
            item_title_text(item) + ' ' + clean_text(item.get('summary', ''))[:160].lower(),
        )
        if has_strong_central_asia_anchor(item) and (
            (item.get('source_type') == 'institution_publication'
             and any(term in text for term in REPORT_CLASSIFICATION_LOWER))
            or primary_series
            or any(path in link_path for path in formal_publication_paths)
        ):
            return True
    return False

def item_title_text(item):
    return clean_title(item.get('title', '')).lower()

def is_institute_soft_content(item):
    """Institutional PR, event notices and soft lifestyle posts from policy institutes."""
    source = item.get('source', '')
    institute_sources = LOCAL_POLICY_INSTITUTE_SOURCES | {
        'KISI KazISS RSS', 'KISI KazISS Analytics', 'NISI Kyrgyzstan',
        'Tajik CSR Analytical Articles',
    }
    if source not in institute_sources and 'KazISS' not in source and 'KISI' not in source:
        return False
    title = item_title_text(item)
    soft_title_terms = [
        'mom, who is', 'participated in', 'met with', 'made a speech',
        'presented expert', 'discussed', 'visited', 'hosted', 'welcomed',
        'roundtable announcement', 'congratulations', 'anniversary',
        'interactive survey', 'interactive poll', 'survey results', 'poll results',
        '参加', '会见', '发表讲话', '访问', '祝贺',
    ]
    if any(term in title for term in soft_title_terms):
        # Keep only if clearly a research product.
        if not any(term in title for term in STRICT_DEEP_FORMAT_LOWER):
            return True
    return False

def is_official_activity_news(item):
    source = item.get('source', '')
    if (
        source not in OFFICIAL_POLICY_SOURCES
        and source not in MEETING_MINUTES_SOURCES
        and source not in LOCAL_POLICY_INSTITUTE_SOURCES
    ):
        return False
    title = item_title_text(item)
    if any(term in title for term in SUBSTANTIVE_POLICY_DOCUMENT_LOWER):
        return False
    return any(term in title for term in OFFICIAL_ACTIVITY_TITLE_LOWER)

def is_substantive_policy_document(item):
    source = item.get('source', '')
    if (
        source not in OFFICIAL_POLICY_SOURCES
        and source not in MEETING_MINUTES_SOURCES
        and source not in LOCAL_POLICY_INSTITUTE_SOURCES
    ):
        return False
    if is_official_activity_news(item):
        return False
    title = item_title_text(item)
    return (
        any(term in title for term in SUBSTANTIVE_POLICY_DOCUMENT_LOWER)
        and item.get('policy_data_score', 0) >= 1
        and (has_strong_central_asia_anchor(item) or source in NATIONAL_OFFICIAL_SOURCES)
    )

def deep_discovery_publisher(source):
    if not is_deep_discovery_source(source):
        return ''
    if '｜' in source:
        return clean_text(source.split('｜', 1)[-1]).lower()
    if '|' in source:
        return clean_text(source.split('|', 1)[-1]).lower()
    return ''


SOURCE_KEY_ALIASES = {
    'times of central asia': 'the times of central asia',
    'the times of central asia': 'the times of central asia',
    'the diplomat asia pacific': 'the diplomat',
    'the diplomat central asia': 'the diplomat',
    'the diplomat china central asia': 'the diplomat',
    'central asia program wilson center': 'central asia program',
    'kisi kaziss analytics': 'kisi kaziss',
    'kisi kaziss': 'kisi kaziss',
    'kazakhstan institute for strategic studies': 'kisi kaziss',
    'dialogue earth web': 'dialogue earth',
    'third pole': 'the third pole',
    'the third pole': 'the third pole',
    'radio free europe radio liberty': 'rfe rl',
    'rfe rl central asia': 'rfe rl',
    'observer research foundation': 'orfonline',
    'orfonline org': 'orfonline',
    'central asia caucasus analyst': 'central asia caucasus analyst',
    'cacianalyst': 'central asia caucasus analyst',
}


def canonical_source_name(source):
    text = clean_text(source or '').lower()
    text = text.replace('&', ' and ')
    text = re.sub(r'[^a-z0-9а-яё\u4e00-\u9fff]+', ' ', text, flags=re.IGNORECASE)
    text = re.sub(r'\s+', ' ', text).strip()
    text = re.sub(r'\s+(rss|web|english)$', '', text).strip()
    return SOURCE_KEY_ALIASES.get(text, text)


def is_academic_item(item):
    return item.get('source', '') in ACADEMIC_SOURCE_NAMES or item.get('academic_quality') is True


def public_source_key(item):
    """Canonical publisher/venue identity used for diversity and source caps."""
    if is_academic_item(item):
        venue = canonical_source_name(item.get('academic_venue', ''))
        provider = canonical_source_name(item.get('source', ''))
        return 'academic:' + (venue or provider or 'unknown')
    source = item.get('source', '')
    publisher = deep_discovery_publisher(source)
    canonical = canonical_source_name(publisher or source)
    return 'source:' + (canonical or 'unknown')


def published_ordinal(item):
    date_value = parse_item_published_date(item)
    if date_value:
        return date_value.toordinal()
    year = parse_item_publication_year(item)
    return year * 366 if year else 0


def research_freshness_bucket(item):
    """Prefer recent qualified research without excluding durable older work."""
    date_value = parse_item_published_date(item)
    if not date_value:
        return 0
    age_days = (TODAY - date_value).days
    if age_days < 0:
        return 0
    if age_days <= 30:
        return 4
    if age_days <= 365:
        return 3
    if age_days <= 3 * 365:
        return 2
    return 1


def mechanism_reading_for_item(item):
    """Use only the current title-consistent gate summary for ranking hints."""
    summary = clean_rss_summary_html(item.get('summary', ''))
    if summary_context_mismatch(item.get('title', ''), summary):
        return {}
    return mechanism_reading_evidence(summary)


def research_selection_sort_key(item, prestige=0):
    """A bounded reading preference; anchors, recency and gates are unchanged."""
    bonus = mechanism_reading_for_item(item).get('ranking_bonus', 0)
    return (
        *same_day_anchor_sort_key(item),
        -research_freshness_bucket(item),
        -(item.get('priority_score', 0) + bonus),
        -item.get('depth_score', 0),
        -prestige,
        -int(item.get('word_count', 0) or 0),
        -item.get('kw_score', 0),
        -published_ordinal(item),
        clean_text(item.get('source', '')).lower(),
        clean_text(item.get('title', '')).lower(),
        normalize_history_link(item.get('link', '')).lower(),
    )


def same_run_variant_score(item):
    """Prefer the richest copy when the same article arrives through several paths."""
    summary_len = len(clean_text(item.get('summary', '')))
    return (
        1 if has_verifiable_publication_time(item) else 0,
        1 if not is_google_news_url(item.get('link', '')) else 0,
        min(summary_len, 500),
        int(item.get('word_count', 0) or 0),
        1 if clean_text(item.get('content_type', '')) else 0,
        item.get('research_score', 0) + item.get('depth_term_score', 0) + item.get('policy_data_score', 0),
    )


def diversify_ranked_items(
    items,
    limit,
    min_unique_sources=0,
    max_per_source=MAX_PUBLIC_ITEMS_PER_SOURCE,
    max_academic_items=None,
    max_per_academic_venue=MAX_PUBLIC_ITEMS_PER_ACADEMIC_VENUE,
):
    """Keep ranking order while reserving space for distinct real publishers."""
    if limit <= 0:
        return []
    ranked = list(items or [])
    selected = []
    selected_keys = set()
    source_counts = {}
    academic_count = 0

    def can_add(item):
        nonlocal academic_count
        item_key = normalize_key(item)
        if not item_key or item_key in selected_keys:
            return False
        source_key = public_source_key(item)
        source_limit = max_per_source
        if is_academic_item(item):
            source_limit = min(source_limit, max_per_academic_venue)
            if max_academic_items is not None and academic_count >= max_academic_items:
                return False
        if source_counts.get(source_key, 0) >= source_limit:
            return False
        selected.append(item)
        selected_keys.add(item_key)
        source_counts[source_key] = source_counts.get(source_key, 0) + 1
        if is_academic_item(item):
            academic_count += 1
        return True

    unique_target = min(max(0, min_unique_sources), limit)
    if unique_target:
        for item in ranked:
            if len(source_counts) >= unique_target or len(selected) >= limit:
                break
            if source_counts.get(public_source_key(item), 0) > 0:
                continue
            can_add(item)

    for item in ranked:
        if len(selected) >= limit:
            break
        can_add(item)
    return selected

def extend_public_shortfall(selected, eligible, minimum=MIN_PUBLIC_RECOMMENDATIONS):
    """Add at most one extra item per authority when a deep-only pool is short."""
    result = list(selected or [])
    if len(result) >= minimum:
        return result
    selected_keys = {normalize_key(item) for item in result}
    source_counts = {}
    academic_count = 0
    for item in result:
        source_key = public_source_key(item)
        source_counts[source_key] = source_counts.get(source_key, 0) + 1
        if is_academic_item(item):
            academic_count += 1
    for item in eligible or []:
        if len(result) >= minimum:
            break
        item_key = normalize_key(item)
        if not item_key or item_key in selected_keys:
            continue
        if source_counts.get(public_source_key(item), 0) >= SHORTFALL_MAX_PUBLIC_ITEMS_PER_SOURCE:
            continue
        if is_academic_item(item) and academic_count >= MAX_PUBLIC_ACADEMIC_ITEMS:
            continue
        result.append(item)
        selected_keys.add(item_key)
        source_key = public_source_key(item)
        source_counts[source_key] = source_counts.get(source_key, 0) + 1
        if is_academic_item(item):
            academic_count += 1
    return result

def is_trusted_deep_discovery_item(item):
    source = item.get('source', '')
    if not is_deep_discovery_source(source):
        return False
    publisher = deep_discovery_publisher(source)
    if not publisher:
        return False
    return DEEP_DISCOVERY_TRUSTED_MATCHER(publisher)


def is_thin_analytical_news(item):
    """Specialized news/event blurbs that look topical but are not deep analysis."""
    if is_incident_report_about_research(item):
        return True
    title = item_title_text(item)
    text = item_content_text(item)
    if any(term in title for term in STRICT_DEEP_FORMAT_LOWER):
        return False
    if any(term in title for term in THIN_ANALYTICAL_NEWS_TITLE_LOWER):
        return True
    # Short deal/meeting style headlines without analysis framing.
    thin_event_patterns = [
        r'\bholds?\b.*\b(dialogue|talks|meeting)\b',
        r'\b(signs?|signed)\b.*\b(deal|agreement|protocol|mou)\b',
        r'\b(ambassador|minister|officials?)\b.*\b(urges?|calls?|meets?)\b',
        r'\b(enterprise|company|venture)\b.*\b(progress|advances?)\b',
        r'\b(congress|conference|exhibition)\b.*\b(highlight|to be held|will host)\b',
        r'\bcommit(s|ted)? to\b.*\bpartnership\b',
    ]
    for pattern in thin_event_patterns:
        if re.search(pattern, title):
            return True
    # Media discovery/specialist items need either explicit deep framing
    # or explanatory longform signals; plain deal/meeting news stays out.
    source = item.get('source', '')
    publisher = deep_discovery_publisher(source) if is_deep_discovery_source(source) else source.lower()
    is_media_style = (
        item.get('source_type') != 'institution_publication'
        and any(term in publisher for term in MEDIA_STYLE_DEEP_PUBLISHERS_LOWER)
    )
    if is_media_style and not any(term in title for term in STRICT_DEEP_FORMAT_LOWER):
        summary_len = len(clean_text(item.get('summary', '')))
        explanatory = bool(re.search(r'\b(why|how|what|will|whether|implications?|highlights?|exposes?|vulnerable|vulnerability|fallout|contest|double game)\b', title)) or '?' in title
        strong_enough = (
            item.get('research_score', 0) >= 2
            and summary_len >= 160
        ) or (
            item.get('depth_term_score', 0) >= 1
            and item.get('research_score', 0) >= 1
            and summary_len >= 160
        )
        explanatory_enough = (
            explanatory
            and item.get('research_score', 0) >= 1
            and summary_len >= 140
        )
        structural_enough = (
            summary_len >= 180
            and item.get('core_score', 0) >= 1
            and any(term in title + ' ' + text for term in [
                'corridor', 'trade route', 'structural', 'vulnerability',
                'geograph', 'strategy', 'strategic', 'fallout', 'contest',
                '走廓', '通道', '结构性', '战略',
            ])
        )
        if not (strong_enough or explanatory_enough or structural_enough):
            return True
    return False


def is_incident_report_about_research(item):
    """A police investigation or news citing a study is not the research itself."""
    source = item.get('source', '')
    if (
        is_academic_item(item)
        or item.get('source_type') == 'institution_publication'
        or source in (set(PDF_REPORT_SOURCES) | REPORT_API_SOURCE_NAMES)
    ):
        return False
    title = item_title_text(item)
    police_incident = re.search(
        r'\bpolice\b.{0,70}\b(?:launch|open|begin)\w*\b.{0,40}\binvestigation\b|'
        r'полици\w*.{0,70}(?:расследован|уголовн)|警方.{0,30}(?:调查|立案)',
        title,
    )
    cited_study_incident = (
        re.search(r'\b(?:study|report)\b|исследован|研究|报告', title)
        and re.search(
            r'\b(?:hackers?|cyberattack)\b.{0,60}\b(?:attack\w*|hit|hack\w*)\b|'
            r'хакер\w*.{0,60}атакова\w*|黑客.{0,30}攻击',
            title,
        )
    )
    research_release = re.search(
        r'\b(?:study|report|assessment)\s+(?:identifies|finds|shows|reveals|warns|says)\b|'
        r'\b(?:delivers?|releases?|publishes?|presents?)\s+(?:a |new |the )*(?:study|report|assessment)\b',
        title,
    )
    own_analysis = (
        int(item.get('word_count', 0) or 0) >= 900
        and re.search(r'\b(?:analysis|why|how|implications)\b', title)
        and int(item.get('research_score', 0) or 0) >= 2
    )
    return bool(police_incident or cited_study_incident or (research_release and not own_analysis))


def has_original_depth_evidence(item):
    """Require substantive page evidence before treating a discovery as research."""
    source = item.get('source', '')
    summary_len = len(clean_text(item.get('summary', '')))
    word_count = int(item.get('word_count', 0) or 0)
    if source in ACADEMIC_SOURCE_NAMES or item.get('source_type') == 'academic_paper':
        return summary_len >= 120 or word_count >= 500
    if source in (set(PDF_REPORT_SOURCES) | REPORT_API_SOURCE_NAMES | set(MEETING_MINUTES_SOURCES)):
        return summary_len >= 120 or word_count >= 500
    return summary_len >= 160 or word_count >= 500

def is_event_or_conference_announcement(item):
    """Block pure conference/event notices from public deep-read slots."""
    title = item_title_text(item)
    text = item_content_text(item)
    link_path = urllib.parse.urlparse(item.get('link', '')).path.lower()
    event_title_terms = [
        'annual conference', 'international conference', 'conference:',
        'call for papers', 'save the date', 'registration open',
        'will host', 'hosts conference', 'held a conference',
        'roundtable announcement', 'webinar', 'symposium', 'summer school',
        'alumni reunion', 'alumni gathering', 'training workshop',
        'capacity-building workshop', 'study tour', 'award ceremony',
        '年度会议', '国际会议', '研讨会', '征稿', '报名',
        '暑期学校', '校友会', '培训班', '培训研讨会', '颁奖典礼',
        'конференция', 'симпозиум', 'вебинар',
    ]
    partnership_notice_terms = [
        'deepens partnership', 'strengthens partnership', 'partnership through',
        'innovation programme', 'innovation program', 'signs agreement',
        'signed agreement', 'memorandum of understanding', 'mou with',
        'cooperation programme', 'cooperation program', 'joint initiative',
        '深化合作', '签署协议', '合作伙伴关系', '合作项目',
    ]
    analysis_terms = [
        'analysis', 'expert views', 'commentary', 'findings', 'report',
        'study', 'assessment', 'policy brief', 'working paper',
        '分析', '评论', '报告', '研究', '评估', '政策简报',
    ]
    if item.get('source_type') == 'institution_publication':
        institution_soft_patterns = [
            r'\b(hosts?|hosted|welcomes?|welcomed|receives?|received)\b.*\bdelegation\b',
            r'\bdelegation\b.*\b(visits?|visited|meets?|met)\b',
            r'\b(project|programme|program|initiative)\s*$',
            r'\b(research|academic)\s+(project|programme|program|initiative)\b',
        ]
        soft_archive_paths = [
            '/research-initiatives/', '/research-initiative/',
            '/projects/', '/project/', '/programmes/', '/programs/',
        ]
        has_title_analysis = any(term in title for term in analysis_terms)
        if not has_title_analysis and any(re.search(pattern, title) for pattern in institution_soft_patterns):
            return True
        if not has_title_analysis and any(path in link_path for path in soft_archive_paths):
            return True
        if '/news/' in link_path and not has_title_analysis:
            return True
    # Dedicated event pages and institutional community notices are not deep reads.
    if '/events/' in link_path and not any(term in title for term in analysis_terms):
        return True
    # Title-led event notices without analysis framing.
    if any(term in title for term in event_title_terms):
        if not any(term in title for term in analysis_terms):
            return True
    if any(term in title for term in partnership_notice_terms):
        if not any(term in title for term in analysis_terms):
            return True
    # Generic conference spam in discovery results.
    if 'conference' in title and not any(term in title for term in [
        'analysis', 'expert', 'report', 'study', 'policy',
    ]):
        if item.get('depth_term_score', 0) < 2 and item.get('research_score', 0) < 2:
            return True
    return False

SPECIALIST_RELAXED_FORMAT_SOURCES = {
    'Caspian Policy Center RSS', 'Caspian Policy Center',
    'Central Asia Program RSS', 'Central Asia Program Policy Briefs',
    'Central Asia Program (Wilson Center)',
    'Central Asia-Caucasus Analyst',
    'The Times of Central Asia',
    'Novastan English',
    'Eurasianet',
    'CABAR.asia',
    'bne IntelliNews Central Asia',
    'KISI KazISS RSS', 'CAPS Unlock RSS',
    'Voices on Central Asia',
    'The Diplomat Central Asia', 'The Diplomat',
    'Dialogue Earth', 'The Third Pole', 'IWPR Central Asia',
    'Oxus Society', 'Oxus Society RSS', 'ISRS Uzbekistan',
    'IISS Online Analysis', 'CAPS Unlock Publications',
}

SPECIALIST_RELAXED_PUBLISHERS_LOWER = [
    'caspian policy', 'central asia program', 'cacianalyst',
    'central asia-caucasus analyst', 'times of central asia',
    'novastan', 'eurasianet', 'cabar', 'bne', 'intellinews',
    'kisi', 'caps unlock', 'the diplomat', 'voices on central asia',
    'dialogue earth', 'third pole', 'iwpr', 'oxus', 'isrs',
    'iiss', 'merics', 'kennan',
]

def is_specialist_relaxed_format_item(item):
    """Top CA specialist outlets: do not require explicit analysis/report in title."""
    source = item.get('source', '') or ''
    if source in SPECIALIST_RELAXED_FORMAT_SOURCES:
        return True
    if is_deep_discovery_source(source):
        publisher = deep_discovery_publisher(source)
        return any(term in publisher for term in SPECIALIST_RELAXED_PUBLISHERS_LOWER)
    publisher = clean_text(item.get('publisher', '') or source).lower()
    return any(term in publisher for term in SPECIALIST_RELAXED_PUBLISHERS_LOWER)

def specialist_relaxed_longform_ok(item):
    if not is_specialist_relaxed_format_item(item):
        return False
    if is_thin_analytical_news(item) or is_official_activity_news(item) or is_institute_soft_content(item):
        return False
    if is_event_preview_or_diplomatic_blurb(item):
        return False
    if not has_strong_central_asia_anchor(item):
        return False
    summary_len = len(clean_text(item.get('summary', '')))
    word_count = int(item.get('word_count', 0) or 0)
    signal = (
        item.get('research_score', 0)
        + item.get('depth_term_score', 0)
        + item.get('policy_data_score', 0)
    )
    title = item_title_text(item)
    has_explicit_format = any(term in title for term in STRICT_DEEP_FORMAT_LOWER)
    explanatory_title = bool(re.search(
        r'\b(why|how|what .* means|implications?|limits of|behind|vulnerability|fallout)\b',
        title,
        flags=re.I,
    )) or '?' in title
    if has_explicit_format and (summary_len >= 120 or word_count >= 500):
        return True
    if (
        item.get('depth_term_score', 0) >= 1
        and item.get('research_score', 0) >= 1
        and summary_len >= 160
    ):
        return True
    if (
        item.get('policy_data_score', 0) >= 2
        and item.get('research_score', 0) >= 1
        and summary_len >= 160
    ):
        return True
    if explanatory_title and item.get('research_score', 0) >= 1 and summary_len >= 180:
        return True
    if word_count >= 1000 and summary_len >= 220 and item.get('research_score', 0) >= 2:
        return True
    return False

def is_specialist_article_without_research_frame(item):
    if not is_specialist_relaxed_format_item(item):
        return False
    if is_report_grade_item(item):
        return False
    title = item_title_text(item)
    summary_len = len(clean_text(item.get('summary', '')))
    word_count = int(item.get('word_count', 0) or 0)
    if any(term in title for term in STRICT_DEEP_FORMAT_LOWER):
        return False
    explanatory_title = bool(re.search(
        r'\b(why|how|what .* means|implications?|limits of|behind|vulnerability|fallout)\b',
        title,
        flags=re.I,
    )) or '?' in title
    if (
        item.get('depth_term_score', 0) >= 1
        and item.get('research_score', 0) >= 1
        and summary_len >= 160
    ):
        return False
    if (
        item.get('policy_data_score', 0) >= 2
        and item.get('research_score', 0) >= 1
        and summary_len >= 160
    ):
        return False
    if explanatory_title and item.get('research_score', 0) >= 1 and summary_len >= 180:
        return False
    if word_count >= 1000 and summary_len >= 220 and item.get('research_score', 0) >= 2:
        return False
    return True

def is_strict_deep_public_item(item):
    source = item.get('source', '')
    if item.get('access_status') == 'paywalled':
        return False
    publisher_surface = clean_text(item.get('publisher', '') or source).lower()
    if any(term in publisher_surface for term in DISCOVERY_LOW_PRIORITY_PUBLISHERS):
        target_surface = (item_title_text(item) + ' ' + clean_text(item.get('summary', '')).lower())
        matched_terms = {term for term in FRONTIERS_RELEVANCE_TERMS if term in target_surface}
        if not (matched_terms - FRONTIERS_COUNTRY_TERMS):
            return False
    if not has_verifiable_publication_time(item) or not has_strong_central_asia_anchor(item):
        return False
    if is_news_aggregation_item(item) or is_official_activity_news(item):
        return False
    if is_event_or_conference_announcement(item):
        return False
    if is_thin_analytical_news(item):
        return False
    if is_specialist_article_without_research_frame(item):
        return False
    if is_country_assessment_item(item) and item.get('source_type') == 'institution_publication':
        return (
            item.get('access_status') not in {'paywalled', 'blocked'}
            and (
                int(item.get('word_count', 0) or 0) >= 700
                or len(clean_text(item.get('summary', ''))) >= 160
            )
        )
    # A top-tier media feature can be deep even when the headline does not use
    # the words "analysis" or "report". Require original-page evidence instead
    # of headline vocabulary: readable body, strong regional anchor, and at
    # least one research signal.
    if (
        item.get('source_type') == 'top_tier_media_discovery'
        and not is_event_or_conference_announcement(item)
        and has_strong_central_asia_anchor(item)
        and int(item.get('word_count', 0) or 0) >= 650
        and (
            item.get('research_score', 0)
            + item.get('depth_term_score', 0)
            + item.get('policy_data_score', 0)
        ) >= 1
    ):
        return True
    if source in (set(PDF_REPORT_SOURCES) | REPORT_API_SOURCE_NAMES):
        return True
    if source in ACADEMIC_SOURCE_NAMES:
        return item.get('academic_quality') is True
    title = item_title_text(item)
    summary_text = clean_text(item.get('summary', '')).lower()
    summary_len = len(clean_text(item.get('summary', '')))
    # Prestige/specialist RSS often puts "policy brief/report" in the excerpt, not the title.
    format_surface = title
    if source in (PRESTIGE_LONGFORM_SOURCES | HIGH_SIGNAL_DEEP_SOURCES | CENTRAL_ASIA_SPECIALIST_SOURCES):
        format_surface = (title + ' ' + summary_text).strip()
    has_explicit_format = any(term in format_surface for term in STRICT_DEEP_FORMAT_LOWER)
    content_type = clean_text(item.get('content_type', '')).lower()
    has_metadata_format = any(term in content_type for term in PRESTIGE_DEEP_METADATA_LOWER)
    has_summary_format = any(term in summary_text for term in STRICT_DEEP_FORMAT_LOWER)
    # Search/archive adapters for major institutions identify original
    # publication pages. Judge these as institutional research, not ordinary
    # web news, while still requiring substantive original-page evidence.
    is_verified_institution_publication = (
        item.get('source_type') == 'institution_publication'
        and (
            source in DURABLE_PRESTIGE_DISCOVERY_SOURCES
            or is_neighbor_institution_publisher_text(item.get('publisher', ''))
        )
        and int(item.get('source_tier', 3) or 3) <= 2
        and item.get('access_status') not in {'paywalled', 'blocked'}
        and (
            (
                (has_metadata_format or has_explicit_format)
                and (
                    int(item.get('word_count', 0) or 0) >= 500
                    or summary_len >= 160
                )
            )
            or (
                int(item.get('word_count', 0) or 0) >= 650
                and (
                    item.get('research_score', 0)
                    + item.get('depth_term_score', 0)
                    + item.get('policy_data_score', 0)
                ) >= 1
            )
            or (
                summary_len >= 160
                and item.get('research_score', 0) >= 1
                and (
                    item.get('depth_term_score', 0) >= 1
                    or item.get('policy_data_score', 0) >= 1
                )
            )
        )
    )
    # Verified prestige longform: do not require full-page word_count for stable RSS excerpts.
    is_verified_prestige_longform = (
        source in PRESTIGE_LONGFORM_SOURCES
        and summary_len >= 160
        and (
            has_metadata_format
            or item.get('word_count', 0) >= 1000
            or has_summary_format
            or (
                has_explicit_format
                and item.get('research_score', 0) + item.get('depth_term_score', 0) >= 2
            )
        )
        and not is_thin_analytical_news(item)
    )
    # Trusted discovery: explicit deep framing, or strong research signals.
    # Specialist outlets (CACI Analyst etc.) often lack "analysis" lexical hits in
    # short RSS/GN snippets; do not require depth_term_score when research is strong.
    is_trusted_discovery_longform = (
        is_trusted_deep_discovery_item(item)
        and not is_thin_analytical_news(item)
        and (
            has_explicit_format
            or (
                item.get('research_score', 0) >= 2
                and summary_len >= 160
                and item.get('core_score', 0) >= 1
                and has_strong_central_asia_anchor(item)
            )
            or (
                item.get('depth_term_score', 0) >= 1
                and item.get('research_score', 0) >= 1
                and summary_len >= 180
                and has_strong_central_asia_anchor(item)
            )
            or (
                # Structural corridor / regional-order longform from trusted discovery:
                # allow when summary is long and policy/research signals combine.
                summary_len >= 160
                and item.get('core_score', 0) >= 1
                and has_strong_central_asia_anchor(item)
                and (
                    item.get('research_score', 0)
                    + item.get('depth_term_score', 0)
                    + item.get('policy_data_score', 0)
                ) >= 2
                and any(term in (title + ' ' + summary_text) for term in [
                    'corridor', 'trade route', 'structural', 'vulnerability',
                    'geograph', 'strategy', 'strategic', 'fallout', 'contest',
                    'double game', 'turn to the east', 'implications',
                    '走廓', '通道', '结构性', '战略', '影响',
                ])
            )
            or (
                # After pre-gate enrich: long original articles from trusted discovery.
                item.get('word_count', 0) >= 900
                and item.get('core_score', 0) >= 1
                and has_strong_central_asia_anchor(item)
                and (
                    item.get('research_score', 0) >= 1
                    or item.get('depth_term_score', 0) >= 1
                    or item.get('policy_data_score', 0) >= 1
                )
            )
            or (
                source in PRESTIGE_LONGFORM_SOURCES
                and summary_len >= 200
                and item.get('research_score', 0) >= 2
            )
        )
    )
    is_specialist_relaxed = specialist_relaxed_longform_ok(item)
    if (
        not has_explicit_format
        and not is_verified_prestige_longform
        and not is_verified_institution_publication
        and not is_trusted_discovery_longform
        and not is_specialist_relaxed
    ):
        return False
    if source in OFFICIAL_POLICY_SOURCES or source in MEETING_MINUTES_SOURCES:
        return is_substantive_policy_document(item)
    if source in LOCAL_AND_OFFICIAL_SOURCES and source not in OFFICIAL_POLICY_SOURCES:
        return len(clean_text(item.get('summary', ''))) >= 120
    return (
        source in DEEP_ANALYSIS_SOURCES
        or source in CENTRAL_ASIA_SPECIALIST_SOURCES
        or is_verified_institution_publication
        or is_deep_discovery_source(source)
    )

def is_public_deep_or_reference_grade(item):
    source = item.get('source', '')
    summary = clean_text(item.get('summary', ''))
    if is_news_aggregation_item(item):
        return False
    if source in (set(PDF_REPORT_SOURCES) | REPORT_API_SOURCE_NAMES | set(MEETING_MINUTES_SOURCES) | ACADEMIC_SOURCE_NAMES):
        return True
    if is_deep_discovery_source(source):
        return has_public_deep_signal(item) and not is_news_aggregation_item(item)
    if source in OFFICIAL_POLICY_SOURCES:
        return item.get('policy_data_score', 0) >= 2 and (item.get('research_score', 0) >= 1 or bool(item.get('priority_topics', [])))
    if is_deep_item(item):
        return has_public_deep_signal(item) and len(summary) >= 120
    return False

def is_internal_low_value_news(item):
    text = item_content_text(item)
    title = item_title_text(item)
    if any(term in text for term in STRICT_INTERNAL_LOW_VALUE_LOWER):
        return True
    # Pure weather/heat-record blurbs are never research-grade, even if
    # temperature keywords accidentally trigger climate priority tags.
    weather_terms = [
        'heat record', 'temperature record', 'record heat', 'record high',
        'heatwave', 'heat wave', 'weather forecast', 'air temperature',
        '高温纪录', '气温纪录', '创纪录高温', '热浪', '天气预报', '气温',
        'температура', 'жара', 'аптап', 'ауа температурасы',
        '°c', 'градус',
    ]
    if any(term in title or term in text for term in weather_terms):
        if item.get('research_score', 0) < 1 and item.get('depth_term_score', 0) < 1:
            if not any(term in text for term in [
                'climate change', 'water stress', 'drought', 'glacier',
                'hydropower', 'irrigation', 'water management',
                '气候变化', '水压力', '干旱', '冰川', '水电', '灌溉', '水资源管理',
            ]):
                return True
    # Pure presidential/leader travel blurbs without policy substance.
    visit_terms = [
        'working visit', 'state visit', 'official visit', 'on a visit to',
        'is visiting', 'arrived in', 'departed for', 'left for',
        '工作访问', '国事访问', '正式访问', '出访', '正在访问',
        'рабочий визит', 'государственный визит', 'жұмыс сапары',
    ]
    if any(term in title for term in visit_terms):
        if item.get('research_score', 0) < 1 and item.get('depth_term_score', 0) < 1:
            if item.get('policy_data_score', 0) < 2:
                return True
    if any(term in text for term in INTERNAL_LOW_VALUE_NEWS_LOWER):
        if (
            item.get('research_score', 0) < 1
            and item.get('depth_term_score', 0) < 1
        ):
            return True
    return False

def has_public_conversion_exclusion(item):
    text = item_content_text(item)
    for term in PUBLIC_CONVERSION_EXCLUDE_LOWER:
        if re.fullmatch(r'[a-z0-9 ]+', term):
            if re.search(r'\b' + re.escape(term) + r'\b', text):
                return True
        elif term in text:
            return True
    return False

def has_local_context(source):
    return source in LOCAL_AND_OFFICIAL_SOURCES or source in CENTRAL_ASIA_SPECIALIST_SOURCES

def has_meaningful_signal(source, core_score, research_score, depth_term_score, keyword_score, policy_data_score, event_signal_score):
    if core_score >= 1 and (research_score >= 1 or depth_term_score >= 1 or keyword_score >= 1):
        return True
    if source in NATIONAL_OFFICIAL_SOURCES and policy_data_score >= 1:
        return True
    if source in CENTRAL_ASIA_POLICY_SOURCES and (policy_data_score >= 1 or event_signal_score >= 1):
        return True
    if source in REGIONAL_POLICY_SOURCES and core_score >= 1 and policy_data_score >= 1:
        return True
    if source in CENTRAL_ASIA_SPECIALIST_SOURCES and (research_score >= 1 or depth_term_score >= 1 or keyword_score >= 1):
        return True
    if source in LOCAL_NEWS_CONTEXT_SOURCES and (research_score >= 1 or policy_data_score >= 1 or event_signal_score >= 1):
        return True
    return False

def is_policy_data_item(item):
    source = item.get('source', '')
    if is_generic_item(item):
        return False
    policy_data_score = item.get('policy_data_score', 0)
    core_score = item.get('core_score', 0)
    if source in NATIONAL_OFFICIAL_SOURCES:
        return policy_data_score >= 1 or core_score >= 1
    if source in CENTRAL_ASIA_POLICY_SOURCES:
        return policy_data_score >= 1 or core_score >= 1
    if source in REGIONAL_POLICY_SOURCES:
        return core_score >= 1 and policy_data_score >= 1
    return False

def is_deep_item(item):
    source = item.get('source', '')
    if is_generic_item(item):
        return False
    core_score = item.get('core_score', 0)
    research_score = item.get('research_score', 0)
    depth_term_score = item.get('depth_term_score', 0)
    if source not in DEEP_ANALYSIS_SOURCES and not is_deep_discovery_source(source):
        return False
    if core_score < 1 and source not in CENTRAL_ASIA_SPECIALIST_SOURCES and not is_deep_discovery_source(source):
        return False
    if (source in DEEP_ANALYSIS_SOURCES or is_deep_discovery_source(source)) and (depth_term_score >= 1 or research_score >= 1 or source in CENTRAL_ASIA_SPECIALIST_SOURCES):
        return True
    return depth_term_score >= 1 and research_score >= 1 and core_score >= 1

def is_research_grade_public_item(item):
    if not is_recent_item(item) or not has_verifiable_publication_time(item):
        return False
    if item.get('summary_mismatch') and not clean_text(item.get('summary', '')):
        return False
    if is_news_aggregation_item(item) or is_public_low_value(item) or is_public_simple_news(item):
        return False
    if is_thin_analytical_news(item) or is_institute_soft_content(item):
        return False
    if not has_original_depth_evidence(item):
        return False
    source = item.get('source', '')
    if source in BROAD_REGIONAL_DEEP_SOURCES and not has_strong_central_asia_anchor(item):
        return False
    # Public digest is deep-only: structural CA anchor required.
    if not has_strong_central_asia_anchor(item):
        return False
    if is_strict_deep_public_item(item):
        return True
    if is_substantive_policy_document(item):
        return True
    return False
def is_internal_review_grade_item(item):
    """Internal review stores research-value items unfit for public WeChat body.

    It is NOT a dump for ordinary news. Simple news should be discarded, not archived.
    """
    if not is_recent_item(item):
        return False
    if is_generic_item(item) or is_public_low_value(item) or is_public_simple_news(item):
        return False
    if is_internal_low_value_news(item) or is_thin_analytical_news(item):
        return False
    if is_institute_soft_content(item) or is_official_activity_news(item):
        return False
    if is_stale_low_signal_internal_item(item):
        return False
    source = item.get('source', '')
    if source in BROAD_REGIONAL_DEEP_SOURCES and not has_strong_central_asia_anchor(item):
        return False
    if not has_strong_central_asia_anchor(item):
        return False
    # Only deep research products that would otherwise be public-grade.
    if is_research_grade_public_item(item):
        return True
    if is_strict_deep_public_item(item):
        return True
    # Trusted specialist longform blocked only by risk framing, with original evidence.
    if (
        is_trusted_deep_discovery_item(item)
        and is_deep_item(item)
        and not is_thin_analytical_news(item)
        and (
            item.get('word_count', 0) >= 900
            or len(clean_text(item.get('summary', ''))) >= 180
        )
        and (
            item.get('research_score', 0)
            + item.get('depth_term_score', 0)
            + item.get('policy_data_score', 0)
        ) >= 2
    ):
        return True
    # Formal reports / academic even when risk-tagged.
    if source in (set(PDF_REPORT_SOURCES) | REPORT_API_SOURCE_NAMES | ACADEMIC_SOURCE_NAMES):
        return item.get('research_score', 0) >= 1 or item.get('policy_data_score', 0) >= 1
    return False

def is_stale_low_signal_internal_item(item):
    source = item.get('source', '')
    if source in (set(PDF_REPORT_SOURCES) | REPORT_API_SOURCE_NAMES | set(MEETING_MINUTES_SOURCES) | ACADEMIC_SOURCE_NAMES):
        return False
    if source in HIGH_SIGNAL_DEEP_SOURCES or is_deep_item(item):
        return False
    item_date = parse_item_published_date(item)
    if not item_date:
        return source in NATIONAL_OFFICIAL_SOURCES
    age_days = (TODAY - item_date).days
    if age_days <= INTERNAL_FAST_SIGNAL_MAX_AGE_DAYS:
        return False
    if source in NATIONAL_OFFICIAL_SOURCES:
        return True
    if source in LOCAL_AND_OFFICIAL_SOURCES and item.get('depth_term_score', 0) < 1 and item.get('research_score', 0) < 1:
        return True
    return False

def is_public_convertible_internal_item(item):
    if not is_internal_review_grade_item(item):
        return False
    if not parse_item_published_date(item):
        return False
    if has_public_conversion_exclusion(item):
        return False
    # Conversion is a cautious public bridge for deep research only, never thin news.
    if is_public_low_value(item) or is_public_simple_news(item) or is_thin_analytical_news(item) or is_official_activity_news(item):
        return False
    if not is_strict_deep_public_item(item) and not is_research_grade_public_item(item):
        return False
    title = item_title_text(item)
    if any(term in title for term in [
        'flight', 'airline', 'airport', 'direct flight', 'launches flight',
        '航班', '通航', '直飞', '航线',
    ]):
        return False
    source = item.get('source', '')
    if source not in PUBLIC_CONVERTIBLE_INTERNAL_SOURCES:
        return False
    tags = item_public_tags(item)
    priority_topics = item.get('priority_topics', [])
    if any(tag in tags for tag in ['经济能源', '水资源气候', '对外关系']):
        return True
    if any(topic in priority_topics for topic in ['中间走廊与互联互通', '关键矿产与能源转型', '大国关系与多向量外交']):
        return True
    title_text = item_content_text(item)
    if source in {'The Diplomat', 'Vlast.kz'} and 'kazakhstan' in title_text and ('constitution' in title_text or 'constitutional' in title_text):
        return True
    return False

def is_normal_public_conversion_item(item):
    if not is_public_convertible_internal_item(item):
        return False
    tags = item_public_tags(item)
    priority_topics = item.get('priority_topics', [])
    text = item_content_text(item)
    if any(tag in tags for tag in ['区域稳定', '安全防务', '政治治理']):
        return False
    if any(tag in tags for tag in NORMALIZED_PUBLIC_CONVERSION_TAGS):
        return True
    if any(topic in priority_topics for topic in NORMALIZED_PUBLIC_CONVERSION_TOPICS):
        return True
    for term in NORMALIZED_PUBLIC_CONVERSION_LOWER:
        if re.fullmatch(r'[a-z0-9 ]+', term):
            if re.search(r'\b' + re.escape(term) + r'\b', text):
                return True
        elif term in text:
            return True
    return False

def normal_public_conversion_pool(internal_review_items):
    return [item for item in internal_review_items if is_normal_public_conversion_item(item)]

def cautious_public_conversion_pool(internal_review_items):
    return [item for item in internal_review_items if not is_normal_public_conversion_item(item)]

def classify_item_framework(item):
    """Assign orthogonal research-information labels used by filters/renderers."""
    source = clean_text(item.get('source', ''))
    source_lower = source.lower()
    source_type = clean_text(item.get('source_type', ''))
    if source_type == 'academic_paper' or source in ACADEMIC_SOURCE_NAMES:
        evidence_type, document_form = 'academic_paper', 'journal_article'
    elif source_type == 'institution_publication' or source in PDF_REPORT_SOURCES or source in REPORT_API_SOURCE_NAMES:
        evidence_type = 'institutional_analysis'
        kind = clean_text(item.get('institution_publication_kind', '')).lower()
        document_form = 'policy_brief' if 'brief' in kind or 'memo' in kind else 'report'
    elif source in MEETING_MINUTES_SOURCES:
        evidence_type, document_form = 'meeting_record', 'meeting_record'
    elif source_type == 'top_tier_media_discovery' or is_top_tier_media_item(item):
        evidence_type, document_form = 'media_investigation', 'deep_media'
    elif source_type == 'discovery' or is_deep_discovery_source(source):
        evidence_type, document_form = 'discovery_lead', 'news'
    elif source in OFFICIAL_POLICY_SOURCES or source in NATIONAL_OFFICIAL_SOURCES:
        evidence_type, document_form = 'primary_official', 'legal_text' if any(term in source_lower for term in ['law', 'parliament', 'court', 'legal']) else 'report'
    elif source in LOCAL_AND_OFFICIAL_SOURCES or source in TELEGRAM_SOURCES:
        evidence_type, document_form = 'local_observation', 'news'
    else:
        evidence_type, document_form = 'media_investigation' if is_deep_item(item) else 'discovery_lead', 'deep_media' if is_deep_item(item) else 'news'

    tags = item_public_tags(item)
    priority_topics = item.get('priority_topics', [])
    if document_form == 'journal_article':
        research_function = 'literature_review'
    elif document_form in {'dataset', 'legal_text'} or evidence_type == 'primary_official':
        research_function = 'data_reference' if document_form == 'dataset' else 'policy_evaluation'
    elif any(tag in tags for tag in ['治理动态', '区域稳定', '对外关系']):
        research_function = 'policy_evaluation'
    elif any(topic in priority_topics for topic in ['水资源与气候约束', '关键矿产与能源转型', '中间走廊与互联互通']):
        research_function = 'causal_analysis'
    elif evidence_type == 'institutional_analysis' or evidence_type == 'media_investigation':
        research_function = 'causal_analysis'
    else:
        research_function = 'situational_awareness'

    geography = [tag for tag in tags if tag in COUNTRY_TAGS]
    if not geography:
        geography = ['区域综合'] if any(term in item_content_text(item) for term in ['central asia', '中亚', 'средняя азия']) else ['待核定']
    if evidence_type == 'academic_paper':
        output_channel = 'academic_bibliography'
    elif evidence_type == 'institutional_analysis':
        output_channel = 'institution_library'
    elif evidence_type == 'primary_official' and document_form in {'dataset', 'legal_text'}:
        output_channel = 'data_watch' if document_form == 'dataset' else 'primary_document_watch'
    elif evidence_type == 'discovery_lead':
        output_channel = 'discovery_queue'
    else:
        output_channel = 'daily_deep_digest'

    item.update({
        'framework_version': RESEARCH_FRAMEWORK_VERSION,
        'evidence_type': evidence_type,
        'document_form': document_form,
        'research_function': research_function,
        'geography_scope': geography[:5],
        'output_channel': output_channel,
        'source_tier': item.get('source_tier') or (1 if evidence_type in {'academic_paper', 'institutional_analysis', 'primary_official'} else 2),
    })
    return item

def refresh_item_evidence(item):
    """Recompute evidence scores after original-page enrichment.

    Keeping this in one place prevents the pre-gate and final gate from using
    different score formulas after a Google News link has been resolved.
    """
    # Older daily caches may retain a mismatch flag even after a valid body
    # summary was recovered. Clear only those stale flags; a genuinely
    # mismatched non-empty summary remains visible to the public gate.
    if item.get('summary_mismatch') and clean_text(item.get('summary', '')):
        if not summary_context_mismatch(item.get('title', ''), item.get('summary', '')):
            item['summary_mismatch'] = False
    content = item_content_text(item)
    core_score = count_terms(content, CORE_CA_LOWER)
    research_score = count_terms(content, RESEARCH_LOWER)
    depth_term_score = count_terms(content, DEPTH_LOWER)
    keyword_score = count_terms(content, KW_LOWER)
    policy_data_score = count_terms(content, POLICY_DATA_LOWER)
    event_signal_score = count_terms(content, EVENT_SIGNAL_LOWER)
    item['core_score'] = core_score
    item['research_score'] = research_score
    item['depth_term_score'] = depth_term_score
    item['policy_data_score'] = policy_data_score
    item['event_signal_score'] = event_signal_score
    item['kw_score'] = (
        item['core_score'] * 6 + item['research_score'] * 2
        + keyword_score + item['policy_data_score']
    )
    topic_matches = research_topic_matches(item)
    if topic_matches:
        item['priority_topics'] = [match['label'] for match in topic_matches[:3]]
        item['priority_score'] = research_topic_score(item)
    else:
        item['priority_topics'] = []
        item['priority_score'] = 0
    item['depth_score'] = (
        item['depth_term_score'] * 3
        + (8 if is_deep_item(item) else 0)
        + (5 if is_policy_data_item(item) else 0)
        + item['research_score']
        + item['policy_data_score']
        + item.get('priority_score', 0) // 20
    )
    classify_item_framework(item)
    return item

def filter_items(items):
    neg_tagged = []
    filtered = []
    for item in items:
        # Durable-research eligibility depends on depth/research scores. Score
        # first; otherwise an older institution article is judged as "simple
        # news" before its original-page evidence has been interpreted.
        refresh_item_evidence(item)
        if not is_recent_item(item):
            continue
        if is_generic_item(item):
            continue
        source = item.get('source', '')
        content = item_content_text(item)
        core_score = count_terms(content, CORE_CA_LOWER)
        research_score = count_terms(content, RESEARCH_LOWER)
        depth_term_score = count_terms(content, DEPTH_LOWER)
        keyword_score = count_terms(content, KW_LOWER)
        policy_data_score = count_terms(content, POLICY_DATA_LOWER)
        event_signal_score = count_terms(content, EVENT_SIGNAL_LOWER)
        neg_count = count_terms(content, NEG_KW_LOWER)
        source_context_score = 1 if has_local_context(source) and core_score == 0 else 0
        passes_relevance = has_meaningful_signal(
            source, core_score, research_score, depth_term_score,
            keyword_score, policy_data_score, event_signal_score
        )
        if (
            not passes_relevance
            and item.get('source_type') == 'institution_publication'
            and (
                source in DURABLE_PRESTIGE_DISCOVERY_SOURCES
                or is_neighbor_institution_publisher_text(item.get('publisher', ''))
            )
            and int(item.get('source_tier', 3) or 3) <= 2
            and has_strong_central_asia_anchor(item)
            and (research_score + depth_term_score + policy_data_score) >= 1
        ):
            passes_relevance = True
        if passes_relevance and (core_score + research_score + depth_term_score + policy_data_score) > neg_count * 3:
            filtered.append(item)
        elif passes_relevance and neg_count > 0:
            neg_tagged.append(item)
    return filtered, neg_tagged


SINO_WATCH_CHINA_TERMS = [
    'china', 'chinese', 'chinese company', 'chinese companies', 'chinese workers',
    'chinese investment', 'chinese project', 'beijing', 'xinjiang', 'belt and road',
    '中国', '中资', '中国企业', '中国工人', '中国投资', '中国项目', '北京', '新疆', '一带一路',
    'китай', 'китайск', 'китайская компания', 'китайские компании', 'китайские рабочие',
    'китайские инвестиции', 'синьцзян', 'пояс и путь',
    'çin', 'çinli', 'çin şirket', 'çin yatır', 'sincan',
    'қытай', 'қытайлық', 'қытай компаниясы', 'қытай инвестициясы', 'қытай жобасы',
    'қытай жұмысшылары', 'бэйжің', 'шыңжаң', 'бір белдеу',
    'xitoy', 'xitoylik', 'xitoy kompaniyasi', 'xitoy investitsiyasi', 'xitoy loyihasi',
    'xitoy ishchilari', 'pekin', 'shinjon', 'bir makon',
    'Кытай', 'кытайлык', 'кытай компаниясы', 'кытай инвестициясы', 'кытай долбоору',
    'кытай жумушчулары', 'Бээжин', 'Шинжаң', 'бир алкак',
    'Чин', 'чинӣ', 'ширкати чинӣ', 'сармоягузории Чин', 'лоиҳаи чинӣ',
    'коргарони чинӣ', 'Пекин', 'Синзян', 'як камарбанд',
    'Hytaý', 'hytaýly', 'Hytaý kompaniýasy', 'Hytaý maýa goýumlary', 'Hytaý taslamasy',
    'Hytaý işçileri', 'Pekin', 'Şyngjan', 'bir guşak',
]
SINO_WATCH_CHINA_LOWER = [term.lower() for term in SINO_WATCH_CHINA_TERMS]
SINO_WATCH_CHINA_EXACT_TERMS = {'чин'}
# These stems hide inside unrelated words: Turkmen "üçin" (for), Turkish
# "için yatırım" (for investment), Tajik "пахтачинӣ" (cotton picking).
# They must start a word but may take suffixes such as "Çin'in" or "çinliler".
SINO_WATCH_CHINA_WORD_START_TERMS = {'çin', 'çinli', 'çin şirket', 'çin yatır', 'чинӣ'}

SINO_WATCH_DISPUTE_TERMS = [
    'protest', 'protests', 'protested', 'opposition', 'backlash', 'controversy',
    'dispute', 'conflict', 'criticism', 'criticized', 'allegation', 'allegations',
    'investigation', 'lawsuit', 'court', 'corruption', 'fraud', 'pollution',
    'contamination', 'environmental damage', 'land grab', 'displacement',
    'labor dispute', 'labour dispute', 'wage dispute', 'surveillance', 'boycott',
    'resentment', 'anti-china', 'anti chinese', 'rights violation', 'abuse',
    'sanctions', 'accident', 'safety violation', 'opaque contract', 'debt burden',
    '抗议', '反对', '争议', '冲突', '批评', '指控', '调查', '诉讼', '法院', '腐败',
    '欺诈', '污染', '环境破坏', '征地', '搬迁', '劳资纠纷', '监控', '抵制',
    '不满', '反华', '权利侵犯', '虐待', '制裁', '事故', '安全事故', '合同不透明', '债务负担',
    'протест', 'оппозици', 'скандал', 'спор', 'конфликт', 'критик', 'обвинен',
    'расследован', 'суд', 'коррупц', 'мошеннич', 'загрязнен', 'эколог', 'земл',
    'переселен', 'трудов', 'слежк', 'бойкот', 'недовольств', 'нарушен прав',
    'санкц', 'авари', 'долгов',
    'protesto', 'muhalefet', 'tepki', 'tartışma', 'anlaşmazlık', 'eleştiri',
    'iddia', 'soruşturma', 'dava', 'yolsuzluk', 'kirlilik', 'çevre', 'toprak',
    'işçi', 'gözetim', 'boykot', 'borç', 'uyuşmazlık',
    'наразылық', 'қарсылық', 'дау', 'жанжал', 'сын', 'айыптау', 'тергеу', 'сот',
    'жемқорлық', 'ластану', 'экология', 'жер', 'қоныс аудару', 'еңбек дауы',
    'бақылау', 'бойкот', 'келісімшарт',
    'norozilik', 'qarshilik', 'mojaro', 'janjal', 'tanqid', 'ayblov', 'tergov', 'sud',
    'korrupsiya', 'ifloslanish', 'ekologiya', 'yer', 'koʻchirish', "ko'chirish",
    'mehnat nizosi', 'kuzatuv', 'boykot',
    'нааразычылык', 'каршылык', 'талаш', 'чыр', 'сын', 'айып', 'иликтөө', 'сот',
    'коррупция', 'булгануу', 'экология', 'жер', 'көчүрүү', 'эмгек талашы',
    'көзөмөл', 'бойкот',
    'эътироз', 'мухолифат', 'баҳс', 'низо', 'танқид', 'айбдор', 'тафтиш', 'додгоҳ',
    'фасод', 'ифлосшавӣ', 'муҳити зист', 'замин', 'кӯчонидан', 'ихтилофи меҳнатӣ',
    'назорат', 'бойкот',
    'nägilelik', 'garşylyk', 'jedel', 'dawa', 'tankyt', 'aýyplama', 'derňew', 'kazyýet',
    'korrupsiýa', 'hapalanma', 'ekologiýa', 'ýer', 'göçürmek', 'zähmet dawasy',
    'gözegçilik', 'boýkot',
]
SINO_WATCH_DISPUTE_LOWER = with_apostrophe_variants([term.lower() for term in SINO_WATCH_DISPUTE_TERMS])

SINO_WATCH_NEGATIVE_TERMS = [
    'protest', 'backlash', 'controversy', 'dispute', 'conflict', 'criticism',
    'criticized', 'allegation', 'investigation', 'lawsuit', 'corruption',
    'fraud', 'pollution', 'contamination', 'environmental damage', 'land grab',
    'displacement', 'labor dispute', 'labour dispute', 'surveillance', 'boycott',
    'resentment', 'anti-china', 'anti chinese', 'rights violation', 'abuse',
    'sanctions', 'safety violation', 'opaque contract', 'debt burden',
    'forced labor', 'forced labour', 'exploitation', 'repression', 'detention',
    'harassment', 'discrimination', 'xenophobia',
    '抗议', '反对', '争议', '冲突', '批评', '指控', '调查', '诉讼', '腐败',
    '欺诈', '污染', '环境破坏', '征地', '搬迁', '劳资纠纷', '监控', '抵制',
    '不满', '反华', '权利侵犯', '虐待', '制裁', '事故', '安全事故', '合同不透明',
    '债务负担', '强迫劳动', '剥削', '镇压', '拘留', '歧视',
    'протест', 'скандал', 'спор', 'конфликт', 'критик', 'обвинен',
    'расследован', 'коррупц', 'мошеннич', 'загрязнен', 'переселен',
    'трудов', 'слежк', 'бойкот', 'недовольств', 'нарушен прав', 'санкц',
    'авари', 'долгов', 'эксплуатац', 'репресс', 'задержан', 'притеснен',
    'дискримин', 'нелегал', 'незаконн', 'наказан', 'жалоб',
    'наразылық', 'қарсылық', 'дау', 'жанжал', 'сын', 'айыптау', 'тергеу',
    'жемқорлық', 'ластану', 'қоныс аудару', 'еңбек дауы', 'бақылау', 'бойкот',
    'нааразычылык', 'каршылык', 'талаш', 'чыр', 'айып', 'иликтөө',
    'коррупция', 'булгануу', 'көчүрүү', 'эмгек талашы', 'көзөмөл',
    'norozilik', 'qarshilik', 'mojaro', 'janjal', 'tanqid', 'ayblov', 'tergov',
    'korrupsi', 'ifloslanish', "ko'chirish", 'mehnat nizosi', 'kuzatuv',
    'эътироз', 'мухолифат', 'баҳс', 'низо', 'танқид', 'айбдор', 'тафтиш',
    'фасод', 'ифлосшавӣ', 'кӯчонидан', 'ихтилофи меҳнатӣ', 'назорат',
    'nägilelik', 'garşylyk', 'jedel', 'dawa', 'tankyt', 'aýyplama', 'derňew',
    'korrupsiýa', 'hapalanma', 'göçürmek', 'zähmet dawasy', 'gözegçilik',
]
SINO_WATCH_NEGATIVE_LOWER = with_apostrophe_variants([term.lower() for term in SINO_WATCH_NEGATIVE_TERMS])
SINO_WATCH_NEGATIVE_EXACT_TERMS = {
    'сын', 'дау', 'чыр', 'айып', 'сот', 'суд', 'спор',
}
# "Сброс" alone also means a price cut or a reset. It counts as a negative
# signal only next to water, waste or river words ("сброс шахтных вод в реку").
SINO_WATCH_DISCHARGE_RE = re.compile(r'(?<!\w)сброс', re.UNICODE)
SINO_WATCH_DISCHARGE_CONTEXT_RE = re.compile(
    r'(?<!\w)(?:'
    r'вод(?:а|ы|у|ой|е|ам|ами|ах)?(?!\w)'
    r'|рек(?:а|и|е|у|ой|ам|ами|ах)?(?!\w)'
    r'|сточн|шахтн|отход|речк|озер|водоем|водоём'
    r')',
    re.UNICODE,
)

SINO_WATCH_POSITIVE_ONLY_TERMS = [
    'cooperation', 'cooperate', 'partnership', 'strengthen ties', 'closer ties',
    'delegation', 'representatives', 'meeting', 'met with', 'visit', 'visited',
    'signed protocol', 'signed agreement', 'export', 'trade', 'investment',
    '合作', '加强合作', '伙伴关系', '代表团', '会见', '访问', '签署协议', '出口',
    'инвестици', 'сотруднич', 'партнерств', 'делегац', 'встретил', 'визит',
    'экспорт', 'торгов',
    'ынтымакташтык', 'кызматташтык', 'бекемдейт', 'делегация', 'жолугушту',
    'экспорттой алат', 'соода', 'инвестиция',
    'ҳамкорлик', 'делегация', 'учрашув', 'экспорт', 'савдо', 'инвестиция',
    'ҳамкорӣ', 'намояндагон', 'мулоқот', 'содирот', 'сармоягузорӣ',
    'Hytaý bilen hyzmatdaşlyk', 'hyzmatdaşlyk', 'wekiliýet', 'duşuşyk', 'eksport',
]
SINO_WATCH_POSITIVE_ONLY_LOWER = [term.lower() for term in SINO_WATCH_POSITIVE_ONLY_TERMS]

def sino_watch_term_spans(text, term, exact_unicode=False, word_start=False):
    if re.fullmatch(r'[a-z0-9][a-z0-9 -]*', term):
        pattern = r'(?<![a-z0-9])' + re.escape(term) + r'(?![a-z0-9])'
    elif exact_unicode:
        pattern = r'(?<!\w)' + re.escape(term) + r'(?!\w)'
    elif word_start:
        pattern = r'(?<!\w)' + re.escape(term)
    else:
        pattern = re.escape(term)
    return list(re.finditer(pattern, text, flags=re.UNICODE))

def sino_watch_negative_terms_near_china(item, radius=260):
    text = item_content_text(item)
    china_spans = []
    for term in SINO_WATCH_CHINA_LOWER:
        china_spans.extend(sino_watch_term_spans(
            text,
            term,
            exact_unicode=term in SINO_WATCH_CHINA_EXACT_TERMS,
            word_start=term in SINO_WATCH_CHINA_WORD_START_TERMS,
        ))
    if not china_spans:
        return set()
    matched = set()
    for span in china_spans:
        window = text[max(0, span.start() - radius):span.end() + radius]
        for term in SINO_WATCH_NEGATIVE_LOWER:
            if sino_watch_term_spans(
                window,
                term,
                exact_unicode=term in SINO_WATCH_NEGATIVE_EXACT_TERMS,
            ):
                matched.add(term)
        if SINO_WATCH_DISCHARGE_RE.search(window) and SINO_WATCH_DISCHARGE_CONTEXT_RE.search(window):
            matched.add('сброс')
    return matched


def sino_watch_event_evidence(item):
    """Conservative sentence evidence, not a claim of semantic verification."""
    evidence = []
    # A URL or adjacent headline is not evidence of an event relationship.
    incidental_travel = re.compile(
        r'(?:travell?ing|going|en route|flight|flying)\s+(?:to|via)\s+china\b|'
        r'(?:前往|飞往|途经|赴)中国|'
        r'қытайға\s+(?:бара|ұшып|барар)|'
        r'(?:летевш\w*|направля\w*)\s+в\s+китай', re.I,
    )
    for field in ('title', 'summary'):
        for sentence in re.split(r'(?<=[.!?。！？])\s+|[。！？|｜\n]', item.get(field, '') or ''):
            sentence = clean_text(sentence)
            if not sentence:
                continue
            relevant = incidental_travel.sub('', sentence)
            if sino_watch_negative_terms_near_china({'summary': relevant, 'title': '', 'link': ''}):
                evidence.append(sentence)
    return list(dict.fromkeys(evidence))[:3]

def sino_watch_is_positive_only(item):
    text = item_content_text(item)
    positive_hits = count_terms(text, SINO_WATCH_POSITIVE_ONLY_LOWER)
    negative_hits = len(sino_watch_negative_terms_near_china(item))
    return positive_hits > 0 and negative_hits == 0

SINO_WATCH_DEPTH_TERMS = [
    'analysis', 'investigation', 'in-depth', 'long read', 'report', 'study',
    'policy brief', 'working paper', 'assessment', 'explainer', 'investigates',
    '分析', '调查', '深度', '报告', '研究', '政策简报', '评估', '解释',
    'анализ', 'исследован', 'расследован', 'доклад', 'отчёт', 'оценка',
    'inceleme', 'analiz', 'rapor', 'araştırma',
    'талдау', 'зерттеу', 'тергеу', 'есеп', 'бағалау',
    'tahlil', 'tadqiqot', 'tekshiruv', 'hisobot', 'baholash',
    'талдоо', 'иликтөө', 'баяндама', 'баалоо',
    'таҳлил', 'таҳқиқ', 'гузориш', 'арзёбӣ', 'баррасӣ',
    'derňew', 'barlag', 'hasabat', 'seljerme',
]
SINO_WATCH_DEPTH_LOWER = [term.lower() for term in SINO_WATCH_DEPTH_TERMS]

SINO_WATCH_CATEGORY_RULES = [
    ('环境、资源与社区冲突', ['pollution', 'contamination', 'environmental', 'water conflict', 'environmental damage', '污染', '环境', '水资源', 'загрязнен', 'эколог', 'çevre', 'kirlilik']),
    ('劳工、就业与社会反应', ['chinese workers', 'labor dispute', 'labour dispute', 'jobs', 'wage', 'employment', '中国工人', '就业', '劳工', 'трудов', 'рабочие', 'занятость', 'işçi', 'istihdam']),
    ('债务、合同与利益分配', ['debt', 'loan', 'contract', 'opaque', 'land grab', 'displacement', '债务', '贷款', '合同', '征地', '搬迁', 'долг', 'кредит', 'контракт', 'земл', 'borç', 'sözleşme']),
    ('腐败、治理与责任追究', ['corruption', 'fraud', 'investigation', 'lawsuit', 'court', '腐败', '欺诈', '调查', '诉讼', '法院', 'коррупц', 'расследован', 'суд', 'yolsuzluk', 'soruşturma', 'dava']),
    ('新疆、边境与权利议题', ['xinjiang', 'rights violation', 'surveillance', 'border', '新疆', '权利', '监控', '边境', 'синьцзян', 'нарушен прав', 'слежк', 'sınır', 'gözetim']),
    ('抗议、抵制与政治叙事', ['protest', 'opposition', 'backlash', 'boycott', 'resentment', '抗议', '反对', '抵制', '不满', '反华', 'протест', 'оппозици', 'бойкот', 'недовольств', 'protesto', 'muhalefet', 'boykot']),
]

# Sino-watch title-level anchors. Google News items carry only a headline, and
# Kazakh outlets often name only the oblast or city ("в реку ВКО", "завод в
# Актобе"). These stay out of the shared anchor table, so the main digest's
# relevance rules do not change.
SINO_WATCH_KZ_OBLAST_ABBR_RE = re.compile(r'(?<!\w)(?:ВКО|СКО|ЗКО|ШҚО|СҚО|БҚО)(?!\w)', re.UNICODE)
# Russian "ВКО" also means aerospace defence and "СКО" standard deviation.
SINO_WATCH_KZ_OBLAST_ABBR_EXCLUDE = [
    'воздушно-космическ', 'противовоздушн', 'пво', 'оборон', 'ракет', 'среднеквадрат',
]
# Oblasts, oblast centres and large cities. Left out on purpose: Семей
# (genitive plural of "семья"), Орал/Уральск (Russian Ural), Петропавловск
# (Kamchatka), Туркестан ("East Turkestan") and Kazakh "Ақтау" (also a verb).
# Kyrgyz "тараза" and Kazakh "таразы" mean "scales"; "қорғасын" means lead.
# Karaganda: Kyrgyz "караганда" ("маалыматка караганда", according to) and
# Kazakh "қарағанда" (compared to) are verb forms, and the bare "караганды" /
# "қарағанды" can be participles. Only unambiguous case forms match here; the
# bare nominative is checked with its capital letter in
# SINO_WATCH_KZ_CASED_PLACE_RE.
SINO_WATCH_KZ_PLACE_RE = re.compile(
    r'(?<!\w)(?:'
    r'усть-каменогорск|өскемен|павлодар|караганд(?:е|у|ой|инск\w*|инц\w*)(?!\w)|'
    r'қарағанды(?:да|дағы|ға|дан|ның|ны|лық\w*)(?!\w)|актобе|ақтөбе|актюбинск|'
    r'атырау|актау|мангист|маңғыст|шымкент|тараз(?![аы])|кызылорд|қызылорда|'
    r'костанай|қостанай|кокшетау|көкшетау|акмолинск|ақмола|алматинск|жамбыл|'
    r'жетысу|жетісу|талдыкорган|талдықорған|экибастуз|екібастұз|жезказган|жезқазған|'
    r'улытау|ұлытау|конаев|қонаев|семипалатинск|темиртау|теміртау|жанаозен|жаңаөзен|'
    r'хоргос|қорғас(?!ын)|балхаш|балқаш'
    r')'
    r'|(?<![a-z0-9])(?:'
    r'ust-kamenogorsk|oskemen|pavlodar|karaganda|karagandy|qaraghandy|aktobe|aqtobe|'
    r'atyrau|aktau|aqtau|mangystau|mangistau|shymkent|taraz|kyzylorda|qyzylorda|'
    r'kostanay|qostanay|kokshetau|akmola|aqmola|zhambyl|jambyl|zhetysu|taldykorgan|'
    r'ekibastuz|zhezkazgan|ulytau|konaev|temirtau|zhanaozen|khorgos|balkhash|'
    r'semipalatinsk|semey|petropavl'
    r')(?![a-z0-9])',
    re.UNICODE,
)
# Runs on the original-case text. The verb forms above are lowercase and
# follow their complement, so they do not open a headline.
SINO_WATCH_KZ_CASED_PLACE_RE = re.compile(r'(?<!\w)(?:Караганд[аы]|Қарағанды)(?!\w)', re.UNICODE)
# "Central Asia" in Russian (including the older "Средняя Азия"), Kazakh,
# Uzbek, Kyrgyz, Tajik, Turkmen and Turkish.
SINO_WATCH_CA_REGION_RE = re.compile(
    r'(?<!\w)(?:'
    r'центральн(?:ая|ой|ую|ою)\s+ази|центральноазиатск|центрально-азиатск|'
    r'средн(?:яя|ей|юю)\s+ази|среднеазиатск|'
    r'орталық\s+азия|markaziy\s+osiyo|марказий\s+осиё|борбордук\s+азия|'
    r'осиёи\s+марказӣ|merkezi\s+aziýa|orta\s+asya'
    r')',
    re.UNICODE,
)
# English and Uzbek Latin anchors may carry suffixes in headlines ("Central
# Asian", "Kazakhstani", "Toshkentda") but must start a word. "titr" stays a
# whole word because of "titration".
SINO_WATCH_CA_ANCHOR_WHOLE_WORD = {'titr'}

def _sino_watch_ca_anchor_matcher(term):
    if re.fullmatch(r'[a-z0-9][a-z0-9 -]*', term):
        pattern = r'(?<![a-z0-9])' + re.escape(term)
        if term in SINO_WATCH_CA_ANCHOR_WHOLE_WORD:
            pattern += r'(?![a-z0-9])'
        return re.compile(pattern).search
    return lambda text, term=term: term in text

# Turkish and Turkmen country names. Turkmen outlets write "Türkmenistan",
# which the shared table lacks (it has the Turkmen forms of the other four
# countries), so their own-country stories looked label-only. CORE_CA_TERMS
# already lists these names; they stay out of the shared strong-anchor table
# so the main digest's rules do not change.
SINO_WATCH_TURKIC_COUNTRY_TERMS = ['türkmenistan', 'kazakistan', 'kırgızistan', 'özbekistan', 'tacikistan']

SINO_WATCH_CA_ANCHOR_MATCHERS = [
    _sino_watch_ca_anchor_matcher(term)
    for term in STRONG_CA_ANCHOR_LOWER + SINO_WATCH_TURKIC_COUNTRY_TERMS
]

def sino_watch_central_asia_hits(content, raw_text=''):
    """Count Central Asia anchors for the sino-watch signal check.

    content is the lowercased item text; raw_text keeps the original case for
    the oblast abbreviations and the bare Karaganda nominative, which are only
    distinctive with their capital letters.
    """
    hits = sum(1 for matcher in SINO_WATCH_CA_ANCHOR_MATCHERS if matcher(content))
    if CA_ANCHOR_OSH_RE.search(content):
        hits += 1
    if SINO_WATCH_CA_REGION_RE.search(content):
        hits += 1
    if SINO_WATCH_KZ_PLACE_RE.search(content) or (
        raw_text and SINO_WATCH_KZ_CASED_PLACE_RE.search(raw_text)
    ):
        hits += 1
    if (
        raw_text
        and SINO_WATCH_KZ_OBLAST_ABBR_RE.search(raw_text)
        and not any(term in content for term in SINO_WATCH_KZ_OBLAST_ABBR_EXCLUDE)
    ):
        hits += 1
    return hits


def sino_watch_signal_counts(item):
    content = item_content_text(item)
    raw_text = strip_source_boilerplate(item.get('title', '') + ' ' + item.get('summary', ''))
    # body_central_asia counts anchors in the item text only. central_asia also
    # counts the country label of a local source head, which proves where the
    # outlet is based but not that the story concerns Central Asia.
    body_central_asia = sino_watch_central_asia_hits(content, raw_text)
    central_asia = body_central_asia
    if item.get('source_type') == 'sino_watch_local':
        local_meta = sino_watch_local_meta(item.get('source', ''))
        label = clean_text(local_meta.get('country', '')).lower()
        if label:
            central_asia = sino_watch_central_asia_hits(content + ' ' + label, raw_text)
    china_terms = [
        term for term in SINO_WATCH_CHINA_LOWER
        if term not in SINO_WATCH_CHINA_EXACT_TERMS
        and term not in SINO_WATCH_CHINA_WORD_START_TERMS
    ]
    exact_china_hits = sum(
        1 for term in SINO_WATCH_CHINA_EXACT_TERMS
        if re.search(r'(?<!\w)' + re.escape(term) + r'(?!\w)', content, flags=re.UNICODE)
    )
    word_start_china_hits = sum(
        1 for term in SINO_WATCH_CHINA_WORD_START_TERMS
        if sino_watch_term_spans(content, term, word_start=True)
    )
    return {
        'china': count_terms(content, china_terms) + exact_china_hits + word_start_china_hits,
        'central_asia': central_asia,
        'body_central_asia': body_central_asia,
        'dispute': count_terms(content, SINO_WATCH_DISPUTE_LOWER),
        'negative': len(sino_watch_negative_terms_near_china(item)),
        'depth': count_terms(content, SINO_WATCH_DEPTH_LOWER),
    }


def sino_watch_international_source_base(source):
    source = clean_text(source)
    if '｜' in source:
        return source.split('｜', 1)[0].strip()
    if '|' in source:
        return source.split('|', 1)[0].strip()
    return source


def sino_watch_international_source_family(source):
    base = sino_watch_international_source_base(source)
    if base in SINO_WATCH_INTERNATIONAL_MEDIA_SOURCES:
        return '国际媒体与区域专业媒体'
    if base in SINO_WATCH_INTERNATIONAL_RESEARCH_SOURCES:
        return '国际智库与调查机构'
    if base in SINO_WATCH_INTERNATIONAL_MULTILATERAL_SOURCES:
        return '国际组织与多边机构'
    if base in SINO_WATCH_INTERNATIONAL_NEIGHBOR_SOURCES:
        return '周边国家与跨区域研究机构'
    if base in ACADEMIC_SOURCE_NAMES:
        return '高质量学术来源'
    if base in SINO_WATCH_INTERNATIONAL_DISCOVERY_SOURCES:
        surface = clean_text(source).lower()
        if any(term in surface for term in [
            'reuters', 'associated press', 'ap news', 'bbc', 'financial times',
            'the economist', 'new york times', 'washington post', 'nikkei',
            'the guardian', 'al jazeera', 'france 24', 'euronews', 'le monde',
            'foreign policy', 'foreign affairs', 'the diplomat', 'eurasianet',
            'times of central asia', 'cabar', 'iwpr', 'new lines',
        ]):
            return '国际媒体与区域专业媒体'
        if any(term in surface for term in [
            'world bank', 'international monetary fund', 'imf', 'adb', 'ebrd',
            'oecd', 'united nations', 'unescap', 'unicef', 'iom', 'unodc',
            'fao', 'osce', 'carec', 'unrcca',
        ]):
            return '国际组织与多边机构'
        if any(term in surface for term in [
            'carnegie', 'brookings', 'csis', 'chatham house', 'rusi',
            'crisis group', 'sipri', 'iiss', 'rand', 'wilson center',
            'kennan', 'fpri', 'merics', 'pism', 'ifri', 'ecfr', 'euiss',
            'clingendael', 'ponars', 'freedom house', 'human rights watch',
        ]):
            return '国际智库与调查机构'
        if neighboring_perspective_region(surface):
            return '周边国家与跨区域研究机构'
        return '国际深度发现入口'
    if base.startswith('Deep Discovery: Google News'):
        return '国际深度发现入口'
    return '国际与跨区域其他来源'


def is_sino_watch_international_source(item):
    source = clean_text(item.get('source', ''))
    base = sino_watch_international_source_base(source)
    if base in SINO_WATCH_LOCAL_SOURCE_NAMES:
        return False
    return (
        base in SINO_WATCH_INTERNATIONAL_SOURCE_NAMES
        or base in SINO_WATCH_INTERNATIONAL_DISCOVERY_SOURCES
        or base.startswith('Deep Discovery: Google News')
    )


def collect_sino_watch_international_items(all_items, existing_items=None):
    """Reuse international records already fetched by the main pipeline.

    The sidecar must see international reporting and institutional research,
    but it should not make a second request to the same publisher. Copies are
    annotated rather than mutating the main-pipeline records, because the
    latter still feed the public-digest filters.
    """
    existing_keys = set()
    for item in existing_items or []:
        existing_keys.update(sino_watch_history_keys(item))
    source_counts = {}
    family_counts = {}
    reused = []
    for original in all_items or []:
        if not is_sino_watch_international_source(original):
            continue
        source = clean_text(original.get('source', ''))
        family = sino_watch_international_source_family(source)
        source_counts[source] = source_counts.get(source, 0) + 1
        family_counts[family] = family_counts.get(family, 0) + 1
        keys = sino_watch_history_keys(original)
        if keys & existing_keys:
            continue
        item = dict(original)
        item['sino_watch_origin'] = 'international_main_pipeline'
        item['sino_watch_source_type'] = 'sino_watch_international'
        item['sino_watch_source_family'] = family
        item['sino_watch_original_source_type'] = original.get('source_type', '')
        if source in SINO_WATCH_INTERNATIONAL_TIER_ONE_SOURCES:
            item['source_tier'] = 1
        reused.append(item)
        existing_keys.update(keys)
    return reused, {
        'source_counts': source_counts,
        'family_counts': family_counts,
        'reused_items': len(reused),
    }


def is_sino_watch_source_excluded(item):
    surface = ' '.join([
        clean_text(item.get('source', '')),
        clean_text(item.get('publisher', '')),
        clean_text(item.get('link', '')),
    ]).lower()
    return any(term in surface for term in SINO_WATCH_EXCLUDED_PUBLISHER_LOWER)


def is_sino_watch_recent_item(item):
    """Apply the short observation window used by the controversy sidecar.

    The main digest deliberately admits durable institutional research, but an
    everyday controversy monitor must not turn an old archive page into a
    current negative-sentiment item.
    """
    item_date = parse_item_published_date(item)
    if not item_date:
        return False
    age_days = (TODAY - item_date).days
    return -1 <= age_days <= SINO_WATCH_LOOKBACK_DAYS


def sino_watch_basic_candidate(item):
    if not item or is_sino_watch_source_excluded(item):
        return False
    if not is_sino_watch_recent_item(item) or not has_verifiable_publication_time(item):
        return False
    signals = sino_watch_signal_counts(item)
    if sino_watch_is_positive_only(item):
        return False
    return (
        signals['china'] >= 1
        and signals['central_asia'] >= 1
        and signals['negative'] >= 1
    )


def is_sino_watch_candidate(item):
    return bool(item) and not sino_watch_rejection_reason(item)


def sino_watch_rejection_reason(item):
    if is_sino_watch_source_excluded(item):
        return '社交平台或排除来源'
    if not is_sino_watch_recent_item(item) or not has_verifiable_publication_time(item):
        return '日期缺失或超出时效窗口'
    if is_generic_item(item) or is_public_low_value(item) or is_news_aggregation_item(item):
        return '泛化、低价值或聚合内容'
    if is_event_or_conference_announcement(item):
        return '活动或会议通知'
    if sino_watch_is_positive_only(item):
        return '正面合作或一般往来消息'
    if is_official_activity_news(item) and not is_report_grade_item(item):
        return '一般官方活动新闻'
    signals = sino_watch_signal_counts(item)
    if signals['china'] < 1 or signals['central_asia'] < 1 or signals['negative'] < 1:
        return '三项核心信号不完整'
    if not sino_watch_event_evidence(item):
        return '缺少中国因素与争议关联的证据句'
    if signals['body_central_asia'] < 1:
        return '中亚关联仅凭来源所在国判断'
    publisher = clean_text(item.get('publisher', '') or item.get('source', '')).lower()
    trusted_source = (
        int(item.get('source_tier', 3) or 3) <= 2
        or SINO_WATCH_TRUSTED_MATCHER(publisher)
    )
    if not trusted_source:
        return '来源信誉不足'
    has_depth_evidence = (
        (signals['depth'] >= 1 and int(item.get('word_count', 0) or 0) >= 300)
        or is_report_grade_item(item)
        or item.get('source_type') == 'academic_paper'
        or int(item.get('word_count', 0) or 0) >= 600
    )
    if not has_depth_evidence:
        return '原文深度证据不足'
    if is_public_simple_news(item) and not (
        is_report_grade_item(item)
        or int(item.get('word_count', 0) or 0) >= 900
    ):
        return '普通新闻而非深度材料'
    return ''


SINO_WATCH_LEAD_ALLOWED_REASONS = {
    '中亚关联仅凭来源所在国判断', '来源信誉不足',
    '原文深度证据不足', '普通新闻而非深度材料',
}


def sino_watch_score(item):
    signals = sino_watch_signal_counts(item)
    score = (
        signals['china'] * 8
        + signals['central_asia'] * 6
        + signals['dispute'] * 10
        + signals['depth'] * 4
        + min(int(item.get('word_count', 0) or 0) // 250, 8)
    )
    score += {1: 24, 2: 15, 3: 5}.get(int(item.get('source_tier', 3) or 3), 0)
    if is_report_grade_item(item):
        score += 12
    if item.get('summary_enriched'):
        score += 8
    return score


def sino_watch_category(item):
    content = item_content_text(item)
    ranked = []
    for label, terms in SINO_WATCH_CATEGORY_RULES:
        hits = count_terms(content, [term.lower() for term in terms])
        if hits:
            ranked.append((hits, label))
    ranked.sort(key=lambda pair: (-pair[0], pair[1]))
    return ranked[0][1] if ranked else '涉华争议性议题'


def sino_watch_history_keys(item):
    keys = set()
    link = normalize_history_link(item.get('link', ''))
    if link:
        keys.add('url:' + link)
    title_key = normalize_title_key(clean_history_title(item.get('title', '')))
    if title_key:
        keys.add('title:' + title_key)
    core_sig = title_core_signature_key(item.get('title', ''))
    if core_sig:
        keys.add(core_sig)
    return keys


def load_sino_watch_history():
    if not SINO_WATCH_HISTORY_FILE.exists():
        return {}
    try:
        payload = json.loads(SINO_WATCH_HISTORY_FILE.read_text(encoding='utf-8'))
        return payload if isinstance(payload, dict) else {}
    except Exception:
        return {}


def save_sino_watch_history(history):
    try:
        atomic_write_json(SINO_WATCH_HISTORY_FILE, history)
    except Exception:
        pass


def prune_sino_watch_history(history):
    cutoff = TODAY - datetime.timedelta(days=SINO_WATCH_HISTORY_DAYS)
    kept = {}
    for date_text, keys in (history or {}).items():
        try:
            date_value = datetime.date.fromisoformat(str(date_text))
        except Exception:
            continue
        if cutoff <= date_value <= TODAY and isinstance(keys, list):
            kept[str(date_value)] = sorted(set(str(key) for key in keys if key))
    return kept

def sino_watch_prior_keys(history):
    keys = set()
    today_text = str(TODAY)
    for date_text, date_keys in (history or {}).items():
        if date_text == today_text:
            continue
        keys.update(date_keys)
    return keys


def load_sino_watch_lead_history():
    if not SINO_WATCH_LEAD_HISTORY_FILE.exists():
        return {}
    try:
        payload = json.loads(SINO_WATCH_LEAD_HISTORY_FILE.read_text(encoding='utf-8'))
        return payload if isinstance(payload, dict) else {}
    except Exception:
        return {}


def save_sino_watch_lead_history(history):
    try:
        atomic_write_json(SINO_WATCH_LEAD_HISTORY_FILE, history)
    except Exception:
        pass


def prune_sino_watch_lead_history(history):
    cutoff = TODAY - datetime.timedelta(days=SINO_WATCH_LEAD_HISTORY_DAYS)
    kept = {}
    for date_text, keys in (history or {}).items():
        try:
            date_value = datetime.date.fromisoformat(str(date_text))
        except Exception:
            continue
        if cutoff <= date_value <= TODAY and isinstance(keys, list):
            kept[str(date_value)] = sorted(set(str(key) for key in keys if key))
    return kept


def sino_watch_lead_prior_keys(history):
    keys = set()
    today_text = str(TODAY)
    for date_text, date_keys in (history or {}).items():
        if date_text == today_text:
            continue
        keys.update(date_keys)
    return keys


def sino_watch_evidence_label(item):
    if item.get('source_type') == 'academic_paper' or is_report_grade_item(item) or int(item.get('source_tier', 3) or 3) == 1:
        return '较强：报告、学术论文或高权威来源证据'
    if int(item.get('word_count', 0) or 0) >= 900 or item.get('summary_enriched'):
        return '中等：已有较完整报道或原文摘要'
    return '待核验：需寻找第二独立来源和一手文件'


def sino_watch_research_note(item):
    category = sino_watch_category(item)
    notes = {
        '环境、资源与社区冲突': '关注中资项目与地方资源、生态和社区利益之间的冲突，不将报道中的指控直接当作已证实事实。',
        '劳工、就业与社会反应': '关注中国企业、劳务结构与本地就业之间的分配关系，需结合企业信息和当地劳动数据核验。',
        '债务、合同与利益分配': '关注项目融资、合同透明度和地方利益分配，适合进一步寻找贷款、招标和项目执行文件。',
        '腐败、治理与责任追究': '关注涉华项目中的监管、责任和利益输送争议，必须区分调查事实、政治指控与媒体推测。',
        '新疆、边境与权利议题': '关注涉疆、跨境联系和数字治理等议题的地方叙事，原则上需要多语种来源和一手材料交叉核验。',
        '抗议、抵制与政治叙事': '关注争议如何被地方政治力量和社会组织重新表述，不能把单一账号或单篇报道视为社会共识。',
    }
    return notes.get(category, '作为涉华争议性议题线索，需结合独立来源、官方回应和原始文件进一步核验。')


def make_sino_watch_record(item, rank):
    title = clean_title(item.get('title', ''))
    title_cn = item_title_cn(item)
    summary = item_summary_cn(item, 240)
    signals = sino_watch_signal_counts(item)
    return {
        'rank': rank,
        'title': title,
        'title_cn': title_cn,
        'source': clean_text(item.get('source', '')),
        'publisher': clean_text(item.get('publisher', '')),
        'link': clean_text(item.get('link', '')),
        'published': clean_text(item.get('published', '')),
        'category': sino_watch_category(item),
        'evidence_level': sino_watch_evidence_label(item),
        'status': '可进入专题候选' if sino_watch_evidence_label(item).startswith(('较强', '中等')) else '需要交叉核验',
        'summary_cn': summary,
        'research_note': sino_watch_research_note(item),
        'signals': signals,
        'event_evidence': sino_watch_event_evidence(item),
        'source_tier': int(item.get('source_tier', 3) or 3),
        'word_count': int(item.get('word_count', 0) or 0),
    }


def write_sino_watch_outputs(items, stats):
    records = [make_sino_watch_record(item, index) for index, item in enumerate(items, start=1)]
    payload = {
        'pipeline_version': PIPELINE_VERSION,
        'date': str(TODAY),
        'scope': '自动监测公开网页中的中亚涉华负面、争议性或利益冲突议题线索，不等同于事实认定或社会民意测量。',
        'stats': stats,
        'items': records,
    }
    atomic_write_json(SINO_WATCH_JSON_FILE, payload)
    lines = [
        '# 中亚涉华负面舆情研究监测',
        '',
        '**日期**：' + TODAY.strftime('%Y年%m月%d日'),
        '',
        '说明：本文件由每日简报程序旁路自动生成，只记录经过初步筛选的中亚涉华负面、争议性或利益冲突议题。它不是舆情排行榜，也不把单一来源的指控当作事实；正式研究和引用必须回到原文，并核对政府、企业或其他相关方回应。',
        '',
        '**自动筛选口径**：同时具备中国因素、中亚实质关联、明确负面或争议/利益冲突信号、可识别来源和最低深度证据；排除正面合作稿、普通互认/出口/签约消息、Facebook、Telegram 等社交平台碎片、普通快讯、活动稿、聚合摘要和无法核验日期的材料。',
        '',
        '## 今日排查结果',
        '',
    ]
    if not records:
        lines.append('今日没有新增达到自动筛选门槛的涉华负面或争议性议题线索。')
        lines.append('')
    else:
        for record in records:
            lines.append('### ' + str(record['rank']) + '. ' + record['title_cn'])
            lines.append('')
            lines.append('- 议题类别：' + record['category'])
            lines.append('- 初步证据等级：' + record['evidence_level'])
            lines.append('- 处理状态：' + record['status'])
            lines.append('- 内容线索：' + (record['summary_cn'] or '原文摘要不足，需打开链接核验。'))
            lines.append('- 研究提示：' + record['research_note'])
            if record['title_cn'] != record['title']:
                lines.append('- 原题：' + record['title'])
            if record['published']:
                lines.append('- 时间：' + record['published'])
            lines.append('- 来源：' + (record['publisher'] or record['source']))
            if record['link']:
                lines.append('- 原文链接：' + record['link'])
            lines.append('')
    lines.extend([
        '## 自动排查统计',
        '',
        '- 监测查询返回：' + str(stats.get('fetched', 0)) + ' 条；同时命中中国因素、中亚关联和明确负面/争议信号：' + str(stats.get('signal_pass', 0)) + ' 条。',
        '- 基础预筛通过：' + str(stats.get('prefiltered', 0)) + ' 条；通过来源与深度门槛：' + str(stats.get('quality_pass', 0)) + ' 条；跨日重复排除：' + str(stats.get('history_skipped', 0)) + ' 条；本轮重复排除：' + str(stats.get('same_run_skipped', 0)) + ' 条。',
        '- 今日录入档案：' + str(len(records)) + ' 条；“0 条”表示没有新增达到门槛的线索，不表示没有抓取内容。',
        '',
        '本文件不进入公众号版主简报；主简报仍然只收录深度报告、政策分析、长篇调查和高质量学术成果。',
        '',
    ])
    origin_counts = stats.get('origin_counts') or {}
    if origin_counts:
        origin_labels = {
            'international_main_pipeline': '国际来源复用',
            'local_source_head': '中亚五国本土源头',
            'dedicated_sino_queries': '涉华专项发现查询',
        }
        lines.insert(-2, '- 来源层分布：' + '；'.join(
            origin_labels.get(key, key) + ' ' + str(value) + ' 条'
            for key, value in sorted(origin_counts.items(), key=lambda pair: (-pair[1], pair[0]))
        ) + '。')
    family_counts = stats.get('source_family_counts') or {}
    if family_counts:
        lines.insert(-2, '- 国际/跨区域来源门类：' + '；'.join(
            str(key) + ' ' + str(value) + ' 条'
            for key, value in sorted(family_counts.items(), key=lambda pair: (-pair[1], pair[0]))
        ) + '。')
    rejection_reasons = stats.get('rejection_reasons') or {}
    if rejection_reasons:
        lines.insert(-2, '- 未入档原因：' + '；'.join(
            str(key) + ' ' + str(value) + ' 条'
            for key, value in sorted(rejection_reasons.items(), key=lambda pair: (-pair[1], pair[0]))
        ) + '。')
    atomic_write_text(SINO_WATCH_FILE, '\n'.join(lines))
    return records


def make_sino_watch_lead_record(item, rank, rejection_reason):
    record = make_sino_watch_record(item, rank)
    record['status'] = '待核验：' + (rejection_reason or '尚未通过严格专题门槛')
    record['strict_rejection_reason'] = rejection_reason or '尚未通过严格专题门槛'
    return record


def write_sino_watch_lead_outputs(items, stats):
    records = [
        make_sino_watch_lead_record(item, index, item.get('sino_watch_lead_rejection_reason', ''))
        for index, item in enumerate(items, start=1)
    ]
    payload = {
        'pipeline_version': PIPELINE_VERSION,
        'date': str(TODAY),
        'scope': '宽口径保存同时出现中国因素、中亚关联和负面/争议信号、但尚未通过严格来源或深度核验的待核验线索，不等同于事实认定或社会民意测量。',
        'stats': stats,
        'items': records,
    }
    atomic_write_json(SINO_WATCH_LEAD_POOL_JSON_FILE, payload)
    lines = [
        '# 中亚涉华负面舆情宽口径待核验线索池',
        '',
        '**日期**：' + TODAY.strftime('%Y年%m月%d日'),
        '',
        '说明：本文件保存已经同时出现中国因素、中亚关联和明确负面/争议信号，但尚未通过严格涉华专题档案门槛的线索。它用于扩大观察面和后续核验，不把单一来源、普通新闻或机器识别结果当作事实。',
        '',
        '**与严格档案的区别**：严格档案要求来源信誉、原文深度和研究价值同时达标，且正文本身须出现中亚地名、国名或人物；本线索池允许暂时保留来源信誉不足、深度证据不足、普通新闻体裁，或中亚关联只来自本土来源所在国的材料，但仍排除社交平台碎片、正面合作稿、明显聚合内容和无法确认日期的条目。',
        '',
        '## 今日新增线索',
        '',
    ]
    if not records:
        lines.append('今日没有新增宽口径待核验线索。')
        lines.append('')
    else:
        for record in records:
            lines.append('### ' + str(record['rank']) + '. ' + record['title_cn'])
            lines.append('')
            lines.append('- 待核验原因：' + record['strict_rejection_reason'])
            lines.append('- 议题类别：' + record['category'])
            lines.append('- 内容线索：' + (record['summary_cn'] or '原文摘要不足，需打开链接核验。'))
            if record['published']:
                lines.append('- 时间：' + record['published'])
            lines.append('- 来源：' + (record['publisher'] or record['source']))
            if record['link']:
                lines.append('- 原文链接：' + record['link'])
            lines.append('')
    lines.extend([
        '## 宽口径排查统计',
        '',
        '- 同时命中中国因素、中亚关联和负面/争议信号：' + str(stats.get('signal_pass', 0)) + ' 条。',
        '- 进入宽口径候选：' + str(stats.get('prefiltered', 0)) + ' 条；跨日重复排除：' + str(stats.get('history_skipped', 0)) + ' 条；本轮重复排除：' + str(stats.get('same_run_skipped', 0)) + ' 条。',
        '- 今日新增待核验线索：' + str(len(records)) + ' 条。',
        '- 最终复核排除：' + ('；'.join(
            str(reason) + ' ' + str(count) + ' 条'
            for reason, count in sorted((stats.get('final_gate_excluded') or {}).items())
        ) or '0 条') + '。',
        '- 严格门槛未通过原因：' + ('；'.join(
            str(key) + ' ' + str(value) + ' 条'
            for key, value in sorted((stats.get('rejection_reasons') or {}).items(), key=lambda pair: (-pair[1], pair[0]))
        ) if stats.get('rejection_reasons') else '本期没有需要记录的严格门槛淘汰原因') + '。',
        '',
        '本线索池不进入公众号版主简报；正式研究和引用必须回到原文，并寻找第二独立来源或一手文件核验。',
        '',
    ])
    atomic_write_text(SINO_WATCH_LEAD_POOL_FILE, '\n'.join(lines))
    return records


def run_sino_watch_pipeline(raw_items):
    stats = {
        'fetched': len(raw_items or []),
        'signal_pass': 0,
        'prefiltered': 0,
        'quality_pass': 0,
        'history_skipped': 0,
        'same_run_skipped': 0,
        'selected': 0,
        'rejection_reasons': {},
        'origin_counts': {},
        'source_family_counts': {},
    }
    lead_stats = {
        'signal_pass': 0,
        'prefiltered': 0,
        'history_skipped': 0,
        'same_run_skipped': 0,
        'selected': 0,
        'rejection_reasons': {},
        'final_gate_excluded': {},
        'rejected_samples': [],
    }
    history = prune_sino_watch_history(load_sino_watch_history())
    prior_keys = sino_watch_prior_keys(history)
    lead_history = prune_sino_watch_lead_history(load_sino_watch_lead_history())
    lead_prior_keys = sino_watch_lead_prior_keys(lead_history)
    candidates = []
    current_keys = set()
    lead_candidates = []
    lead_current_keys = set()
    for item in raw_items or []:
        if item.get('sino_watch_origin') == 'international_main_pipeline':
            origin = 'international_main_pipeline'
            family = item.get('sino_watch_source_family') or sino_watch_international_source_family(item.get('source', ''))
        elif item.get('source_type') == 'sino_watch_local':
            origin = 'local_source_head'
            local_meta = sino_watch_local_meta(item.get('source', ''))
            family = '中亚五国本土源头：' + clean_text(local_meta.get('country', ''))
        else:
            origin = 'dedicated_sino_queries'
            family = '涉华专项发现查询'
        stats['origin_counts'][origin] = stats['origin_counts'].get(origin, 0) + 1
        stats['source_family_counts'][family] = stats['source_family_counts'].get(family, 0) + 1
        refresh_item_evidence(item)
        signals = sino_watch_signal_counts(item)
        if signals['china'] >= 1 and signals['central_asia'] >= 1 and signals['negative'] >= 1:
            stats['signal_pass'] += 1
            lead_stats['signal_pass'] += 1
        if not sino_watch_basic_candidate(item):
            continue
        stats['prefiltered'] += 1
        lead_stats['prefiltered'] += 1
        keys = sino_watch_history_keys(item)
        # The lead pool has an independent history: a strict-archive hit from
        # a previous day must not suppress a wider, still-unverified watch lead.
        if keys & lead_prior_keys:
            lead_stats['history_skipped'] += 1
        elif keys & lead_current_keys:
            lead_stats['same_run_skipped'] += 1
        else:
            lead_current_keys.update(keys)
            lead_candidates.append(item)
        if keys & prior_keys:
            stats['history_skipped'] += 1
            continue
        if keys & current_keys:
            stats['same_run_skipped'] += 1
            continue
        current_keys.update(keys)
        candidates.append(item)
    candidates.sort(key=lambda item: (-sino_watch_score(item), published_ordinal(item), clean_text(item.get('title', '')).lower()))
    candidates = candidates[:SINO_WATCH_PRE_ENRICH_LIMIT]
    lead_candidates.sort(key=lambda item: (-sino_watch_score(item), published_ordinal(item), clean_text(item.get('title', '')).lower()))
    lead_candidates = lead_candidates[:SINO_WATCH_LEAD_PRE_ENRICH_LIMIT]
    enrichment_items = []
    enrichment_keys = set()
    for item in candidates + lead_candidates:
        identity = normalize_key(item) or normalize_history_link(item.get('link', ''))
        if identity in enrichment_keys:
            continue
        enrichment_keys.add(identity)
        enrichment_items.append(item)
    if enrichment_items:
        resolve_item_links(enrichment_items, label='sino watch candidates and lead pool')
        enrich_items_for_output(enrichment_items, label='sino watch candidates and lead pool')
        for item in enrichment_items:
            refresh_item_evidence(item)
    selected = []
    final_keys = set()
    for item in candidates:
        rejection_reason = sino_watch_rejection_reason(item)
        if rejection_reason:
            reasons = stats['rejection_reasons']
            reasons[rejection_reason] = reasons.get(rejection_reason, 0) + 1
            continue
        stats['quality_pass'] += 1
        keys = sino_watch_history_keys(item)
        if keys & prior_keys:
            stats['history_skipped'] += 1
            continue
        if keys & final_keys:
            stats['same_run_skipped'] += 1
            continue
        final_keys.update(keys)
        selected.append(item)
        if len(selected) >= SINO_WATCH_MAX_ITEMS:
            break
    stats['selected'] = len(selected)
    if selected:
        history[str(TODAY)] = sorted(final_keys)
    else:
        history.pop(str(TODAY), None)
    save_sino_watch_history(prune_sino_watch_history(history))
    selected_keys = set()
    for item in selected:
        selected_keys.update(sino_watch_history_keys(item))
    lead_selected = []
    lead_final_keys = set()
    for item in lead_candidates:
        rejection_reason = sino_watch_rejection_reason(item)
        if not rejection_reason:
            continue
        if (not sino_watch_basic_candidate(item)
                or rejection_reason not in SINO_WATCH_LEAD_ALLOWED_REASONS):
            excluded = lead_stats['final_gate_excluded']
            excluded[rejection_reason] = excluded.get(rejection_reason, 0) + 1
            if len(lead_stats['rejected_samples']) < 5:
                lead_stats['rejected_samples'].append({
                    'title': clean_title(item.get('title', '')), 'link': item.get('link', ''),
                    'source': item.get('source', ''),
                    'reason': rejection_reason, 'signals': sino_watch_signal_counts(item),
                })
            continue
        keys = sino_watch_history_keys(item)
        if keys & lead_prior_keys:
            lead_stats['history_skipped'] += 1
            continue
        if keys & selected_keys:
            continue
        if keys & lead_final_keys:
            lead_stats['same_run_skipped'] += 1
            continue
        lead_final_keys.update(keys)
        item['sino_watch_lead_rejection_reason'] = rejection_reason
        lead_stats['rejection_reasons'][rejection_reason] = lead_stats['rejection_reasons'].get(rejection_reason, 0) + 1
        lead_selected.append(item)
        if len(lead_selected) >= SINO_WATCH_LEAD_MAX_ITEMS:
            break
    lead_stats['selected'] = len(lead_selected)
    if lead_selected:
        lead_history[str(TODAY)] = sorted(lead_final_keys)
    else:
        lead_history.pop(str(TODAY), None)
    save_sino_watch_lead_history(prune_sino_watch_lead_history(lead_history))
    stats['lead_pool'] = lead_stats
    write_sino_watch_outputs(selected, stats)
    write_sino_watch_lead_outputs(lead_selected, lead_stats)
    return stats

# ================================================================
#  分类逻辑
# ================================================================
def categorize_item(item):
    s = item['source']
    t = (item.get('title','') + ' ' + item.get('summary','')).lower()

    if s in THINK_TANK_SOURCES:
        return 'think_tank'
    if s in RU_SOURCES:
        return 'ru'
    if s in LOCAL_KZ or s in LOCAL_UZ or s in LOCAL_KG or s in LOCAL_TJ or s in LOCAL_TM or s in REGIONAL_LOCAL:
        return 'local'
    if s in CN_SOURCES:
        return 'cn'
    if any(kw in t for kw in ['election', 'constitution', 'security', 'terrorism', 'military', 'border', 'taliban', 'afghanistan', 'opposition', 'government', 'cabinet', 'minister', 'president', 'prime minister', 'judiciary', 'corruption', 'akim', 'reform']):
        return 'pol_sec'
    if any(kw in t for kw in ['gas', 'oil', 'pipeline', 'mining', 'investment', 'trade', 'water', 'economic', 'gdp', 'currency', 'som', 'tenge', 'somoni', 'sum', 'manat', 'banking', 'ebrd', 'world bank', 'aisdb', 'export', 'import', 'sanction', 'inflation', 'remittance', 'labor migration', 'uranium', 'gold', 'lithium', 'copper', 'irrigation', 'dam project']):
        return 'econ'
    if any(kw in t for kw in ['eu ', 'diplomacy', 'summit', 'visit', 'partnership', 'strategy', 'us aid', 'russia central asia', 'moscow', 'putin', 'post-soviet', 'eurasian', 'sco', 'shanghai cooperation', 'turkic council', 'cica', 'eeu', 'eaeu', 'csto', 'collective security', 'beijing', 'china central asia']):
        return 'diplomacy'
    return 'news'

def clean_title(title):
    return clean_text((title or '').replace('#', '')).strip()

def is_report_grade_institution_item(item):
    return item.get('source_type') == 'institution_publication' and is_report_grade_item(item)

def is_long_institution_report(item):
    """Report-grade institution output whose measured length supports "long-form"."""
    if not is_report_grade_institution_item(item):
        return False
    word_count = int(item.get('word_count', 0) or 0)
    # Unknown length keeps the established label; a measured short page does not.
    return word_count == 0 or word_count >= 600

def reading_note(item):
    tags = tag_item(item)
    source = item.get('source', '')
    if is_report_grade_institution_item(item):
        if is_long_institution_report(item):
            return '权威机构长篇研究报告，适合用于专题研判、制度比较与背景核验。'
        # Short measured pages keep the institution label without the length claim.
        return '权威机构研究出版物，适合用于专题研判与背景核验。'
    if source in ACADEMIC_SOURCE_NAMES or item.get('academic_quality'):
        venue = clean_text(item.get('academic_venue', ''))
        if venue:
            return '白名单期刊论文（' + venue + '），适合纳入文献综述、理论对话与专题书目。'
        return '白名单期刊论文，适合纳入文献综述、理论对话与专题书目。'
    if is_policy_data_item(item):
        return '官方或机构来源，适合核对政策口径、数据和表述。'
    if is_deep_item(item):
        return '深度来源，适合作为专题研判、文献综述和背景阅读。'
    if source in LOCAL_AND_OFFICIAL_SOURCES:
        return '本地来源，可用于观察国内议程设置和政策执行细节。'
    if any(tag in tags for tag in ['政治治理', '安全防务', '经济能源', '水资源气候', '外交关系']):
        return '议题相关度较高，可作为后续跟踪线索。'
    return ''

def append_wechat_item(lines, item, item_no, translate_summary=True, translate_title=True):
    title = clean_title(item.get('title', ''))
    link = item.get('link', '').strip()
    summary = clean_text(item.get('summary', '')).strip()
    published = clean_text(item.get('published', '')).strip()
    source = item.get('source', '').strip()
    title_cn = translate_text(title) if translate_title else title
    summary_cn = translate_text(summary) if summary and translate_summary else summary
    tags = tag_item(item)

    lines.append(f'**{item_no}. {title_cn}**')
    lines.append(f'来源｜{source}')
    if tags:
        lines.append('标签｜' + ' / '.join(format_public_tags(tags)))
    note = reading_note(item)
    if note:
        lines.append('研究价值｜' + note)
    if summary_cn:
        lines.append('摘要｜' + summary_cn)
    if title_cn != title:
        lines.append('原题｜' + title)
    if published:
        lines.append('时间｜' + published)
    lines.extend(item_link_lines(item, bullet=False))
    lines.append('—')
    lines.append('')

def topic_overview(items):
    counts = {}
    topic_labels = set(TOPIC_TAGS.keys())
    for item in items[:60]:
        for tag in tag_item(item):
            if tag in topic_labels:
                counts[tag] = counts.get(tag, 0) + 1
    ranked = sorted(counts.items(), key=lambda pair: (-pair[1], pair[0]))
    return [label for label, _ in ranked[:5]]

def write_internal_review_file(items):
    lines = []
    lines.append('# 中亚研究内部备查线索')
    lines.append('')
    lines.append('**' + TODAY.strftime('%Y年%m月%d日') + '**')
    lines.append('')
    lines.append('说明：本文件只存放“有研究价值、但因表述敏感/平台风险不宜进入公众号正文”的深度线索；普通新闻与低价值动态会被丢弃，不会进入本文件。仅供内部阅读、原文核验和选题跟踪。')
    lines.append('')
    if not items:
        lines.append('本期没有被公众号稳妥版移出的线索。')
    else:
        for index, item in enumerate(items[:80], start=1):
            append_wechat_item(lines, item, index, False, True)
    atomic_write_text(INTERNAL_REVIEW_FILE, '\n'.join(lines))

def trim_text(text, max_len=180):
    text = clean_text(text)
    if len(text) <= max_len:
        return text
    boundary_window = text[:max_len]
    boundaries = [
        match.end()
        for match in re.finditer(r'[。！？!?](?:\s|$)', boundary_window)
    ]
    if boundaries:
        boundary = boundaries[-1]
        if boundary >= max_len * 0.55:
            return text[:boundary].strip()
    return text[:max_len].rstrip(' ，,。！？!?.;；') + '……'

def trailing_publisher_names(item):
    """Publisher labels that aggregators append to headlines, longest first."""
    raw_names = [clean_text(item.get('publisher', ''))]
    source = clean_text(item.get('source', ''))
    if '｜' in source:
        raw_names.append(source.split('｜', 1)[1])
    names = set()
    for raw in raw_names:
        name = raw.strip(' —–-|')
        if not name:
            continue
        names.add(name)
        head = name.split('|', 1)[0].strip(' —–-')
        if head:
            names.add(head)
    return sorted((name for name in names if len(name) >= 3), key=len, reverse=True)

def strip_trailing_publisher_name(title, item):
    """Remove " - Publisher" tails (repeated ones included) from display titles."""
    names = trailing_publisher_names(item)
    if not names:
        return title
    alternatives = '|'.join(r'\s+'.join(map(re.escape, name.split())) for name in names)
    pattern = re.compile(r'\s*[-–—|]\s*(?:' + alternatives + r')\s*[-–—|]?\s*$', re.I)
    stripped = title
    for _ in range(4):
        candidate = pattern.sub('', stripped).strip()
        if candidate == stripped:
            break
        stripped = candidate
    # A headline that is mostly the publisher name is kept as delivered.
    return stripped if len(stripped) >= 15 else title

def translate_item_text(text, item):
    hint = item.get('language', '') or item.get('local_language', '') or sino_watch_local_meta(item.get('source', '')).get('language', '')
    if hint:
        return translate_text(text, source_lang=hint)
    return translate_text(text)


def verified_chinese_display(translated, original, label):
    if detect_lang(original) == 'zh' or looks_translated(translated, original):
        return translated
    return '【中文' + label + '待核验】' + original


def item_title_cn(item):
    title = clean_title(item.get('title', ''))
    title = re.sub(
        r'\s*[-–—|]\s*(?:The Foreign Policy Centre|Foreign Policy Centre|'
        r'KAZAKHSTAN INSTITUTE FOR STRATEGIC STUDIES UNDER THE PRESIDENT OF THE REPUBLIC OF KAZAKHSTAN|'
        r'Stimson Center|CSIS|The Oxus Society|Oxus Society|Brookings Institution|Brookings|'
        r'Eurasia Review|The Times of Central Asia)\s*$',
        '',
        title,
        flags=re.I,
    ).strip()
    title = strip_trailing_publisher_name(title, item)
    # Keep document type in the metadata fields, not as stray English in the
    # Chinese display title.
    title = re.sub(r'\s*[-–—|]\s*(?:OpEd|Analysis)\s*$', '', title, flags=re.I).strip()
    title_key = title.lower().replace('–', '-').replace('—', '-')
    link_path = urllib.parse.urlparse(item.get('link', '') or '').path.lower()
    if 'joint-working-group-on-international-and-eu-water-diplomacy-in-focus-central-asia' in link_path:
        title = 'Joint Working Group on International and EU Water Diplomacy - In Focus: Central Asia'
        title_key = title.lower()
    elif 'charting-central-asias-technological-renaissance-and-future-potential' in link_path:
        title = "Charting Central Asia's Technological Renaissance and Future Potential"
        title_key = title.lower()
    overrides = {
        'astana and almaty: central asia’s two-city advantage': '阿斯塔纳和阿拉木图：中亚的双城优势',
        "astana and almaty: central asia's two-city advantage": '阿斯塔纳和阿拉木图：中亚的双城优势',
        'iran sanctions reach beyond tehran: what’s at stake for central asia': '伊朗制裁超越德黑兰：中亚面临哪些风险',
        "iran sanctions reach beyond tehran: what's at stake for central asia": '伊朗制裁超越德黑兰：中亚面临哪些风险',
        'retreating rights - kyrgyzstan: introduction': '权利倒退：吉尔吉斯斯坦导论',
        'numbers and destinies: lessons from the 2025 annual address': '数字与命运：2025年国情咨文的启示',
        'as it turns 25, the shanghai cooperation organization reflects the new world order': '上海合作组织成立25周年：它折射出怎样的新世界秩序',
        'eurasia’s shifting balance of influence: an opening for the united states?': '欧亚力量格局正在重塑：美国的机会窗口？',
        'цикл в новых декорациях. как изменился узбекистан за 10 лет без каримова': '新场景下的循环：没有卡里莫夫的十年，乌兹别克斯坦发生了什么变化',
        'неуслышанные: проблема равного доступа к образованию детей с нарушением слуха в школах казахстана и узбекистана': '未被听见：哈萨克斯坦和乌兹别克斯坦听障儿童的平等受教育问题',
        'aitys(h) as a form of civic activism in kazakhstan and kyrgyzstan': '阿依特斯诗歌对唱：哈萨克斯坦和吉尔吉斯斯坦的公民行动形式',
        'informal civil society initiatives in non-western societies: the mahallas of uzbekistan': '非西方社会的非正式公民社会实践：乌兹别克斯坦的马哈拉社区',
        'informal civil society initiatives in non-western societies: mahallas in uzbekistan': '非西方社会的非正式公民社会实践：乌兹别克斯坦的马哈拉社区',
        'afghanistan critical minerals: can central asia help unlock them?': '阿富汗关键矿产：中亚能否帮助释放其开发潜力？',
        'trans-caspian fiber optic cable - unpacked': '跨里海光纤电缆：进展、影响与待解问题',
        '“a fourth political reset?”: an interview with kyrgyz political scientist emil dzhuraev': '“第四次政治重置？”：专访吉尔吉斯斯坦政治学家埃米尔·朱拉耶夫',
        'central asia: facing radical islam': '中亚：面对激进伊斯兰主义',
        "azerbaijan's pivot to central asia": '阿塞拜疆转向中亚',
        'диалогтың қысқаша мазмұны: kazakhstan futures': '对话摘要：哈萨克斯坦未来情景',
        'new oecd assessment reveals central asia’s student performance': '经合组织最新评估揭示中亚学生学业表现',
        "new oecd assessment reveals central asia's student performance": '经合组织最新评估揭示中亚学生学业表现',
        'why are egemen, qazaqstan tv, khabar a far more distant world than american magazine and french journalist for west kazakhs': '西哈萨克斯坦的信息距离：本国官方媒体为何不及欧美媒体贴近当地',
    }
    if title_key in overrides:
        return overrides[title_key]
    translated = normalize_research_translation(translate_item_text(title, item), title)
    return verified_chinese_display(translated, title, '标题')

# Astana Times cards (and reposts) open with "By <author> in <sections> on
# <day> <Month> <year>"; translated, the sections read like magazine names.
NEWS_CARD_BYLINE_RE = re.compile(
    r"^By\s+[A-Z][\w.'\u2019 -]{1,60}?\s+in\s+.{1,90}?\s+on\s+\d{1,2}\s+"
    r"(?:January|February|March|April|May|June|July|August|September|October|November|December)"
    r"\s+20\d{2}\s+"
)

def strip_news_card_byline(text):
    """Drop a leading news-card byline before the display summary is translated."""
    match = NEWS_CARD_BYLINE_RE.match(text or '')
    if not match:
        return text
    rest = text[match.end():].strip()
    return rest if len(rest) >= 40 else text

def item_summary_cn(item, max_len=220):
    title_lowered = clean_title(item.get('title', '')).lower()
    if (
        item.get('source') == 'World Bank Documents & Reports'
        and 'recommendations for scaling-up nature-based solutions' in title_lowered
    ):
        return '报告聚焦中亚土地退化与气候压力，分析如何通过区域合作扩大基于自然的景观修复方案，特别是在共享流域和跨境生态廊道中提升社区、生态系统与基础设施韧性。'
    title = clean_title(item.get('title', ''))
    raw_summary = strip_news_card_byline(clean_rss_summary_html(item.get('summary', '')))
    if re.search(r'\b(?:Photo Credit|Image):', raw_summary):
        raw_summary = normalize_summary_display_text(raw_summary, item)
    if summary_context_mismatch(title, raw_summary):
        return ''
    abstract = ''
    if is_academic_item(item):
        abstract = clean_text(item.get('academic_abstract', ''))
    elif item.get('source_type') == 'institution_publication':
        abstract = clean_text(item.get('research_abstract', ''))
    if abstract and not summary_context_mismatch(title, abstract):
        raw_summary = research_abstract_excerpt(abstract)
    summary = normalize_summary_display_text(raw_summary, item)
    if not summary:
        # Last-resort clue from title framing, still better than empty.
        if any(term in title.lower() for term in ['analysis', 'expert views', 'report', 'study', 'brief']):
            return '原文摘要不足，中文摘要待核验。'
        return ''
    if title and summary.lower().startswith(title.lower()):
        summary = clean_text(summary[len(title):].lstrip(' :：-–—|'))
    # Drop summary that is basically the title plus publisher junk.
    summary_cmp = re.sub(r'\W+', '', summary.lower())
    title_cmp = re.sub(r'\W+', '', title.lower())
    if title_cmp and summary_cmp in {title_cmp, title_cmp + 'eurasianet', title_cmp + 'thediplomat'}:
        return ''
    if len(summary) < 40 and title_cmp and title_cmp in summary_cmp:
        return ''
    # First consult the raw-summary translation cache. Existing caches were
    # built before metadata cleanup, so cleaning the translated result preserves
    # those verified Chinese abstracts instead of falling back to English during
    # offline re-screening. If no usable translation exists, translate the
    # cleaned text and apply the same cleanup again.
    translated_raw = manual_summary_translation_override(raw_summary) or translate_item_text(raw_summary, item)
    translated = normalize_summary_display_text(translated_raw, item)
    if (
        not translated
        or (re.search(r'[A-Za-zА-Яа-я]', translated) and not re.search(r'[\u4e00-\u9fff]', translated))
    ) and summary != raw_summary:
        translated = normalize_summary_display_text(
            manual_summary_translation_override(summary) or translate_item_text(summary, item),
            item,
        )
    # If translation collapses into title-like noise, keep a trimmed original excerpt.
    if translated and title and normalize_title_key(translated) == normalize_title_key(title):
        translated = summary
    translated = normalize_research_translation(translated or summary, raw_summary)
    display = trim_text(verified_chinese_display(translated, summary, '摘要'), max_len)
    if display and summary_needs_continuation_marker(raw_summary):
        if not display.endswith(('……', '…', '...')) and not summary_has_terminal_punctuation(display):
            display = display.rstrip(' ，,。！？!?;；:：') + '……'
    return display

def item_public_tags(item):
    return format_public_tags(tag_item(item))

def item_topic_text(item):
    tags = item_public_tags(item)
    return ' / '.join(tags[:3]) if tags else '综合观察'

def core_question_for_item(item):
    tags = item_public_tags(item)
    if '经济能源' in tags:
        return '该动态将如何影响中亚经济转型、能源配置与产业链布局？'
    if '水资源气候' in tags:
        return '该议题对中亚水资源治理、能源供给和农业韧性有何影响？'
    if '对外关系' in tags:
        return '该动态如何改变中亚国家的多向合作空间与区域互联互通？'
    if '治理动态' in tags:
        return '相关制度或政策变化将如何影响国家治理能力与发展预期？'
    if '社会文化' in tags:
        return '该现象如何反映中亚社会结构、身份认同或公共服务变化？'
    if '区域稳定' in tags:
        return '该线索对区域稳定、跨境协作和风险治理有何启示？'
    return '该线索对理解中亚区域变化有什么研究价值？'

def research_value_for_item(item):
    source = item.get('source', '')
    tags = item_public_tags(item)
    priority_topics = item.get('priority_topics', [])
    title_surface = item_title_text(item).lower()
    content = item_content_text(item)
    mechanism = mechanism_reading_for_item(item)
    if mechanism:
        return (
            '可围绕“' + mechanism['reading_question'] +
            '”阅读作者解释，注意证据与案例边界；对华合作含义须另行核验。'
        )
    if any(term in content for term in ['mahalla', 'махалл', '马哈拉']):
        return '从马哈拉社区切入，观察非正式互助、地方治理与国家制度的关系。'
    if (
        any(term in content for term in ['kinship', 'zhuz', '亲缘网络'])
        or (
            re.search(r'\blineage\b', content)
            and re.search(r'\b(?:clan|tribal|dynastic)\b', content)
        )
    ):
        return '可围绕亲缘网络、地方权威与资源分配提出研究问题，须区分具体案例与全国性判断。'
    if 'aitys' in content and 'civic activism' in content:
        return '将诗歌对唱与公民表达联系起来，提供理解非正式公共空间的文化切口。'
    if 'islamic civil society' in content:
        return '可考察宗教性互助组织如何参与公共服务，并与国家和世俗社会组织互动。'
    if any(term in content for term in ['historical memory', 'historical narrative', '历史记忆']):
        return '可比较历史叙事、国家认同与现实政治之间的联系，不能将官方叙事等同于社会共识。'
    if is_report_grade_institution_item(item):
        if is_long_institution_report(item):
            return '提供权威机构的长篇、结构性证据，可用于专题研判、制度比较并核验跨领域判断。'
        # Never fall through to topic blurbs, which match on a single keyword.
        return '提供权威机构的研究观点，适合用于专题研判，并与其他来源交叉核验。'
    if any(term in title_surface for term in ['armed forces', 'military', 'defence', 'defense', 'security sector']):
        return '可用于比较中亚国家安全部门建设、军事能力调整与区域安全结构变化。'
    if '安全、防务与边境秩序' in priority_topics:
        return '聚焦军事能力、安全部门、边境秩序或阿富汗外溢风险，适合研判区域安全结构与政策选择。'
    if '政治经济与国家能力' in priority_topics:
        return '可用于分析财政金融、国家能力、产业政策与制度安排如何共同塑造中亚的发展路径。'
    if '水资源与气候约束' in priority_topics:
        return '聚焦中亚长期约束性议题，可用于跟踪水资源、气候压力与区域合作机制的互动。'
    if '中间走廊与互联互通' in priority_topics:
        return '关系到中亚作为跨里海和欧亚物流节点的战略位置，适合跟踪通道、投资与制度瓶颈。'
    if '关键矿产与能源转型' in priority_topics:
        return '有助于判断能源转型、矿产开发和外部资本进入对中亚发展路径的影响。'
    if '大国关系与多向量外交' in priority_topics:
        return '可观察中亚国家在大国之间的政策平衡、议程设置和合作空间。'
    if '治理改革与制度演进' in priority_topics:
        return '有助于理解中亚国家制度改革话语、治理工具和政治传统再解释。'
    if '劳务移民与社会结构' in priority_topics:
        return '适合跟踪劳务流动、人口结构与社会政策变化对国家治理的影响。'
    if source in TELEGRAM_SOURCES:
        return '来自本地语种或区域 Telegram 公开频道，可补足官网与英文媒体之外的议程设置和现场观察。'
    if source in (set(PDF_REPORT_SOURCES) | REPORT_API_SOURCE_NAMES):
        return '机构报告或 PDF 入口，适合提取数据、图表、政策判断和可引用的背景材料。'
    if source in MEETING_MINUTES_SOURCES:
        return '会议纪要、新闻稿或多边机制材料，适合核对官方议程、合作措辞和机构间互动。'
    if source in ACADEMIC_SOURCE_NAMES:
        prefix = '长期学术研究材料' if is_long_term_research_item(item) else '近期学术论文线索'
        return prefix + '，适合进入文献综述、理论框架更新和专题书目积累。'
    if is_policy_data_item(item):
        return '适合用于核对官方政策口径、原始数据和机构表述，后续可作为报告写作的事实依据。'
    if is_deep_item(item) or is_strict_deep_public_item(item):
        title = item_title_text(item)
        if 'news analysis' in title or 'analysis' in title:
            return '带有明确分析框架的深度报道，适合提取机制解释、行为体动机与政策含义。'
        if 'expert views' in title or 'commentary' in title:
            return '专家评论/观点类材料，适合对照不同机构判断并补充研究假设。'
        if item.get('word_count', 0) >= 1000 or item.get('summary_enriched'):
            return '正文信息较充分，适合作为专题研究的背景材料并与官方数据交叉验证。'
        return '适合作为专题研究的背景材料，可与智库报告、官方数据和本地媒体信息交叉验证。'
    if source in LOCAL_AND_OFFICIAL_SOURCES:
        return '有助于观察本地政策落地、国内议程设置和社会经济运行细节。'
    if '经济能源' in tags or '对外关系' in tags:
        return '可作为跟踪区域互联互通、投资合作和外部伙伴关系变化的线索。'
    return '可作为后续选题跟踪线索，建议结合原文与其他来源进行核验。'

def source_note_for_item(item):
    source = item.get('source', '').strip()
    link = item.get('link', '').strip()
    if link:
        return '> 来源：' + source + '｜原文链接：' + link
    return '> 来源：' + source

def append_doubao_headline(lines, item, item_no):
    title = item_title_cn(item)
    summary = item_summary_cn(item, 230)
    tags = item_public_tags(item)
    published = clean_text(item.get('published', ''))
    lines.append('### ' + str(item_no) + '. ' + title)
    lines.append('')
    lines.append('**核心问题**：' + core_question_for_item(item))
    lines.append('')
    lines.append('**关键发现**：')
    if summary:
        lines.append('- 【' + item.get('source', '') + '】' + summary)
    else:
        lines.append('- 【' + item.get('source', '') + '】该条目聚焦“' + item_topic_text(item) + '”，可作为观察中亚相关议题的新线索。')
    if tags:
        lines.append('- 议题标签：' + '、'.join(tags[:4]))
    if published:
        lines.append('- 时间线索：' + published)
    lines.append('')
    lines.append('**研究价值**：' + research_value_for_item(item))
    lines.append('')
    lines.append(source_note_for_item(item))
    lines.append('')
    lines.append('---')
    lines.append('')

def select_public_items(pool, limit, used_keys, published_items, predicate=None, source_counts=None, max_per_source=MAX_PUBLIC_ITEMS_PER_SOURCE):
    selected = []
    source_counts = source_counts if source_counts is not None else {}
    academic_count = sum(1 for item in published_items if is_academic_item(item))
    for item in pool:
        key = normalize_key(item)
        if key in used_keys:
            continue
        if predicate and not predicate(item):
            continue
        source_key = public_source_key(item)
        source_limit = max_per_source
        if is_academic_item(item):
            source_limit = min(source_limit, MAX_PUBLIC_ITEMS_PER_ACADEMIC_VENUE)
            if academic_count >= MAX_PUBLIC_ACADEMIC_ITEMS:
                continue
        if source_counts.get(source_key, 0) >= source_limit:
            continue
        used_keys.add(key)
        source_counts[source_key] = source_counts.get(source_key, 0) + 1
        if is_academic_item(item):
            academic_count += 1
        selected.append(item)
        published_items.append(item)
        if len(selected) >= limit:
            break
    return selected

def is_headline_candidate(item):
    title = clean_title(item.get('title', '')).lower()
    summary = clean_text(item.get('summary', ''))
    if is_academic_item(item):
        return False
    if not is_strict_deep_public_item(item):
        return False
    if is_report_grade_item(item):
        return False
    if not summary and ('roundup' in title or '综述' in title):
        return False
    return bool(summary or item_public_tags(item))

def is_substantive_deep_item(item):
    title = clean_title(item.get('title', '')).lower()
    summary = clean_text(item.get('summary', ''))
    if is_academic_item(item):
        return False
    if not is_strict_deep_public_item(item):
        return False
    if is_report_grade_item(item):
        return False
    if not summary and ('roundup' in title or '综述' in title):
        return False
    return bool(summary or item_public_tags(item))

def is_policy_table_candidate(item):
    return is_substantive_policy_document(item)
def markdown_escape_cell(text):
    return clean_text(text).replace('|', '｜').replace('\n', ' ')

def append_item_table(lines, items):
    lines.append('| 线索 | 来源 | 议题 | 研究意义 |')
    lines.append('|---|---|---|---|')
    for item in items:
        title = markdown_escape_cell(trim_text(item_title_cn(item), 42))
        source = markdown_escape_cell(item.get('source', ''))
        topic = markdown_escape_cell(item_topic_text(item))
        value = markdown_escape_cell(trim_text(research_value_for_item(item), 48))
        lines.append('| ' + title + ' | ' + source + ' | ' + topic + ' | ' + value + ' |')
    lines.append('')

def research_agenda_for_topic(topic):
    mapping = {
        '经济能源': '跟踪能源、矿产、交通走廊与投资项目的联动，重点观察项目融资、产能约束和产业链本地化。',
        '水资源气候': '关注枯水期、水电调度、农业用水和跨境水资源协调，识别其对区域合作的长期影响。',
        '对外关系': '观察中亚国家在多边机制、双边访问和经贸合作中的多向平衡策略。',
        '治理动态': '跟踪制度改革、公共治理和政策执行细节，关注官方表述与实际落地之间的差异。',
        '社会文化': '关注教育、人口、劳务流动、身份认同和文化政策对国家建设的影响。',
        '区域稳定': '以风险治理和跨境协作为框架，观察区域机制如何回应非传统挑战。',
    }
    return mapping.get(topic, '继续跟踪该议题的政策变化、数据更新和本地社会反应。')

def append_research_agenda(lines, topics):
    if not topics:
        topics = ['经济能源', '对外关系', '治理动态']
    for topic in format_public_tags(topics)[:5]:
        lines.append('- **' + topic + '**：' + research_agenda_for_topic(topic))
    lines.append('')

def source_summary(items):
    buckets = {
        '本地语种/Telegram': [],
        '报告/会议/论文': [],
        '智库/深度媒体': [],
        '官方与机构': [],
        '本地媒体': [],
        '国际媒体': [],
    }
    for item in items:
        source = item.get('source', '')
        if source in TELEGRAM_SOURCES:
            buckets['本地语种/Telegram'].append(source)
        elif source in PDF_REPORT_SOURCES or source in REPORT_API_SOURCE_NAMES or source in MEETING_MINUTES_SOURCES or source in ACADEMIC_SOURCE_NAMES:
            buckets['报告/会议/论文'].append(source)
        elif source in THINK_TANK_SOURCES or source in DEEP_ANALYSIS_SOURCES:
            buckets['智库/深度媒体'].append(source)
        elif source in OFFICIAL_POLICY_SOURCES:
            buckets['官方与机构'].append(source)
        elif source in LOCAL_AND_OFFICIAL_SOURCES:
            buckets['本地媒体'].append(source)
        else:
            buckets['国际媒体'].append(source)
    lines = []
    for label, sources in buckets.items():
        unique_sources = sorted(set(sources))[:10]
        if unique_sources:
            lines.append('- **' + label + '**：' + '、'.join(unique_sources))
    return lines

def render_doubao_public_digest(
    deduped, deep_focus, policy_focus, cats,
    active_feeds, active_web, feed_jobs, web_jobs, candidate_web_jobs,
    cross_day_skipped, internal_review_items, sino_watch_stats=None
):
    used_keys = set()
    published_items = []
    lines = []
    active_feed_sources = sources_with_items(feed_jobs)
    active_web_sources = sources_with_items(web_jobs)
    candidate_active_sources = sources_with_items(candidate_web_jobs)
    candidate_text = '；候选网页源 ' + str(candidate_active_sources) + '/' + str(len(get_active_candidate_web_sources())) + ' 返回非空（尚未过滤）' if TEST_CANDIDATE_SOURCES else ''
    topic_focus = topic_overview(deduped)
    public_topics = format_public_tags(topic_focus)

    lines.append('# 中亚研究每日简报（深度分析版）')
    lines.append('')
    lines.append('**日期：' + TODAY.strftime('%Y年%m月%d日') + '**')
    lines.append('')
    lines.append('---')
    lines.append('')
    lines.append('本简报面向中亚区域国别研究，参考“专题综述+深度点评+来源汇总”的写法，优先呈现研究价值较高的公开信息。')
    if public_topics:
        lines.append('')
        lines.append('**本期关注方向**：' + '、'.join(public_topics) + '。')
    lines.append('')
    lines.append('---')
    lines.append('')

    headline_pool = deep_focus[:12] + policy_focus[:8] + cats.get('econ', [])[:8] + cats.get('diplomacy', [])[:8] + deduped
    headlines = select_public_items(headline_pool, 6, used_keys, published_items, is_headline_candidate)
    lines.append('## 一、头条深度（Top Deep Dives）')
    lines.append('')
    if headlines:
        for index, item in enumerate(headlines, start=1):
            append_doubao_headline(lines, item, index)
    else:
        lines.append('本期未抓取到足够的高价值头条线索。')
        lines.append('')

    lines.append('## 二、智库报告与深度媒体（Think Tanks & Deep Reads）')
    lines.append('')
    think_items = select_public_items(deep_focus + cats.get('think_tank', []), 8, used_keys, published_items, is_substantive_deep_item)
    if think_items:
        append_item_table(lines, think_items)
    else:
        lines.append('本期暂无新增可发布的智库深读条目。')
        lines.append('')

    lines.append('## 三、政策追踪与数据线索（Policy & Data）')
    lines.append('')
    policy_items = select_public_items(policy_focus + cats.get('local', []) + deduped, 8, used_keys, published_items, is_policy_table_candidate)
    if policy_items:
        append_item_table(lines, policy_items)
    else:
        lines.append('本期暂无新增可发布的政策与数据线索。')
        lines.append('')

    lines.append('## 四、经济、能源与互联互通（Economy & Connectivity）')
    lines.append('')
    econ_items = select_public_items(cats.get('econ', []) + deduped, 8, used_keys, published_items, lambda item: '经济能源' in item_public_tags(item))
    if econ_items:
        append_item_table(lines, econ_items)
    else:
        lines.append('本期暂无新增可发布的经济能源条目。')
        lines.append('')

    lines.append('## 五、对外关系与区域合作（Diplomacy & Cooperation）')
    lines.append('')
    diplomacy_items = select_public_items(cats.get('diplomacy', []) + deduped, 8, used_keys, published_items, lambda item: '对外关系' in item_public_tags(item))
    if diplomacy_items:
        append_item_table(lines, diplomacy_items)
    else:
        lines.append('本期暂无新增可发布的对外关系条目。')
        lines.append('')

    lines.append('## 六、社会与人文纵深（Society & Humanities）')
    lines.append('')
    society_items = select_public_items(deduped, 6, used_keys, published_items, lambda item: '社会文化' in item_public_tags(item))
    if society_items:
        append_item_table(lines, society_items)
    else:
        lines.append('本期暂无新增可发布的社会人文条目。')
        lines.append('')

    lines.append('## 七、研究前瞻（Research Agenda）')
    lines.append('')
    append_research_agenda(lines, topic_focus)

    lines.append('## 八、今日信息来源汇总')
    lines.append('')
    source_lines = source_summary(published_items)
    if source_lines:
        lines.extend(source_lines)
    else:
        lines.append('- 本期公开正文未形成稳定来源汇总。')
    lines.append('')

    lines.append('## 九、资料来源与使用说明')
    lines.append('')
    lines.append('本期抓取范围：启用 ' + str(len(active_feeds)) + '/' + str(len(FEEDS)) + ' 个 RSS 源、' + str(len(active_web)) + '/' + str(len(WEB_SOURCES)) + ' 个网页源；有效返回：RSS ' + str(active_feed_sources) + '/' + str(len(active_feeds)) + '，网页 ' + str(active_web_sources) + '/' + str(len(active_web)) + candidate_text + '；跨日去重排除 ' + str(cross_day_skipped) + ' 条；公众号正文候选 ' + str(len(deduped)) + ' 条。')
    lines.append('')
    retained_internal_review_items = [
        item for item in internal_review_items
        if normalize_key(item) not in {normalize_key(published_item) for published_item in published_items}
    ]
    lines.extend(format_auxiliary_statistics_lines(len(retained_internal_review_items), sino_watch_stats))
    lines.append('')
    lines.append('说明：本简报为公开信息自动聚合与中文整理结果，机器翻译和自动分类可能存在偏差；涉及事实、数字、机构表述与敏感判断时，请以原文链接为准并进行人工核验。')
    lines.append('')
    lines.append('---')
    lines.append('')
    lines.append('*本简报为深度分析版，聚焦研究价值，过滤日常新闻噪音。*')
    append_project_collaboration_note(lines)
    return lines, published_items


def item_link_lines(item, bullet=True):
    """Format original and fallback links for public/internal digests."""
    lines = []
    link = clean_text(item.get('link', ''))
    prefix = '- ' if bullet else ''
    sep = '：' if bullet else '｜'
    if link:
        lines.append(prefix + '原文链接' + sep + link)
    # If still a Google News redirect, provide publisher fallbacks for deep reading.
    if is_google_news_url(link):
        search = clean_text(item.get('publisher_search_link', ''))
        home = clean_text(item.get('publisher_home', ''))
        if search:
            lines.append(prefix + '出版方检索' + sep + search)
        elif home:
            lines.append(prefix + '出版方主页' + sep + home)
    return lines

def item_time_status(item):
    if clean_text(item.get('date_precision', '')).lower() == 'year':
        year = parse_item_publication_year(item)
        if year == TODAY.year:
            return '本年度研究报告（首次收录）'
        return '年度研究报告（首次收录）'
    age_days = item_age_days(item)
    if age_days is None:
        return '日期待核验'
    if age_days <= 1:
        return '当日/近日报告'
    if age_days <= NEW_DISCOVERY_LOOKBACK_DAYS:
        return '近期首次发现'
    if age_days <= MAX_SLOW_PUBLICATION_AGE_DAYS:
        return '近期研究'
    return '长期有效研究（首次收录）'

def display_publication_date(item):
    """Render a verified date in Chinese without adding precision the source lacks."""
    published = clean_text(item.get('published', ''))
    month_match = re.fullmatch(r'(20\d{2})-(0[1-9]|1[0-2])', published)
    if month_match:
        return month_match.group(1) + '年' + str(int(month_match.group(2))) + '月'
    if re.fullmatch(r'20\d{2}', published):
        return published + '年'
    if clean_text(item.get('date_precision', '')).lower() == 'month':
        return published
    # Only reformat when the raw string itself states a year; never infer one.
    if not re.search(r'(?<!\d)20\d{2}(?!\d)', published):
        return published
    parsed = parse_item_published_date({'published': published})
    if not parsed:
        return published
    return f'{parsed.year}年{parsed.month}月{parsed.day}日'

def append_research_link_item(lines, item, item_no):
    title = item_title_cn(item)
    source = item.get('source', '').strip()
    link = item.get('link', '').strip()
    tags = item_public_tags(item)
    priority_topics = item.get('priority_topics', [])
    summary = item_summary_cn(item, 180)
    published = clean_text(item.get('published', ''))
    publication_year = parse_item_publication_year(item)
    doi = clean_text(item.get('doi', ''))

    lines.append('### ' + str(item_no) + '. ' + title)
    source_line = source
    if item.get('academic_venue'):
        source_line = source + '；刊物：' + clean_text(item.get('academic_venue', ''))
        lines.append('- 文献属性：' + source_line)
    elif item.get('source_type') == 'institution_publication':
        institution = clean_text(item.get('institution', '') or source).strip(' —–-|') or source
        publication_kind = clean_text(item.get('institution_publication_kind', 'report'))
        kind_labels = {
            'research_analysis': '研究分析',
            'research_publication': '研究出版物',
            'research_paper': '研究论文',
            'policy_brief': '政策简报',
            'policy_memo': '政策备忘录',
            'working_paper': '工作论文',
            'report': '研究报告',
            'research_report': '研究报告',
            'analysis': '研究分析',
        }
        lines.append('- 来源机构：' + institution)
        lines.append('- 文献类型：' + kind_labels.get(publication_kind.lower(), publication_kind or '研究出版物'))
        if item.get('publication_authors'):
            lines.append('- 作者：' + clean_text(item['publication_authors']))
    else:
        lines.append('- 文献属性：' + source_line)
    authors = clean_text(item.get('academic_authors', ''))
    if authors:
        lines.append('- 书目信息：' + authors + (('；DOI：' + doi) if doi else ''))
    if published:
        date_label = '发布年月' if item.get('date_precision') == 'month' else '发布日期'
        lines.append('- ' + date_label + '：' + display_publication_date(item) + '；' + item_time_status(item))
    elif publication_year:
        lines.append('- 发布年份：' + str(publication_year) + '；' + item_time_status(item))
    if not doi and is_academic_item(item):
        link = clean_text(item.get('link', ''))
        if 'doi.org/' in link:
            doi = link.split('doi.org/', 1)[-1].strip()
    if doi and not authors:
        lines.append('- DOI：' + doi)
    if tags:
        lines.append('- 研究焦点：' + ' / '.join(tags[:3]))
    if summary:
        lines.append('- 内容提要：' + summary)
    lines.append('- 阅读价值：' + research_value_for_item(item))
    lines.extend(item_link_lines(item, bullet=True))
    lines.append('')

CORE_RESEARCH_PILLARS = (
    '安全、防务与边境秩序',
    '政治经济与国家能力',
    '治理改革与制度演进',
    '大国关系与多向量外交',
)

def core_research_pillar(item):
    """Assign an item to a core research pillar for soft daily balancing."""
    raw_tags = set(tag_item(item))
    topics = set(item.get('priority_topics', []))
    if '安全防务' in raw_tags or topics & {'安全、防务与边境秩序', '阿富汗关联与边境风险'}:
        return '安全、防务与边境秩序'
    if '经济能源' in raw_tags or '政治经济与国家能力' in topics:
        return '政治经济与国家能力'
    if '政治治理' in raw_tags or '治理改革与制度演进' in topics:
        return '治理改革与制度演进'
    if '外交关系' in raw_tags or '大国关系与多向量外交' in topics:
        return '大国关系与多向量外交'
    return ''

def softly_balance_core_pillars(items):
    """Reserve ordering space for distinct core pillars without adding fillers."""
    ranked = list(items or [])
    selected = []
    used_keys = set()
    for pillar in CORE_RESEARCH_PILLARS:
        for item in ranked:
            key = normalize_key(item)
            if key in used_keys or core_research_pillar(item) != pillar:
                continue
            selected.append(item)
            used_keys.add(key)
            break
    for item in ranked:
        key = normalize_key(item)
        if key and key not in used_keys:
            selected.append(item)
            used_keys.add(key)
    return selected

def report_meeting_academic_intro_lines():
    return [
        '本栏仅列正式报告、政策文件、会议纪要和经书目要素核验的学术论文；摘要与书目信息均须以原文或 DOI 页面复核。',
    ]

def append_research_link_section(lines, title, items, used_keys, published_items, limit=8, source_counts=None, max_per_source=MAX_PUBLIC_ITEMS_PER_SOURCE, intro_lines=None, balance_core_pillars=False):
    if balance_core_pillars:
        items = softly_balance_core_pillars(items)
    selected = select_public_items(items, limit, used_keys, published_items, source_counts=source_counts, max_per_source=max_per_source)
    if not selected:
        return False
    lines.append('## ' + title)
    lines.append('')
    if intro_lines:
        for intro in intro_lines:
            lines.append(intro)
        lines.append('')
    for index, item in enumerate(selected, start=1):
        append_research_link_item(lines, item, index)
    return True

def published_item_count(published_items):
    return len({normalize_key(item) for item in published_items})

def recent_review_rank(item):
    """Rank non-counting review items by research value and source authority."""
    if is_public_simple_news(item) or is_institute_soft_content(item):
        return -1000
    if item.get('source_type') == 'institution_publication' or is_report_grade_item(item):
        return 400
    if is_top_tier_media_item(item):
        return 300
    if is_academic_item(item):
        return 200
    if is_substantive_policy_document(item):
        return 150
    return 50

def append_research_shortfall_section(lines, deduped, used_keys, published_items, source_counts):
    shortfall = MIN_PUBLIC_RECOMMENDATIONS - published_item_count(published_items)
    if shortfall <= 0:
        return False
    fallback_pool = [
        item for item in deduped
        if is_research_grade_public_item(item)
        and (is_strict_deep_public_item(item) or is_substantive_policy_document(item))
    ]
    selected = select_public_items(
        fallback_pool, shortfall, used_keys, published_items,
        source_counts=source_counts,
        max_per_source=SHORTFALL_MAX_PUBLIC_ITEMS_PER_SOURCE
    )
    if not selected:
        return False
    lines.append('## 补充阅读材料')
    lines.append('')
    lines.append(
        '说明：本栏只在公开版少于 ' + str(MIN_PUBLIC_RECOMMENDATIONS) +
        ' 条时启用，不放宽时效、研究价值和公众号稳妥表述门槛；同一权威来源最多只额外补充 1 条。'
    )
    lines.append('')
    for index, item in enumerate(selected, start=1):
        append_research_link_item(lines, item, index)
    return True

def public_conversion_title(item):
    text = item_content_text(item)
    if 'kazakhstan' in text and ('constitution' in text or 'constitutional' in text):
        return '哈萨克斯坦制度观察：宪法法院解释与任期安排讨论'
    return item_title_cn(item)

def append_public_conversion_item(lines, item, item_no):
    title = public_conversion_title(item)
    source = item.get('source', '').strip()
    link = item.get('link', '').strip()
    tags = item_public_tags(item)
    priority_topics = item.get('priority_topics', [])
    summary = item_summary_cn(item, 150)
    published = clean_text(item.get('published', ''))
    lines.append('**' + str(item_no) + '. ' + title + '**')
    lines.append('- 来源：' + source)
    if tags:
        lines.append('- 议题：' + ' / '.join(tags[:4]))
    if priority_topics:
        lines.append('- 研究议程：' + ' / '.join(public_research_topic_labels(priority_topics[:3])))
    lines.append('- 为什么值得读：可补足公开版的经济、能源或制度观察维度，适合以事实和研究问题为中心阅读。')
    if summary:
        lines.append('- 内容线索：' + summary)
    if published:
        lines.append('- 时间：' + display_publication_date(item))
    lines.extend(item_link_lines(item, bullet=True))
    lines.append('')

def append_public_conversion_section(lines, internal_review_items, used_keys, published_items, source_counts):
    selected = []
    display_titles = set()
    for item in internal_review_items:
        key = normalize_key(item)
        if key in used_keys:
            continue
        if not is_public_convertible_internal_item(item):
            continue
        display_key = normalize_title_key(public_conversion_title(item))
        if display_key in display_titles:
            continue
        source_key = public_source_key(item)
        if source_counts.get(source_key, 0) >= 2:
            continue
        used_keys.add(key)
        display_titles.add(display_key)
        source_counts[source_key] = source_counts.get(source_key, 0) + 1
        selected.append(item)
        published_items.append(item)
        if len(selected) >= PUBLIC_CONVERSION_SECTION_LIMIT:
            break
    if not selected:
        return False
    lines.append('## 审慎公开转化阅读')
    lines.append('')
    lines.append('说明：本栏选取事实性、低争议、适合公开讨论的经济、能源和制度观察材料；其余线索仍保留在内部备查。')
    lines.append('')
    for index, item in enumerate(selected, start=1):
        append_public_conversion_item(lines, item, index)
    return True

def blindspot_radar(deduped, internal_review_items, cross_day_skipped=0):
    all_tags = []
    all_priority_topics = []
    for item in deduped:
        all_tags.extend(item_public_tags(item))
        all_priority_topics.extend(item.get('priority_topics', []))
    tag_counts = {tag: all_tags.count(tag) for tag in sorted(set(all_tags))}
    priority_counts = {
        topic['label']: all_priority_topics.count(topic['label'])
        for topic in RESEARCH_TOPIC_PRIORITIES
    }
    radar = []
    if not deduped and cross_day_skipped:
        radar.append(
            '本期没有新增公开条目；部分合格候选已因跨日去重排除（' +
            str(cross_day_skipped) + ' 条），并非抓取通道关闭。'
        )
    elif len(deduped) < MIN_PUBLIC_RECOMMENDATIONS:
        radar.append(
            '本期经时效、中亚强相关、来源信誉和深度体裁四重筛选后，仅有 ' +
            str(len(deduped)) + ' 条达到公开版门槛；其余候选多为普通分析性新闻、官方活动稿或未达深度标准的材料，未用于凑数。'
        )
    expected = ['经济能源', '水资源气候', '对外关系', '治理动态', '社会文化', '区域稳定']
    missing = [tag for tag in expected if tag_counts.get(tag, 0) == 0]
    thin = [tag for tag in expected if 0 < tag_counts.get(tag, 0) <= 1]
    priority_missing = [
        label for label, count in priority_counts.items()
        if count == 0
    ]
    priority_thin = [
        label for label, count in priority_counts.items()
        if 0 < count <= 1
    ]
    if priority_missing:
        radar.append('按长期研究议程看，本期公开版未覆盖：' + '、'.join(public_research_topic_labels(priority_missing[:5])) + '。')
    if priority_thin:
        radar.append('长期研究议程中覆盖较薄：' + '、'.join(public_research_topic_labels(priority_thin[:5])) + '。')
    if missing:
        radar.append('本期公开正文缺少或几乎没有覆盖：' + '、'.join(missing) + '。建议在内部备查或后续专题中补读。')
    if thin:
        radar.append('本期覆盖较薄的议题：' + '、'.join(thin) + '。不宜据此形成趋势判断。')
    if internal_review_items:
        radar.append('有 ' + str(len(internal_review_items)) + ' 条需要谨慎表述但可能有研究价值的线索已移入内部备查，涉及治理、区域安全或社会运行相关议题。')
    if not radar:
        radar.append('本期公开正文议题分布相对均衡，但仍建议与内部备查和原文链接交叉核验。')
    radar.append('机制提示：公开版坚持深度体裁证据；分析性新闻、会议预告与无日期材料不会为凑数进入正文；Google News 链接会尽量解析为原文。')
    radar.append('学术机制：白名单期刊定向拉取 + 近 ' + str(ACADEMIC_LOOKBACK_DAYS) + ' 天窗口；无 DOI/作者/摘要或中亚锚点不足的论文不进公开版，学术栏允许为 0。')
    return radar

def render_researcher_link_digest(
    deduped, deep_focus, policy_focus, cats,
    active_feeds, active_web, feed_jobs, web_jobs, candidate_web_jobs,
    cross_day_skipped, internal_review_items, extra_source_jobs=None, recent_review_items=None,
    rescreen_source_count=None, sino_watch_stats=None,
):
    extra_source_jobs = extra_source_jobs or []
    recent_review_items = recent_review_items or []
    used_keys = set()
    source_counts = {}
    published_items = []
    lines = []
    active_feed_sources = sources_with_items(feed_jobs)
    active_web_sources = sources_with_items(web_jobs)
    candidate_active_sources = sources_with_items(candidate_web_jobs)
    archive_items = [item for item in deduped if is_long_term_research_item(item)]
    current_items = [item for item in deduped if not is_long_term_research_item(item)]
    current_deep_focus = [item for item in deep_focus if not is_long_term_research_item(item)]
    current_policy_focus = [item for item in policy_focus if not is_long_term_research_item(item)]
    current_econ = [item for item in cats.get('econ', []) if not is_long_term_research_item(item)]
    current_diplomacy = [item for item in cats.get('diplomacy', []) if not is_long_term_research_item(item)]
    current_local = [item for item in cats.get('local', []) if not is_long_term_research_item(item)]
    current_think_tank = [item for item in cats.get('think_tank', []) if not is_long_term_research_item(item)]
    # On low-yield days the evidence should occupy the page, not boilerplate.
    # This estimate is deliberately conservative: it only counts current,
    # research-grade pools that can actually feed the public edition.
    estimated_public_count = len({
        normalize_key(item)
        for item in (current_items + current_deep_focus + current_policy_focus + current_econ + current_diplomacy)
        if is_research_grade_public_item(item)
    })
    compact_template = estimated_public_count <= 4
    candidate_text = '；候选网页源 ' + str(candidate_active_sources) + '/' + str(len(get_active_candidate_web_sources())) + ' 返回非空（尚未过滤）' if TEST_CANDIDATE_SOURCES else ''
    extra_text = extra_source_scope_text(extra_source_jobs)
    topic_focus = format_public_tags(topic_overview(deduped))

    lines.append('# 中亚研究每日简报')
    lines.append('')
    lines.append('**编制日期**：' + TODAY.strftime('%Y年%m月%d日'))
    lines.append('')
    lines.append('**研究范围**：中亚五国及其跨境政治、经济、安全、社会与外部关系。')
    lines.append('**选编原则**：仅收录原文可访问、发布日期或正式报告年份可核验、具有实质中亚关联的报告、政策分析、学术论文和深度调查；不收普通快讯、活动稿、书评或仅有付费摘要的线索。')
    lines.append('**时效口径**：普通深度分析原则上近 ' + str(MAX_ITEM_AGE_DAYS) + ' 日；顶级媒体、权威机构分析与正式报告可放宽至近 ' + str(MAX_DEEP_ANALYSIS_AGE_DAYS) + ' 日；长期研究按权威性、正文深度、可访问性和耐久性门禁择优追溯，最长近 ' + str(DURABLE_RESEARCH_MAX_AGE_DAYS // 365) + ' 年；白名单学术论文近 ' + str(ACADEMIC_LOOKBACK_DAYS) + ' 日。所有材料均须此前未在简报出现。')
    if topic_focus:
        lines.append('**本期议题**：' + '、'.join(topic_focus[:5]) + '。')
    lines.append('**使用说明**：内容提要为自动整理，正式引用请回到原文或 DOI 页面核验。')
    if RUNTIME.rescreen:
        lines.append('**生成方式**：基于当日已抓取缓存按当前规则离线重筛，未重新联网。')
    lines.append('')

    normal_conversion_items = normal_public_conversion_pool(internal_review_items)
    cautious_conversion_items = cautious_public_conversion_pool(internal_review_items)

    recent_priority_pool = [
        item for item in (current_deep_focus + current_policy_focus + current_econ + current_diplomacy + current_items)
        if parse_item_published_date(item)
        and (TODAY - parse_item_published_date(item)).days <= MAX_SLOW_PUBLICATION_AGE_DAYS
    ]
    priority_candidates = [
        item for item in recent_priority_pool
        if is_headline_candidate(item)
        or is_research_grade_public_item(item)
        or is_strict_deep_public_item(item)
    ]
    append_research_link_section(
        lines, '近期优先阅读',
        priority_candidates,
        used_keys, published_items, 4, source_counts,
        balance_core_pillars=True,
    )
    append_research_link_section(
        lines, '长期有效研究（首次收录）',
        [item for item in archive_items if is_durable_research_grade(item)],
        used_keys, published_items, 4, source_counts,
        balance_core_pillars=True,
    )
    top_media_pool = [
        item for item in (current_deep_focus + current_items)
        if is_top_tier_media_item(item) and is_strict_deep_public_item(item)
    ]
    append_research_link_section(
        lines, '国际媒体深度报道',
        top_media_pool,
        used_keys, published_items, 6, source_counts,
        intro_lines=[] if compact_template else [
            '本栏仅收录国际媒体的调查、解释性长文、专题分析、数据报道或专家访谈，不收普通快讯、会议消息和转载稿。',
            '媒体材料与智库报告分开呈现；其事实信息仍应结合机构原文、数据源或学术文献进行交叉核验。',
        ],
    )
    append_research_link_section(
        lines, '智库研究与深度分析',
        [
            item for item in current_deep_focus + current_think_tank + current_items
            if is_substantive_deep_item(item)
        ],
        used_keys, published_items, 10, source_counts
    )
    # Historical collisions are retained only for diagnostics. The public
    # daily edition never repeats an item that has appeared before.
    append_research_link_section(
        lines, '政策文件与官方数据',
        [item for item in current_policy_focus + current_items + normal_conversion_items if is_policy_table_candidate(item)],
        used_keys, published_items, 10, source_counts
    )
    append_research_link_section(
        lines, '经济、能源与互联互通',
        [
            item for item in current_econ + current_items + normal_conversion_items
            if is_strict_deep_public_item(item)
            and not is_report_grade_item(item)
            and ('经济能源' in item_public_tags(item) or '水资源气候' in item_public_tags(item))
        ],
        used_keys, published_items, 8, source_counts
    )
    append_research_link_section(
        lines, '对外关系与区域合作',
        [
            item for item in current_diplomacy + current_items + normal_conversion_items
            if is_strict_deep_public_item(item)
            and not is_report_grade_item(item)
            and '对外关系' in item_public_tags(item)
        ],
        used_keys, published_items, 8, source_counts
    )
    append_research_link_section(
        lines, '本地观察与社会文化',
        [
            item for item in current_local + current_items
            if is_strict_deep_public_item(item) and '社会文化' in item_public_tags(item)
        ],
        used_keys, published_items, 8, source_counts
    )

    local_language_pool = [
        item for item in deduped
        if item.get('source') in TELEGRAM_SOURCES or item.get('source') in LOCAL_AND_OFFICIAL_SOURCES
        if not is_report_grade_item(item)
        if is_strict_deep_public_item(item)
    ]
    if not append_research_link_section(
        lines, '本地语种深度材料',
        local_language_pool,
        used_keys, published_items, 8, source_counts
    ):
        pass

    report_meeting_academic_pool = [
        item for item in current_items
        if (item.get('source') in PDF_REPORT_SOURCES
        or item.get('source') in REPORT_API_SOURCE_NAMES
        or item.get('source') in MEETING_MINUTES_SOURCES
        or item.get('source') in ACADEMIC_SOURCE_NAMES
        or is_report_grade_item(item)
        or is_substantive_policy_document(item))
    ]
    academic_intro = report_meeting_academic_intro_lines()
    if not append_research_link_section(
        lines, '报告、会议纪要与学术论文',
        report_meeting_academic_pool,
        used_keys, published_items, 8, source_counts,
        intro_lines=academic_intro,
    ):
        pass

    append_public_conversion_section(lines, cautious_conversion_items, used_keys, published_items, source_counts)

    append_research_shortfall_section(lines, current_items, used_keys, published_items, source_counts)

    # A classified item can occasionally miss every themed section after page
    # enrichment changes its tags. Never let a non-empty, quality-gated pool
    # render as an empty daily brief: this is a presentation fallback only and
    # does not relax any source, depth, date, or history requirement.
    if not published_items and current_items:
        append_research_link_section(
            lines, '本期合格研究', current_items,
            used_keys, published_items, 6, source_counts,
        )

    retained_internal_review_items = [
        item for item in internal_review_items
        if normalize_key(item) not in {normalize_key(published_item) for published_item in published_items}
    ]

    if not compact_template:
        lines.append('## 研究盲点与证据缺口')
        lines.append('')
        for point in blindspot_radar(deduped, retained_internal_review_items, cross_day_skipped):
            lines.append('- ' + point)
        lines.append('')

        lines.append('## 资料来源与使用说明')
        lines.append('')
        lines.append(format_public_statistics_line(
            active_feed_sources=active_feed_sources,
            active_feed_count=len(active_feeds),
            total_feed_count=len(FEEDS),
            active_web_sources=active_web_sources,
            active_web_count=len(active_web),
            total_web_count=len(WEB_SOURCES),
            candidate_text=candidate_text,
            extra_text=extra_text,
            cross_day_skipped=cross_day_skipped,
            public_candidate_count=len(deduped),
            published_count=published_item_count(published_items),
            rescreen=RUNTIME.rescreen,
            rescreen_source_count=rescreen_source_count,
        ))
        lines.append('')
    if compact_template:
        lines.append('**文献状态**：以上条目均为本轮首次公开推荐，不重复收录往期简报材料。')
        lines.append(format_public_statistics_line(
            active_feed_sources=active_feed_sources,
            active_feed_count=len(active_feeds),
            active_web_sources=active_web_sources,
            active_web_count=len(active_web),
            cross_day_skipped=cross_day_skipped,
            public_candidate_count=len(deduped),
            published_count=published_item_count(published_items),
            compact=True,
            rescreen=RUNTIME.rescreen,
            rescreen_source_count=rescreen_source_count,
        ))
    else:
        lines.append('建议用法：公开版只放深度分析与达标学术论文；附属文件只放不宜公开的深度线索；普通新闻与非白名单论文不进入任一版本；正式引用前请打开原文/DOI 核验。')
    lines.extend(format_auxiliary_statistics_lines(len(retained_internal_review_items), sino_watch_stats))
    lines.append('')
    append_project_collaboration_note(lines)
    return lines, published_items

# ================================================================
#  主函数
# ================================================================
def main():
    global TRANSLATE_CACHE, SOURCE_MAINTENANCE_SUMMARY
    if RUNTIME.replay:
        replay_saved_render()
        return
    if RUNTIME.rescreen:
        rescreen_saved_selection()
        return
    SOURCE_MAINTENANCE_SUMMARY = run_source_maintenance_safely()
    if SOURCE_MAINTENANCE_SUMMARY.get('error'):
        print('  Maintenance warning: ' + SOURCE_MAINTENANCE_SUMMARY['error'])
    print(
        '  Maintenance: queue ' + str(SOURCE_MAINTENANCE_SUMMARY.get('queued', 0))
        + ' | due ' + str(SOURCE_MAINTENANCE_SUMMARY.get('due', 0))
        + ' | probes ' + str(SOURCE_MAINTENANCE_SUMMARY.get('probed', 0))
        + ' | success ' + str(SOURCE_MAINTENANCE_SUMMARY.get('success', 0))
        + ' | awaiting repair ' + str(SOURCE_MAINTENANCE_SUMMARY.get('awaiting_repair', 0))
    )
    TRANSLATE_CACHE = load_translation_cache()
    seen_history = load_seen_history()
    prior_keys = prior_seen_keys(seen_history)

    local_kz = LOCAL_KZ
    local_uz = LOCAL_UZ
    local_kg = LOCAL_KG
    local_tj = LOCAL_TJ
    local_tm = LOCAL_TM

    all_items = []
    recent_review_items = []
    skipped_feeds = skipped_feed_sources()
    active_feeds = {
        source: urls for source, urls in FEEDS.items()
        if source not in skipped_feeds
    }
    active_web = get_active_web_sources()
    print('=' * 70)
    print('  中亚研究每日简报 - Scholar Edition')
    print('  Date: ' + str(TODAY) + '  |  Stable mode: ' + ('ON' if STABLE_MODE else 'OFF'))
    print('  Active RSS: ' + str(len(active_feeds)) + '/' + str(len(FEEDS)) + '  |  Active Web: ' + str(len(active_web)) + '/' + str(len(WEB_SOURCES)))
    if TEST_CANDIDATE_SOURCES:
        print('  Candidate Web: ' + str(len(get_active_candidate_web_sources())) + '/' + str(len(CANDIDATE_WEB_SOURCES)))
    print('  Deep supplements: Telegram ' + ('ON ' if ENABLE_TELEGRAM_SOURCES else 'OFF ') + str(len(TELEGRAM_SOURCES)) + ' | Reports ' + str(len(PDF_REPORT_SOURCES) + len(REPORT_API_SOURCE_NAMES)) + ' | Meetings ' + str(len(MEETING_MINUTES_SOURCES)) + ' | Academic tasks ' + str(ACADEMIC_DAILY_TASK_COUNT))
    print('=' * 70)
    candidate_web_jobs = []
    extra_source_jobs = []
    sino_watch_items = []

    print('\n[1/3] Fetching RSS feeds...')
    feed_jobs = []
    with ThreadPoolExecutor(max_workers=12) as executor:
        future_map = {}
        for sn, urls in active_feeds.items():
            for url in urls:
                future = executor.submit(fetch_feed, url, sn)
                future_map[future] = sn
        for future in as_completed(future_map):
            sn = future_map[future]
            items = future.result()
            all_items.extend(items)
            feed_jobs.append((sn, len(items)))
    print('  RSS sources with items: ' + str(sources_with_items(feed_jobs)) + '/' + str(len(active_feeds))
          + ' (' + str(jobs_with_items(feed_jobs)) + ' non-empty URL jobs)')
    print('  Skipped RSS sources: ' + str(len(skipped_feeds)))

    print('\n[1b/3] Fetching global and neighboring-country deep-discovery queries...')
    deep_discovery_jobs = []
    with ThreadPoolExecutor(max_workers=6) as executor:
        future_map = {}
        for sn, urls in DEEP_DISCOVERY_SOURCES.items():
            for url in urls:
                future = executor.submit(fetch_feed, url, sn, 'DEEP_DISCOVERY')
                future_map[future] = sn
        for future in as_completed(future_map):
            sn = future_map[future]
            items = future.result()
            all_items.extend(items)
            deep_discovery_jobs.append((sn, len(items)))
    extra_source_jobs.append({
        'label': '全球及周边国家多语种深度发现查询',
        'kind': 'DEEP_DISCOVERY',
        'jobs': deep_discovery_jobs,
        'total': DEEP_DISCOVERY_TOTAL_TASKS,
    })
    print('  Deep-discovery queries with items: ' + str(jobs_with_items(deep_discovery_jobs)) + '/' + str(DEEP_DISCOVERY_TOTAL_TASKS))

    if ENABLE_SINO_WATCH:
        print('\n[1c/3] Fetching Sino-Central Asia controversy watch queries...')
        sino_watch_jobs = []
        sino_watch_sources = sino_watch_scheduled_discovery_sources()
        sino_watch_total = sum(len(urls) for urls in sino_watch_sources.values())
        sino_watch_skipped = SINO_WATCH_TOTAL_TASKS - sino_watch_total
        with ThreadPoolExecutor(max_workers=6) as executor:
            future_map = {
                executor.submit(fetch_feed, url, source_name, 'SINO_WATCH'): source_name
                for source_name, urls in sino_watch_sources.items()
                for url in urls
            }
            for future in as_completed(future_map):
                source_name = future_map[future]
                items = future.result()
                sino_watch_items.extend(items)
                sino_watch_jobs.append((source_name, len(items)))
        extra_source_jobs.append({
            'label': '涉华议题研究监测查询',
            'kind': 'SINO_WATCH',
            'jobs': sino_watch_jobs,
            'total': sino_watch_total,
            'note': (
                '五国本土语种查询 ' + str(sino_watch_skipped) + ' 条每周一运行，今日未运行'
                if sino_watch_skipped else ''
            ),
        })
        print('  Sino-watch queries with items: ' + str(jobs_with_items(sino_watch_jobs)) + '/' + str(sino_watch_total))
        if sino_watch_skipped:
            print('  Local-language sino-watch queries run on Mondays; skipped today: ' + str(sino_watch_skipped))

        print('\n[1d/3] Fetching Central Asian local-language source-heads...')
        sino_local_jobs = []
        with ThreadPoolExecutor(max_workers=8) as executor:
            future_map = {
                executor.submit(fetch_feed, url, source_name, 'SINO_WATCH_LOCAL'): source_name
                for source_name, url in SINO_WATCH_LOCAL_FEEDS.items()
            }
            for future in as_completed(future_map):
                source_name = future_map[future]
                items = future.result()
                sino_watch_items.extend(items)
                sino_local_jobs.append((source_name, len(items)))
        with ThreadPoolExecutor(max_workers=8) as executor:
            future_map = {
                executor.submit(fetch_web, source_name, url, 'SINO_WATCH_LOCAL'): source_name
                for source_name, url in SINO_WATCH_LOCAL_WEB_SOURCES.items()
            }
            for future in as_completed(future_map):
                source_name = future_map[future]
                items = future.result()
                sino_watch_items.extend(items)
                sino_local_jobs.append((source_name, len(items)))
        extra_source_jobs.append({
            'label': '中亚五国本国语言源头涉华监测',
            'kind': 'SINO_WATCH_LOCAL',
            'jobs': sino_local_jobs,
            'total': len(SINO_WATCH_LOCAL_FEEDS) + len(SINO_WATCH_LOCAL_WEB_SOURCES),
        })
        print('  Local-language source-heads with items: ' + str(jobs_with_items(sino_local_jobs)) + '/' + str(len(SINO_WATCH_LOCAL_FEEDS) + len(SINO_WATCH_LOCAL_WEB_SOURCES)))

    print('\n[2/3] Scraping web sources...')
    web_jobs = []
    with ThreadPoolExecutor(max_workers=8) as executor:
        future_map = {executor.submit(fetch_web, sn, url): sn for sn, url in active_web.items()}
        for future in as_completed(future_map):
            sn = future_map[future]
            items = future.result()
            all_items.extend(items)
            web_jobs.append((sn, len(items)))
    print('  Web sources with items: ' + str(sources_with_items(web_jobs)) + '/' + str(len(active_web)))
    print('  Skipped web sources: ' + str(len(WEB_SOURCES) - len(active_web)))
    if TEST_CANDIDATE_SOURCES:
        print('\n[2b/3] Testing candidate web sources...')
        active_candidate_web = get_active_candidate_web_sources()
        with ThreadPoolExecutor(max_workers=6) as executor:
            future_map = {
                executor.submit(fetch_web, sn, url, 'CANDIDATE_WEB'): sn
                for sn, url in active_candidate_web.items()
            }
            for future in as_completed(future_map):
                sn = future_map[future]
                items = future.result()
                all_items.extend(items)
                candidate_web_jobs.append((sn, len(items)))
        print('  Candidate web sources with items: ' + str(sources_with_items(candidate_web_jobs)) + '/' + str(len(active_candidate_web)))

    if ENABLE_TELEGRAM_SOURCES:
        print('\n[2c/3] Fetching Telegram public preview sources...')
        telegram_jobs = []
        with ThreadPoolExecutor(max_workers=6) as executor:
            future_map = {
                executor.submit(fetch_telegram, sn, url): sn
                for sn, url in TELEGRAM_SOURCES.items()
            }
            for future in as_completed(future_map):
                sn = future_map[future]
                items = future.result()
                all_items.extend(items)
                telegram_jobs.append((sn, len(items)))
        extra_source_jobs.append({
            'label': 'Telegram 公开频道',
            'kind': 'TELEGRAM',
            'jobs': telegram_jobs,
            'total': len(TELEGRAM_SOURCES),
        })
        print('  Telegram sources with items: ' + str(jobs_with_items(telegram_jobs)) + '/' + str(len(TELEGRAM_SOURCES)))

    if ENABLE_PDF_REPORT_SOURCES:
        print('\n[2d/3] Fetching PDF/report sources...')
        pdf_report_jobs = []
        with ThreadPoolExecutor(max_workers=4) as executor:
            future_map = {
                executor.submit(fetch_pdf_reports, sn, url, 'PDF_REPORT', prior_keys): sn
                for sn, url in get_active_report_sources().items()
            }
            for future in as_completed(future_map):
                sn = future_map[future]
                items = future.result()
                all_items.extend(items)
                pdf_report_jobs.append((sn, len(items)))
        world_bank_items = fetch_world_bank_reports()
        all_items.extend(world_bank_items)
        pdf_report_jobs.append(('World Bank Documents & Reports API', len(world_bank_items)))
        report_group = report_source_job_group(pdf_report_jobs)
        extra_source_jobs.append(report_group)
        print('  PDF/report direct channels with items: ' + str(jobs_with_items(pdf_report_jobs)) + '/' + str(report_group['total']))

        print('\n[2d2/3] Fetching national country-assessment pages...')
        country_assessment_records = country_assessment_seed_records()
        country_assessment_jobs = []
        with ThreadPoolExecutor(max_workers=5) as executor:
            future_map = {
                executor.submit(fetch_country_assessment, record): record
                for record in country_assessment_records
            }
            for future in as_completed(future_map):
                record = future_map[future]
                items = future.result()
                all_items.extend(items)
                job_name = (
                    record['source'] + ': ' + record['name']
                    + ((' ' + str(record['edition_year'])) if record.get('edition_year') else '')
                )
                country_assessment_jobs.append((job_name, len(items)))
        extra_source_jobs.append({
            'label': '五国权威国家研究报告直连页',
            'kind': 'RESEARCH_REPORT',
            'jobs': country_assessment_jobs,
            'total': len(country_assessment_records),
        })
        print(
            '  Country-assessment pages with items: '
            + str(jobs_with_items(country_assessment_jobs)) + '/'
            + str(len(country_assessment_records))
        )

    if ENABLE_MEETING_MINUTES_SOURCES:
        print('\n[2e/3] Fetching meeting/minutes sources...')
        meeting_jobs = []
        with ThreadPoolExecutor(max_workers=4) as executor:
            future_map = {
                executor.submit(fetch_meeting_minutes, sn, url): sn
                for sn, url in MEETING_MINUTES_SOURCES.items()
            }
            for future in as_completed(future_map):
                sn = future_map[future]
                items = future.result()
                all_items.extend(items)
                meeting_jobs.append((sn, len(items)))
        extra_source_jobs.append({
            'label': '会议纪要/多边机制',
            'kind': 'MEETING',
            'jobs': meeting_jobs,
            'total': len(MEETING_MINUTES_SOURCES),
        })
        print('  Meeting/minutes sources with items: ' + str(jobs_with_items(meeting_jobs)) + '/' + str(len(MEETING_MINUTES_SOURCES)))

    if ENABLE_ACADEMIC_SOURCES:
        print('\n[2f/3] Fetching quality academic paper signals...')
        reset_academic_fetch_diag()
        academic_jobs = []
        academic_items = []
        academic_tasks = []
        # Primary: whitelist-journal targeted pulls (OpenAlex source IDs + Crossref ISSNs).
        academic_tasks.append(('OpenAlex-Whitelist', fetch_openalex_whitelist_sources, None))
        academic_tasks.append(('Crossref-ISSN', fetch_crossref_whitelist_issns, None))
        # Secondary: thematic OpenAlex queries remain constrained to whitelist
        # venues. Crossref does not repeat these broad queries.
        for query in ACADEMIC_QUERIES:
            academic_tasks.append(('OpenAlex', fetch_openalex, query))
        with ThreadPoolExecutor(max_workers=3) as executor:
            future_map = {}
            for provider, fetcher, query in academic_tasks:
                if query is None:
                    future_map[executor.submit(fetcher)] = (provider, 'whitelist-targeted')
                else:
                    future_map[executor.submit(fetcher, query)] = (provider, query)
            for future in as_completed(future_map):
                provider, query = future_map[future]
                try:
                    items = future.result()
                except Exception as exc:
                    note_academic_diag('errors')
                    record_source_warning('ACADEMIC', provider, query, exc)
                    items = []
                academic_items.extend(items)
                academic_jobs.append((provider + ': ' + query, len(items)))
        academic_task_total = len(academic_tasks)
        academic_items = filter_academic_book_reviews(academic_items)
        all_items.extend(academic_items)
        unseen_recent_academic = [
            item for item in academic_items
            if not (item_history_keys(item) & prior_keys)
        ]
        if not unseen_recent_academic:
            print('  No unseen recent academic paper; trying durable quality backfill...')
            backfill_items = fetch_durable_openalex_backfill(prior_keys)
            academic_jobs.append(('OpenAlex-Durable-Backfill', len(backfill_items)))
            backfill_items = filter_academic_book_reviews(backfill_items)
            all_items.extend(backfill_items)
            academic_items.extend(backfill_items)
            academic_task_total += 1
            print('  Durable academic backfill items: ' + str(len(backfill_items)))
        extra_source_jobs.append({
            'label': '优质学术论文 OpenAlex+Crossref',
            'kind': 'ACADEMIC',
            'jobs': academic_jobs,
            'total': academic_task_total,
        })
        print('  Quality academic searches with items: ' + str(jobs_with_items(academic_jobs)) + '/' + str(academic_task_total))
        print('  Academic gate diag: ' + ', '.join(
            key + '=' + str(ACADEMIC_FETCH_DIAG.get(key, 0))
            for key in ['api_results', 'pass', 'venue_not_whitelist', 'abstract_short', 'no_ca_anchor', 'book_review', 'errors', 'api_429_retry', 'api_success_after_429', 'api_final_429']
        ))

    if ENABLE_SINO_WATCH:
        international_reuse_items, international_reuse_audit = collect_sino_watch_international_items(
            all_items,
            existing_items=sino_watch_items,
        )
        sino_watch_items.extend(international_reuse_items)
        international_reuse_jobs = sorted(
            international_reuse_audit.get('source_counts', {}).items()
        )
        extra_source_jobs.append({
            'label': '国际媒体、智库、多边机构与周边权威源复用',
            'kind': 'SINO_WATCH_INTERNATIONAL',
            'jobs': international_reuse_jobs,
            'total': len(SINO_WATCH_INTERNATIONAL_SOURCE_NAMES),
            'reuse_only': True,
            'family_counts': international_reuse_audit.get('family_counts', {}),
        })
        print(
            '  Reused international Sino-watch items: '
            + str(len(international_reuse_items))
            + ' from '
            + str(len(international_reuse_jobs))
            + ' source(s)'
        )

    print('  Main source warnings recorded: ' + str(warning_count({'RSS', 'WEB'})))
    if TEST_CANDIDATE_SOURCES:
        print('  Candidate warnings recorded: ' + str(warning_count({'CANDIDATE_WEB'})))
        update_candidate_history(candidate_web_jobs)
    if extra_source_jobs:
        print('  Blindspot source warnings recorded: ' + str(warning_count(SPECIAL_SOURCE_WARNING_KINDS)))
    write_source_health_log(feed_jobs, web_jobs, len(active_feeds), len(active_web), candidate_web_jobs, extra_source_jobs)
    print('  Details saved: ' + str(SOURCE_HEALTH_LOG.name))

    print('\n[3/3] Filtering & Categorizing...')
    relevant, neg_tagged_items = filter_items(all_items)
    cached_daily_items = load_daily_selection_cache()
    if cached_daily_items:
        anchored_live = mark_same_day_anchors(relevant, cached_daily_items)
        retained_cached_items = []
        for anchor_rank, cached_item in enumerate(cached_daily_items):
            item = dict(cached_item)
            item['same_day_anchor'] = True
            item['same_day_anchor_rank'] = anchor_rank
            # The snapshot is a fallback copy, not a quality exemption. Keep it
            # alongside a live variant and let same-run dedupe prefer the richer
            # live evidence; if live enrichment fails, this copy can still pass.
            refresh_item_evidence(item)
            if is_research_grade_public_item(item):
                retained_cached_items.append(item)
        relevant.extend(retained_cached_items)
        print('  Same-day live anchors: ' + str(anchored_live))
        print('  Restored fully qualified same-day selections: ' + str(len(retained_cached_items)))
    else:
        stale_cached_items = load_daily_selection_cache(allow_pipeline_mismatch=True)
        retained_stale_items = []
        for stale_item in stale_cached_items:
            refresh_item_evidence(stale_item)
            if is_research_grade_public_item(stale_item):
                retained_stale_items.append(stale_item)
        if retained_stale_items:
            relevant.extend(retained_stale_items)
            print('  Restored prior-pipeline same-day fallbacks without ranking anchors: ' + str(len(retained_stale_items)))
    # Async fetch completion order is nondeterministic. Put richer copies first so
    # same-run dedupe keeps the dated/full-summary version of a syndicated item.
    relevant.sort(key=lambda item: (
        *same_day_anchor_sort_key(item),
        *(-value for value in same_run_variant_score(item)),
        -published_ordinal(item),
        clean_text(item.get('source', '')).lower(),
        clean_text(item.get('title', '')).lower(),
        normalize_history_link(item.get('link', '')).lower(),
    ))
    print('  Total fetched: ' + str(len(all_items)))
    print('  Central Asia relevant: ' + str(len(relevant)))

    cross_day_skipped = 0
    same_run_skipped = 0
    deduped = []
    current_history_keys = set()
    for item in relevant:
        item_keys = item_history_keys(item)
        if item_keys & prior_keys:
            cross_day_skipped += 1
            # Preserve historical collisions for the non-counting review shelf.
            # The previous path discarded them before the later review collector,
            # which made a valid prior-day item disappear completely.
            if is_research_grade_public_item(item):
                recent_review_items.append(item)
            continue
        if item_keys & current_history_keys:
            same_run_skipped += 1
            continue
        iid = normalize_key(item)
        if iid not in seen_hashes:
            seen_hashes.add(iid)
            current_history_keys.update(item_keys)
            deduped.append(item)
    print('  Skipped by cross-day history: ' + str(cross_day_skipped))
    print('  Skipped by same-run history: ' + str(same_run_skipped))

    # Prestige scores
    PRESTIGE = {
        'Carnegie Endowment Central Asia': 95, 'Eurasianet': 90,
        'CABAR.asia': 90, 'The Times of Central Asia': 85,
        'Caspian Policy Center': 80, 'Oxus Society': 80,
        'Dialogue Earth': 84, 'The Third Pole': 84, 'IWPR Central Asia': 86,
        'Oxus Society RSS': 82, 'ISRS Uzbekistan': 80, 'IISS Online Analysis': 86,
        'International Crisis Group Central Asia': 88,
        'Human Rights Watch Central Asia': 78, 'Eurasian Development Bank': 78,
        'UNRCCA': 78, 'UNDP Eurasia': 72, 'OSCE News': 72,
        'ADB Central and West Asia': 72, 'World Bank ECA': 72,
        'The Diplomat': 85, 'Foreign Policy': 80, 'Foreign Affairs': 80,
        'Financial Times World': 90, 'Financial Times Asia': 90,
        'The Economist Asia': 90, 'The Economist Europe': 88,
        'New York Times World': 84, 'Nikkei Asia': 82,
        'War on the Rocks': 82, 'German Marshall Fund': 80,
        'Eurasia Daily Monitor (Jamestown)': 85, 'Central Asia-Caucasus Analyst': 85,
        'Central Asia New Strategies': 85, 'Central Asian Survey': 80,
        'Post-Soviet Affairs': 80, 'Inner Asia': 80, 'Kritika': 80,
        'Reuters World': 100, 'Al Jazeera': 90, 'BBC World': 90,
        'Meduza': 70, 'TASS': 65, 'RIA Novosti': 65,
        'Azattyq (Kazakh)': 75, 'Ozodi (Uzbek/Tajik)': 75,
        'Khronika.info': 70, 'Regnum Agency': 60,
        'Carnegie Endowment': 95, 'CSIS Central Asia': 80,
        'Atlantic Council Central Asia': 75, 'Brookings Russia and Eurasia': 75,
        'Stimson Center Eurasia': 70, 'Chatham House Russia and Eurasia': 75,
        'RUSI Central Asia': 75, 'ISW': 80, 'Lowy Interpreter': 70,
        'DW English': 75, 'France 24 EN': 75, 'Euronews': 75,
        'The Guardian World': 75, 'RFE/RL Central Asia': 80,
        'AP News': 75, 'Kavkaz.Realii': 65,
        'SCMP Asia': 65, 'Caixin Global': 65, 'CGTN': 60, 'China Daily': 60,
        'Kazinform': 75, 'Informburo': 70, 'Tengrinews': 70, 'Zakon.kz': 70,
        'Informburo.kz': 70, 'Tengrinews.kz': 70, 'The Astana Times': 75,
        'Vlast.kz': 72, 'Orda.kz': 70, 'Kapital.kz': 68,
        'UzA': 70, 'Gazeta.uz': 70, 'Kun.uz': 70, 'Report.uz': 65,
        'Daryo.uz': 68, 'Podrobno.uz': 68, 'Spot.uz': 70,
        'Kabar KG': 70, '24.kg': 65, 'KgNews': 65, 'AKIpress': 70, 'Kloop': 72,
        'Khovar TJ': 65, 'Asia-Plus TJ': 65, 'Somon.tj': 60, 'Avesta TJ': 63,
        'TDH TM': 60, 'Business Turkmenistan': 68, 'Turkmenportal': 64, 'Orient TM': 64,
        'Trend AZ': 65, 'Day.az': 60,
        'Central Asia Program (Wilson Center)': 80,
        'Central Asia Foundation': 70, 'Open Society Foundations (Central Asia)': 70,
        'NDTV World': 60, 'Al Arabiya English': 60,
        'Middle East Eye': 65, 'RSIS Singapore': 70, 'SAIIA': 60,
        'Lenta.ru': 60, 'Novaya Gazeta': 65, 'Interfax': 65,
        'Gazeta.ru': 60, 'Washington Post World': 80, 'Le Monde': 75,
        'Aktualno.kz': 65, 'Nur.kz': 65, 'XalqSozi': 65, 'Zonadaily.uz': 60,
        'Asiacenter.kg': 65, 'Arna.kg': 60, 'Ziyo.net': 60,
        'Nahod.tj': 60, 'Vazhnoe.tj': 60, 'Tribune.TM': 60, 'News-tm': 60,
        'Kyrgyzstan Today': 65, 'Dunyoxabarlari.uz': 65,
        'China-US Focus': 65, 'Navro': 60, 'Kabar.kg': 70,
        'Kazpravda': 65, 'Turbina7.kz': 65,
        'Akorda': 82, 'Kazakhstan Government': 78, 'Kazakhstan MFA': 78,
        'National Bank of Kazakhstan': 78,
        'President of Uzbekistan': 82, 'Uzbekistan Government': 78,
        'Central Bank of Uzbekistan': 78, 'Statistics Agency Uzbekistan': 76,
        'President of Kyrgyzstan': 78, 'Kyrgyz Cabinet': 75, 'Kyrgyz MFA': 75,
        'National Bank Kyrgyzstan': 76, 'Kyrgyz Statistics': 74,
        'Tajik MFA': 74, 'National Bank Tajikistan': 74,
        'Turkmenistan Official': 74, 'Turkmenistan MFA': 74,
        'Forbes Kazakhstan': 70, 'Kaktus.media': 70, 'Your.tj': 68,
        'New Lines Central Asia': 84, 'SpecialEurasia Central Asia': 78,
        'CAREC': 78, 'IMF Central Asia': 80,
        'KISI KazISS Analytics': 78,
        'KISI KazISS RSS': 84,
        'CAREC Institute Publications': 82,
        'Central Asia Program Policy Briefs': 84,
        'Central Asia Program RSS': 86,
        'OSCE Academy Policy Briefs': 84,
        'EUCAM Policy Briefs': 82,
        'University of Central Asia Publications': 84,
        'FES Central Asia Publications': 80,
        'CAPS Unlock Publications': 78,
        'CAPS Unlock RSS': 82,
        'IAI Publications': 80,
        'Silk Road Studies Publications': 82,
        'Wilson Center Search Central Asia': 82,
        'Kennan Institute Search Central Asia': 82,
        'Davis Center Harvard Central Asia': 80,
        'FPRI Search Central Asia': 80,
        'Foreign Policy Centre Search Central Asia': 76,
        'SIPRI Search Central Asia': 82,
        'RAND Search Central Asia': 82,
        'China Global South Central Asia': 78,
        'CER Search Central Asia': 78,
        'PONARS Eurasia': 82, 'Voices on Central Asia': 82,
        'Novastan English': 76, 'Eurasian Research Institute': 76,
        'Global Voices Central Asia': 72,
        'Caspian Policy Center RSS': 80,
        'The Diplomat Central Asia': 86,
        'The Diplomat China-Central Asia': 84,
        'Riddle Russia': 80,
        'OSW Central Asia': 82,
        'Kursiv Kazakhstan English': 72,
        'SWP Berlin': 82, 'Clingendael': 80, 'EUISS': 80,
        'ECFR': 78, 'Dialogue Earth': 76,
        'Gazeta.uz Telegram': 68, 'Kun.uz Telegram': 68, 'Daryo Telegram': 66,
        'Vlast.kz Telegram': 70, 'Orda.kz Telegram': 68, 'AKIpress Telegram': 68,
        'Kloop Telegram': 70, 'Asia-Plus TJ Telegram': 66, 'Your.tj Telegram': 64,
        'Orient TM Telegram': 64, 'CABAR.asia Telegram': 80,
        'Fergana Agency Telegram': 70, 'Novastan Telegram': 76,
        'EDB Reports': 82, 'EBRD Publications': 80,
        'World Bank ECA Publications': 82, 'World Bank Documents & Reports': 92,
        'CAREC Publications': 78,
        'SCO News': 74, 'CICA Press Releases': 74, 'OIC News': 68,
        'CAREC Events': 72, 'UNRCCA Press Releases': 76,
        'Academic: Crossref': 84, 'Academic: OpenAlex': 86,
    }
    DISCOVERY_PRESTIGE = {
        'reuters': 100, 'financial times': 99, 'the economist': 98,
        'new york times': 97, 'foreign affairs': 96, 'foreign policy': 95,
        'international crisis group': 96, 'carnegie': 95, 'brookings': 95,
        'csis': 94, 'chatham house': 94, 'rand': 94, 'sipri': 93,
        'iiss': 93, 'rusi': 92, 'oecd': 92, 'world bank': 92, 'adb': 91,
        'osw': 91, 'swp': 91, 'clingendael': 90, 'ifri': 90,
        'central asia program': 89, 'eucam': 89, 'wilson center': 89,
        'the diplomat': 88, 'eurasianet': 88, 'the times of central asia': 86,
        'caspian policy center': 84, 'the astana times': 82,
        'frontiers': 68,
    }

    def prestige_score(item):
        source = item.get('source', '')
        if item.get('source_type') == 'institution_publication':
            return 94 if item.get('source_tier', 2) == 1 else 84
        if item.get('source_type') == 'academic_paper':
            return 92
        if is_deep_discovery_source(source):
            publisher = deep_discovery_publisher(source)
            for name, score in DISCOVERY_PRESTIGE.items():
                if name in publisher:
                    return score
            return 80
        return PRESTIGE.get(source, 0)

    deduped.sort(key=lambda x: research_selection_sort_key(x, prestige_score(x)))
    all_deduped = deduped
    # Neg-tagged items: only keep if they still look like research-grade depth material.
    # Ordinary news with weak negative-keyword collisions must not enter internal as a dump.
    neg_tagged_internal = [
        item for item in neg_tagged_items
        if item.get('core_score', 0) >= 1
        and not is_public_simple_news(item)
        and not is_public_low_value(item)
        and (is_strict_deep_public_item(item) or is_deep_item(item))
    ]
    deduped.extend(neg_tagged_internal)
    all_deduped = deduped

    # Pre-gate resolve+enrich for high-signal deep candidates so research-grade and
    # soft-risk decisions use original-page evidence, not thin Google News blurbs.
    pregate_pool = []
    for item in all_deduped:
        source = item.get('source', '')
        if (
            is_deep_discovery_source(source)
            or source in HIGH_SIGNAL_DEEP_SOURCES
            or source in PRESTIGE_LONGFORM_SOURCES
            or item.get('source_type') == 'institution_publication'
        ):
            if item.get('core_score', 0) >= 1 and not is_public_low_value(item):
                pregate_pool.append(item)
    # Cap runtime while giving short-summary sources a fair chance to obtain
    # original-page evidence. The old 40/2 cap systematically favored the
    # same few publishers before enrichment; use a wider, source-balanced pool.
    pregate_pool = diversify_ranked_items(
        pregate_pool,
        PREGATE_POOL_SIZE,
        min_unique_sources=min(60, PREGATE_POOL_SIZE),
        max_per_source=4,
    )
    if pregate_pool:
        print('  Pre-gate resolve/enrich for deep candidates: ' + str(len(pregate_pool)))
        resolve_item_links(pregate_pool, label='pre-gate deep candidates')
        enrich_items_for_output(pregate_pool, label='pre-gate deep candidates')
        for item in pregate_pool:
            refresh_item_evidence(item)

    # Enrichment may change depth/research scores, so restore ranked order before
    # the final history and public gates.
    all_deduped.sort(key=lambda x: research_selection_sort_key(x, prestige_score(x)))

    # Google News / aggregator links only reveal the original URL after resolve.
    # Re-run history dedupe so cross-publisher reposts (shared slug/title core) are caught.
    all_deduped, post_resolve_skipped, _ = drop_history_duplicate_items(
        all_deduped, prior_keys, skipped_sink=recent_review_items
    )
    if post_resolve_skipped:
        cross_day_skipped += post_resolve_skipped
        print('  Skipped by post-resolve history: ' + str(post_resolve_skipped))
    deduped = list(all_deduped)

    internal_review_items = [
        item for item in all_deduped
        if is_publication_risky(item) and is_internal_review_grade_item(item)
    ]
    prior_internal_review_keys = collect_prior_internal_review_keys()
    internal_review_repeat_skipped = 0
    if prior_internal_review_keys:
        fresh_internal_review_items = []
        for item in internal_review_items:
            if item_history_keys(item) & prior_internal_review_keys:
                internal_review_repeat_skipped += 1
                continue
            fresh_internal_review_items.append(item)
        internal_review_items = fresh_internal_review_items
    low_value_public_items = [
        item for item in all_deduped
        if not is_publication_risky(item) and is_public_low_value(item)
    ]
    low_research_public_items = [
        item for item in all_deduped
        if not is_publication_risky(item)
        and not is_public_low_value(item)
        and not is_research_grade_public_item(item)
    ]
    deduped = [
        item for item in all_deduped
        if not is_publication_risky(item)
        and not is_public_low_value(item)
        and not is_public_simple_news(item)
        and not is_institute_soft_content(item)
        and is_research_grade_public_item(item)
    ]
    # Recovery pass: candidates that were only short Google News blurbs may
    # become public-grade after original-page enrichment. Keep this pass
    # separate from the main pool so a ranking quirk cannot make the whole
    # public digest zero before evidence is fetched.
    if len(deduped) < MIN_PUBLIC_RECOMMENDATIONS:
        existing_ids = {item.get('id') or item.get('link') for item in deduped}
        recovery_pool = [
            item for item in all_deduped
            if (item.get('id') or item.get('link')) not in existing_ids
            and not is_publication_risky(item)
            and not is_public_low_value(item)
            and (
                is_deep_discovery_source(item.get('source', ''))
                or item.get('source') in HIGH_SIGNAL_DEEP_SOURCES
                or item.get('source') in PRESTIGE_LONGFORM_SOURCES
                or item.get('source') in (set(PDF_REPORT_SOURCES) | REPORT_API_SOURCE_NAMES)
                or item.get('source_type') == 'institution_publication'
            )
        ]
        recovery_pool = diversify_ranked_items(
            recovery_pool,
            PREGATE_RECOVERY_POOL_SIZE,
            min_unique_sources=min(30, PREGATE_RECOVERY_POOL_SIZE),
            max_per_source=PREGATE_RECOVERY_MAX_ITEMS_PER_SOURCE,
        )
        if recovery_pool:
            print('  Recovery resolve/enrich for public shortfall: ' + str(len(recovery_pool)))
            resolve_item_links(recovery_pool, label='public shortfall recovery')
            enrich_items_for_output(recovery_pool, label='public shortfall recovery')
            for item in recovery_pool:
                refresh_item_evidence(item)
            recovery_public = [
                item for item in recovery_pool
                if not is_publication_risky(item)
                and not is_public_low_value(item)
                and not is_public_simple_news(item)
                and not is_institute_soft_content(item)
                and is_research_grade_public_item(item)
            ]
            current_keys = set()
            for item in deduped:
                current_keys.update(item_history_keys(item))
            recovery_public, recovery_skipped, _ = drop_history_duplicate_items(
                recovery_public, prior_keys, current_keys
            )
            if recovery_skipped:
                cross_day_skipped += recovery_skipped
            if recovery_public:
                print('  Recovered public candidates: ' + str(len(recovery_public)))
                deduped.extend(recovery_public)
    # Keep public pool within researcher reading budget (prefer 8-12, hard max 15).
    max_public_pool = max(TARGET_PUBLIC_RECOMMENDATIONS, MIN_PUBLIC_RECOMMENDATIONS)
    max_public_pool = min(15, max(max_public_pool, TARGET_PUBLIC_RECOMMENDATIONS))
    deduped.sort(key=lambda x: research_selection_sort_key(x, prestige_score(x)))
    # Apply diversity while the wider eligible pool is still available. The old
    # code sliced top-12 first and only then applied source caps in the renderer.
    eligible_public_pool = list(deduped)
    deduped = diversify_ranked_items(
        eligible_public_pool,
        max_public_pool,
        min_unique_sources=MIN_PUBLIC_SOURCE_DIVERSITY,
        max_per_source=MAX_PUBLIC_ITEMS_PER_SOURCE,
        max_academic_items=MAX_PUBLIC_ACADEMIC_ITEMS,
    )
    if len(deduped) < MIN_PUBLIC_RECOMMENDATIONS:
        before_shortfall = len(deduped)
        deduped = extend_public_shortfall(deduped, eligible_public_pool)
        if len(deduped) > before_shortfall:
            print('  Added authority shortfall items: ' + str(len(deduped) - before_shortfall))
    print('  WeChat-safe public items: ' + str(len(deduped)))
    print('  Moved to internal review: ' + str(len(internal_review_items)))
    print('  Skipped repeated internal review items: ' + str(internal_review_repeat_skipped))
    print('  Dropped low-value public items: ' + str(len(low_value_public_items)))
    print('  Dropped stale or low-research public items: ' + str(len(low_research_public_items)))

    CATS = {
        'think_tank': [], 'pol_sec': [], 'econ': [], 'diplomacy': [],
        'news': [], 'ru': [], 'local': [], 'cn': [],
    }
    for item in deduped:
        cat = categorize_item(item)
        CATS[cat].append(item)

    # 按国家细分本地媒体
    LOCAL_SUB = {
        'local_kz': [], 'local_uz': [], 'local_kg': [], 'local_tj': [], 'local_tm': [],
    }
    for item in CATS.get('local', []):
        s = item['source']
        if s in local_kz or s in REGIONAL_LOCAL:
            LOCAL_SUB['local_kz'].append(item)
        elif s in local_uz:
            LOCAL_SUB['local_uz'].append(item)
        elif s in local_kg:
            LOCAL_SUB['local_kg'].append(item)
        elif s in local_tj:
            LOCAL_SUB['local_tj'].append(item)
        elif s in local_tm:
            LOCAL_SUB['local_tm'].append(item)

    print('Generating markdown...')
    # Resolve Google News redirects only for items likely to be shown.
    resolve_item_links(deduped, label='public candidates')
    resolve_item_links(internal_review_items, label='internal review')
    # Final history pass after public/internal resolve (covers non-pregate items).
    deduped, final_pub_skipped, final_keys = drop_history_duplicate_items(
        deduped, prior_keys, skipped_sink=recent_review_items, exact_link_only=True
    )
    internal_review_items, final_int_skipped, _ = drop_history_duplicate_items(
        internal_review_items, prior_keys, final_keys, exact_link_only=True
    )
    if final_pub_skipped or final_int_skipped:
        cross_day_skipped += final_pub_skipped + final_int_skipped
        print('  Skipped by final-resolve history: public ' + str(final_pub_skipped)
              + ' / internal ' + str(final_int_skipped))
    # After resolution, enrich original pages for better clues and depth evidence.
    enrich_items_for_output(deduped, label='public candidates')
    enrich_items_for_output(internal_review_items, label='internal review')
    # Keep only recent, high-grade, non-paywalled review items; de-duplicate the
    # review shelf itself and never let it affect today's new-item count.
    review_seen = set()
    recent_review_items = [
        item for item in recent_review_items
        if normalize_key(item) not in review_seen
        and not review_seen.add(normalize_key(item))
        and parse_item_published_date(item)
        and (TODAY - parse_item_published_date(item)).days <= 30
        and item.get('source_tier', 3) <= 2
        and item.get('access_status') != 'paywalled'
        and is_research_grade_public_item(item)
        and not is_public_low_value(item)
        and not is_public_simple_news(item)
        and not is_institute_soft_content(item)
    ]
    recent_review_items.sort(
        key=lambda item: (recent_review_rank(item), published_ordinal(item)),
        reverse=True,
    )
    recent_review_items = recent_review_items[:5]
    print('  Recent high-grade review items: ' + str(len(recent_review_items)))
    sino_watch_stats = run_sino_watch_pipeline(sino_watch_items) if ENABLE_SINO_WATCH else None
    if ENABLE_SINO_WATCH:
        print('  Sino-watch screened: ' + str(sino_watch_stats.get('selected', 0)) + ' new item(s) -> ' + str(SINO_WATCH_FILE.name))
    near_misses = summarize_near_misses(low_research_public_items, limit=8)
    try:
        health_lines = []
        if SOURCE_HEALTH_LOG.exists():
            health_lines = SOURCE_HEALTH_LOG.read_text(encoding='utf-8').splitlines()
        health_lines.append('')
        write_near_miss_section(health_lines, near_misses)
        health_lines.append('')
        health_lines.append('机制备注：Google News 中转链在落盘前解析；入选公开/内部条目会抓取原文摘要以改善内容线索；公开版坚持深度优先、宁缺毋滥。')
        atomic_write_text(SOURCE_HEALTH_LOG, chr(10).join(health_lines) + chr(10))
    except Exception:
        pass
    deep_focus = [item for item in deduped if is_deep_item(item)]
    policy_focus = [item for item in deduped if is_policy_data_item(item)]
    if RESEARCHER_LINKLIST_PUBLIC:
        L, published_items = render_researcher_link_digest(
            deduped, deep_focus, policy_focus, CATS,
            active_feeds, active_web, feed_jobs, web_jobs,
            candidate_web_jobs, cross_day_skipped, internal_review_items,
            extra_source_jobs, recent_review_items,
            sino_watch_stats=sino_watch_stats,
        )
    else:
        L, published_items = render_doubao_public_digest(
            deduped, deep_focus, policy_focus, CATS,
            active_feeds, active_web, feed_jobs, web_jobs,
            candidate_web_jobs, cross_day_skipped, internal_review_items,
            sino_watch_stats=sino_watch_stats,
        )

    rendered_markdown = '\n'.join(L)
    atomic_write_text(OUTPUT_FILE, rendered_markdown)
    atomic_write_text(DAILY_RENDER_CACHE_FILE, rendered_markdown)
    published_keys = {normalize_key(item) for item in published_items}
    retained_internal_review_items = [
        item for item in internal_review_items
        if normalize_key(item) not in published_keys
    ]
    write_internal_review_file(retained_internal_review_items)
    append_selection_funnel_to_health_log(
        all_items,
        relevant,
        all_deduped,
        deduped,
        retained_internal_review_items,
        published_items,
        cross_day_skipped,
        same_run_skipped,
        len(low_value_public_items),
        len(low_research_public_items),
    )
    append_source_performance_to_health_log(
        all_items,
        relevant,
        all_deduped,
        deduped,
        published_items,
    )
    write_selection_audit(
        published_items,
        all_items=all_items,
        relevant=relevant,
        deduped=deduped,
        internal_review_items=retained_internal_review_items,
        cross_day_skipped=cross_day_skipped,
        same_run_skipped=same_run_skipped,
    )
    save_seen_history(seen_history, published_items)
    save_daily_selection_cache(published_items)
    save_translation_cache()
    archived_paths = archive_old_outputs()
    if archived_paths:
        print('Archived ' + str(len(archived_paths)) + ' older output file(s) under ' + str(_archive_root()))
    print('\nDone! Saved: ' + str(OUTPUT_FILE))
    print('Internal review saved: ' + str(INTERNAL_REVIEW_FILE))
    print('Published public items: ' + str(published_item_count(published_items)))
    # Summary printed above
    print("Done!")

if __name__ == '__main__':
    main()




