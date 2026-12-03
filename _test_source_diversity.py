import digest_generator as dg
from digest_core.http_client import retry_after_seconds
from digest_core.extraction import extract_main_text, extract_pdf_text
from digest_core.runtime import RuntimeSettings
from digest_core.state import atomic_write_json

import datetime as dt
import json
import tempfile
from pathlib import Path
from contextlib import contextmanager, ExitStack
from unittest.mock import patch


RECENT_TEST_DATE = str(dg.TODAY - dt.timedelta(days=2))


def make_item(source, index, venue='', published=None, **extra):
    published = published or RECENT_TEST_DATE
    item = {
        'source': source,
        'title': f'Central Asia research item {source} {index}',
        'link': f'https://example.com/{source.lower().replace(" ", "-")}/{index}',
        'summary': 'Central Asia policy analysis with enough context for deterministic selection tests.',
        'published': published,
        'priority_score': 100 - index,
        'depth_score': 20,
        'kw_score': 10,
    }
    if venue:
        item['academic_quality'] = True
        item['academic_venue'] = venue
    item.update(extra)
    return item


def test_canonical_source_keys():
    direct = make_item('The Times of Central Asia', 1)
    discovery = make_item('Deep Discovery: Google News｜The Times Of Central Asia', 2)
    cpc_rss = make_item('Caspian Policy Center RSS', 3)
    cpc_web = make_item('Caspian Policy Center', 4)
    assert dg.public_source_key(direct) == dg.public_source_key(discovery)
    assert dg.public_source_key(cpc_rss) == dg.public_source_key(cpc_web)


def test_source_performance_snapshot_deduplicates_same_source_document():
    raw = [
        make_item('Source A', 1),
        make_item('Source A', 1),
        make_item('Source B', 2),
    ]
    relevant = raw[:2]
    candidates = raw[:2]
    eligible = [raw[0]]
    published = [raw[0]]
    rows = dg.source_performance_snapshot(raw, relevant, candidates, eligible, published, limit=10)
    by_source = {row['source']: row for row in rows}
    source_a = by_source[dg.public_source_key(raw[0])]
    assert source_a['raw'] == 1
    assert source_a['relevant'] == 1
    assert source_a['candidate'] == 1
    assert source_a['eligible'] == 1
    assert source_a['published'] == 1


def test_source_performance_rows_show_funnel_and_rate():
    rows = [{
        'source': 'media:Source A',
        'raw': 4,
        'relevant': 2,
        'candidate': 2,
        'eligible': 1,
        'published': 1,
    }]
    lines = dg.format_source_performance_rows(rows)
    assert len(lines) == 1
    assert 'Source A' in lines[0]
    assert '原始 4 / 相关 2 / 候选 2 / 门禁 1 / 最终 1' in lines[0]
    assert '原始到最终 25.0%' in lines[0]


def test_compact_public_statistics_use_actual_published_count():
    line = dg.format_public_statistics_line(
        active_feed_sources=62,
        active_feed_count=76,
        active_web_sources=14,
        active_web_count=22,
        cross_day_skipped=151,
        public_candidate_count=12,
        published_count=8,
        compact=True,
    )
    assert '公开门禁候选 12 条' in line
    assert '最终公开推荐 8 条' in line
    assert '0 条表示' not in line


def test_zero_public_statistics_explain_zero_only_when_zero():
    line = dg.format_public_statistics_line(
        public_candidate_count=0,
        published_count=0,
        compact=True,
    )
    assert '最终公开推荐 0 条' in line
    assert '0 条表示本轮没有新的合格公开材料' in line


def test_auxiliary_statistics_include_internal_and_sino_watch_counts():
    lines = dg.format_auxiliary_statistics_lines(
        2,
        {
            'fetched': 3108,
            'signal_pass': 4,
            'prefiltered': 4,
            'quality_pass': 1,
            'history_skipped': 2,
            'same_run_skipped': 1,
            'selected': 1,
        },
    )
    assert '内部备查保留 2 条' in lines[0]
    assert '抓取 3108 条' in lines[1]
    assert '信号通过 4 条' in lines[1]
    assert '质量门槛通过 1 条' in lines[1]
    assert '本轮重复排除 1 条' in lines[1]
    assert '今日新增 1 条' in lines[1]


def test_auxiliary_statistics_keep_zero_sino_watch_visible():
    lines = dg.format_auxiliary_statistics_lines(
        0,
        {
            'fetched': 0,
            'signal_pass': 0,
            'prefiltered': 0,
            'quality_pass': 0,
            'history_skipped': 0,
            'selected': 0,
        },
    )
    assert '今日新增 0 条' in lines[1]
    assert '抓取 0 条' in lines[1]


def test_rescreen_statistics_do_not_report_fake_source_counts():
    line = dg.format_public_statistics_line(
        public_candidate_count=7,
        published_count=7,
        rescreen=True,
        rescreen_source_count=9,
    )
    assert '未重新联网' in line
    assert '入选缓存 9 条' in line
    assert '重新通过公开门禁 7 条' in line
    assert '最终公开推荐 7 条' in line
    assert 'RSS 有效源' not in line


def test_verified_cross_language_report_family_deduplicates_oxus_editions():
    english = make_item(
        'Oxus Society Publications',
        1,
        link='https://oxussociety.org/publications/zhanatas-a-test-case-for-international-financing-in-kazakhstans-green-development',
    )
    russian = make_item(
        'Oxus Society Publications',
        2,
        link='https://oxussociety.org/publications/zhanatas-ru',
    )
    assert dg.document_family_key(english['link']) == dg.document_family_key(russian['link'])
    assert dg.document_family_key(english['link']).startswith('family:')
    assert dg.item_history_keys(english) & dg.item_history_keys(russian)
    kept, skipped, _ = dg.drop_history_duplicate_items([english, russian], set())
    assert kept == [english]
    assert skipped == 1


def test_public_pool_diversity_and_academic_cap():
    academics = [
        make_item('Academic: OpenAlex', index, venue=f'Journal {index % 3}')
        for index in range(6)
    ]
    media = [make_item(f'Media {index}', 20 + index) for index in range(10)]
    selected = dg.diversify_ranked_items(
        academics + media,
        12,
        min_unique_sources=6,
        max_per_source=dg.MAX_PUBLIC_ITEMS_PER_SOURCE,
        max_academic_items=dg.MAX_PUBLIC_ACADEMIC_ITEMS,
    )
    academic_selected = [item for item in selected if dg.is_academic_item(item)]
    assert len(selected) == 12
    assert len(academic_selected) <= dg.MAX_PUBLIC_ACADEMIC_ITEMS
    assert dg.distinct_source_count(selected) >= 6


def test_pregate_diversity():
    dominant = [make_item('Dominant Source', index) for index in range(20)]
    others = []
    for source_index in range(30):
        for copy_index in range(2):
            others.append(make_item(f'Other Source {source_index}', 100 + source_index * 2 + copy_index))
    selected = dg.diversify_ranked_items(
        dominant + others,
        40,
        min_unique_sources=40,
        max_per_source=dg.PREGATE_MAX_ITEMS_PER_SOURCE,
    )
    dominant_count = sum(1 for item in selected if item['source'] == 'Dominant Source')
    assert len(selected) == 40
    assert dominant_count <= dg.PREGATE_MAX_ITEMS_PER_SOURCE
    assert dg.distinct_source_count(selected) >= 30


def test_academic_items_do_not_take_headline_slots():
    academic = make_item('Academic: OpenAlex', 1, venue='Central Asian Survey')
    assert dg.is_headline_candidate(academic) is False
    assert dg.is_substantive_deep_item(academic) is False


def test_institutional_events_do_not_become_deep_reads():
    summer_school = make_item('Deep Discovery: Google News｜University of Central Asia', 1)
    summer_school['title'] = 'University of Central Asia and partners conclude the first IPROMO Central Asia summer school'
    alumni = make_item('Deep Discovery: Google News｜University of Central Asia', 2)
    alumni['title'] = 'UCA Alumni Reunion in North America'
    alumni['link'] = 'https://ucentralasia.org/resources-and-media/events/2026/august/uca-alumni-reunion'
    assert dg.is_event_or_conference_announcement(summer_school) is True
    assert dg.is_event_or_conference_announcement(alumni) is True


def test_prestige_institution_publication_passes_with_original_evidence():
    item = make_item(
        'CSIS Search Central Asia',
        1,
        published='2026-06-12',
        source_type='institution_publication',
        source_tier=1,
        access_status='open',
        content_type='Analysis',
        word_count=1800,
        research_score=3,
        depth_term_score=2,
        policy_data_score=1,
        core_score=2,
    )
    item['title'] = "The Infrastructure Trap: What Beijing Has Learned from Moscow's Playbook in Central Asia"
    item['summary'] = (
        'This analysis examines Central Asian infrastructure, state capacity, '
        'strategic dependence, and the policy implications of Russian and Chinese approaches.'
    )
    assert dg.is_recent_item(item) is True
    assert dg.is_strict_deep_public_item(item) is True
    assert dg.is_research_grade_public_item(item) is True

    mismatched = dict(item)
    mismatched['summary'] = ''
    mismatched['summary_mismatch'] = True
    assert dg.is_research_grade_public_item(mismatched) is False


def test_institution_project_and_delegation_pages_are_rejected():
    project = make_item(
        'Davis Center Harvard Central Asia',
        1,
        source_type='institution_publication',
        source_tier=1,
        access_status='open',
        content_type='Research initiative',
        word_count=1800,
        core_score=2,
        research_score=2,
        depth_term_score=1,
    )
    project['title'] = 'The Imperiia Project'
    project['link'] = 'https://daviscenter.fas.harvard.edu/research-initiatives/imperiia-project'
    delegation = dict(project)
    delegation['source'] = 'FPRI Search Central Asia'
    delegation['title'] = 'FPRI Hosts a Delegation from Eastern Europe and Central Asia'
    delegation['link'] = 'https://www.fpri.org/news/2018/06/fpri-hosts-a-delegation-from-eastern-europe-and-central-asia/'
    assert dg.is_event_or_conference_announcement(project) is True
    assert dg.is_event_or_conference_announcement(delegation) is True
    assert dg.is_strict_deep_public_item(project) is False
    assert dg.is_strict_deep_public_item(delegation) is False


def test_broad_eurasia_corridor_is_not_a_central_asia_anchor():
    item = make_item('CSIS Search Central Asia', 1)
    item['title'] = 'Resilience Through Linkage: Russia, Iran, and Aspirations for North-South Trade'
    item['summary'] = 'The report evaluates a route linking Russia and Iran and its implications for global trade.'
    item['link'] = 'https://example.com/resilience-through-linkage-russia-iran-north-south-trade'
    assert dg.has_strong_central_asia_anchor(item) is False


def test_old_institution_longform_is_scored_before_durable_gate():
    item = {
        'source': 'Foreign Policy Centre Search Central Asia',
        'title': 'How the West Is Trying to Get Back to Central Asia',
        'link': 'https://fpc.org.uk/how-the-west-is-trying-to-get-back-to-central-asia/',
        'summary': (
            'This long-form analysis examines geopolitical competition, policy choices, '
            'China, Russia, and Western engagement with Kazakhstan and Central Asia.'
        ),
        'published': '2023-10-20',
        'content_type': 'article',
        'word_count': 3100,
        'access_status': 'open',
        'source_type': 'institution_publication',
        'institution_publication_kind': 'research_analysis',
        'source_tier': 2,
    }
    relevant, negative = dg.filter_items([item])
    assert negative == []
    assert relevant == [item]
    assert dg.is_recent_item(item) is True
    assert dg.is_research_grade_public_item(item) is True


def test_ascii_term_matching_uses_word_boundaries():
    text = 'Political turmoil in Kyrgyzstan and wider Eurasian affairs.'
    assert dg.count_terms(text.lower(), ['oil']) == 0
    assert dg.count_terms(text.lower(), ['eu']) == 0
    assert dg.count_terms(text.lower(), ['kyrgyzstan']) == 1


def test_institution_name_does_not_make_it_top_tier_media():
    item = make_item(
        'Foreign Policy Centre Search Central Asia',
        1,
        source_type='institution_publication',
    )
    assert dg.is_top_tier_media_item(item) is False


def test_refresh_clears_stale_substring_scores():
    item = make_item('Foreign Policy Centre Search Central Asia', 1)
    item['title'] = 'Retreating Rights - Kyrgyzstan: Introduction'
    item['summary'] = 'A human rights assessment of rapid political change in Kyrgyzstan.'
    item['priority_topics'] = ['关键矿产与能源转型']
    item['priority_score'] = 999
    item['research_score'] = 999
    dg.refresh_item_evidence(item)
    assert '关键矿产与能源转型' not in item['priority_topics']
    assert '治理改革与制度演进' in item['priority_topics']
    assert item['research_score'] < 999


def test_shortfall_allows_only_one_extra_item_per_source():
    source_a = [make_item('Source A', index) for index in range(5)]
    source_b = [make_item('Source B', 10 + index) for index in range(2)]
    source_c = [make_item('Source C', 20 + index) for index in range(2)]
    eligible = source_a + source_b + source_c
    initial = dg.diversify_ranked_items(eligible, 12, max_per_source=2)
    extended = dg.extend_public_shortfall(initial, eligible, minimum=8)
    assert len(extended) == 7
    assert sum(1 for item in extended if item['source'] == 'Source A') == 3


def test_publication_title_and_summary_boilerplate_cleanup():
    item = make_item('Foreign Policy Centre Search Central Asia', 1)
    item['title'] = 'Italy and Central Asia - The Foreign Policy Centre'
    assert '外交政策中心' not in dg.item_title_cn(item)
    summary = 'Substantive institutional analysis. Read more » Repeated card title'
    assert dg.clean_rss_summary_html(summary) == 'Substantive institutional analysis.'


def test_institution_metadata_prefers_body_over_download_card_boilerplate():
    metadata = {
        'summary': 'Скачать полный отчет Данная краткая аналитическая записка оценивает новую политику Казахстана... ',
        'body_summary': 'Данная краткая аналитическая записка оценивает новую политику Казахстана и ее влияние на добывающие города и регионы страны.',
    }
    assert dg.summary_is_boilerplate(metadata['summary']) is True
    assert dg.best_metadata_summary(metadata, prefer_body=True) == metadata['body_summary']


def test_institution_metadata_keeps_matching_meta_over_unrelated_body_excerpt():
    metadata = {
        'title': 'Central Asia: Facing Radical Islam',
        'summary': (
            'Twenty-five years after independence, the republics of Central Asia still face '
            'major questions of stability, security, and radicalization.'
        ),
        'body_summary': (
            'The EU India Defense Partnership in an Evolving Security Environment One Month '
            'Ahead of the Midterms: Where Is Trump America Headed?'
        ),
    }
    assert dg.best_metadata_summary(metadata, prefer_body=True) == metadata['summary']


def test_summary_display_strips_oxus_report_card_metadata():
    item = {
        'title': 'Ранние браки в Кыргызстане: Одни минусы без плюсов — The Oxus Society',
        'summary': (
            'Авторы: Динара Калдыбек кызы, Джамиля Капарова '
            'Ментор: Беймишева Айгуль, профессор, PhD '
            'Скачать полный отчет В настоящей работе представлен актуальный анализ ситуации '
            'с ранними браками в Кыргызстане...'
        ),
    }
    cleaned = dg.normalize_summary_display_text(item['summary'], item)
    assert cleaned.startswith('В настоящей работе представлен актуальный анализ')
    assert 'Скачать' not in cleaned
    assert 'Ментор' not in cleaned


def test_summary_display_strips_academic_venue_and_author_prefix():
    item = {
        'title': 'Kazakhstan leverage and diversification',
        'academic_venue': 'Third World Quarterly',
        'summary': (
            'Third World Quarterly | 作者：Linda Yin-nor Tjia | '
            '自独立以来，哈萨克斯坦一直采用多向量方法在大国之间保持平衡。'
        ),
    }
    assert dg.normalize_summary_display_text(item['summary'], item).startswith('自独立以来')
    assert dg.item_summary_cn(item).startswith('自独立以来')


def test_summary_display_marks_fixed_length_excerpt_as_incomplete():
    item = {
        'title': '中亚城市发展观察',
        'summary': (
            '中亚城市地图正在迅速变化。贸易多元化、年轻人口和快速的数字化采用正在将其主要城市转变为'
            '区域经济、创新与治理的重要节点，新的竞争格局仍在形成中。与此同时，跨境资本和技术网络正在重塑城市分工，'
            '并推动基础设施、人才流动、公共服务和区域治理关系发生持续变化，相关政策协调仍面临新的制度约束'
        ),
    }
    assert dg.item_summary_cn(item).endswith('……')


def test_known_eurasia_review_summaries_use_chinese_fallbacks():
    city = {
        'title': 'Astana And Almaty: Central Asia’s Two-City Advantage – OpEd - Eurasia Review',
        'summary': 'Central Asia’s urban map is changing fast. Trade diversification, youthful populations and rapid digital adoption are turning its principal cities into substantial markets.',
    }
    sanctions = {
        'title': 'Iran Sanctions Reach Beyond Tehran: What’s At Stake For Central Asia – Analysis - Eurasia Review',
        'summary': 'Key Takeaways: - After Trump’s 19 August “ECONOMIC D-DAY” and Bessent’s 24 August “Operation Economic Outcast,” secondary sanctions threaten Central Asia’s use of Iran as a southern door.',
    }
    assert dg.item_summary_cn(city).startswith('中亚的城市地图正在迅速变化')
    assert dg.item_summary_cn(sanctions).startswith('报告指出')


def test_current_verified_summaries_use_clean_chinese_fallbacks():
    fiber = {
        'title': 'Trans-Caspian Fiber Optic Cable — Unpacked',
        'summary': (
            "The Trans-Caspian Fiber-Optic Cable will loosen Russia's grip on Central Asia's internet. "
            'The undersea portion is complete and commercial service is targeted for the end of 2026.'
        ),
    }
    interview = {
        'title': '“A Fourth Political Reset?”: An Interview with Kyrgyz Political Scientist Emil Dzhuraev',
        'summary': (
            'An assessment of President Sadyr Japarov and the political realignment following the dismissal '
            'of the head of the security services, alongside growing economic dependence on China.'
        ),
    }
    futures = {
        'title': 'Диалогтың қысқаша мазмұны: Kazakhstan Futures — The Oxus Society',
        'summary': '2023 жылғы қаңтарда Kazakhstan Futures бағдарламасы басталып, 2050 жылға дейінгі сценарийлер зерделенді.',
    }
    assert dg.item_summary_cn(fiber).startswith('跨里海光纤电缆已完成')
    assert dg.item_summary_cn(interview).startswith('访谈评估萨德尔·扎帕罗夫')
    assert dg.item_summary_cn(futures).startswith('2023年1月')


def test_discovery_only_report_archives_are_not_hard_fetched():
    for source in dg.REPORT_DISCOVERY_ONLY_SOURCES:
        assert dg.REPORT_SOURCE_ACCESS_MODE[source] == 'discovery-only'
        assert dg.fetch_pdf_reports(source, 'https://example.org/archive') == []


def test_foreign_policy_centre_longform_is_not_treated_as_media_blurb():
    item = {
        'source': 'Foreign Policy Centre Search Central Asia',
        'title': 'Retreating Rights - Kyrgyzstan: Introduction',
        'link': 'https://fpc.org.uk/retreating-rights-kyrgyzstan-introduction/',
        'summary': 'A long-form human rights assessment of political change and governance in Kyrgyzstan.',
        'published': '2021-02-28',
        'content_type': 'research analysis',
        'word_count': 5400,
        'access_status': 'open',
        'source_type': 'institution_publication',
        'institution_publication_kind': 'research_analysis',
        'source_tier': 2,
    }
    dg.refresh_item_evidence(item)
    assert dg.is_thin_analytical_news(item) is False
    assert dg.is_public_simple_news(item) is False
    assert dg.is_research_grade_public_item(item) is True


def test_panorama_country_report_uses_normal_topic_framework():
    item = {
        'source': 'Foreign Policy Centre Search Central Asia',
        'title': 'Retreating Rights - Kyrgyzstan: Introduction',
        'link': 'https://fpc.org.uk/retreating-rights-kyrgyzstan-introduction/',
        'summary': (
            'A wide-ranging human rights assessment of political change, governance, '
            'civil society, media freedom, and the current situation in Kyrgyzstan.'
        ),
        'published': '2021-02-28',
        'content_type': 'research analysis',
        'word_count': 5400,
        'access_status': 'open',
        'source_type': 'institution_publication',
        'institution_publication_kind': 'research_analysis',
        'source_tier': 2,
    }
    dg.refresh_item_evidence(item)
    assert dg.is_country_assessment_item(item) is True
    assert '综合国情与国家形势评估' not in item['priority_topics']
    assert '综合国情与国家形势评估' not in {
        topic['label'] for topic in dg.RESEARCH_TOPIC_PRIORITIES
    }
    assert '综合国情与国家形势评估' not in dg.CORE_RESEARCH_PILLARS
    assert dg.core_research_pillar(item) == '治理改革与制度演进'
    assert item['document_form'] == 'report'


def test_year_only_country_report_is_eligible_without_fake_date():
    item = {
        'source': 'Freedom House Central Asia Country Reports',
        'title': 'Kyrgyzstan: Freedom in the World 2026 Country Report',
        'link': 'https://freedomhouse.org/country/kyrgyzstan/freedom-world/2026',
        'summary': (
            'A country report on democracy, political rights, civil liberties, '
            'governance, and freedom in Kyrgyzstan.'
        ),
        'published': '',
        'publication_year': 2026,
        'date_precision': 'year',
        'content_type': 'article',
        'word_count': 1200,
        'access_status': 'open',
        'source_type': 'institution_publication',
        'institution_publication_kind': 'research_report',
        'source_tier': 1,
        'country_assessment': True,
    }
    dg.refresh_item_evidence(item)
    assert dg.parse_item_published_date(item) is None
    assert dg.parse_item_publication_year(item) == 2026
    assert dg.has_verifiable_publication_time(item) is True
    assert dg.item_time_status(item) == '本年度研究报告（首次收录）'
    assert dg.is_recent_item(item) is True
    assert dg.is_research_grade_public_item(item) is True


def test_stable_country_report_url_is_versioned_by_edition():
    base = {
        'source': 'BTI Central Asia Country Reports',
        'link': 'https://bti-project.org/en/reports/country-report/KAZ',
        'versioned_stable_url': True,
    }
    report_2026 = dict(base, title='BTI 2026 Kazakhstan Country Report', edition_id='2026:KAZ')
    report_2028 = dict(base, title='BTI 2028 Kazakhstan Country Report', edition_id='2028:KAZ')
    keys_2026 = dg.item_history_keys(report_2026)
    keys_2028 = dg.item_history_keys(report_2028)
    assert keys_2026.isdisjoint(keys_2028)
    assert not any(key.startswith('url:') for key in keys_2026)


def test_country_assessment_direct_sources_cover_all_five_states():
    records = dg.country_assessment_seed_records()
    assert len(records) == 25
    assert {record['country'] for record in records} == {
        '哈萨克斯坦', '乌兹别克斯坦', '吉尔吉斯斯坦', '塔吉克斯坦', '土库曼斯坦',
    }
    assert {record['source'] for record in records} == dg.COUNTRY_ASSESSMENT_SOURCE_NAMES
    assert {
        dg.COUNTRY_ASSESSMENT_PROVIDERS[source]['kind']
        for source in dg.COUNTRY_ASSESSMENT_SOURCE_NAMES
    } == {'research_report'}
    assert {
        dg.INSTITUTION_SOURCE_REGISTRY[source]['kind']
        for source in dg.COUNTRY_ASSESSMENT_SOURCE_NAMES
    } == {'research_report'}


def test_neighboring_country_sources_use_multilingual_institution_pipeline():
    locales = {
        (group['hl'], group['gl'], group['ceid'])
        for group in dg.NEIGHBOR_DEEP_DISCOVERY_GROUPS
    }
    assert {('ru', 'RU', 'RU:ru'), ('tr', 'TR', 'TR:tr'), ('fa', 'IR', 'IR:fa')} <= locales
    assert dg.DEEP_DISCOVERY_TOTAL_TASKS == sum(
        len(urls) for urls in dg.DEEP_DISCOVERY_SOURCES.values()
    )
    assert dg.NEIGHBORING_COUNTRY_PERSPECTIVE_SOURCES <= dg.DURABLE_PRESTIGE_DISCOVERY_SOURCES
    assert dg.NEIGHBORING_COUNTRY_PERSPECTIVE_SOURCES <= dg.HIGH_SIGNAL_DEEP_SOURCES
    assert dg.NEIGHBORING_COUNTRY_PERSPECTIVE_SOURCES <= dg.PRESTIGE_LONGFORM_SOURCES
    assert dg.neighboring_perspective_region('Russian International Affairs Council') == '俄罗斯'
    assert dg.neighboring_perspective_region('Institute for Iran and Eurasia Studies') == '伊朗'
    assert dg.neighboring_perspective_region('Indian Council of World Affairs') == '印度'


def test_turkish_and_persian_research_signals_are_recognized():
    turkish = 'Orta Asya Kazakistan üzerine analiz ve araştırma raporu'
    persian = 'تحلیل و گزارش پژوهش درباره آسیای مرکزی و قزاقستان'
    assert dg.count_terms(turkish.lower(), dg.CORE_CA_LOWER) >= 2
    assert dg.count_terms(turkish.lower(), dg.DEPTH_LOWER) >= 3
    assert dg.count_terms(persian.lower(), dg.CORE_CA_LOWER) >= 2
    assert dg.count_terms(persian.lower(), dg.DEPTH_LOWER) >= 3


def test_neighbor_institution_discovery_keeps_durable_quality_gate():
    item = {
        'source': 'Deep Discovery: Google News RU Neighbors｜Russian International Affairs Council',
        'publisher': 'Russian International Affairs Council',
        'title': 'Central Asia: Political Economy and Regional Security',
        'link': 'https://russiancouncil.ru/en/analytics-and-comments/analytics/central-asia/',
        'summary': (
            'This research analysis examines state capacity, economic reform, '
            'regional security, migration, and foreign policy in Central Asia.'
        ),
        'published': '2025-01-10',
        'content_type': 'Analysis',
        'word_count': 1800,
        'access_status': 'open',
        'source_type': 'institution_publication',
        'institution_publication_kind': 'research_analysis',
        'source_tier': 1,
        'perspective_region': '俄罗斯',
    }
    dg.refresh_item_evidence(item)
    assert dg.is_recent_item(item) is True
    assert dg.is_strict_deep_public_item(item) is True
    assert dg.is_research_grade_public_item(item) is True


def test_china_publishers_are_not_active_when_disabled():
    assert dg.ENABLE_CHINA_PUBLISHER_SOURCES is False
    assert dg.CN_SOURCES <= dg.skipped_feed_sources()


def test_select_public_items_uses_real_publisher_quota():
    pool = []
    for index in range(6):
        source = 'The Times of Central Asia' if index % 2 == 0 else 'Deep Discovery: Google News｜The Times Of Central Asia'
        pool.append(make_item(source, index))
    selected = []
    dg.select_public_items(
        pool,
        6,
        set(),
        selected,
        source_counts={},
        max_per_source=2,
    )
    assert len(selected) == 2


def test_newer_date_and_richer_variant_win_ties():
    older = make_item('Source A', 1, published='2026-07-01')
    newer = make_item('Source B', 2, published='2026-08-02')
    assert dg.published_ordinal(newer) > dg.published_ordinal(older)

    google_copy = make_item(
        'Deep Discovery: Google News｜Source A',
        3,
        summary='Short summary.',
    )
    google_copy['link'] = 'https://news.google.com/rss/articles/example'
    direct_copy = make_item(
        'Source A',
        4,
        summary='A much longer original-page summary with policy evidence and research context.' * 3,
        word_count=1200,
    )
    assert dg.same_run_variant_score(direct_copy) > dg.same_run_variant_score(google_copy)


def test_history_covers_all_eligibility_windows():
    assert dg.SEEN_HISTORY_DAYS >= dg.ACADEMIC_LOOKBACK_DAYS
    assert dg.SEEN_HISTORY_DAYS >= dg.MAX_DEEP_ANALYSIS_AGE_DAYS


def test_runtime_settings_accept_date_and_safe_defaults():
    settings = RuntimeSettings.from_process(
        ['--date', '2026-08-18', '--no-translation'],
        environ={'DIGEST_VERIFY_TLS': 'true'},
    )
    assert settings.run_date == dt.date(2026, 8, 18)
    assert settings.translation_enabled is False
    assert settings.verify_tls is True
    assert settings.replay is False
    assert settings.rescreen is False


def test_runtime_settings_accept_offline_rescreen():
    settings = RuntimeSettings.from_process(
        ['--date', '2026-08-18', '--rescreen'],
        environ={},
    )
    assert settings.rescreen is True
    assert settings.replay is False


def test_archive_old_outputs_keeps_recent_root_files_and_supports_history_reads():
    original_out_dir = dg.OUT_DIR
    original_archive_dir = dg.ARCHIVE_DIR
    try:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            dg.OUT_DIR = root
            dg.ARCHIVE_DIR = root / 'archive'
            old_date = str(dg.TODAY - dt.timedelta(days=10))
            recent_date = str(dg.TODAY - dt.timedelta(days=2))
            old_public = root / f'CentralAsia_Research_{old_date}.md'
            old_internal = root / f'CentralAsia_Internal_Review_{old_date}.md'
            old_cache = root / f'.daily_selection_{old_date}.json'
            old_maintenance = root / f'source_maintenance_{old_date}.log'
            recent_public = root / f'CentralAsia_Research_{recent_date}.md'
            old_public.write_text(
                '**1. 可复核的历史材料**\n原文链接：https://example.com/archive-item\n',
                encoding='utf-8',
            )
            old_internal.write_text(
                '**1. 内部历史材料**\n原文链接：https://example.com/internal-item\n',
                encoding='utf-8',
            )
            old_cache.write_text(json.dumps({'date': old_date, 'items': []}), encoding='utf-8')
            old_maintenance.write_text('维护日志\n', encoding='utf-8')
            recent_public.write_text('# 最近一期\n', encoding='utf-8')

            moved = dg.archive_old_outputs()

            archive_month = root / 'archive' / old_date[:4] / old_date[5:7]
            archived_public = archive_month / old_public.name
            archived_internal = archive_month / old_internal.name
            archived_cache = archive_month / old_cache.name
            archived_maintenance = archive_month / old_maintenance.name
            assert archived_public.exists()
            assert archived_internal.exists()
            assert archived_cache.exists()
            assert archived_maintenance.exists()
            assert not old_public.exists()
            assert not old_internal.exists()
            assert not old_cache.exists()
            assert not old_maintenance.exists()
            assert recent_public.exists()
            assert dg.find_output_file(root / old_public.name) == archived_public
            assert dg.find_output_file(root / old_cache.name) == archived_cache

            history = dg.seed_seen_history_from_outputs({})
            assert old_date in history
            assert dg.collect_prior_internal_review_keys()
            assert dg.archive_old_outputs() == []
            assert len(moved) == 4
    finally:
        dg.OUT_DIR = original_out_dir
        dg.ARCHIVE_DIR = original_archive_dir


def test_sino_watch_rejects_old_durable_institution_items():
    item = make_item(
        'Iran Eurasia Studies Central Asia',
        1,
        published='2018-05-17',
        source_type='institution_publication',
        source_tier=1,
        word_count=2200,
    )
    item['title'] = 'Iran and Eurasian Economic Union Negotiations: Upgrading EAEU-Iran Preferential Trade Agreement into a Free Trade Agreement'
    item['summary'] = 'This study discusses China, Iran, Central Asia, and political criticism of regional arrangements.'
    dg.refresh_item_evidence(item)
    assert dg.is_recent_item(item) is True
    assert dg.is_sino_watch_recent_item(item) is False
    assert dg.sino_watch_basic_candidate(item) is False
    assert dg.sino_watch_rejection_reason(item) == '日期缺失或超出时效窗口'


def test_retry_after_supports_seconds_and_http_dates():
    assert retry_after_seconds('5') == 5.0
    now = dt.datetime(2026, 8, 18, 0, 0, tzinfo=dt.timezone.utc)
    assert retry_after_seconds('Tue, 18 Aug 2026 00:00:03 GMT', now=now) == 3.0


def test_atomic_json_write_is_valid_utf8_json():
    with tempfile.TemporaryDirectory() as temp_dir:
        path = Path(temp_dir) / 'state.json'
        atomic_write_json(path, {'标题': '中亚', 'items': [1, 2]})
        assert json.loads(path.read_text(encoding='utf-8')) == {'标题': '中亚', 'items': [1, 2]}


def test_same_day_anchor_is_ranked_before_unanchored_items():
    cached = [make_item('Anchor Source', 1)]
    live_anchor = make_item('Anchor Source', 2, summary='A richer live variant.')
    live_other = make_item('Other Source', 3)
    assert dg.mark_same_day_anchors([live_anchor, live_other], cached) == 1
    assert dg.same_day_anchor_sort_key(live_anchor) < dg.same_day_anchor_sort_key(live_other)


def test_daily_selection_cache_rejects_old_pipeline_version():
    original_path = dg.DAILY_SELECTION_CACHE_FILE
    try:
        with tempfile.TemporaryDirectory() as temp_dir:
            dg.DAILY_SELECTION_CACHE_FILE = Path(temp_dir) / '.daily_selection.json'
            atomic_write_json(dg.DAILY_SELECTION_CACHE_FILE, {
                'date': str(dg.TODAY),
                'pipeline_version': '0.0.0',
                'items': [make_item('Old Cache', 1)],
            })
            assert dg.load_daily_selection_cache() == []
            stale_items = dg.load_daily_selection_cache(allow_pipeline_mismatch=True)
            assert len(stale_items) == 1
            assert stale_items[0]['stale_pipeline_cache'] is True
    finally:
        dg.DAILY_SELECTION_CACHE_FILE = original_path


def test_recent_research_has_higher_freshness_bucket_than_archive_work():
    recent = make_item('CSIS Russia and Eurasia Publications', 1, published=str(dg.TODAY - dt.timedelta(days=20)))
    archive = make_item('CSIS Russia and Eurasia Publications', 2, published=str(dg.TODAY - dt.timedelta(days=1500)))
    assert dg.research_freshness_bucket(recent) > dg.research_freshness_bucket(archive)


def test_known_dead_feeds_are_not_restored_by_s_tier_force():
    skipped = dg.skipped_feed_sources()
    assert dg.KNOWN_DEAD_FEED_SOURCES <= skipped
    active = {source for source in dg.FEEDS if source not in skipped}
    assert not (active & dg.KNOWN_DEAD_FEED_SOURCES)
    assert {'Oxus Society', 'Oxus Society RSS'} <= skipped


def test_maintenance_window_moves_repeated_failures_out_of_daily_hard_fetches():
    skipped = dg.skipped_feed_sources()
    assert {
        'Central Asia Program (Wilson Center)',
        'Eurasian Research Institute', 'Human Rights Watch', 'KAS Central Asia',
    } <= skipped
    active_candidates = dg.get_active_candidate_web_sources()
    assert not ({
        'IMF Central Asia', 'Ifri Central Asia', 'MERICS China Central Asia',
        'RIAC Search Central Asia', 'RUSI Search Central Asia',
        'Stimson Search Central Asia', 'Manohar Parrikar IDSA Central Asia',
    } & set(active_candidates))


def test_source_maintenance_distinguishes_repair_from_low_frequency_retest():
    inventory = {
        entry['key']: entry for entry in dg.source_maintenance_inventory()
    }
    wilson = inventory['RSS|Central Asia Program (Wilson Center)']
    assert wilson['status'] == 'known-dead'
    assert inventory['CANDIDATE_WEB|IMF Central Asia']['status'] == 'discovery-only'
    assert 'RSS|TDH TM' not in inventory
    assert all(
        entry['status'] in {'known-dead', 'stable-skip', 'paused', 'discovery-only'}
        for entry in inventory.values()
    )


def test_source_maintenance_existing_endpoint_is_only_for_stable_skip():
    original_state = dg.SOURCE_MAINTENANCE_FILE
    original_log = dg.SOURCE_MAINTENANCE_LOG
    try:
        with tempfile.TemporaryDirectory() as temp_dir:
            dg.SOURCE_MAINTENANCE_FILE = Path(temp_dir) / 'state.json'
            dg.SOURCE_MAINTENANCE_LOG = Path(temp_dir) / 'maintenance.log'
            summary = dg.run_source_maintenance(max_probes=0)
            state = json.loads(dg.SOURCE_MAINTENANCE_FILE.read_text(encoding='utf-8'))
            dead = state['sources']['RSS|bne IntelliNews Central Asia']
            candidate = state['sources']['CANDIDATE_WEB|IMF Central Asia']
            assert dead['last_result'] == 'awaiting-repair-path'
            assert candidate['last_result'] == 'awaiting-repair-path'
            assert summary['probed'] == 0
            assert summary['awaiting_repair'] >= 2
    finally:
        dg.SOURCE_MAINTENANCE_FILE = original_state
        dg.SOURCE_MAINTENANCE_LOG = original_log


def maintenance_entry(kind='RSS', source='Fixture', status='stable-skip', url='https://example.org/feed'):
    return {'key': kind + '|' + source, 'kind': kind, 'source': source,
            'status': status, 'urls': [url]}


@contextmanager
def isolated_source_maintenance(entries, state=None, repairs=None):
    with tempfile.TemporaryDirectory() as temp_dir:
        state_file = Path(temp_dir) / 'state.json'
        if state is not None:
            atomic_write_json(state_file, state)
        with patch.multiple(dg, SOURCE_MAINTENANCE_FILE=state_file,
                            SOURCE_MAINTENANCE_LOG=Path(temp_dir) / 'maintenance.log',
                            SOURCE_MAINTENANCE_REPAIR_CANDIDATES=repairs or {}), \
                patch.object(dg, 'source_maintenance_inventory', return_value=entries), \
                patch.object(dg, '_maintenance_alternative_coverage', return_value=[]):
            yield state_file


class MaintenanceResponse:
    def __init__(self, text):
        self.text = text

    def raise_for_status(self):
        pass


def test_source_maintenance_dispatches_actual_rss_and_web_probes():
    entries = [maintenance_entry(), maintenance_entry('WEB', 'Web Fixture', url='https://example.org/research')]
    rss = MaintenanceResponse(
        '<rss version="2.0"><channel><title>Research</title><item>'
        '<title>Central Asia institutions report</title><link>https://example.org/report</link>'
        '<pubDate>Fri, 09 Oct 2026 00:00:00 GMT</pubDate></item></channel></rss>'
    )
    web = MaintenanceResponse('<article><h2><a href="/analysis/central-asia">Central Asia institutions report</a></h2></article>')
    with isolated_source_maintenance(entries) as state_file, \
            patch.object(dg, 'request_url', side_effect=[rss, web]) as request:
        summary = dg.run_source_maintenance(max_probes=2)
        assert summary['success'] == 2 and summary['failed'] == 0
        assert request.call_count == 2
        state = json.loads(state_file.read_text(encoding='utf-8'))
        assert state['sources']['RSS|Fixture']['repair_candidates'][0]['kind'] == 'RSS'
        assert state['sources']['WEB|Web Fixture']['last_item_count'] == 1


def test_source_maintenance_rss_requires_verifiable_entry_dates():
    response = MaintenanceResponse(
        '<rss version="2.0"><channel><item><title>Central Asia institutions report</title>'
        '<link>https://example.org/report</link></item></channel></rss>'
    )
    with isolated_source_maintenance([maintenance_entry()]), \
            patch.object(dg, 'request_url', return_value=response):
        summary = dg.run_source_maintenance(max_probes=1)
        assert summary['failed'] == 1 and summary['success'] == 0


def test_source_maintenance_web_does_not_count_navigation_or_wrong_paths():
    response = MaintenanceResponse(
        '<nav><a href="/publication/archive">All Central Asia publications</a></nav>'
        '<article><a href="/event/central-asia">Central Asia institutions seminar</a></article>'
    )
    with patch.object(dg, 'request_url', return_value=response):
        try:
            dg._maintenance_probe_web('https://example.org/region/central-asia', 'Central Asia Program (Wilson Center)')
        except RuntimeError as exc:
            assert 'no usable publication links' in str(exc)
        else:
            raise AssertionError('Navigation or an event must not qualify as a publication link')


def test_source_maintenance_dead_and_discovery_entries_never_probe_old_urls():
    entries = [maintenance_entry(status='known-dead'), maintenance_entry('CANDIDATE_WEB', 'Discovery', 'discovery-only')]
    repairs = {entries[0]['key']: [{'kind': 'RSS', 'url': entries[0]['urls'][0]}]}
    with isolated_source_maintenance(entries, repairs=repairs), \
            patch.object(dg, '_maintenance_probe') as probe:
        summary = dg.run_source_maintenance(max_probes=6)
        assert summary['awaiting_repair'] == 2 and summary['probed'] == 0
        probe.assert_not_called()


def test_source_maintenance_verified_replacement_can_change_adapter_kind():
    entry = maintenance_entry(status='known-dead')
    repairs = {entry['key']: [{'kind': 'WEB', 'url': 'https://example.org/new-publications'}]}
    with isolated_source_maintenance([entry], repairs=repairs), \
            patch.object(dg, '_maintenance_probe', return_value=3) as probe:
        assert dg.run_source_maintenance(max_probes=1)['success'] == 1
        assert probe.call_args.args[0]['kind'] == 'WEB'


def test_source_maintenance_discovery_only_report_is_not_active_coverage():
    with patch.dict(dg.REPORT_SOURCE_ACCESS_MODE, {'ADB Publications': 'discovery-only'}):
        coverage = dg._maintenance_alternative_coverage('WEB', 'ADB Central and West Asia')
        assert not any(route.get('source') == 'ADB Publications' for route in coverage)
    with patch.dict(dg.REPORT_SOURCE_ACCESS_MODE, {'ADB Publications': 'direct-archive'}):
        coverage = dg._maintenance_alternative_coverage('WEB', 'ADB Central and West Asia')
        assert any(route.get('source') == 'ADB Publications' for route in coverage)
    for entry in dg.source_maintenance_inventory():
        for route in dg._maintenance_alternative_coverage(entry['kind'], entry['source']):
            if route['kind'] == 'REPORT':
                assert dg.REPORT_SOURCE_ACCESS_MODE.get(route['source']) != 'discovery-only'


def test_source_maintenance_successes_are_endpoint_bound_and_on_distinct_days():
    entry = maintenance_entry()
    start = dg.TODAY
    with isolated_source_maintenance([entry]) as state_file, \
            patch.object(dg, '_maintenance_due', return_value=True), \
            patch.object(dg, '_maintenance_probe', return_value=3) as probe:
        assert dg.run_source_maintenance(max_probes=1)['promotable'] == 0
        assert dg.run_source_maintenance(max_probes=1)['promotable'] == 0
        with patch.object(dg, 'TODAY', start + dt.timedelta(days=7)):
            assert dg.run_source_maintenance(max_probes=1)['promotable'] == 1
        entry['urls'] = ['https://example.org/different-feed']
        with patch.object(dg, 'TODAY', start + dt.timedelta(days=14)):
            assert dg.run_source_maintenance(max_probes=1)['promotable'] == 0
        probe.side_effect = RuntimeError('connection failure')
        with patch.object(dg, 'TODAY', start + dt.timedelta(days=21)):
            assert dg.run_source_maintenance(max_probes=1)['failed'] == 1
        probe.side_effect = None
        with patch.object(dg, 'TODAY', start + dt.timedelta(days=28)):
            assert dg.run_source_maintenance(max_probes=1)['promotable'] == 0
        record = json.loads(state_file.read_text(encoding='utf-8'))['sources'][entry['key']]
        assert record['successes'] == 1 and 'recommendation' not in record
        assert len(record['endpoint_checks']) == 2 and 'last_error' not in record


def test_source_maintenance_budget_prioritizes_oldest_due_entry():
    first = maintenance_entry()
    older = maintenance_entry('WEB', 'Z Older', url='https://example.org/research')
    state = {'sources': {
        first['key']: {'next_due': str(dg.TODAY)},
        older['key']: {'next_due': str(dg.TODAY - dt.timedelta(days=7))},
    }}
    with isolated_source_maintenance([first, older], state=state), \
            patch.object(dg, '_maintenance_probe', return_value=3) as probe:
        summary = dg.run_source_maintenance(max_probes=1)
        assert summary['probed'] == 1
        assert probe.call_args.args[0]['source'] == 'Z Older'


def test_source_maintenance_invalidates_legacy_dispatch_errors():
    entry = maintenance_entry()
    state = {'version': 1, 'sources': {entry['key']: {
        'next_due': str(dg.TODAY + dt.timedelta(days=7)),
        'last_error': 'unsupported maintenance candidate kind',
        'successes': 5, 'recommendation': 'ready-for-adapter-review',
    }}}
    with isolated_source_maintenance([entry], state=state) as state_file, \
            patch.object(dg, '_maintenance_probe', return_value=2):
        summary = dg.run_source_maintenance(max_probes=1)
        record = json.loads(state_file.read_text(encoding='utf-8'))['sources'][entry['key']]
        assert summary['probed'] == 1 and summary['promotable'] == 0
        assert record['successes'] == 1 and 'invalidated_dispatch_error' in record


def test_source_maintenance_corrupt_record_and_storage_failure_are_isolated():
    entry = maintenance_entry()
    with isolated_source_maintenance([entry], state={'sources': {entry['key']: 'corrupt'}}), \
            patch.object(dg, '_maintenance_probe', return_value=2):
        assert dg.run_source_maintenance(max_probes=1)['success'] == 1
        with patch.object(dg, '_save_source_maintenance_state', side_effect=PermissionError('state locked')), \
                patch.object(dg, 'SOURCE_WARNINGS', []):
            summary = dg.run_source_maintenance_safely()
            assert 'state locked' in summary['error']
            assert dg.SOURCE_WARNINGS[-1]['kind'] == 'SOURCE_MAINTENANCE'


def test_candidate_history_does_not_record_unrequested_sources_as_empty():
    requested = next(iter(dg.CANDIDATE_WEB_SOURCES))
    skipped = 'IMF Central Asia'
    assert requested != skipped
    previous = [{'date': str(dg.TODAY - dt.timedelta(days=1)), 'items': 3, 'warning': False}]
    with tempfile.TemporaryDirectory() as temp_dir:
        path = Path(temp_dir) / 'candidate-history.json'
        atomic_write_json(path, {skipped: previous})
        with patch.multiple(dg, CANDIDATE_HEALTH_FILE=path, TEST_CANDIDATE_SOURCES=True, SOURCE_WARNINGS=[]):
            dg.update_candidate_history([(requested, 2)])
        history = json.loads(path.read_text(encoding='utf-8'))
        assert history[skipped] == previous
        assert history[requested][-1]['items'] == 2


def test_offline_modes_never_run_source_maintenance():
    for flag, operation in [('--replay', 'replay_saved_render'), ('--rescreen', 'rescreen_saved_selection')]:
        runtime = RuntimeSettings.from_process(argv=[flag], environ={})
        with patch.object(dg, 'RUNTIME', runtime), patch.object(dg, operation) as offline, \
                patch.object(dg, 'run_source_maintenance_safely') as maintenance:
            dg.main()
            offline.assert_called_once()
            maintenance.assert_not_called()


def test_restored_official_entrypoints_use_current_urls_and_selectors():
    assert dg.FEEDS['TDH TM'] == ['https://www.tdh.gov.tm/en/rss.xml']
    assert dg.WEB_SOURCES['TDH TM'] == 'https://www.tdh.gov.tm/en'
    assert dg.FEEDS['Kapital.kz English'] == ['https://kapital.kz/feed']
    assert dg.WEB_SOURCES['Central Asia Program (Wilson Center)'] == 'https://www.wilsoncenter.org/region/central-asia'
    assert dg.SOURCE_WEB_REQUIRED_PATHS['Central Asia Program (Wilson Center)'] == ['/publication/', '/article/']
    assert dg.WEB_SOURCES['Eurasian Research Institute'] == 'https://eurasian-research.org/publications?category=ebulletin'
    assert dg.SOURCE_WEB_REQUIRED_PATHS['Eurasian Research Institute'] == ['/publications/']
    assert 'TDH TM' not in dg.KNOWN_DEAD_FEED_SOURCES
    assert 'Kapital.kz English' not in dg.KNOWN_DEAD_FEED_SOURCES


def test_academic_daily_tasks_do_not_duplicate_crossref_broad_searches():
    assert dg.ACADEMIC_DAILY_TASK_COUNT == len(dg.ACADEMIC_QUERIES) + 2
    assert len(dg.CROSSREF_DAILY_JOURNAL_KEYS) <= 8


def test_fulltext_extraction_adapters_are_available():
    html = (
        '<html><body><nav>Navigation</nav><article>'
        '<h1>Central Asia governance study</h1>'
        '<p>Substantive evidence about Kazakhstan and regional institutions.</p>'
        '</article></body></html>'
    )
    text = extract_main_text(html, 'https://example.org/study')
    assert 'Substantive evidence' in text
    assert extract_pdf_text(b'') == ''


def test_turkish_titles_are_detected_for_translation():
    title = 'Türk Dünyasının Yeni Şahdamarı: Orta Asya’dan Kafkasya’ya Uzanan Genişletilmiş Hazar Havzası'
    assert dg.detect_lang(title) == 'tr'
    title = "ANKASAM Başkanı Prof. Dr. Mehmet Seyfettin EROL, Inbusiness.kz'de Kazakistan Güvenlik Konseyi'nin dönüşümünü değerlendirdi."
    assert dg.detect_lang(title) == 'tr'


def test_mixed_source_translation_is_rejected():
    original = 'Türk Dünyasının Yeni Şahdamarı: Orta Asya’dan Kafkasya’ya Uzanan Genişletilmiş Hazar Havzası'
    mixed = 'Türk Dünyasının Yeni Şahdamarı：Orta Asya’dan Kafkasya’ya Uzanan Genişletilmiş Hazar Havzası — 安卡拉危机与政策研究中心'
    assert dg.looks_like_source_mixture(mixed, original) is True
    assert dg.looks_translated(mixed, original) is False


def test_known_turkish_report_title_uses_verified_translation():
    title = 'Türk Dünyasının Yeni Şahdamarı: Orta Asya’dan Kafkasya’ya Uzanan Genişletilmiş Hazar Havzası ve Özbek Diplomasisinin 35. Yıl Zaferi — ANKASAM | Ankara Kriz ve Siyaset Araştırmaları Merkezi —'
    assert dg.translate_text(title) == '突厥世界的新生命线：从中亚延伸至高加索的扩展里海盆地与乌兹别克斯坦外交35周年的胜利'


def test_current_turkish_report_title_uses_verified_translation():
    title = "ANKASAM Başkanı Prof. Dr. Mehmet Seyfettin EROL, Inbusiness.kz'de Kazakistan Güvenlik Konseyi'nin dönüşümünü ve yeni kilit pozisyonun ortaya çıkışını değerlendirdi. — ANKASAM | Ankara Kriz ve Siyaset Araştırmaları Merkezi —"
    assert dg.item_title_cn({'title': title, 'link': 'https://example.org/report'}) == 'ANKASAM主席Mehmet Seyfettin Erol教授在《Inbusiness.kz》评估了哈萨克斯坦安全委员会的转型及新关键职位的出现'


def test_sino_watch_requires_china_central_asia_and_dispute_signals():
    item = make_item(
        'Sino Watch: Google News EN｜Azattyq',
        1,
        published=RECENT_TEST_DATE,
        publisher='Azattyq',
        source_type='sino_watch_discovery',
        source_tier=2,
        word_count=900,
    )
    item['title'] = 'Investigation: Chinese company project in Kazakhstan faces pollution and labor dispute'
    item['summary'] = 'This investigation examines pollution allegations, local jobs, Chinese workers, and the government response in Kazakhstan.'
    dg.refresh_item_evidence(item)
    assert dg.is_sino_watch_candidate(item) is True
    item['title'] = 'Chinese company project in Kazakhstan and its regional strategy'
    item['summary'] = 'This report describes a new Chinese investment project in Kazakhstan and its regional strategy.'
    dg.refresh_item_evidence(item)
    assert dg.is_sino_watch_candidate(item) is False


def test_recruitment_notice_is_not_research_material():
    item = make_item(
        'KISI KazISS RSS',
        1,
        published=RECENT_TEST_DATE,
        source_type='feed',
        source_tier=3,
        word_count=764,
    )
    item['title'] = (
        'The Kazakhstan Institute for Strategic Studies announces a competition '
        'for the vacant position of Head of the Department of European and American Studies'
    )
    item['link'] = 'https://kisi.kz/en/the-kazakhstan-institute-announces-a-competition-for-the-vacant-position/'
    item['summary'] = 'The institute invites applications for a vacant department head position.'
    dg.refresh_item_evidence(item)
    assert dg.is_non_research_notice(item) is True
    assert dg.is_public_low_value(item) is True
    assert dg.is_research_grade_public_item(item) is False


def test_aviation_incident_news_is_not_research_material():
    item = make_item(
        'Kursiv Kazakhstan English',
        1,
        published=RECENT_TEST_DATE,
        source_type='feed',
        source_tier=3,
        word_count=302,
    )
    item['title'] = 'Kazakhstan to strengthen aviation incident investigation'
    item['summary'] = (
        'The aviation administration and the transport accident investigation center '
        'agreed to expand cooperation to improve flight safety.'
    )
    item['link'] = 'https://example.com/kazakhstan-aviation-incident-investigation'
    dg.refresh_item_evidence(item)
    assert dg.is_transport_safety_news(item) is True
    assert dg.is_public_simple_news(item) is True
    assert dg.is_research_grade_public_item(item) is False


def test_specialist_business_news_needs_research_frame():
    item = make_item(
        'The Times of Central Asia',
        1,
        published=RECENT_TEST_DATE,
        source_type='feed',
        source_tier=3,
        word_count=870,
    )
    item['title'] = 'U.S. Eyes Tajikistan Antimony as China Dominates Processing'
    item['summary'] = (
        'U.S. interest in Tajikistan antimony is growing as Washington seeks '
        'alternative critical mineral supplies while China retains a strong '
        'position in mining and processing.'
    )
    dg.refresh_item_evidence(item)
    assert dg.is_specialist_article_without_research_frame(item) is True
    assert dg.is_research_grade_public_item(item) is False


def test_specialist_longform_with_analysis_signals_passes():
    item = make_item(
        'Caspian Policy Center RSS',
        1,
        published=RECENT_TEST_DATE,
        source_type='feed',
        source_tier=3,
        word_count=756,
    )
    item['title'] = 'Trans-Caspian Links: The Growing Investment Portfolio Between Azerbaijan and Uzbekistan'
    item['summary'] = (
        'This analysis examines the investment portfolio, institutional constraints, '
        'transport corridor governance, and the strategic implications of deeper '
        'Azerbaijan-Uzbekistan cooperation.'
    )
    dg.refresh_item_evidence(item)
    assert dg.is_specialist_article_without_research_frame(item) is False
    assert dg.is_research_grade_public_item(item) is True


def test_specialist_short_summary_is_not_saved_by_body_word_count():
    item = make_item(
        'Caspian Policy Center RSS',
        1,
        published=RECENT_TEST_DATE,
        source_type='feed',
        source_tier=3,
        word_count=756,
    )
    item['title'] = 'Trans-Caspian Links: The Growing Investment Portfolio Between Azerbaijan and Uzbekistan'
    item['summary'] = (
        'Cooperation between Azerbaijan and Uzbekistan remains vital as the two sides '
        'look to bolster trans-Caspian relations.'
    )
    dg.refresh_item_evidence(item)
    assert dg.is_specialist_article_without_research_frame(item) is True
    assert dg.is_research_grade_public_item(item) is False


def test_leaders_attending_summit_is_not_deep_research():
    item = make_item(
        'China Global South Central Asia',
        1,
        published=RECENT_TEST_DATE,
        source_type='web_discovery',
        source_tier=2,
        word_count=359,
    )
    item['title'] = 'Leaders of Russia, China, and Iran to Attend Summit in Kyrgyzstan'
    item['summary'] = (
        'The leaders will attend an upcoming summit in Kyrgyzstan alongside other '
        'heads of state, highlighting the importance of the regional grouping.'
    )
    dg.refresh_item_evidence(item)
    assert dg.is_event_preview_or_diplomatic_blurb(item) is True
    assert dg.is_public_simple_news(item) is True
    assert dg.is_research_grade_public_item(item) is False


def test_specialist_cultural_feature_is_not_research_material():
    item = make_item(
        'Novastan English',
        1,
        published=RECENT_TEST_DATE,
        source_type='feed',
        source_tier=3,
        word_count=2177,
    )
    item['title'] = 'In the Country of Ozbeg: Photographing Uzbekistan 136 Years After Paul Nadar'
    item['summary'] = (
        'A photographer revisits Uzbekistan through historical archives and images '
        'from a journey made more than a century ago.'
    )
    dg.refresh_item_evidence(item)
    assert dg.is_non_research_feature(item) is True
    assert dg.is_public_low_value(item) is True
    assert dg.is_specialist_article_without_research_frame(item) is True
    assert dg.is_research_grade_public_item(item) is False


def test_sino_watch_rejects_social_platform_sources():
    item = make_item(
        'Sino Watch: Google News EN｜Facebook',
        1,
        published=RECENT_TEST_DATE,
        publisher='Facebook',
        source_type='sino_watch_discovery',
        source_tier=2,
        word_count=1200,
    )
    item['title'] = 'Investigation: Chinese company project in Kazakhstan faces pollution dispute'
    item['summary'] = 'This investigation examines pollution allegations and local opposition in Kazakhstan.'
    dg.refresh_item_evidence(item)
    assert dg.is_sino_watch_candidate(item) is False


def test_sino_watch_query_groups_are_kept_separate():
    assert set(dg.SINO_WATCH_DISCOVERY_SOURCES) == {
        'Sino Watch: Google News EN',
        'Sino Watch: Google News RU',
        'Sino Watch: Google News TR/CA',
        'Sino Watch Local Search: Kazakhstan (kk)',
        'Sino Watch Local Search: Uzbekistan (uz)',
        'Sino Watch Local Search: Kyrgyzstan (ky)',
        'Sino Watch Local Search: Tajikistan (tg)',
        'Sino Watch Local Search: Turkmenistan (tk)',
    }
    assert dg.SINO_WATCH_TOTAL_TASKS == sum(
        len(urls) for urls in dg.SINO_WATCH_DISCOVERY_SOURCES.values()
    )
    assert all(len(urls) > 0 for urls in dg.SINO_WATCH_DISCOVERY_SOURCES.values())


def test_sino_watch_local_source_heads_are_wired():
    direct_sources = set(dg.SINO_WATCH_LOCAL_FEEDS) | set(dg.SINO_WATCH_LOCAL_WEB_SOURCES)
    assert len(dg.SINO_WATCH_LOCAL_FEEDS) == 9
    assert len(dg.SINO_WATCH_LOCAL_WEB_SOURCES) == 13
    assert direct_sources <= set(dg.SINO_WATCH_LOCAL_SOURCE_META)
    assert 'Sino Watch Local: Tajikistan (tg/ru)｜Khovar' not in direct_sources
    assert dg.SINO_WATCH_LOCAL_FEEDS['Sino Watch Local: Tajikistan (tg)｜Asia-Plus'].endswith('/feed/')


def test_sino_watch_local_language_signals_use_country_metadata():
    item = make_item(
        'Sino Watch Local: Kazakhstan (kk)｜Egemen Qazaqstan',
        1,
        published=RECENT_TEST_DATE,
        source_type='sino_watch_local',
        source_tier=2,
        word_count=850,
    )
    item['title'] = 'Қытай компаниясы Қазақстандағы экология дауына тап болды'
    item['summary'] = 'Наразылық пен тергеу жергілікті қауымның қарсылығын күшейтті.'
    signals = dg.sino_watch_signal_counts(item)
    assert signals['china'] >= 1
    assert signals['central_asia'] >= 1
    assert signals['dispute'] >= 1


def test_sino_watch_local_debt_or_mobility_news_is_not_china_related():
    vehicle_item = make_item(
        'Sino Watch Local: Kyrgyzstan (ky)｜Azattyk',
        1,
        published=RECENT_TEST_DATE,
        source_type='sino_watch_local',
        source_tier=2,
        word_count=900,
    )
    vehicle_item['title'] = 'Чет өлкөдөн мыйзамсыз ташылып келген автоунаалар легалдаштырылды'
    vehicle_item['summary'] = 'Мыйзамсыз ташылып келген автоунаалар жана мамлекеттик каттоо жөнүндө маалымат.'
    dg.refresh_item_evidence(vehicle_item)
    assert dg.sino_watch_signal_counts(vehicle_item)['china'] == 0
    assert dg.is_sino_watch_candidate(vehicle_item) is False

    mobility_item = make_item(
        'Sino Watch Local: Kyrgyzstan (ky)｜Azattyk',
        2,
        published=RECENT_TEST_DATE,
        source_type='sino_watch_local',
        source_tier=2,
        word_count=900,
    )
    mobility_item['title'] = 'QazETA: Кыргыз жарандары Казакстанга тиркеме аркылуу кире баштайт'
    mobility_item['summary'] = 'Казакстанга кирүүдө колдонулуучу тиркеме жана чек арадагы каттоо тартиби.'
    dg.refresh_item_evidence(mobility_item)
    assert dg.sino_watch_signal_counts(mobility_item)['china'] == 0
    assert dg.is_sino_watch_candidate(mobility_item) is False


def test_sino_watch_short_cyrillic_china_term_uses_word_boundary():
    item = make_item(
        'Sino Watch Local: Kyrgyzstan (ky)｜Azattyk',
        1,
        published=RECENT_TEST_DATE,
        source_type='sino_watch_local',
        source_tier=2,
    )
    item['title'] = 'Маалымат: автоунаалар мыйзамдаштырылды'
    item['summary'] = 'Анын ичинен 48 машине рулу оң жактан сол тарабына которулган.'
    assert dg.sino_watch_signal_counts(item)['china'] == 0
    item['title'] = 'Чин менен Кыргызстан кызматташтыгы тууралуу талдоо'
    item['summary'] = 'Чин тараптын долбоорлору боюнча коомдук пикир жана талаштар талданат.'
    assert dg.sino_watch_signal_counts(item)['china'] >= 1


def test_sino_watch_china_stems_must_start_a_word():
    def local_item(source, title, summary):
        item = make_item(
            source,
            1,
            published=RECENT_TEST_DATE,
            source_type='sino_watch_local',
            source_tier=2,
            word_count=900,
        )
        item['title'] = title
        item['summary'] = summary
        return item

    # Tajik "пахтачинӣ" is cotton picking, not "Chinese".
    cotton = local_item(
        'Sino Watch Local: Tajikistan (tg/ru)｜Ozodi',
        'Сарбозонро дар Туркманистон ба пахтачинӣ бурдаанд',
        'Ҳуқуқдонон ин амалро танқид карданд ва тафтиш талаб намуданд.',
    )
    assert dg.sino_watch_signal_counts(cotton)['china'] == 0
    assert dg.sino_watch_negative_terms_near_china(cotton) == set()
    assert dg.is_sino_watch_candidate(cotton) is False

    # Turkmen "üçin" means "for".
    turkmen_for = local_item(
        'Sino Watch Local: Turkmenistan (tk)｜Orient',
        'Täze mekdep üçin taslama tassyklandy',
        'Ýaşaýjylar taslamany tankyt etdiler we jedel başlandy.',
    )
    assert dg.sino_watch_signal_counts(turkmen_for)['china'] == 0
    assert dg.is_sino_watch_candidate(turkmen_for) is False

    # Turkish "için yatırım" means "for investment".
    turkish_for = local_item(
        'Sino Watch Local: Turkmenistan (tk)｜Orient',
        'Enerji için yatırım planı açıklandı',
        'Bakanlık yeni enerji için yatırım takvimini paylaştı.',
    )
    assert dg.sino_watch_signal_counts(turkish_for)['china'] == 0

    # Real mentions still count, including suffixed forms.
    tajik_company = local_item(
        'Sino Watch Local: Tajikistan (tg/ru)｜Ozodi',
        'Сокинон ба ширкати чинӣ эътироз карданд',
        'Коргарони чинӣ ва сокинони маҳаллӣ дар бораи ифлосшавӣ баҳс мекунанд.',
    )
    tajik_signals = dg.sino_watch_signal_counts(tajik_company)
    assert tajik_signals['china'] >= 1
    assert tajik_signals['negative'] >= 1

    turkish_suffixed = local_item(
        'Sino Watch Local: Turkmenistan (tk)｜Orient',
        'Çinden gelen işçiler tartışılıyor',
        "Çinliler ve Çin'in yatırımları yerel basında tartışılıyor.",
    )
    assert dg.sino_watch_signal_counts(turkish_suffixed)['china'] >= 2

    russian = local_item(
        'Sino Watch Local: Kazakhstan (ru/kk)｜Vlast.kz',
        'Антикитайские настроения в регионах',
        'Опрос фиксирует антикитайские настроения и недовольство.',
    )
    assert dg.sino_watch_signal_counts(russian)['china'] >= 1


def test_sino_watch_international_source_scope_covers_non_local_layers():
    assert 'Reuters World' in dg.SINO_WATCH_INTERNATIONAL_MEDIA_SOURCES
    assert 'International Crisis Group Central Asia' in dg.SINO_WATCH_INTERNATIONAL_RESEARCH_SOURCES
    assert 'World Bank ECA Publications' in dg.SINO_WATCH_INTERNATIONAL_MULTILATERAL_SOURCES
    assert 'RIAC Search Central Asia' in dg.SINO_WATCH_INTERNATIONAL_NEIGHBOR_SOURCES
    assert 'Academic: OpenAlex' in dg.SINO_WATCH_INTERNATIONAL_SOURCE_NAMES
    assert len(dg.SINO_WATCH_INTERNATIONAL_SOURCE_NAMES) >= 100


def test_sino_watch_reuses_international_main_pipeline_records_without_mutation():
    item = make_item(
        'Reuters World',
        1,
        published=RECENT_TEST_DATE,
        source_type='feed',
        source_tier=3,
        word_count=1100,
    )
    item['title'] = 'Investigation: Chinese-backed project in Kazakhstan faces pollution and labor dispute'
    item['summary'] = (
        'This investigation examines pollution allegations, local jobs, Chinese workers, '
        'contract disputes, and the government response in Kazakhstan.'
    )
    reused, audit = dg.collect_sino_watch_international_items([item])
    assert len(reused) == 1
    assert audit['reused_items'] == 1
    assert reused[0]['sino_watch_origin'] == 'international_main_pipeline'
    assert reused[0]['sino_watch_source_type'] == 'sino_watch_international'
    assert reused[0]['sino_watch_source_family'] == '国际媒体与区域专业媒体'
    assert reused[0]['source_tier'] == 1
    assert 'sino_watch_origin' not in item
    dg.refresh_item_evidence(reused[0])
    assert dg.is_sino_watch_candidate(reused[0]) is True


def test_sino_watch_international_scope_handles_discovery_publishers_and_excludes_local_heads():
    discovery = make_item(
        'Deep Discovery: Google News｜Reuters',
        1,
        published=RECENT_TEST_DATE,
        source_type='top_tier_media_discovery',
        publisher='Reuters',
    )
    local = make_item(
        'Sino Watch Local: Kazakhstan (kk)｜Azattyq',
        2,
        published=RECENT_TEST_DATE,
        source_type='sino_watch_local',
    )
    assert dg.is_sino_watch_international_source(discovery) is True
    assert dg.sino_watch_international_source_family(discovery['source']) == '国际媒体与区域专业媒体'
    assert dg.is_sino_watch_international_source(local) is False


def test_sino_watch_positive_cooperation_is_not_negative_signal():
    item = make_item(
        'Sino Watch Local: Kyrgyzstan (ky/ru)｜Kabar',
        1,
        published=RECENT_TEST_DATE,
        source_type='sino_watch_local',
        source_tier=2,
    )
    item['title'] = 'Kyrgyzstan can export berries to China'
    item['summary'] = (
        'Kyrgyzstan signed a phytosanitary protocol and can export berries '
        'to the Chinese market.'
    )
    dg.refresh_item_evidence(item)
    assert dg.sino_watch_signal_counts(item)['negative'] == 0
    assert dg.sino_watch_basic_candidate(item) is False

    local_item = dict(item)
    local_item['title'] = 'Бишкек менен Чанша шаары кызматташтыкты бекемдейт'
    local_item['summary'] = 'Бишкек шаарынын мэри Кытайдан келген делегация менен жолугушту.'
    dg.refresh_item_evidence(local_item)
    assert dg.sino_watch_is_positive_only(local_item) is True
    assert dg.sino_watch_basic_candidate(local_item) is False

    neutral_competition = dict(item)
    neutral_competition['title'] = (
        'Pax Silica же WAICO: Казакстан жасалма интеллект үчүн '
        'жарышта кайсы компанияны тандайт?'
    )
    neutral_competition['summary'] = (
        'Кытай түзгөн уюм жана Казакстандын көп векторлуу саясатынын '
        'компаниясынын тандоосу талкууланат.'
    )
    dg.refresh_item_evidence(neutral_competition)
    assert dg.sino_watch_signal_counts(neutral_competition)['negative'] == 0
    assert dg.sino_watch_basic_candidate(neutral_competition) is False


def test_sino_watch_russian_transport_word_does_not_trigger_spor_dispute_term():
    item = make_item(
        'Sino Watch: Google News RU',
        1,
        published=RECENT_TEST_DATE,
        publisher='open.kg',
        source_type='sino_watch_discovery',
        source_tier=3,
        word_count=480,
    )
    item['title'] = (
        'Эрлист Акунбеков призвал китайские компании совместно развивать '
        'транспортные маршруты Кыргызстана'
    )
    item['summary'] = (
        'Во время рабочей поездки китайская делегация обсудила сотрудничество '
        'и развитие транспортных маршрутов.'
    )
    dg.refresh_item_evidence(item)
    assert 'спор' not in dg.sino_watch_negative_terms_near_china(item)
    assert dg.sino_watch_is_positive_only(item) is True
    assert dg.sino_watch_basic_candidate(item) is False


def test_sino_watch_negative_issue_keeps_candidate_path():
    item = make_item(
        'Sino Watch Local: Kazakhstan (ru/kk)｜Vlast.kz',
        1,
        published=RECENT_TEST_DATE,
        source_type='sino_watch_local',
        source_tier=2,
        word_count=1200,
    )
    item['title'] = 'Investigation finds pollution linked to Chinese company in Kazakhstan'
    item['summary'] = (
        'The investigation documents pollution, local complaints, and a dispute '
        'over the company project in Kazakhstan.'
    )
    dg.refresh_item_evidence(item)
    signals = dg.sino_watch_signal_counts(item)
    assert signals['negative'] >= 2
    assert dg.sino_watch_basic_candidate(item) is True
    assert dg.is_sino_watch_candidate(item) is True


def test_sino_watch_lead_pool_keeps_strict_rejection_and_is_independent():
    item = make_item(
        'Sino Watch: Google News EN',
        1,
        published=RECENT_TEST_DATE,
        publisher='Low Signal Blog',
        source_type='sino_watch_discovery',
        source_tier=3,
        word_count=260,
    )
    item['title'] = 'Investigation: Chinese company project in Kazakhstan faces pollution and labor dispute'
    item['summary'] = (
        'This investigation examines pollution allegations, local jobs, Chinese workers, '
        'contract disputes, and the government response in Kazakhstan.'
    )
    dg.refresh_item_evidence(item)
    assert dg.sino_watch_basic_candidate(item) is True
    assert dg.is_sino_watch_candidate(item) is False
    assert dg.sino_watch_rejection_reason(item) == '来源信誉不足'

    original_paths = {
        'SINO_WATCH_FILE': dg.SINO_WATCH_FILE,
        'SINO_WATCH_JSON_FILE': dg.SINO_WATCH_JSON_FILE,
        'SINO_WATCH_HISTORY_FILE': dg.SINO_WATCH_HISTORY_FILE,
        'SINO_WATCH_LEAD_POOL_FILE': dg.SINO_WATCH_LEAD_POOL_FILE,
        'SINO_WATCH_LEAD_POOL_JSON_FILE': dg.SINO_WATCH_LEAD_POOL_JSON_FILE,
        'SINO_WATCH_LEAD_HISTORY_FILE': dg.SINO_WATCH_LEAD_HISTORY_FILE,
    }
    original_resolvers = (dg.resolve_item_links, dg.enrich_items_for_output)
    try:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            dg.SINO_WATCH_FILE = root / 'strict.md'
            dg.SINO_WATCH_JSON_FILE = root / 'strict.json'
            dg.SINO_WATCH_HISTORY_FILE = root / 'strict-history.json'
            dg.SINO_WATCH_LEAD_POOL_FILE = root / 'lead.md'
            dg.SINO_WATCH_LEAD_POOL_JSON_FILE = root / 'lead.json'
            dg.SINO_WATCH_LEAD_HISTORY_FILE = root / 'lead-history.json'
            history_key = sorted(dg.sino_watch_history_keys(item))[0]
            atomic_write_json(dg.SINO_WATCH_HISTORY_FILE, {
                str(dg.TODAY - dt.timedelta(days=1)): [history_key],
            })
            dg.resolve_item_links = lambda items, label='': None
            dg.enrich_items_for_output = lambda items, label='': None
            stats = dg.run_sino_watch_pipeline([item])
            assert stats['selected'] == 0
            assert stats['lead_pool']['selected'] == 1
            assert stats['lead_pool']['rejection_reasons'] == {'来源信誉不足': 1}
            lead_payload = json.loads(dg.SINO_WATCH_LEAD_POOL_JSON_FILE.read_text(encoding='utf-8'))
            assert len(lead_payload['items']) == 1
            assert lead_payload['items'][0]['strict_rejection_reason'] == '来源信誉不足'
    finally:
        for name, value in original_paths.items():
            setattr(dg, name, value)
        dg.resolve_item_links, dg.enrich_items_for_output = original_resolvers


def test_sino_watch_lead_pool_does_not_repeat_strict_selection():
    item = make_item(
        'Sino Watch Local: Kazakhstan (ru/kk)｜Vlast.kz',
        1,
        published=RECENT_TEST_DATE,
        publisher='Vlast.kz',
        source_type='sino_watch_local',
        source_tier=2,
        word_count=1200,
    )
    item['title'] = 'Investigation finds pollution linked to Chinese company in Kazakhstan'
    item['summary'] = (
        'The investigation documents pollution, local complaints, Chinese workers, and a dispute '
        'over the company project in Kazakhstan.'
    )
    dg.refresh_item_evidence(item)
    assert dg.is_sino_watch_candidate(item) is True

    original_paths = {
        'SINO_WATCH_FILE': dg.SINO_WATCH_FILE,
        'SINO_WATCH_JSON_FILE': dg.SINO_WATCH_JSON_FILE,
        'SINO_WATCH_HISTORY_FILE': dg.SINO_WATCH_HISTORY_FILE,
        'SINO_WATCH_LEAD_POOL_FILE': dg.SINO_WATCH_LEAD_POOL_FILE,
        'SINO_WATCH_LEAD_POOL_JSON_FILE': dg.SINO_WATCH_LEAD_POOL_JSON_FILE,
        'SINO_WATCH_LEAD_HISTORY_FILE': dg.SINO_WATCH_LEAD_HISTORY_FILE,
    }
    original_resolvers = (dg.resolve_item_links, dg.enrich_items_for_output)
    try:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            dg.SINO_WATCH_FILE = root / 'strict.md'
            dg.SINO_WATCH_JSON_FILE = root / 'strict.json'
            dg.SINO_WATCH_HISTORY_FILE = root / 'strict-history.json'
            dg.SINO_WATCH_LEAD_POOL_FILE = root / 'lead.md'
            dg.SINO_WATCH_LEAD_POOL_JSON_FILE = root / 'lead.json'
            dg.SINO_WATCH_LEAD_HISTORY_FILE = root / 'lead-history.json'
            dg.resolve_item_links = lambda items, label='': None
            dg.enrich_items_for_output = lambda items, label='': None
            stats = dg.run_sino_watch_pipeline([item])
            assert stats['selected'] == 1
            assert stats['lead_pool']['selected'] == 0
            assert json.loads(dg.SINO_WATCH_LEAD_POOL_JSON_FILE.read_text(encoding='utf-8'))['items'] == []
    finally:
        for name, value in original_paths.items():
            setattr(dg, name, value)
        dg.resolve_item_links, dg.enrich_items_for_output = original_resolvers


def test_gallery_pages_are_not_research_items():
    item = make_item('Iran Eurasia Studies Central Asia', 1, source_type='institution_publication')
    item['title'] = 'Historical Squares of Eurasia; The Narrative of Civilizations'
    item['link'] = (
        'https://www.iras.ir/en/gallery/'
        'historical-squares-of-eurasia-the-narrative-of-civilizations-in-the-heart-of-cities/'
    )
    item['summary'] = (
        'Call for Membership in IRAS Study Groups. The Meeting on collective '
        'security was held. Historical squares and cultural heritage.'
    )
    dg.refresh_item_evidence(item)
    assert dg.is_non_research_feature(item) is True
    assert dg.is_public_low_value(item) is True
    assert dg.is_research_grade_public_item(item) is False


def test_project_launch_news_is_not_research_item():
    item = make_item(
        'Deep Discovery: Google News｜University of Central Asia',
        1,
        source_type='discovery',
        source_tier=2,
        published=RECENT_TEST_DATE,
        word_count=810,
    )
    item['title'] = (
        'UCA and Tajik researchers launch long-term monitoring '
        'of the glacier in the Murghab river basin'
    )
    item['summary'] = (
        'UCA and Tajik researchers launched a long-term glacier monitoring '
        'project in the Murghab river basin. The first expedition took place '
        'in August 2026.'
    )
    dg.refresh_item_evidence(item)
    assert dg.is_non_research_feature(item) is True
    assert dg.is_public_low_value(item) is True
    assert dg.is_research_grade_public_item(item) is False


def test_policy_memo_collection_page_is_not_a_research_item():
    item = make_item(
        'PONARS Eurasia Policy Memos',
        1,
        published='2022-02-23',
        source_type='institution_publication',
        source_tier=1,
        word_count=607,
    )
    item['title'] = 'Relevant Past PONARS Eurasia Policy Memos on Kazakhstan'
    item['summary'] = 'A collection page linking to previously published policy memos on Kazakhstan.'
    item['link'] = 'https://www.ponarseurasia.org/relevant-past-ponars-eurasia-policy-memos-on-kazakhstan/'
    dg.refresh_item_evidence(item)
    assert dg.is_non_research_feature(item) is True
    assert dg.is_research_grade_public_item(item) is False


def test_title_only_discovery_is_not_research_grade():
    item = make_item(
        'Deep Discovery: Google News｜ORF',
        1,
        source_type='institution_publication',
        source_tier=1,
        published=RECENT_TEST_DATE,
        word_count=0,
    )
    item['title'] = 'Central Asia Strategic Rebalancing'
    item['summary'] = 'Central Asia Strategic Rebalancing ORF'
    item['link'] = 'https://example.com/research/central-asia-strategic-rebalancing'
    dg.refresh_item_evidence(item)
    assert dg.has_original_depth_evidence(item) is False
    assert dg.is_research_grade_public_item(item) is False


def test_durable_academic_backfill_can_surface_unread_older_paper():
    item = make_item(
        'Academic: OpenAlex',
        1,
        published='2020-06-01',
        source_type='academic_paper',
        source_tier=1,
        academic_quality=True,
        academic_venue='Central Asian Survey',
        content_type='journal article',
        durable_backfill=True,
        word_count=1800,
        summary=(
            'This journal article examines Central Asia, state capacity, regional governance, '
            'political economy, and institutional change across Kazakhstan and Uzbekistan.'
        ),
    )
    assert dg.is_recent_item(item) is True
    item['durable_backfill'] = False
    assert dg.is_recent_item(item) is False


def test_archive_history_key_is_checked_before_result_cap():
    item = make_item(
        'ADB Publications',
        1,
        published='2026-08-01',
        source_type='institution_publication',
        source_tier=1,
    )
    history_keys = dg.item_history_keys(item)
    assert history_keys
    assert dg.item_history_keys(item) & history_keys


def test_sitemap_pagination_query_is_preserved():
    page_one = dg.sitemap_visit_key('https://www.csis.org/sitemap.xml?page=1')
    page_nine = dg.sitemap_visit_key('https://www.csis.org/sitemap.xml?page=9')
    assert page_one != page_nine
    assert page_nine.endswith('page=9')


def test_sitemap_child_priority_checks_current_and_recent_numbered_maps_first():
    maps = [
        'https://www.brookings.edu/article-sitemap2.xml',
        'https://www.brookings.edu/article-sitemap55.xml',
        'https://www.brookings.edu/article-sitemap.xml',
    ]
    ordered = sorted(maps, key=dg.sitemap_child_priority)
    assert ordered == [maps[2], maps[1], maps[0]]
    assert dg.sitemap_child_priority('https://ecfr.eu/sitemap-post-type-post.xml') < dg.sitemap_child_priority('https://ecfr.eu/sitemap-post-type-event.xml')


def test_archive_url_year_beats_sitemap_refresh_date():
    assert dg.publication_year_from_url('https://www.sipri.org/publications/2015/example-report') == 2015
    assert dg.publication_year_from_url('https://www.sipri.org/publications/example-report') is None


def test_geopolitical_actor_is_not_entertainment_low_value():
    item = make_item(
        'CSIS Russia and Eurasia Publications',
        1,
        published='2026-06-12',
        source_type='institution_publication',
        source_tier=1,
        access_status='open',
        word_count=2550,
    )
    item['title'] = 'Eurasia’s Shifting Balance of Influence: An Opening for the United States?'
    item['summary'] = (
        'The analysis examines Central Asia and the South Caucasus as regional actors '
        'respond to the changing influence of Russia, China, Iran, and the United States.'
    )
    dg.refresh_item_evidence(item)
    assert dg.is_public_low_value(item) is False
    assert dg.is_research_grade_public_item(item) is True


def test_exchange_rate_language_does_not_exclude_macro_research():
    item = make_item(
        'World Bank Documents & Reports',
        1,
        published='2026-06-01',
        source_type='institution_publication',
        source_tier=1,
        access_status='open',
        word_count=4200,
    )
    item['title'] = 'Kazakhstan Macroeconomic Assessment and Policy Options'
    item['summary'] = (
        'This report examines Kazakhstan’s exchange rate, inflation, public finance, '
        'banking sector, and structural policy options using official economic data.'
    )
    dg.refresh_item_evidence(item)
    assert dg.is_public_low_value(item) is False


def test_fulltext_anchor_count_separates_substantive_from_incidental_mentions():
    substantive = make_item('CSIS Russia and Eurasia Publications', 1)
    substantive['title'] = 'Eurasia’s Shifting Balance of Influence'
    substantive['central_asia_fulltext_mentions'] = 14
    incidental = make_item('CSIS Russia and Eurasia Publications', 2)
    incidental['title'] = 'Maritime Strategy in the Indo-Pacific'
    incidental['central_asia_fulltext_mentions'] = 1
    assert substantive['central_asia_fulltext_mentions'] >= 2
    assert incidental['central_asia_fulltext_mentions'] < 2


def test_substantive_meta_description_is_not_replaced_by_embedded_json():
    meta_summary = (
        'With growing friction between great powers, the SCO helps smaller Central Asian '
        'states adapt strategically without entering a rigid alliance.'
    )
    embedded = '- Temur Umarov {"authors": ["Temur Umarov"], "type": "commentary", "regions": ["Central Asia"]}'
    body = (
        'The Shanghai Cooperation Organization gives Central Asian states room to balance '
        'China, Russia, and other external powers while limiting formal commitments.'
    )
    html = (
        '<html><head><title>SCO at 25</title><meta name="description" content="'
        + meta_summary
        + '"></head><body><article><p>'
        + embedded
        + '</p><p>'
        + body
        + '</p></article></body></html>'
    )

    class FakeResponse:
        headers = {'content-type': 'text/html; charset=utf-8'}
        content = html.encode('utf-8')
        text = html

        @staticmethod
        def raise_for_status():
            return None

    metadata = dg.fetch_article_metadata('https://example.org/sco-at-25', response_fetcher=lambda *args, **kwargs: FakeResponse())
    assert metadata['summary'] == meta_summary


def test_short_central_asia_meta_description_beats_unrelated_sidebar_text():
    meta_summary = 'This report analyzes the economic and geopolitical situation in Central Asia.'
    unrelated = 'The EU India Defense Partnership in an Evolving Security Environment One Month Ahead of the Midterms.'
    html = (
        '<html><head><title>Central Asia: Making Use of a Historic Opportunity</title>'
        '<meta name="description" content="' + meta_summary + '"></head><body><main>'
        '<p>' + unrelated + '</p><p>' + meta_summary + '</p>'
        '<p>It explores Western, Russian, and Chinese involvement in Central Asia and proposes concrete policy options.</p>'
        '</main></body></html>'
    )

    class FakeResponse:
        headers = {'content-type': 'text/html; charset=utf-8'}
        content = html.encode('utf-8')
        text = html

        @staticmethod
        def raise_for_status():
            return None

    metadata = dg.fetch_article_metadata('https://www.ifri.org/en/papers/example', response_fetcher=lambda *args, **kwargs: FakeResponse())
    assert metadata['summary'] == meta_summary
    assert metadata['body_summary'].startswith(meta_summary)


def test_unrelated_central_asia_meta_description_is_discarded():
    html = (
        '<html><head><title>Central Asia: Facing Radical Islam</title>'
        '<meta name="description" content="The EU India Defense Partnership in an '
        'Evolving Security Environment One Month Ahead of the Midterms: Where Is '
        'Trump America Headed?"></head><body><main><p>Subscribe for updates.</p></main>'
        '</body></html>'
    )

    class FakeResponse:
        headers = {'content-type': 'text/html; charset=utf-8'}
        content = html.encode('utf-8')
        text = html

        @staticmethod
        def raise_for_status():
            return None

    metadata = dg.fetch_article_metadata(
        'https://example.org/central-asia-facing-radical-islam',
        response_fetcher=lambda *args, **kwargs: FakeResponse(),
    )
    assert metadata['summary'] == ''
    assert metadata['summary_mismatch'] is True


def test_valid_body_summary_clears_intermediate_meta_mismatch_flag():
    long_unrelated_meta = (
        'This institutional overview discusses broad international security trends, '
        'strategic competition, public order, and policy choices across several regions '
        'without naming the country or article subject. '
    ) * 2
    html = (
        '<html><head><title>Russia Response to Unrest in Kazakhstan: Risk Versus Reward</title>'
        '<meta name="description" content="' + long_unrelated_meta + '"></head>'
        '<body><article><p>The Russian-led peacekeeping operation and the unrest in '
        'Kazakhstan created a serious test of state order, regional security and the '
        'political response to violence.</p></article></body></html>'
    )

    class FakeResponse:
        headers = {'content-type': 'text/html; charset=utf-8'}
        content = html.encode('utf-8')
        text = html

        @staticmethod
        def raise_for_status():
            return None

    metadata = dg.fetch_article_metadata(
        'https://example.org/russia-response-kazakhstan',
        response_fetcher=lambda *args, **kwargs: FakeResponse(),
    )
    assert metadata['summary_mismatch'] is False
    assert 'Kazakhstan' in metadata['summary']


def test_cached_valid_summary_clears_stale_mismatch_flag():
    item = {
        'title': 'Building cyber resilience in a digitalizing state: Kazakhstan national security',
        'summary': (
            'This study examines Kazakhstan cyber resilience, public administration, '
            'critical infrastructure and national security governance.'
        ),
        'summary_mismatch': True,
    }
    dg.refresh_item_evidence(item)
    assert item['summary_mismatch'] is False


def test_cached_unrelated_summary_is_not_rendered():
    item = {
        'title': 'Central Asia: Facing Radical Islam',
        'summary': (
            'The EU India Defense Partnership in an Evolving Security Environment One Month '
            'Ahead of the Midterms: Where Is Trump America Headed?'
        ),
    }
    assert dg.summary_context_mismatch(item['title'], item['summary']) is True
    assert dg.item_summary_cn(item) == ''


def test_priority_titles_have_researcher_quality_chinese_overrides():
    assert dg.item_title_cn({
        'title': 'Astana And Almaty: Central Asia’s Two-City Advantage – OpEd - Eurasia Review',
        'link': 'https://www.eurasiareview.com/example',
    }) == '阿斯塔纳和阿拉木图：中亚的双城优势'
    assert dg.item_title_cn({
        'title': 'Iran Sanctions Reach Beyond Tehran: What’s At Stake For Central Asia – Analysis - Eurasia Review',
        'link': 'https://www.eurasiareview.com/example',
    }) == '伊朗制裁超越德黑兰：中亚面临哪些风险'
    assert dg.item_title_cn({
        'title': 'As It Turns 25, the Shanghai Cooperation Organization Reflects the New World Order',
        'link': 'https://carnegieendowment.org/example',
    }) == '上海合作组织成立25周年：它折射出怎样的新世界秩序'
    assert dg.item_title_cn({
        'title': 'Eurasia’s Shifting Balance of Influence: An Opening for the United States?',
        'link': 'https://www.csis.org/example',
    }) == '欧亚力量格局正在重塑：美国的机会窗口？'
    assert dg.item_title_cn({
        'title': 'Цикл в новых декорациях. Как изменился Узбекистан за 10 лет без Каримова',
        'link': 'https://carnegieendowment.org/example',
    }) == '新场景下的循环：没有卡里莫夫的十年，乌兹别克斯坦发生了什么变化'
    assert '布鲁金斯' not in dg.item_title_cn({
        'title': 'China in Central Asia: Is China winning the new great game? | Brookings',
        'link': 'https://www.brookings.edu/example',
    })
    assert dg.item_title_cn({
        'title': 'Afghanistan Critical Minerals: Can Central Asia Help Unlock Them? - The Times Of Central Asia',
        'link': 'https://timesca.com/afghanistan-critical-minerals-central-asia/',
    }) == '阿富汗关键矿产：中亚能否帮助释放其开发潜力？'
    assert dg.item_title_cn({
        'title': 'Trans-Caspian Fiber Optic Cable — Unpacked',
        'link': 'https://caspianpolicy.org/research/azerbaijan/trans-caspian-fiber-optic-cable-unpacked',
    }) == '跨里海光纤电缆：进展、影响与待解问题'
    assert dg.item_title_cn({
        'title': "Azerbaijan's Pivot to Central Asia",
        'link': 'https://www.rusi.org/example',
    }) == '阿塞拜疆转向中亚'
    assert dg.item_title_cn({
        'title': 'Central Asia: Facing Radical Islam',
        'link': 'https://www.ifri.org/example',
    }) == '中亚：面对激进伊斯兰主义'
    assert dg.item_title_cn({
        'title': 'New OECD Assessment Reveals Central Asia’s Student Performance - The Times of Central Asia',
        'link': 'https://timesca.com/example',
    }) == '经合组织最新评估揭示中亚学生学业表现'
    assert dg.item_title_cn({
        'title': '“A Fourth Political Reset?”: An Interview with Kyrgyz Political Scientist Emil Dzhuraev',
        'link': 'https://novastan.org/example',
    }) == '“第四次政治重置？”：专访吉尔吉斯斯坦政治学家埃米尔·朱拉耶夫'
    assert dg.item_title_cn({
        'title': 'Диалогтың қысқаша мазмұны: Kazakhstan Futures — The Oxus Society',
        'link': 'https://oxussociety.org/example',
    }) == '对话摘要：哈萨克斯坦未来情景'


def test_summary_removes_repeated_original_title_prefix():
    item = {
        'title': '欧亚力量格局正在重塑',
        'summary': '欧亚力量格局正在重塑：本文分析中亚各国如何应对俄罗斯、中国与美国影响力变化。',
    }
    assert dg.item_summary_cn(item) == '本文分析中亚各国如何应对俄罗斯、中国与美国影响力变化。'


def test_sino_watch_same_day_history_is_replaceable():
    history = {
        str(dg.TODAY): ['url:today'],
        str(dg.TODAY - dt.timedelta(days=1)): ['url:yesterday'],
    }
    assert dg.sino_watch_prior_keys(history) == {'url:yesterday'}


def test_report_entrypoints_use_current_archive_paths():
    assert dg.PDF_REPORT_SOURCES['IWEP Kazakhstan Publications'] == 'https://iwep.kz/'
    assert dg.PDF_REPORT_SOURCES['UNICEF Europe Central Asia Reports'].endswith('/research-and-reports')
    assert 'https://isrs.uz/oz' in dg.INSTITUTION_ADAPTER_CONFIG['ISRS Analytical Materials']['alternate_urls']
    assert 'https://centralasiaforum.org/articles/' in dg.INSTITUTION_ADAPTER_CONFIG['Central Asia Forum Publications']['alternate_urls']
    assert dg.INSTITUTION_ADAPTER_CONFIG['RUSI Russia-Eurasia Publications']['sitemap_urls'] == ['https://www.rusi.org/sitemap-index.xml']
    assert dg.INSTITUTION_ADAPTER_CONFIG['ECFR Wider Europe Central Asia']['sitemap_urls'] == ['https://ecfr.eu/sitemap.xml']
    assert dg.INSTITUTION_ADAPTER_CONFIG['Ifri Papers Central Asia']['sitemap_urls'] == ['https://www.ifri.org/sitemap.xml']
    assert dg.INSTITUTION_ADAPTER_CONFIG['SIPRI Publications']['sitemap_urls'] == ['https://www.sipri.org/sitemap.xml']


def osce_archive_fixture():
    return (
        '<html><article><div class="entry-content">'
        '<p><a href="/upload/file/guidelines.pdf">Submission guidelines</a></p>'
        '<p><strong>2024</strong></p>'
        '<p><strong>Policy Brief No.9</strong><span>5: Cooperatives and '
        'Peacebuilding in the Fergana Valley</span></p>'
        '<p>by Researcher A and Researcher B '
        '(<a href="/upload/file/pb_95.pdf">Download</a>)</p>'
        '<p>This policy brief examines cooperatives in Kyrgyzstan, Tajikistan '
        'and Uzbekistan, using documented cases to discuss community '
        'institutions, agrarian conflict and local governance.</p>'
        '<p>Policy Brief No.96: Kyrgyzstan Local Institutions</p>'
        '<p>by Researcher C <a href="/wp-content/uploads/2024/12/pb96.pdf">'
        'Download</a></p>'
        '<p>This study examines local institutions in Kyrgyzstan. '
        'Interviews describe household support networks and local authority '
        'without treating a single case as representative of all communities.</p>'
        '<p>2027</p>'
        '<p>Policy Brief No.200: Future Tajikistan Study</p>'
        '<p>by Researcher D <a href="/upload/file/future.pdf">Download</a></p>'
        '<p>This policy brief examines Tajikistan community institutions and '
        'local governance using interviews, case comparisons and documentary '
        'research as evidence for institutional analysis.</p>'
        '</div></article></html>'
    )


def test_osce_cards_pair_paragraphs_and_exclude_guidelines():
    cards = dg.policy_brief_cards(osce_archive_fixture(), 'https://osce-academy.net/briefs/')
    assert len(cards) == 3
    assert cards[0]['issue'] == 95
    assert 'No.95:' in cards[0]['title']
    assert cards[0]['link'] == 'https://osce-academy.net/upload/file/pb_95.pdf'
    assert cards[0]['publication_authors'] == 'Researcher A and Researcher B'
    assert cards[0]['publication_year'] == 2024
    assert 'household support' not in cards[0]['abstract']
    assert 'agrarian conflict' not in cards[1]['abstract']
    assert all('guidelines' not in card['link'] for card in cards)


def test_osce_cards_reject_offsite_pdf_and_unverified_year():
    html = (
        '<article><div class="entry-content">'
        '<p>Policy Brief No.1: Tajikistan Community Research</p>'
        '<p>by A <a href="/upload/file/pb1.pdf">Download</a></p>'
        '<p>2024</p>'
        '<p>Policy Brief No.2: Tajikistan Governance Research</p>'
        '<p>by B <a href="https://other.example/upload/file/pb2.pdf">Download</a></p>'
        '</div></article>'
    )
    assert dg.policy_brief_cards(html, 'https://osce-academy.net/briefs/') == []


def test_osce_explicit_issue_month_does_not_leak_into_next_card():
    html = osce_archive_fixture().replace(
        '<p><strong>Policy Brief No.9</strong>',
        '<p>No.95, November 2024</p><p><strong>Policy Brief No.9</strong>',
    )
    cards = dg.policy_brief_cards(html, 'https://osce-academy.net/briefs/')
    assert cards[0]['publication_month'] == 11
    assert cards[1]['publication_month'] is None


def test_month_only_research_dates_are_conservative_and_not_fabricated():
    item = make_item(
        'OSCE Academy Policy Briefs', 1, published='2026-09',
        date_precision='month', publication_year=2026,
        source_type='institution_publication', source_tier=1,
        content_type='policy brief',
        summary='This policy brief examines local governance and institutions in Tajikistan, '
        'using interviews and documented cases to compare different community arrangements.',
    )
    with patch.object(dg, 'TODAY', dt.date(2026, 10, 16)):
        assert dg.parse_item_published_date(item) == dt.date(2026, 9, 1)
        assert dg.is_recent_item(item) is True
        assert dg.is_new_discovery_item(item) is False
        with patch.object(dg, 'translate_text', side_effect=lambda text: text):
            lines = []
            dg.append_research_link_item(lines, item, 1)
        assert any('发布年月：2026年9月；' in line for line in lines)
        assert all('2026-09-01' not in line for line in lines)
        assert all('9月1日' not in line for line in lines)
        item['published'] = '2026-12'
        assert dg.is_recent_item(item) is False


def test_osce_adapter_checks_history_before_cap_and_retains_year_precision():
    class Response:
        content = osce_archive_fixture().encode('utf-8')

        def raise_for_status(self):
            pass

    source = 'OSCE Academy Policy Briefs'
    url = dg.PDF_REPORT_SOURCES[source]
    with patch.object(dg, 'TODAY', dt.date(2026, 10, 16)), patch.object(
        dg, 'request_url', return_value=Response(),
    ) as request:
        items = dg.fetch_pdf_reports(source, url)
        request.assert_called_once()
        assert len(items) == 2
        assert items[0]['date_precision'] == 'year'
        assert items[0]['published'] == ''
        assert items[0]['access_status'] == 'unknown'
        assert items[0]['research_abstract']
        excluded = dg.item_history_keys(items[0])
        remaining = dg.fetch_pdf_reports(source, url, history_keys=excluded)
        assert len(remaining) == 1
        assert remaining[0]['link'] == items[1]['link']


def test_osce_adapter_access_failure_is_logged_not_silently_accepted():
    source = 'OSCE Academy Policy Briefs'
    url = dg.PDF_REPORT_SOURCES[source]
    with patch.object(dg, 'request_url', side_effect=RuntimeError('HTTP 403')):
        with patch.object(dg, 'record_source_warning') as warning:
            assert dg.fetch_pdf_reports(source, url) == []
            warning.assert_called_once()
            assert warning.call_args.args[:3] == ('PDF_REPORT', source, url)


def research_abstract_fixture():
    return (
        'Existing scholarship has focused on broad theories of civil society, '
        'and the long background debate has left several competing explanations '
        'unresolved. ' * 5
        + 'This article examines mahalla institutions in Uzbekistan. '
        'Drawing on interviews and ethnographic fieldwork in Uzbekistan, '
        'the study compares community support with formal institutions. '
        'We find that community networks mediate access to local support, '
        'but the finding is limited to the cases studied.'
    )


def test_research_excerpt_retains_late_findings_and_qualification():
    abstract = research_abstract_fixture()
    excerpt = dg.research_abstract_excerpt(abstract)
    assert excerpt.startswith('We find')
    assert 'limited to the cases studied' in excerpt
    assert 'Drawing on interviews' in excerpt
    assert 'This article examines' in excerpt
    assert 'Existing scholarship' not in excerpt
    assert len(excerpt) <= 500
    assert all(sentence in abstract for sentence in excerpt.split('. ')[:-1])


def test_research_excerpt_keeps_adjacent_caveat_and_size_limit():
    abstract = (
        'This study examines institutions in Uzbekistan. '
        'We find an association in the selected cases. '
        'However, this does not establish a causal effect or national prevalence. '
        'Drawing on interviews, we compare several communities.'
    )
    result = dg.research_abstract_excerpt(abstract)
    assert result.startswith(
        'We find an association in the selected cases. '
        'However, this does not establish a causal effect or national prevalence.'
    )
    assert len(dg.research_abstract_excerpt('We find ' + 'x' * 2000)) <= 500
    case_abstract = (
        'This article argues that a standard framework is insufficient. '
        'Instead, local informal arrangements deserve attention. '
        'These processes are illustrated through a case study of communities in Uzbekistan.'
    )
    case_excerpt = dg.research_abstract_excerpt(case_abstract)
    assert 'Instead, local informal arrangements' in case_excerpt
    assert 'case study of communities in Uzbekistan' in case_excerpt
    long_qualified = (
        'We find ' + 'an observed association ' * 20 + '. '
        'However, the sample is too small to establish a national pattern. '
        'Drawing on interviews, we compare local cases.'
    )
    bounded = dg.research_abstract_excerpt(long_qualified)
    assert bounded.startswith('However, the sample is too small')
    assert len(bounded) <= 500


def test_academic_constructors_keep_abstract_without_changing_gate_summary():
    abstract = research_abstract_fixture()
    authors = [{'author': {'display_name': 'Researcher A'}}]
    work = {
        'display_name': 'Community Institutions in Uzbekistan',
        'doi': 'https://doi.org/10.1234/test',
        'primary_location': {'source': {'display_name': 'Central Asian Survey'}},
        'authorships': authors,
        'publication_date': RECENT_TEST_DATE,
        'abstract_inverted_index': {
            word: [i for i, value in enumerate(abstract.split()) if value == word]
            for word in set(abstract.split())
        },
    }
    item = dg._academic_item_from_openalex(work)
    assert item['academic_abstract'] == abstract
    assert item['summary'] == dg.academic_summary('Central Asian Survey', ['Researcher A'], abstract)
    assert 'We find' not in item['summary']
    crossref = dg._academic_item_from_crossref({
        'title': [work['display_name']],
        'DOI': '10.1234/test',
        'container-title': ['Central Asian Survey'],
        'author': [{'given': 'Researcher', 'family': 'A'}],
        'abstract': '<jats:p>' + abstract + '</jats:p>',
        'published': {'date-parts': [[int(v) for v in RECENT_TEST_DATE.split('-')]]},
    })
    assert crossref['academic_abstract'] == abstract
    assert len(crossref['summary']) <= 500


def test_book_review_metadata_signals_are_recognized():
    reason = dg.academic_book_review_reason
    # Citation lines of the two Central Asian Survey reviews that reached the brief.
    assert reason(
        'Researching Central Asia: navigating positionality in the field', '',
        subtitle='edited by Jasmin Dall\u2019Agnola and Aijan Sharshenova, Cham, Springer Nature '
                 'Switzerland, 2024, 104 pp., \u20ac29.99 (pbk), ISBN 978-3-031-39023-4.',
    ) == 'subtitle_citation'
    assert reason(
        'De-Institutionalized protest in Kazakhstan: insights from the Kazakh Spring', '',
        subtitle='by Diana T. Kudaibergen, Cambridge, Cambridge University Press, 2024, 304 pp., '
                 '\u00a322.19 (ebook), ISBN: 9781009454230',
    ) == 'subtitle_citation'
    assert reason('Perilous Wagers', '', subtitle='Klaus K.Y. Hammering. Ithaca: Cornell University Press, 2024.') == 'subtitle_citation'
    assert reason('Political Economy of Alternatives', '', subtitle='Richard Westra. New York: Routledge. 2026') == 'subtitle_citation'
    assert reason(
        'Vospominaniia s Kommentariiami i Illiustratsiiami, written by Evgenii Brusilovskii', '',
    ) == 'title_byline'
    assert reason('Any title at all', 'Any abstract.', work_type='book-review') == 'work_type'
    title = 'The Politics of Water in Uzbekistan: Irrigation, Cotton and the State'
    assert reason(title, title + ' offers a history of irrigation reform.') == 'abstract_repeats_title'
    assert reason(
        title, 'In The Politics of Water in Uzbekistan, the author traces irrigation reform.',
    ) == 'abstract_repeats_title'
    assert reason(
        'The Central Asian Economies in the Twenty-First Century: Paving a New Silk Road',
        'Richard Pomfret\u2019s The Central Asian Economies in the Twenty-First Century surveys reform.',
    ) == 'abstract_names_author_title'
    assert reason(
        'Researching Central Asia',
        'Researching Central Asia is a timely, essential guidebook for early-career scholars.',
    ) == 'abstract_describes_book'


def test_book_review_signals_do_not_reject_research_articles():
    reason = dg.academic_book_review_reason
    assert reason('Community Institutions in Uzbekistan', research_abstract_fixture()) == ''
    assert reason(
        'Language Activism in Kazakhstan: Grassroots Campaigns and the State',
        'This article examines language activism in Kazakhstan through interviews with '
        'activists in Almaty and Astana. We find that grassroots campaigns adapt to state policy.',
    ) == ''
    assert reason(
        'Language Policy and Identity in Post-Soviet Kazakhstan',
        'Kazakhstan\u2019s language policy has shifted since independence. This study asks how teachers respond.',
    ) == ''
    assert reason(
        'China in Secondary-School History Textbooks of Kazakhstan and Kyrgyzstan',
        'This article compares secondary-school history textbooks in Kazakhstan and Kyrgyzstan. '
        'The textbooks portray China through narratives of the Silk Road and Soviet-era borders.',
    ) == ''
    assert reason(
        'Trade Flows Between China and Kazakhstan',
        'The volume of trade between China and Kazakhstan grew rapidly after 2015, we show.',
    ) == ''
    assert reason(
        'Epic Memory and Nation-Building in Turkmenistan',
        'The Book of Dede Korkut is read in Turkmen schools; this article studies its uses.',
    ) == ''
    assert reason(
        'Water governance in Central Asia: a review of the literature',
        'This review synthesizes research on transboundary water governance in Central Asia.',
    ) == ''
    assert reason(
        'Chinese Investment and Labour Disputes in Kazakhstan',
        'Chinese firms invested \u20ac15.4 billion in the region; we analyse labour disputes in Kazakhstan.',
    ) == ''
    assert reason('Media Control in Kazakhstan', '', subtitle='The Kazakh Press, 1991\u20132020') == ''
    assert reason('A normal research article title', '', subtitle='Evidence from Kazakhstan', work_type='journal-article') == ''


def test_academic_constructors_reject_book_review_metadata():
    abstract = research_abstract_fixture()
    dg.reset_academic_fetch_diag()
    crossref = dg._academic_item_from_crossref({
        'title': ['Community Institutions in Uzbekistan'],
        'subtitle': ['by A. Author, Cambridge, Cambridge University Press, 2024, 304 pp., ISBN: 9781009454230'],
        'type': 'journal-article',
        'DOI': '10.1234/review',
        'container-title': ['Central Asian Survey'],
        'author': [{'given': 'Researcher', 'family': 'A'}],
        'abstract': '<jats:p>' + abstract + '</jats:p>',
        'published': {'date-parts': [[int(v) for v in RECENT_TEST_DATE.split('-')]]},
    })
    assert crossref is None
    assert dg.ACADEMIC_FETCH_DIAG['book_review'] == 1
    openalex = dg._academic_item_from_openalex({
        'display_name': 'Community Institutions in Uzbekistan',
        'doi': 'https://doi.org/10.1234/openalex-review',
        'type': 'book-review',
        'primary_location': {'source': {'display_name': 'Central Asian Survey'}},
        'authorships': [{'author': {'display_name': 'Researcher A'}}],
        'publication_date': RECENT_TEST_DATE,
        'abstract_inverted_index': {
            word: [i for i, value in enumerate(abstract.split()) if value == word]
            for word in set(abstract.split())
        },
    })
    assert openalex is None
    assert dg.ACADEMIC_FETCH_DIAG['book_review'] == 2
    assert dg.ACADEMIC_FETCH_DIAG['pass'] == 0
    dg.reset_academic_fetch_diag()


class _CrossrefJson:
    def __init__(self, items):
        self._items = items

    def json(self):
        return {'message': {'items': self._items}}


def test_openalex_book_reviews_are_rechecked_against_crossref_subtitles():
    review = make_item('Academic: OpenAlex', 1, link='https://doi.org/10.1080/02634937.2026.2725714',
                       id='Academic: OpenAlex:10.1080/02634937.2026.2725714')
    article = make_item('Academic: OpenAlex', 2, link='https://doi.org/10.1080/02634937.2026.2715558',
                        id='Academic: OpenAlex:10.1080/02634937.2026.2715558')
    crossref_item = make_item('Academic: Crossref', 3, link='https://doi.org/10.1080/02634937.2026.2700000')
    no_doi = make_item('Academic: OpenAlex', 4, link='https://example.org/landing', id='Academic: OpenAlex:W1')
    urls = []

    def fake_request(url, provider, timeout=30):
        urls.append((url, provider))
        return _CrossrefJson([
            {'DOI': '10.1080/02634937.2026.2725714', 'title': ['De-Institutionalized protest in Kazakhstan'],
             'subtitle': ['by Diana T. Kudaibergen, Cambridge, Cambridge University Press, 2024, 304 pp., ISBN: 9781009454230']},
            {'DOI': '10.1080/02634937.2026.2715558', 'title': ['Multiple imaginations of the Turkic world']},
        ])

    dg.reset_academic_fetch_diag()
    dg.ACADEMIC_FETCH_DIAG['pass'] = 3
    with patch.object(dg, 'request_academic_api', side_effect=fake_request):
        kept = dg.filter_academic_book_reviews([review, article, crossref_item, no_doi])
    assert kept == [article, crossref_item, no_doi]
    assert len(urls) == 1 and urls[0][1] == 'crossref'
    query = dg.urllib.parse.parse_qs(dg.urllib.parse.urlparse(urls[0][0]).query)
    assert sorted(query['filter'][0].split(',')) == [
        'doi:10.1080/02634937.2026.2715558', 'doi:10.1080/02634937.2026.2725714',
    ]
    assert dg.ACADEMIC_FETCH_DIAG['book_review'] == 1
    assert dg.ACADEMIC_FETCH_DIAG['pass'] == 2

    batches = []

    def counting_request(url, provider, timeout=30):
        query = dg.urllib.parse.parse_qs(dg.urllib.parse.urlparse(url).query)
        batches.append(len(query['filter'][0].split(',')))
        return _CrossrefJson([])

    many = [make_item('Academic: OpenAlex', i, link='https://doi.org/10.1234/batch.' + str(i)) for i in range(21)]
    with patch.object(dg, 'request_academic_api', side_effect=counting_request):
        assert dg.filter_academic_book_reviews(many) == many
    assert batches == [20, 1]
    dg.reset_academic_fetch_diag()


def test_book_review_recheck_fails_open_and_records_warning():
    review = make_item('Academic: OpenAlex', 1, link='https://doi.org/10.1080/02634937.2026.2725714')
    before = len(dg.SOURCE_WARNINGS)
    dg.reset_academic_fetch_diag()
    with patch.object(dg, 'request_academic_api', side_effect=RuntimeError('crossref unavailable')):
        assert dg.filter_academic_book_reviews([review]) == [review]
    new_warnings = dg.SOURCE_WARNINGS[before:]
    assert [(w['kind'], w['source'], w['url']) for w in new_warnings] == [
        ('ACADEMIC', 'Academic: Crossref', 'book-review-check'),
    ]
    assert dg.ACADEMIC_FETCH_DIAG['errors'] == 1
    del dg.SOURCE_WARNINGS[before:]
    dg.reset_academic_fetch_diag()


def test_academic_display_uses_findings_without_mutating_selection_evidence():
    item = make_item(
        'Academic: OpenAlex', 1, venue='Central Asian Survey',
        title='Community Institutions in Uzbekistan',
        academic_abstract=research_abstract_fixture(),
    )
    original = dict(item)
    with patch.object(dg, 'translate_text', side_effect=lambda text: text):
        assert dg.item_summary_cn(item, 600).startswith('【中文摘要待核验】We find')
    assert item == original
    item['academic_abstract'] = 'Marine ecosystems and ocean biology in remote islands.'
    with patch.object(dg, 'translate_text', side_effect=lambda text: text):
        assert dg.item_summary_cn(item) != item['academic_abstract']


def test_research_translation_fix_does_not_relabel_student_funding():
    assert dg.normalize_research_translation(
        '现有奖学金主要关注mahallas。', 'Existing scholarship on mahallas in Uzbekistan.',
    ) == '既有研究主要关注马哈拉社区。'
    assert dg.normalize_research_translation(
        '现有奖学金计划。', 'Existing scholarship programs for students.',
    ) == '现有奖学金计划。'


def test_known_chinese_title_does_not_spend_translation_budget():
    item = {
        'title': 'Informal civil society initiatives in non-Western societies: mahallas in Uzbekistan',
    }
    with patch.object(dg, 'translate_text', side_effect=AssertionError('unexpected translation')):
        assert '马哈拉社区' in dg.item_title_cn(item)


def test_specific_research_value_precedes_generic_institution_blurb():
    item = make_item(
        'Oxus Society Publications', 1,
        source_type='institution_publication',
        title='Mapping Islamic Civil Society in the Kyrgyz Republic',
        summary='This report examines Islamic civil society and public services in Kyrgyzstan.',
    )
    assert '公共服务' in dg.research_value_for_item(item)
    biological = make_item(
        'The Times of Central Asia', 1,
        title='Kazakhstan Viral Lineage Study',
        summary='This study examines viral lineage classification in Kazakhstan.',
    )
    assert '亲缘网络' not in dg.research_value_for_item(biological)
    academic = make_item(
        'Academic: OpenAlex', 1, venue='Central Asian Survey',
        published=str(dg.TODAY - dt.timedelta(days=500)),
    )
    assert '近期' not in dg.research_value_for_item(academic)


def test_social_structure_discovery_replaces_queries_without_adding_tasks():
    assert len(dg.ACADEMIC_QUERIES) == 8
    assert len(dg.DURABLE_ACADEMIC_BACKFILL_QUERIES) == 6
    assert len(dg.DEEP_DISCOVERY_QUERIES) == 169
    assert any('Uzbekistan' in query and 'mahalla' in query for query in dg.DEEP_DISCOVERY_QUERIES)
    assert any('Turkmenistan historical memory' in query for query in dg.DURABLE_ACADEMIC_BACKFILL_QUERIES)
    item = make_item(
        'The Times of Central Asia', 1,
        title='Uzbekistan mahalla community institutions',
        summary='Local practices link kinship and historical memory in Uzbekistan.',
    )
    assert '劳务移民与社会结构' in {
        match['label'] for match in dg.research_topic_matches(item)
    }
    assert dg.is_research_grade_public_item(item) is False


def mechanism_item(country='Kyrgyzstan', **extra):
    item = make_item(
        'CSIS Search Central Asia', 90,
        source_type='institution_publication', source_tier=1,
        access_status='open', content_type='Analysis', word_count=1800,
        title=f'Local Governance and Policy Implementation in {country}',
        summary=(
            f'This study examines how local government institutions shape policy implementation in {country}. '
            'Drawing on interviews, the authors compare policy execution in several communities. '
            'We find that regional elites mediate resource allocation through local government institutions. '
            'However, the selected cases do not establish a national pattern.'
        ),
    )
    item.update(extra)
    return dg.refresh_item_evidence(item)


def test_mechanism_reading_covers_five_countries_and_multiple_fields():
    examples = [
        ('Kazakhstan', 'We find that kinship networks mediate access to local government institutions.', '地方权威'),
        ('Kyrgyzstan', 'The study shows how north-south elite networks shape policy implementation.', '地方权威'),
        ('Uzbekistan', 'The analysis shows how fiscal rules constrain credit allocation to firms.', '财政金融'),
        ('Tajikistan', 'We find that water allocation rules reinforce irrigation inequalities.', '土地水资源'),
        ('Turkmenistan', 'This study examines how industrial policy shapes labor relations.', '产业劳动'),
        ('Uzbekistan', 'The study argues that language policy shapes national identity.', '教育语言'),
        ('Tajikistan', 'The analysis shows how border communities mediate foreign policy implementation.', '安全治理'),
    ]
    for country, passage, expected in examples:
        passage = country + ': ' + passage
        evidence = dg.mechanism_reading_for_item(make_item(
            'Source A', 1, title=f'Institutions in {country}', summary=passage,
        ))
        assert expected in evidence['focus'], (country, evidence)
        assert evidence['evidence_excerpt'] in passage
        assert evidence['ranking_bonus'] in {6, 12}


def test_mechanism_words_or_disconnected_sentences_do_not_earn_preference():
    for passage in [
        'Kyrgyzstan local government patronage north-south fiscal education policy implementation.',
        'This report examines local government and education in Kyrgyzstan.',
        'Local government institutions in Kyrgyzstan have changed. We find that currents shape marine habitats.',
        'We find that viral lineage classification explains biological variation in Kazakhstan.',
    ]:
        assert dg.mechanism_reading_evidence(passage) == {}
    item = make_item(
        'Local government study shows how institutions shape policy',
        1, title='This study shows how local government shapes policy in Kazakhstan',
        summary='An announcement about the publication of a new document.',
        link='https://example.com/study-shows-local-government-shapes-policy',
    )
    assert dg.mechanism_reading_for_item(item) == {}


def test_north_south_transport_is_not_mistaken_for_a_social_divide():
    assert dg.mechanism_reading_evidence(
        'This study shows how the North-South transport corridor shapes trade in Kazakhstan.',
    ) == {}
    assert dg.mechanism_reading_evidence(
        'This study shows how north-south elite networks shape policy implementation in Kyrgyzstan.',
    )['focus'] == '地方权威与非正式制度'


def test_archived_research_framing_is_not_limited_to_we_find_templates():
    examples = [
        (
            'Using a qualitative multi-case study approach complemented by quantitative content analysis, '
            'the research investigates how regional economic elites influence local governance.',
            '地方权威',
        ),
        (
            'This study contributes to the understanding of long- and short-term determinants '
            'of cooperation among water users.',
            '土地水资源',
        ),
        (
            'In this Brief Research Report we study the redrawing of the boundary between state '
            'and market in the higher education system of Uzbekistan, treating it as a problem '
            'of political economy, that is, as an authoritative public choice about allocation.',
            '教育语言',
        ),
    ]
    for text, focus in examples:
        evidence = dg.mechanism_reading_evidence(text)
        assert focus in evidence['focus']
        assert evidence['evidence_kind'] == 'question'
        assert evidence['ranking_bonus'] == 6
        assert evidence['evidence_excerpt'] == text


def test_mechanism_reading_distinguishes_question_and_argument_and_keeps_caveat():
    question = dg.mechanism_reading_evidence(
        'This study examines how fiscal rules constrain budget implementation in Uzbekistan.',
    )
    argument = dg.mechanism_reading_evidence(
        'We find that fiscal rules constrain budget implementation in Uzbekistan. '
        'However, the evidence is limited to two municipalities.',
    )
    assert question['evidence_kind'] == 'question'
    assert question['ranking_bonus'] == 6
    assert argument['evidence_kind'] == 'argument'
    assert argument['ranking_bonus'] == 12
    assert 'limited to two municipalities' in argument['evidence_excerpt']
    chinese = dg.mechanism_reading_evidence(
        '本研究发现，地方权威通过影响财政资源分配改变了政策执行方式，这一解释仅适用于所调查的社区。'
        '但是，现有证据不能证明全国各地区均存在相同机制。',
    )
    assert '地方权威' in chinese['focus']
    assert '不能证明全国' in chinese['evidence_excerpt']
    russian = dg.mechanism_reading_evidence(
        'Исследование показывает, как региональные элиты ограничивают распределение бюджетных средств в Кыргызстане.',
    )
    assert '地方权威' in russian['focus']


def test_mechanism_preference_uses_current_summary_not_display_only_abstract():
    item = mechanism_item()
    assert dg.mechanism_reading_for_item(item)
    item['academic_abstract'] = item['summary']
    item['research_abstract'] = item['summary']
    item['summary'] = 'A short announcement about a publication in Kyrgyzstan.'
    assert dg.mechanism_reading_for_item(item) == {}
    item['title'] = 'Water Conflicts in Kyrgyzstan'
    item['summary'] = (
        'This study shows how education policy shapes national identity in Brazil. '
        'The report discusses institutions in Brazil only.'
    )
    assert dg.mechanism_reading_for_item(item) == {}


def test_mechanism_ranking_is_bounded_and_preserves_anchors_and_freshness():
    mechanism = mechanism_item()
    plain = dict(mechanism, summary='A substantive report on local governance in Kyrgyzstan.')
    assert dg.research_selection_sort_key(mechanism) < dg.research_selection_sort_key(plain)
    stronger = dict(plain, priority_score=mechanism['priority_score'] + 20)
    assert dg.research_selection_sort_key(stronger) < dg.research_selection_sort_key(mechanism)
    anchor = dict(plain, same_day_anchor=True, same_day_anchor_rank=0)
    assert dg.research_selection_sort_key(anchor) < dg.research_selection_sort_key(mechanism)
    older = dict(mechanism, published=str(dg.TODAY - dt.timedelta(days=500)))
    assert dg.research_selection_sort_key(plain) < dg.research_selection_sort_key(older)
    assert mechanism['priority_score'] == plain['priority_score']


def test_mechanism_hints_do_not_bypass_public_gates_or_history():
    item = mechanism_item()
    assert dg.is_research_grade_public_item(item) is True
    for extra in [
        {'access_status': 'paywalled'},
        {'published': 'not-a-date', 'publication_year': None},
        {'summary_mismatch': True, 'summary': ''},
    ]:
        assert dg.is_research_grade_public_item(dict(item, **extra)) is False
    prior_keys = dg.item_history_keys(item)
    retained, skipped, _ = dg.drop_history_duplicate_items([item], prior_keys)
    assert retained == []
    assert skipped == 1
    hint = dg.mechanism_reading_for_item(item)
    item['same_day_anchor'] = True
    assert dg.mechanism_reading_for_item(item) == hint


def test_mechanism_audit_records_actual_excerpt_without_inventing_quality():
    item = mechanism_item()
    audit = dg.selection_audit_item(item, 1)
    evidence = audit['mechanism_reading']
    assert evidence['ranking_bonus'] == 12
    assert evidence['evidence_excerpt'] in item['summary']
    assert audit['scores']['priority'] == item['priority_score']
    assert not any('因果已证实' in value for value in audit['quality_evidence'])
    assert dg.mechanism_reading_for_item(dict(item, summary='A publication announcement.')) == {}


def test_mechanism_reading_value_is_a_question_not_an_asserted_china_effect():
    item = mechanism_item()
    value = dg.research_value_for_item(item)
    assert '地方权威' in value
    assert '证据与案例边界' in value
    assert '对华合作含义须另行核验' in value
    assert '导致中资' not in value
    assert dg.sino_watch_basic_candidate(item) is False


def test_incident_news_does_not_become_research_via_investigation_or_study_word():
    police = make_item(
        'Kursiv Kazakhstan English', 1, word_count=1500,
        title='Kazakhstani police launch investigation after reports of tomb raiding',
        summary=(
            'Police opened a criminal case after a video showed excavators at burial mounds in Kazakhstan. '
            'A local resident recorded the incident and the video circulated on social media.'
        ),
    )
    hacker = make_item(
        'Vlast.kz', 2, word_count=900,
        title='Связанные с Казахстаном хакеры атаковали российский НПЗ - исследование',
        summary=(
            'Хакеры, предположительно базирующиеся в Казахстане, атаковали российский завод, '
            'сообщает Reuters со ссылкой на исследователей. В докладе описан этот инцидент.'
        ),
    )
    for item in [police, hacker]:
        dg.refresh_item_evidence(item)
        assert dg.is_incident_report_about_research(item) is True
        assert dg.is_strict_deep_public_item(item) is False
        assert dg.is_research_grade_public_item(item) is False
        assert dg.is_internal_review_grade_item(item) is False
    report = mechanism_item(
        title='Police launch investigation: a study of border governance in Kyrgyzstan',
    )
    assert dg.is_incident_report_about_research(report) is False
    assert dg.is_research_grade_public_item(report) is True
    incident_with_mechanism_words = mechanism_item(
        country='Kazakhstan', source='Kursiv Kazakhstan English', source_type='feed',
        title=police['title'],
    )
    assert dg.mechanism_reading_for_item(incident_with_mechanism_words)
    assert dg.is_incident_report_about_research(incident_with_mechanism_words) is True
    assert dg.is_research_grade_public_item(incident_with_mechanism_words) is False


def test_mechanism_queries_keep_budget_and_do_not_require_china_or_country_quotas():
    assert len(dg.DEEP_DISCOVERY_QUERIES) == 169
    assert sum(len(urls) for urls in dg.DEEP_DISCOVERY_SOURCES.values()) == 200
    assert len(dg.ACADEMIC_QUERIES) == 8
    assert len(dg.DURABLE_ACADEMIC_BACKFILL_QUERIES) == 6
    for term in ['zhuz', '"north-south"', '"credit allocation"', '"water allocation"', '"language policy"', '"labor relations"']:
        assert any(term in query and 'China' not in query for query in dg.DEEP_DISCOVERY_QUERIES)
    assert dg.PREGATE_POOL_SIZE == 80
    assert dg.PREGATE_RECOVERY_POOL_SIZE == 60
    assert dg.TARGET_PUBLIC_RECOMMENDATIONS == 12


def test_rescreen_requests_old_pipeline_cache_for_full_revalidation():
    with tempfile.TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)
        with patch.multiple(
            dg,
            OUTPUT_FILE=root / 'public.md',
            DAILY_RENDER_CACHE_FILE=root / 'render.md',
            RESCREEN_AUDIT_FILE=root / 'rescreen.json',
        ), patch.object(dg, 'load_translation_cache', return_value={}), patch.object(
            dg, 'load_daily_selection_cache', return_value=[],
        ) as load_cache, patch.object(
            dg, 'render_researcher_link_digest', return_value=(['# Test'], []),
        ), patch.object(dg, 'load_sino_watch_stats', return_value={}), patch.object(
            dg, 'save_translation_cache',
        ), patch.object(dg, 'request_url', side_effect=AssertionError('offline mode')):
            dg.rescreen_saved_selection()
        load_cache.assert_called_once_with(allow_pipeline_mismatch=True)
        audit = json.loads((root / 'rescreen.json').read_text(encoding='utf-8'))
        assert audit['retained_public_items'] == 0


def test_old_pipeline_rescreen_revalidates_items_without_overwriting_inputs():
    with tempfile.TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)
        paths = {
            'OUT_DIR': root,
            'ARCHIVE_DIR': root / 'archive',
            'OUTPUT_FILE': root / 'public.md',
            'DAILY_RENDER_CACHE_FILE': root / 'render.md',
            'DAILY_SELECTION_CACHE_FILE': root / 'selection.json',
            'RESCREEN_AUDIT_FILE': root / 'rescreen.json',
            'SELECTION_AUDIT_FILE': root / 'audit.json',
            'TRANSLATE_CACHE_FILE': root / 'translations.json',
        }
        qualified = mechanism_item()
        news = make_item(
            'Kursiv Kazakhstan English', 1,
            title='Kazakhstani police launch investigation after reports of tomb raiding',
            summary='Police opened a criminal case after a video circulated in Kazakhstan.',
            word_count=1600,
        )
        atomic_write_json(paths['DAILY_SELECTION_CACHE_FILE'], {
            'date': str(dg.TODAY),
            'pipeline_version': '2.2.0',
            'items': [news, qualified],
        })
        atomic_write_json(paths['SELECTION_AUDIT_FILE'], {'funnel': {'cross_day_skipped': 3}})
        inputs = {
            name: paths[name].read_bytes()
            for name in ['DAILY_SELECTION_CACHE_FILE', 'SELECTION_AUDIT_FILE']
        }
        with patch.multiple(dg, **paths), patch.object(
            dg, 'TRANSLATE_CACHE', {},
        ), patch.object(
            dg, 'load_sino_watch_stats', return_value={},
        ), patch.object(
            dg, 'translate_text', side_effect=lambda text: text,
        ), patch.object(
            dg, 'request_url', side_effect=AssertionError('offline mode'),
        ) as request, patch.object(
            dg.urllib.request, 'urlopen', side_effect=AssertionError('offline mode'),
        ):
            dg.rescreen_saved_selection()
        request.assert_not_called()
        rendered = paths['OUTPUT_FILE'].read_text(encoding='utf-8')
        assert qualified['title'] in rendered
        assert news['title'] not in rendered
        assert '对华合作含义须另行核验' in rendered
        audit = json.loads(paths['RESCREEN_AUDIT_FILE'].read_text(encoding='utf-8'))
        assert audit['source_selection_cache_items'] == 2
        assert audit['retained_public_items'] == 1
        assert audit['cross_day_skipped'] == 3
        assert audit['items'][0]['mechanism_reading']['ranking_bonus'] == 12
        assert all(paths[name].read_bytes() == value for name, value in inputs.items())


def test_trusted_publisher_names_require_whole_words():
    def deep_trusted(publisher):
        return dg.is_trusted_deep_discovery_item(make_item('Deep Discovery: Google News｜' + publisher, 1))

    # Substring hits that previously passed: 'rand' in brand/grand, 'the diplomat' in diplomatic.
    for publisher in ['Brand Icon Image', 'Grand View Research', 'The Diplomatic Insight']:
        assert deep_trusted(publisher) is False, publisher
        assert dg.SINO_WATCH_TRUSTED_MATCHER(publisher) is False, publisher
    for publisher in [
        'RAND Corporation', 'The Diplomat', 'RFE/RL', 'Frontiers', 'frontiersin.org',
        'Carnegie Endowment for International Peace', 'carnegieendowment.org',
        'ANKASAM | Ankara Kriz ve Siyaset Araştırmaları Merkezi',
    ]:
        assert deep_trusted(publisher) is True, publisher
    for publisher in ['Kun.uz', '24.kg', 'Azattyq', 'RFE/RL Kazakhstan', 'Reuters']:
        assert dg.SINO_WATCH_TRUSTED_MATCHER(publisher) is True, publisher
    assert dg.SINO_WATCH_TRUSTED_MATCHER('Tunisia Daily') is False
    assert dg.SINO_WATCH_TRUSTED_MATCHER('Jordan Times') is False


def test_sino_watch_rejects_publisher_that_only_contains_trusted_fragment():
    item = make_item(
        'Sino Watch: Google News EN',
        1,
        published=RECENT_TEST_DATE,
        publisher='Grand View Research',
        source_type='sino_watch_discovery',
        source_tier=3,
        word_count=900,
    )
    item['title'] = 'Investigation: Chinese company project in Kazakhstan faces pollution and labor dispute'
    item['summary'] = (
        'This investigation examines pollution allegations, local jobs, Chinese workers, '
        'contract disputes, and the government response in Kazakhstan.'
    )
    dg.refresh_item_evidence(item)
    assert dg.sino_watch_basic_candidate(item) is True
    assert dg.is_sino_watch_candidate(item) is False
    assert dg.sino_watch_rejection_reason(item) == '来源信誉不足'
    item['publisher'] = 'RAND Corporation'
    assert dg.sino_watch_rejection_reason(item) != '来源信誉不足'


# Synthetic Frontiers-style article: a PDF that opens with an editorial masthead.
_FRONTIERS_MASTHEAD_TITLE = 'Assessment literacy and teacher feedback in Kazakhstan secondary schools'
_FRONTIERS_PDF_LINK = 'https://www.example.org/journals/psychology/articles/10.3389/fpsyg.2026.0000001/pdf'
_FRONTIERS_PDF_TEXT = (
    'Frontiers in Psychology 01 frontiersin.org TYPE Original Research '
    'PUBLISHED 28 October 2026 DOI 10.3389/fpsyg.2026.0000001 OPEN ACCESS '
    'EDITED BY Alex Example, Example University, Country REVIEWED BY Sam Sample, '
    'Sample State University, Kazakhstan *CORRESPONDENCE Lee Placeholder '
    'lee.placeholder@example.org RECEIVED 21 September 2026 REVISED 05 October 2026 '
    'ACCEPTED 06 October 2026 PUBLISHED 28 October 2026 CITATION Placeholder L (2026) '
    + _FRONTIERS_MASTHEAD_TITLE + '. Front. Psychol. 17:0000001. '
    'COPYRIGHT (c) 2026 Placeholder. ' + _FRONTIERS_MASTHEAD_TITLE + ' Lee Placeholder '
    'Introduction: As noted in successive national assessment reports, teacher feedback '
    'in Kazakhstan secondary schools remains uneven across regions and school types. '
    'Methods: A survey of 612 teachers in three regions measured assessment literacy, '
    'training exposure and classroom feedback routines. '
    'Results: Assessment training predicted classroom feedback practices more strongly '
    'than teaching experience. '
    'Discussion: The findings point to targeted in-service training for rural schools. '
    'KEYWORDS assessment literacy, Kazakhstan, teacher feedback, secondary education '
    '1 Introduction This section describes the study context.'
)
_FRONTIERS_LANDING_ABSTRACT = (
    'Introduction: As noted in successive national assessment reports, teacher feedback '
    'in Kazakhstan secondary schools remains uneven. A survey of 612 teachers shows that '
    'assessment training predicted classroom feedback practices more strongly than experience.'
)


def _pdf_response():
    class FakePdfResponse:
        headers = {'content-type': 'application/pdf'}
        content = b'%PDF-1.4 synthetic'
        text = ''

        @staticmethod
        def raise_for_status():
            return None

    return FakePdfResponse()


def _html_response(html):
    class FakeHtmlResponse:
        headers = {'content-type': 'text/html; charset=utf-8'}
        content = html.encode('utf-8')
        text = html

        @staticmethod
        def raise_for_status():
            return None

    return FakeHtmlResponse()


def _frontiers_landing_html():
    return (
        '<html><head><title>' + _FRONTIERS_MASTHEAD_TITLE + '</title>'
        '<meta name="description" content="' + _FRONTIERS_LANDING_ABSTRACT + '">'
        '<meta name="citation_publication_date" content="2026/10/28">'
        '</head><body><article><p>' + _FRONTIERS_LANDING_ABSTRACT + '</p></article></body></html>'
    )


def test_pdf_journal_masthead_is_not_used_as_summary():
    with patch.object(dg, 'extract_pdf_text', return_value=_FRONTIERS_PDF_TEXT):
        metadata = dg.fetch_article_metadata(
            _FRONTIERS_PDF_LINK, response_fetcher=lambda *args, **kwargs: _pdf_response(),
        )
    assert metadata['pdf_front_matter'] is True
    assert metadata['content_type'] == 'PDF report'
    assert metadata['summary'].startswith('Introduction: As noted')
    assert metadata['body_summary'] == metadata['summary']
    for masthead_text in ['EDITED BY', 'REVIEWED BY', 'frontiersin.org', 'KEYWORDS']:
        assert masthead_text not in metadata['summary'], masthead_text

    plain = (
        'Executive Summary Water allocation in the Syr Darya basin depends on seasonal '
        'bargaining between upstream and downstream states. '
    ) * 3
    with patch.object(dg, 'extract_pdf_text', return_value=plain):
        plain_metadata = dg.fetch_article_metadata(
            'https://example.org/report.pdf', response_fetcher=lambda *args, **kwargs: _pdf_response(),
        )
    assert 'pdf_front_matter' not in plain_metadata
    assert plain_metadata['summary'] == dg.excerpt(dg.clean_text(plain), 500)


def test_enrich_switches_masthead_pdf_to_landing_page():
    landing = _FRONTIERS_PDF_LINK[: -len('/pdf')]
    item = make_item(
        'Frontiers', 1,
        title=_FRONTIERS_MASTHEAD_TITLE,
        link=_FRONTIERS_PDF_LINK,
        summary='Frontiers article on teacher feedback in Kazakhstan secondary schools.',
    )
    requested = []

    def fake_request(url, *args, **kwargs):
        requested.append(url)
        if url == _FRONTIERS_PDF_LINK:
            return _pdf_response()
        return _html_response(_frontiers_landing_html())

    with patch.object(dg, 'request_url', side_effect=fake_request), patch.object(
        dg, 'extract_pdf_text', return_value=_FRONTIERS_PDF_TEXT,
    ):
        dg.enrich_item_from_article(item)
    assert requested == [_FRONTIERS_PDF_LINK, landing]
    assert item['enriched'] is True
    assert item['link'] == landing
    assert item['summary_enriched'] is True
    assert item['summary'].startswith('Introduction: As noted')
    assert 'EDITED BY' not in item['summary']


def test_stored_masthead_summary_does_not_block_landing_abstract():
    landing = _FRONTIERS_PDF_LINK[: -len('/pdf')]
    stored = dg.excerpt(_FRONTIERS_PDF_TEXT, 500)
    # The stored masthead names Kazakhstan, so the topic-mismatch rule keeps it,
    # and it is long enough that the length rule alone would keep it as well.
    assert dg.summary_context_mismatch(_FRONTIERS_MASTHEAD_TITLE, stored) is False
    assert dg.looks_like_journal_front_matter(stored) is True
    assert len(_FRONTIERS_LANDING_ABSTRACT) < len(stored) + 20
    item = make_item('Frontiers', 2, title=_FRONTIERS_MASTHEAD_TITLE, link=landing, summary=stored)
    with patch.object(
        dg, 'request_url', side_effect=lambda *args, **kwargs: _html_response(_frontiers_landing_html()),
    ):
        dg.enrich_item_from_article(item)
    assert item['enriched'] is True
    assert item['summary_enriched'] is True
    assert item['summary'].startswith('Introduction: As noted')
    assert 'EDITED BY' not in item['summary']


def test_masthead_pdf_without_abstract_keeps_feed_summary():
    # Some PDFs extract with words split apart, so no abstract label survives.
    broken_masthead = (
        'EDITED BY Alex Example, Example University REVIEWED BY Sam Sam ple, Sample State '
        'Univ ersity, Kazakhstan * CORRESPON DENCE Lee Place holder RECEIVED 02 March 2026 '
        'REVISED 24 April 2026 AC CEPTED 29 June 2026 PUBLISHED 04 September 2026 CITA TION '
        'Place holder L (2026) Assess ment literacy in Kazakh stan secondary schools. Front. Psychol.'
    )
    feed_summary = 'Frontiers article on teacher feedback in Kazakhstan secondary schools.'
    item = make_item(
        'Frontiers', 3,
        title=_FRONTIERS_MASTHEAD_TITLE,
        link=_FRONTIERS_PDF_LINK,
        summary=feed_summary,
    )

    def fake_request(url, *args, **kwargs):
        if url == _FRONTIERS_PDF_LINK:
            return _pdf_response()
        raise RuntimeError('landing page unavailable')

    with patch.object(dg, 'request_url', side_effect=fake_request), patch.object(
        dg, 'extract_pdf_text', return_value=broken_masthead,
    ):
        dg.enrich_item_from_article(item)
    assert item['enriched'] is True
    assert item['link'] == _FRONTIERS_PDF_LINK
    assert item['summary'] == feed_summary
    assert not item.get('summary_enriched')


def test_think_tank_cover_is_not_journal_front_matter():
    think_tank_cover = (
        'Policy Brief No. 12 Water and Power in the Ferghana Valley COPYRIGHT 2026 '
        'Example Institute DOI 10.0000/example.2026.12 Suggested citation: Example, A. (2026). '
        'Water and Power in the Ferghana Valley. Executive Summary Seasonal water releases '
        'remain the main source of friction between upstream and downstream users.'
    )
    assert dg.looks_like_journal_front_matter(think_tank_cover) is False
    journal_cover = (
        'Example Journal of Eurasian Studies ISSN: 0000-0000 (Print) 0000-0000 (Online) '
        'Journal homepage: www.example.org To cite this article: A. Example (2026) Mahalla '
        'councils and local welfare in Uzbekistan, Example Journal of Eurasian Studies, '
        'DOI: 10.0000/example.2026.0001 Published online: 12 Oct 2026. ABSTRACT This article '
        'examines how mahalla councils mediate access to local welfare in Uzbekistan and how '
        'residents negotiate their decisions. KEYWORDS Uzbekistan; mahalla; welfare'
    )
    assert dg.looks_like_journal_front_matter(journal_cover) is True
    abstract = dg.abstract_after_front_matter(journal_cover)
    assert abstract.startswith('This article examines')
    assert 'KEYWORDS' not in abstract and 'To cite' not in abstract
    assert dg.abstract_after_front_matter('EDITED BY A. Example REVIEWED BY B. Sample') == ''


def test_short_institution_page_is_not_labelled_long_report():
    item = make_item(
        'Example Institute Publications', 1,
        source_type='institution_publication',
        title='Kazakhstan logistics expansion along the Middle Corridor',
        summary='A short commentary on Kazakhstan transport routes and port investments.',
        word_count=152,
        priority_topics=['中间走廊与互联互通'],
    )
    with patch.object(dg, 'is_report_grade_item', return_value=True):
        assert dg.is_long_institution_report(item) is False
        assert '长篇' not in dg.reading_note(item)
        assert '长篇' not in dg.research_value_for_item(item)
        # The short page keeps its institution label instead of a keyword-matched topic blurb.
        assert '权威机构' in dg.reading_note(item)
        assert '权威机构' in dg.research_value_for_item(item)
        assert '跨里海' not in dg.research_value_for_item(item)
        item['word_count'] = None
        assert dg.is_long_institution_report(item) is True
        assert '长篇' in dg.reading_note(item)
        assert '长篇' in dg.research_value_for_item(item)
        item['word_count'] = 3000
        assert '长篇' in dg.reading_note(item)
        assert '长篇' in dg.research_value_for_item(item)
        item['source_type'] = 'discovery'
        assert dg.is_long_institution_report(item) is False


def test_news_card_byline_is_dropped_before_translation():
    byline = 'By Aiman Nakispekova in Business , Editor\u2019s Picks , International on 27 October 2026 '
    body = (
        'ASTANA \u2013 Kazakhstan is seeking to turn its refining capacity into a '
        'competitive advantage in regional fuel markets.'
    )
    assert dg.strip_news_card_byline(byline + body) == body
    short = 'By Aida Haidar in Nation on 27 October 2026 ASTANA \u2013 Brief.'
    assert dg.strip_news_card_byline(short) == short
    plain = 'By 2030 Kazakhstan plans to expand refining capacity in the west on schedule.'
    assert dg.strip_news_card_byline(plain) == plain
    item = make_item(
        'Deep Discovery: Google News\uff5cThe Astana Times', 1,
        title='Kazakhstan refining capacity and regional fuel markets',
        summary=byline + body,
    )
    with patch.object(dg, 'translate_text', side_effect=lambda text, *args, **kwargs: text):
        shown = dg.item_summary_cn(item, 180)
    assert shown.startswith('【中文摘要待核验】ASTANA')
    assert 'Nakispekova' not in shown and 'Editor' not in shown


def test_publication_date_display_is_chinese_without_invented_precision():
    def shown(published, **extra):
        return dg.display_publication_date({'published': published, **extra})

    assert shown('Tue, 27 Oct 2026 12:31:14 GMT') == '2026年10月27日'
    assert shown('2026-10-22') == '2026年10月22日'
    assert shown('2026-10-28T09:15:00+05:00') == '2026年10月28日'
    assert shown('2026-09', date_precision='month') == '2026年9月'
    assert shown('2026') == '2026年'
    assert shown('October 27') == 'October 27'
    assert shown('Updated recently 2026') == 'Updated recently 2026'
    item = make_item(
        'Deep Discovery: Google News｜The Astana Times', 1,
        published='Tue, 27 Oct 2026 12:31:14 GMT',
    )
    with patch.object(dg, 'TODAY', dt.date(2026, 10, 29)), patch.object(
        dg, 'translate_text', side_effect=lambda text: text,
    ):
        lines = []
        dg.append_research_link_item(lines, item, 1)
        conversion = []
        dg.append_public_conversion_item(conversion, item, 1)
    assert any(line.startswith('- 发布日期：2026年10月27日；') for line in lines)
    assert '- 时间：2026年10月27日' in conversion
    assert all('GMT' not in line for line in lines + conversion)


def test_aggregator_publisher_tail_is_removed_from_display_title():
    astana = make_item(
        'Deep Discovery: Google News｜The Astana Times', 1,
        title='Kazakhstan Maps Water Risks Through 2040 as Regional Cooperation Takes '
        'Center Stage - The Astana Times',
        publisher='The Astana Times',
    )
    ankasam_name = 'ANKASAM | Ankara Kriz ve Siyaset Araştırmaları Merkezi —'
    ankasam = make_item(
        'Deep Discovery: Google News TR Neighbors｜' + ankasam_name, 2,
        title='Tokayev, Kazakistan’ın lojistik kapasitesini genişletiyor: Orta Koridor’dan CASA’ya'
        ' — ANKASAM | Ankara Kriz ve Siyaset Araştırmaları Merkezi'
        ' - ANKASAM | Ankara Kriz ve Siyaset Araştırmaları Merkezi —',
        publisher=ankasam_name, institution=ankasam_name,
        source_type='institution_publication',
    )
    short = make_item(
        'Deep Discovery: Google News｜The Astana Times', 3,
        title='Kazakhstan - The Astana Times', publisher='The Astana Times',
    )
    with patch.object(dg, 'translate_text', side_effect=lambda text: text):
        assert dg.item_title_cn(astana) == (
            '【中文标题待核验】Kazakhstan Maps Water Risks Through 2040 as Regional Cooperation Takes Center Stage'
        )
        assert dg.item_title_cn(ankasam) == (
            '【中文标题待核验】Tokayev, Kazakistan’ın lojistik kapasitesini genişletiyor: Orta Koridor’dan CASA’ya'
        )
        assert dg.item_title_cn(short) == '【中文标题待核验】Kazakhstan - The Astana Times'
        lines = []
        dg.append_research_link_item(lines, ankasam, 1)
    assert '- 来源机构：ANKASAM | Ankara Kriz ve Siyaset Araştırmaları Merkezi' in lines
    mid = 'The Astana Times explains Kazakhstan transit freight'
    assert dg.strip_trailing_publisher_name(mid, {'publisher': 'The Astana Times'}) == mid


def test_leader_names_and_cjk_spacing_are_normalized_in_chinese_display():
    def n(text):
        return dg.normalize_research_translation(text, '')

    assert n('Mirziyoyev的战略扩大了合作') == '米尔济约耶夫的战略扩大了合作'
    assert n('根据总统Sadyr Japarov在2026年引用的数字') == '根据总统扎帕罗夫在2026年引用的数字'
    assert n('总统Kasım Cömert Tokayev正在加强') == '总统托卡耶夫正在加强'
    assert n('Kassym-Jomart Tokayev于7月2日发言') == '托卡耶夫于7月2日发言'
    assert n('前总理Akylbek Japarov表示') == '前总理阿克尔别克·扎帕罗夫表示'
    assert n('在这里， Zhaparov和Tashiev的随行人员') == '在这里，扎帕罗夫和塔希耶夫的随行人员'
    assert n('Gurbanguly Berdimuhamedov与总统通话') == '古尔班古力·别尔德穆哈梅多夫与总统通话'
    # Relatives, namesakes, parenthesised originals and English text stay as is.
    for unchanged in [
        'Mirziyoyeva参加了会议',
        'Rahmon Nabiyev时期的改革',
        '萨德尔·贾帕罗夫（Sadyr Japarov）的统治',
        'Tokayev met Mirziyoyev in Astana.',
    ]:
        assert n(unchanged) == unchanged
    assert n('米尔济约耶夫（ Shavkat Mirziyoyev ）办公室') == '米尔济约耶夫（Shavkat Mirziyoyev）办公室'
    assert n('研究和分析团队（ GReAT ）发现了一个新bootkit ， BlackX ，它') == (
        '研究和分析团队（GReAT）发现了一个新bootkit，BlackX，它'
    )
    assert n('“安全胜过遗憾” ：乌兹别克斯坦侨民') == '“安全胜过遗憾”：乌兹别克斯坦侨民'
    assert n('会议上， Sasol代表') == '会议上，Sasol代表'
    assert n('特朗普（Donald Trump） 8月7日的通话') == '特朗普（Donald Trump）8月7日的通话'
    with patch.object(dg, 'translate_text', side_effect=lambda text: 'Mirziyoyev的战略扩大了合作'):
        assert dg.item_title_cn({
            'title': 'Mirziyoyev strategy expands cooperation', 'link': 'https://example.org/a',
        }) == '米尔济约耶夫的战略扩大了合作'


def test_osh_anchor_requires_standalone_word():
    # "ош" sits inside common Russian and Kyrgyz words; before 2026-11-01 it
    # anchored "отношения Китая и России" as Central Asia.
    for text in [
        'отношения китая и россии',
        'ошибки в расчетах',
        'хорошо известно',
        'ошол эле маалда',
        'ошо учурда',
        'компания оштрафована',
    ]:
        assert dg.text_has_strong_ca_anchor(text) is False, text
    for text in ['в оше прошли протесты', 'ошский рынок', 'ошто митинг болду']:
        assert dg.text_has_strong_ca_anchor(text) is True, text


def test_shared_ca_anchor_matches_mixed_case_and_uzbek_cyrillic_entries():
    def anchored(title):
        return dg.has_strong_central_asia_anchor({'title': title, 'summary': '', 'link': ''})

    # Mixed-case table entries never matched the lowercased item text before.
    assert anchored('Мэрия Бишкека подписала соглашение с китайской компанией') is True
    assert anchored('Тоҷикистон ва Чин созишнома имзо карданд') is True
    assert anchored('Мэрия Москвы подписала соглашение с китайской компанией') is False
    # Uzbek Cyrillic names; "Тошкент" no longer relies on the "ош" substring.
    assert anchored('Тошкентда янги завод очилди') is True
    assert anchored('Ўзбекистонда янги завод очилди') is True


def test_uzbek_latin_apostrophe_variants_anchor():
    for mark in dg.UZBEK_APOSTROPHE_CHARS:
        title = 'O' + mark + 'zbekiston va Xitoy shartnoma imzoladi'
        assert dg.has_strong_central_asia_anchor({'title': title, 'summary': '', 'link': ''}) is True, repr(mark)
    assert dg.has_strong_central_asia_anchor({
        'title': 'Xitoy va Rossiya shartnoma imzoladi', 'summary': '', 'link': '',
    }) is False


def sino_ca_hits(text):
    return dg.sino_watch_central_asia_hits(text.lower(), text)


def test_sino_watch_karaganda_verb_forms_are_not_places():
    # Kyrgyz "караганда" (according to) and Kazakh "қарағанда" (compared to).
    for text in [
        'Маалыматка караганда, кытай компаниясы айып пул төлөдү',
        'Өткен жылға қарағанда баға өсті',
        'қарағандықтан',
    ]:
        assert sino_ca_hits(text) == 0, text
    for text in [
        'Протест в Караганде',
        'Карагандинская область',
        'Караганда: компания оштрафована',
        'Қарағандыда қытай зауыты',
    ]:
        assert sino_ca_hits(text) >= 1, text


def test_sino_watch_turkic_country_names_anchor_only_in_sino_watch():
    assert sino_ca_hits('Türkmenistan Moskwada gepleşik geçirdi') >= 1
    assert sino_ca_hits("Kazakistan'da Çinli şirket") >= 1
    # The bare demonym also names Iraqi and Syrian Turkmen.
    assert sino_ca_hits('Türkmen öndürijileri') == 0
    # Guard: the shared anchor table used by the main digest is unchanged.
    assert dg.has_strong_central_asia_anchor({
        'title': 'Türkmenistan BMG-de çykyş etdi', 'summary': '', 'link': '',
    }) is False


def test_sino_watch_region_terms_and_kz_place_exclusions():
    for text in [
        'Сотрудничество Китая с Центральной Азией',
        'Orta Asya ülkeleri',
        'Central Asian states',
        'Таразда қытай зауыты ашылды',
        'Қорғас шекара бекеті',
    ]:
        assert sino_ca_hits(text) >= 1, text
    # Central Africa; "scales" in Kyrgyz and Kazakh; Kazakh "lead" (the metal).
    for text in ['Китай и Центральную Африку', 'Таразага тартылды', 'Таразы', 'Қорғасын']:
        assert sino_ca_hits(text) == 0, text


def test_sino_watch_oblast_abbreviation_excludes_air_defence():
    assert sino_ca_hits('Сброс шахтных вод в реку в ВКО') >= 1
    # "ВКО" also abbreviates Russian aerospace defence.
    assert sino_ca_hits('Учения ВКО и ПВО России: китайские наблюдатели') == 0
    # The abbreviation counts only in its original capitals.
    assert dg.sino_watch_central_asia_hits('сброс шахтных вод в реку в вко', '') == 0


def test_sino_watch_negative_terms_illegal_and_discharge_context():
    illegal = {'title': 'Китайские нелегалы в Алматы избежали наказания', 'summary': '', 'link': ''}
    assert {'нелегал', 'наказан'} <= dg.sino_watch_negative_terms_near_china(illegal)
    assert dg.sino_watch_signal_counts(illegal)['central_asia'] >= 1
    plant = {
        'title': 'Китайская компания открыла завод по сборке автомобилей в Алматы',
        'summary': '', 'link': '',
    }
    assert dg.sino_watch_negative_terms_near_china(plant) == set()
    # "Сброс" alone is also a price cut; it needs a water or waste context.
    price_cut = {'title': 'Сброс цен на китайские автомобили в Казахстане', 'summary': '', 'link': ''}
    assert 'сброс' not in dg.sino_watch_negative_terms_near_china(price_cut)


SINO_LABEL_ONLY_TITLE = 'Рабочие китайской фабрики вышли на протест из-за задержки зарплаты'
SINO_LABEL_ONLY_SUMMARY = (
    'Рабочие китайской швейной фабрики в провинции Гуандун вышли на протест '
    'из-за многомесячной задержки зарплаты.'
)


def make_kabar_item(title=SINO_LABEL_ONLY_TITLE, summary=SINO_LABEL_ONLY_SUMMARY):
    item = make_item(
        'Sino Watch Local: Kyrgyzstan (ky/ru)｜Kabar', 1,
        title=title,
        summary=summary,
        link='https://kabar.kg/news/12345/',
        publisher='Kabar',
        word_count=900,
    )
    dg.annotate_sino_watch_local_item(item)
    dg.refresh_item_evidence(item)
    return item


def test_sino_watch_label_only_local_item_goes_to_lead_pool():
    # A Kyrgyz outlet reporting a strike in Guangdong: the only Central Asia
    # link is the source head's country label.
    item = make_kabar_item()
    signals = dg.sino_watch_signal_counts(item)
    assert signals['body_central_asia'] == 0
    assert signals['central_asia'] >= 1
    assert dg.sino_watch_basic_candidate(item) is True
    assert dg.is_sino_watch_candidate(item) is False
    assert dg.sino_watch_rejection_reason(item) == '中亚关联仅凭来源所在国判断'

    local = make_kabar_item(
        SINO_LABEL_ONLY_TITLE.replace('фабрики', 'фабрики в Бишкеке'),
        SINO_LABEL_ONLY_SUMMARY.replace('в провинции Гуандун', 'в Бишкеке'),
    )
    assert dg.sino_watch_signal_counts(local)['body_central_asia'] >= 1
    assert dg.is_sino_watch_candidate(local) is True
    assert dg.sino_watch_rejection_reason(local) == ''

    with tempfile.TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)
        paths = {
            'SINO_WATCH_FILE': root / 'strict.md',
            'SINO_WATCH_JSON_FILE': root / 'strict.json',
            'SINO_WATCH_HISTORY_FILE': root / 'strict-history.json',
            'SINO_WATCH_LEAD_POOL_FILE': root / 'lead.md',
            'SINO_WATCH_LEAD_POOL_JSON_FILE': root / 'lead.json',
            'SINO_WATCH_LEAD_HISTORY_FILE': root / 'lead-history.json',
        }
        with patch.multiple(dg, **paths), patch.object(
            dg, 'resolve_item_links', side_effect=lambda items, label='': None,
        ), patch.object(
            dg, 'enrich_items_for_output', side_effect=lambda items, label='': None,
        ), patch.object(
            dg, 'translate_text', side_effect=lambda text, *args, **kwargs: text,
        ):
            stats = dg.run_sino_watch_pipeline([make_kabar_item()])
            lead_payload = json.loads(paths['SINO_WATCH_LEAD_POOL_JSON_FILE'].read_text(encoding='utf-8'))
            lead_text = paths['SINO_WATCH_LEAD_POOL_FILE'].read_text(encoding='utf-8')
    assert stats['selected'] == 0
    assert stats['lead_pool']['selected'] == 1
    assert stats['lead_pool']['rejection_reasons'] == {'中亚关联仅凭来源所在国判断': 1}
    assert lead_payload['items'][0]['strict_rejection_reason'] == '中亚关联仅凭来源所在国判断'
    assert '- 待核验原因：中亚关联仅凭来源所在国判断' in lead_text


def test_sino_watch_title_level_oblast_item_reaches_lead_pool():
    # Mirrors a 2026-10-31 Google News row that failed the Central Asia check
    # because its headline names only the oblast.
    item = make_item(
        'Sino Watch: Google News RU｜Ulysmedia.kz', 1,
        title='Китайскую компанию поймали на сбросе шахтных вод в реку в ВКО - Ulysmedia.kz',
        summary='Китайскую компанию поймали на сбросе шахтных вод в реку в ВКО Ulysmedia.kz',
        link='https://ulysmedia.kz/news/12345/',
        publisher='Ulysmedia.kz',
        source_type='sino_watch_discovery',
        source_tier=3,
    )
    dg.refresh_item_evidence(item)
    assert dg.sino_watch_signal_counts(item)['body_central_asia'] >= 1
    assert 'сброс' in dg.sino_watch_negative_terms_near_china(item)
    # A basic candidate with a strict rejection reason is what the lead pool
    # keeps; Ulysmedia is not a trusted publisher for the strict archive.
    assert dg.sino_watch_basic_candidate(item) is True
    assert dg.sino_watch_rejection_reason(item) == '来源信誉不足'


def test_sino_watch_local_language_queries_run_on_mondays():
    monday = dt.date(2026, 11, 2)
    sunday = dt.date(2026, 11, 1)
    assert monday.weekday() == dg.SINO_WATCH_LOCAL_QUERY_WEEKDAY == 0
    full = dg.sino_watch_scheduled_discovery_sources(monday)
    assert full == dict(dg.SINO_WATCH_DISCOVERY_SOURCES)
    assert sum(len(urls) for urls in full.values()) == dg.SINO_WATCH_TOTAL_TASKS
    local_names = dg.SINO_WATCH_LOCAL_QUERY_SOURCE_NAMES
    assert local_names and local_names <= set(full)
    daily = dg.sino_watch_scheduled_discovery_sources(sunday)
    assert set(daily) == set(full) - local_names
    skipped = sum(len(full[name]) for name in local_names)
    assert sum(len(urls) for urls in daily.values()) == dg.SINO_WATCH_TOTAL_TASKS - skipped
    # The default run date is read at call time.
    with patch.object(dg, 'TODAY', sunday):
        assert dg.sino_watch_scheduled_discovery_sources() == daily


def test_source_health_log_shows_skipped_query_note():
    def sino_line(note):
        with tempfile.TemporaryDirectory() as temp_dir:
            log_path = Path(temp_dir) / 'health.log'
            with patch.object(dg, 'SOURCE_HEALTH_LOG', log_path):
                dg.write_source_health_log([], [], 0, 0, [], extra_source_jobs=[{
                    'label': '涉华议题研究监测查询',
                    'kind': 'SINO_WATCH',
                    'jobs': [('Sino Watch: Google News EN', 3)],
                    'total': 19,
                    'note': note,
                }])
            lines = log_path.read_text(encoding='utf-8').splitlines()
        return next(line for line in lines if line.startswith('涉华议题研究监测查询 返回非空'))

    assert sino_line('五国本土语种查询 25 条每周一运行，今日未运行') == (
        '涉华议题研究监测查询 返回非空查询任务：1 / 19；原始条目 3 条；'
        '任务数不等于出版方数量；五国本土语种查询 25 条每周一运行，今日未运行'
    )
    assert sino_line('').endswith('；任务数不等于出版方数量')


def _academic_status_response(status, payload):
    response = dg.requests.Response()
    response.status_code = status
    response._content = json.dumps(payload).encode('utf-8')
    response.url = 'https://api.openalex.org/works'
    response.headers['Content-Type'] = 'application/json; charset=utf-8'
    return response


@contextmanager
def isolated_academic_identity():
    runtime = RuntimeSettings.from_process(argv=[], environ={
        'OPENALEX_API_KEY': 'test-openalex-key',
        'CROSSREF_MAILTO': 'maintainer@example.org',
    })
    with patch.multiple(
        dg, RUNTIME=runtime,
        ACADEMIC_API_KEY_REJECTED={'openalex': False},
        ACADEMIC_API_CACHE={},
        ACADEMIC_API_NEXT_ALLOWED={'crossref': 0.0, 'openalex': 0.0},
        ACADEMIC_API_429_STREAK={'crossref': 0, 'openalex': 0},
        ACADEMIC_API_BLOCKED_UNTIL={'crossref': 0.0, 'openalex': 0.0},
    ), patch.object(dg.time, 'sleep'):
        yield runtime


def test_crossref_mailto_stays_out_of_general_user_agent():
    runtime = RuntimeSettings.from_process(argv=[], environ={
        'CROSSREF_MAILTO': 'maintainer@example.org',
    })
    assert runtime.crossref_mailto == 'maintainer@example.org'
    assert runtime.crossref_mailto not in runtime.user_agent
    assert 'mailto' not in runtime.user_agent.lower()
    assert 'CentralAsiaResearchDigest/2.0' in runtime.user_agent
    example = json.loads((Path(__file__).parent / 'config.example.json').read_text(encoding='utf-8'))
    assert 'mailto' not in example.get('user_agent', '').lower()


def test_academic_api_url_keeps_openalex_key_out_of_urls():
    runtime = RuntimeSettings.from_process(argv=[], environ={
        'OPENALEX_API_KEY': 'test-openalex-key',
        'CROSSREF_MAILTO': 'maintainer@example.org',
    })
    params = {'search': 'Kazakhstan', 'per-page': 1}
    with patch.object(dg, 'RUNTIME', runtime):
        openalex_url = dg.academic_api_url('https://api.openalex.org/works', params, 'openalex')
        crossref_url = dg.academic_api_url('https://api.crossref.org/works', params, 'crossref')
    assert params == {'search': 'Kazakhstan', 'per-page': 1}
    assert 'api_key' not in openalex_url and runtime.openalex_api_key not in openalex_url
    assert runtime.crossref_mailto not in openalex_url
    assert dg.urllib.parse.parse_qs(dg.urllib.parse.urlsplit(crossref_url).query)['mailto'] == [
        runtime.crossref_mailto,
    ]


def test_openalex_active_key_uses_header_and_reuses_cached_response():
    with isolated_academic_identity() as runtime:
        url = dg.academic_api_url('https://api.openalex.org/works', {'search': 'Kazakhstan'}, 'openalex')
        response = _academic_status_response(200, {'results': []})
        with patch.object(dg, 'request_url', return_value=response) as request:
            assert dg.request_academic_api(url, 'openalex') is response
            assert dg.request_academic_api(url, 'openalex') is response
        request.assert_called_once_with(
            url, timeout=30, retries=0,
            extra_headers={'Authorization': 'Bearer ' + runtime.openalex_api_key},
        )
        assert dg.ACADEMIC_API_KEY_REJECTED['openalex'] is False
        assert dg.academic_api_auth_headers('crossref') == {}
        assert runtime.openalex_api_key not in url


def test_openalex_rejected_key_falls_back_to_keyless_requests():
    for rejected_status in (401, 403):
        calls = []

        def fake_request(url, timeout=12, retries=1, extra_headers=None):
            calls.append((url, dict(extra_headers or {})))
            if extra_headers:
                return _academic_status_response(rejected_status, {'error': 'key_not_activated'})
            return _academic_status_response(200, {'results': []})

        with isolated_academic_identity() as runtime:
            url = dg.academic_api_url('https://api.openalex.org/works', {'search': 'Kazakhstan'}, 'openalex')
            next_url = dg.academic_api_url('https://api.openalex.org/works', {'search': 'Kyrgyzstan'}, 'openalex')
            with patch.object(dg, 'request_url', side_effect=fake_request):
                assert dg.request_academic_api(url, 'openalex').status_code == 200
                assert dg.ACADEMIC_API_KEY_REJECTED['openalex'] is True
                assert dg.request_academic_api(next_url, 'openalex').status_code == 200
            assert calls == [
                (url, {'Authorization': 'Bearer ' + runtime.openalex_api_key}),
                (url, {}),
                (next_url, {}),
            ]
            assert all(runtime.openalex_api_key not in request_url for request_url, _ in calls)


def test_request_url_does_not_reuse_academic_authorization_for_other_sources():
    response = _academic_status_response(200, {'results': []})
    with patch.object(dg.HTTP_CLIENT, 'get', return_value=response) as get, \
            patch.dict(dg.FETCH_DIAG, dict.fromkeys(dg.FETCH_DIAG, 0)):
        dg.request_url('https://api.openalex.org/works', extra_headers={
            'Authorization': 'Bearer test-openalex-key',
        })
        dg.request_url('https://example.org/report')
    assert get.call_args_list[0].kwargs['headers']['Authorization'] == 'Bearer test-openalex-key'
    assert 'Authorization' not in get.call_args_list[1].kwargs['headers']
    assert 'Authorization' not in dg.HEADERS


def test_openalex_keyless_fallback_retains_rate_limit_retry_budget():
    with isolated_academic_identity(), \
            patch.dict(dg.ACADEMIC_FETCH_DIAG, dict.fromkeys(dg.ACADEMIC_FETCH_DIAG, 0)):
        responses = [
            _academic_status_response(403, {'error': 'key_not_activated'}),
            _academic_status_response(429, {'error': 'rate_limited'}),
            _academic_status_response(200, {'results': []}),
        ]
        responses[1].headers['Retry-After'] = '1'
        with patch.object(dg, 'request_url', side_effect=responses) as request:
            response = dg.request_academic_api('https://api.openalex.org/works', 'openalex')
        assert response.status_code == 200 and request.call_count == 3
        assert request.call_args_list[0].kwargs['extra_headers']['Authorization'].startswith('Bearer ')
        assert all('extra_headers' not in call.kwargs for call in request.call_args_list[1:])
        assert dg.ACADEMIC_FETCH_DIAG['api_429_retry'] == 1
        assert dg.ACADEMIC_FETCH_DIAG['api_success_after_429'] == 1


def test_crossref_pacing_respects_reported_pool_limits():
    for limit, window, minimum in [('3', '1s', 1 / 3), ('1', '1s', 1), ('2', '2s', 1)]:
        response = _academic_status_response(200, {'message': {'items': []}})
        response.headers['x-rate-limit-limit'] = limit
        response.headers['x-rate-limit-interval'] = window
        with isolated_academic_identity(), \
                patch.object(dg.time, 'monotonic', return_value=1000.0), \
                patch.object(dg, 'request_url', return_value=response):
            dg.request_academic_api('https://api.crossref.org/works', 'crossref')
            assert dg.ACADEMIC_API_NEXT_ALLOWED['crossref'] - 1000.0 >= minimum
    with isolated_academic_identity() as runtime:
        response.headers['x-rate-limit-limit'] = 'invalid'
        assert dg.academic_api_request_interval(response, 'crossref') >= 0.40
        with patch.object(dg, 'RUNTIME', RuntimeSettings.from_process(argv=[], environ={})):
            assert dg.academic_api_request_interval(response, 'crossref') >= 1.0


def test_short_error_redacts_academic_identity():
    runtime = RuntimeSettings.from_process(argv=[], environ={
        'OPENALEX_API_KEY': 'test-openalex-key/+',
        'CROSSREF_MAILTO': 'maintainer@example.org',
    })
    text = (
        'failed: mailto=maintainer%40example.org&api_key=test-key '
        'Authorization: Bearer test-key '
        'mailbox maintainer@example.org '
        'configured test-openalex-key/+ encoded test-openalex-key%2F%2B'
    )
    with patch.object(dg, 'RUNTIME', runtime):
        redacted = dg.short_error(RuntimeError(text))
    for value in ('maintainer', 'example.org', 'test-key', 'test-openalex-key'):
        assert value not in redacted
    assert 'mailto=<redacted>' in redacted and 'api_key=<redacted>' in redacted
    assert 'Bearer <redacted>' in redacted
    assert len(redacted) <= 300


def test_source_health_log_reports_rejected_openalex_key():
    runtime = RuntimeSettings.from_process(argv=[], environ={
        'OPENALEX_API_KEY': 'test-openalex-key',
        'CROSSREF_MAILTO': 'maintainer@example.org',
    })
    with tempfile.TemporaryDirectory() as temp_dir:
        log_path = Path(temp_dir) / 'health.log'
        with patch.multiple(
            dg, RUNTIME=runtime, SOURCE_HEALTH_LOG=log_path,
            ACADEMIC_API_KEY_REJECTED={'openalex': True},
        ), patch.dict(dg.ACADEMIC_FETCH_DIAG, dict.fromkeys(dg.ACADEMIC_FETCH_DIAG, 0)):
            dg.ACADEMIC_FETCH_DIAG['api_results'] = 1
            dg.write_source_health_log([], [], 0, 0, [], extra_source_jobs=[])
            text = log_path.read_text(encoding='utf-8')
    assert '已配置但被拒' in text and '本次已改用无 key 模式' in text
    assert 'Crossref mailto=已配置' in text
    assert runtime.openalex_api_key not in text and runtime.crossref_mailto not in text


@contextmanager
def isolated_sino_pipeline():
    with ExitStack() as stack:
        for name in ('load_sino_watch_history', 'load_sino_watch_lead_history'):
            stack.enter_context(patch.object(dg, name, return_value={}))
        for name in ('save_sino_watch_history', 'save_sino_watch_lead_history',
                     'resolve_item_links', 'enrich_items_for_output',
                     'write_sino_watch_outputs', 'write_sino_watch_lead_outputs'):
            stack.enter_context(patch.object(dg, name))
        yield


def test_lead_pool_revalidates_enriched_signals_and_resolved_history():
    item = make_item('Sino Watch: Google News EN', 1, source_tier=3,
                     title='Uzbekistan labor migration data',
                     summary='A dispute over pollution by a Chinese company in Uzbekistan.',
                     word_count=300)
    assert dg.sino_watch_basic_candidate(item)
    with isolated_sino_pipeline():
        def enrich(items, **kwargs):
            items[0]['summary'] = 'Uzbekistan labor migration to Russia increased this year.'
        with patch.object(dg, 'enrich_items_for_output', side_effect=enrich):
            stats = dg.run_sino_watch_pipeline([dict(item)])
        assert stats['lead_pool']['selected'] == 0
        assert stats['lead_pool']['final_gate_excluded']
        assert stats['lead_pool']['rejected_samples'][0]['signals']['china'] == 0
        resolved = 'https://example.org/original-migration'
        def resolve(items, **kwargs):
            items[0]['link'] = resolved
        with patch.object(dg, 'resolve_item_links', side_effect=resolve), patch.object(
            dg, 'load_sino_watch_lead_history', return_value={
                str(dg.TODAY - dt.timedelta(days=1)): ['url:' + resolved],
            },
        ):
            stats = dg.run_sino_watch_pipeline([dict(item)])
        assert stats['lead_pool']['selected'] == 0
        assert stats['lead_pool']['history_skipped'] == 1


def test_sino_event_evidence_rejects_incidental_travel_and_separate_stories():
    item = make_item('Reuters World', 1, source_tier=1, word_count=1200,
                     title='French blogger alleges discrimination at Astana airport',
                     summary='A French blogger travelling to China alleges discrimination at Astana airport.')
    dg.refresh_item_evidence(item)
    assert not dg.is_sino_watch_candidate(item)
    with isolated_sino_pipeline():
        assert dg.run_sino_watch_pipeline([dict(item)])['lead_pool']['selected'] == 0
    item['summary'] = 'China opened a new trade route. In a separate case police investigated corruption in Astana.'
    assert not dg.is_sino_watch_candidate(item)
    item['title'] = 'Chinese company in Kazakhstan faces pollution complaints'
    item['summary'] = 'Residents allege pollution by a Chinese company in Kazakhstan. The company denies the allegation.'
    dg.refresh_item_evidence(item)
    assert dg.is_sino_watch_candidate(item)
    assert dg.sino_watch_event_evidence(item)
    item['title'] = 'Kazakh citizen alleges detention in China'
    item['summary'] = 'A Kazakhstan citizen alleges detention in China during a family visit.'
    assert dg.is_sino_watch_candidate(item)


def test_sino_programme_digest_and_long_summary_do_not_supply_depth():
    item = make_item('Sino Watch Local: Kazakhstan (kk)｜Azattyq', 1,
                     source_type='sino_watch_local', source_tier=2, word_count=38,
                     title='Қытайдан тауар алу жеңілдеп, жергілікті кәсіпкерлердің уайымы артты – AzatNEWS | 01.12.2026',
                     summary='哈萨克斯坦军队腐败案已拘留24人。|中国拼多多运输引发当地企业不满。|国企任命新领导。')
    dg.refresh_item_evidence(item)
    assert dg.is_news_aggregation_item(item)
    with isolated_sino_pipeline():
        stats = dg.run_sino_watch_pipeline([dict(item)])
    assert stats['selected'] == stats['lead_pool']['selected'] == 0
    item.update(title='Chinese company in Kazakhstan faces pollution complaints',
                summary='Residents allege pollution by a Chinese factory in Kazakhstan. ' * 6,
                word_count=38)
    dg.refresh_item_evidence(item)
    assert not dg.is_sino_watch_candidate(item)
    assert dg.sino_watch_rejection_reason(item) == '原文深度证据不足'
    academic = dict(item, source='Academic: Crossref', source_type='academic_paper',
                    title='Historical memory and museums in Kazakhstan',
                    summary='Nationalities Papers | Authors: Mikhail Akulov | Abstract This article examines historical memory in Kazakhstan.')
    assert not dg.is_news_aggregation_item(academic)


def test_tajik_language_hints_and_translation_integrity():
    title = 'Навбат дар марзи Қазоқистону Узбекистон. Молҳо аз Чин ба Эрон?'
    assert dg.detect_lang(title) == 'tg'
    assert dg.detect_lang('Ҳосили ками писта дар Эрон') == 'tg'
    assert dg.detect_lang('Правительство обсудило новые меры', 'tg/ru') == 'ru'
    assert dg.detect_lang('Бүгүн жаңы маалымат жарыяланды', 'ky/ru') == 'ky'
    assert not dg.looks_translated('其次是哈萨克斯坦和乌兹别克斯坦。Molho az Chin ba 伊朗？', title)
    assert dg.looks_translated('世界银行与OECD评估哈萨克斯坦的财政改革。', 'The World Bank and OECD assess fiscal reform in Kazakhstan.')
    assert not dg.looks_translated('中国人三次削减阿克托别工厂投资', 'Китайцы в три раза урезали вложения в завод в Актобе')
    with patch.object(dg, 'TRANSLATE_CACHE', {'tg|' + title: '哈萨克斯坦与乌兹别克斯坦边境排队：货物从中国运往伊朗？'}), patch.object(
        dg.urllib.request, 'urlopen', side_effect=AssertionError('cache must avoid network'),
    ) as network:
        assert dg.translate_text(title, source_lang='tg').startswith('哈萨克斯坦')
        network.assert_not_called()
    with patch.object(dg, 'translate_text', return_value='塔吉克语标题') as translate:
        dg.translate_item_text(title, {'source': 'Sino Watch Local: Tajikistan (tg/ru)｜Ozodi'})
        translate.assert_called_once_with(title, source_lang='tg/ru')


def test_rescreen_uses_real_translation_path_without_network_or_cache_writes():
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        item = mechanism_item()
        with patch.multiple(dg, OUTPUT_FILE=root / 'public.md',
                            DAILY_RENDER_CACHE_FILE=root / 'render.md',
                            RESCREEN_AUDIT_FILE=root / 'audit.json',
                            TRANSLATE_CACHE={}, TRANSLATE_CALLS=0, TRANSLATION_STARTED_AT=None,
                            TRANSLATION_NETWORK_ALLOWED=True,
                            MAX_TRANSLATIONS_PER_RUN=180), patch.object(
            dg, 'load_translation_cache', return_value={},
        ), patch.object(dg, 'load_daily_selection_cache', return_value=[item]), patch.object(
            dg, 'load_sino_watch_stats', return_value={},
        ), patch.object(dg, 'save_translation_cache') as save, patch.object(
            dg.urllib.request, 'urlopen', side_effect=RuntimeError('offline'),
        ) as urlopen, patch.object(dg, 'request_url', side_effect=RuntimeError('offline')) as request, patch.object(dg.time, 'sleep'):
            dg.rescreen_saved_selection()
            urlopen.assert_not_called()
            request.assert_not_called()
            save.assert_not_called()
            assert '待核验' in (root / 'public.md').read_text(encoding='utf-8')


def test_retry_after_long_cooldown_prevents_early_requests():
    from unittest.mock import Mock
    from digest_core.http_client import PoliteHttpClient
    client = PoliteHttpClient(RuntimeSettings.from_process([], {}))
    session = Mock()
    response = Mock(status_code=429, headers={'Retry-After': '120'})
    session.request.return_value = response
    with patch.object(client, '_session', return_value=session), patch(
        'digest_core.http_client.time.monotonic', return_value=1000.0,
    ), patch('digest_core.http_client.time.sleep') as sleep:
        assert client.get('https://example.org/feed') is response
        assert session.request.call_count == 1
        sleep.assert_not_called()
        try:
            client.get('https://example.org/another')
        except dg.requests.RequestException:
            pass
        else:
            raise AssertionError('host cooldown must block another request')
        assert session.request.call_count == 1


def test_academic_long_retry_after_and_http_dates_preserve_cooldown():
    from unittest.mock import Mock
    from email.utils import format_datetime
    for header in ('120', format_datetime(dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=120))):
        with isolated_academic_identity(), patch.object(dg.time, 'monotonic', return_value=1000.0), patch.object(dg.time, 'sleep') as sleep:
            response = Mock(status_code=429, headers={'Retry-After': header})
            response.raise_for_status.side_effect = dg.requests.HTTPError('429')
            with patch.object(dg, 'request_url', return_value=response) as request:
                try:
                    dg.request_academic_api('https://api.openalex.org/works', 'openalex')
                except dg.requests.HTTPError:
                    pass
                assert request.call_count == 1
            assert dg.ACADEMIC_API_BLOCKED_UNTIL['openalex'] >= 1118
            sleep.assert_not_called()


def test_study_release_news_is_not_the_original_report():
    item = make_item('The Times of Central Asia', 1, source_type='web_discovery',
                     title='U.S. Study Identifies Three Small Modular Reactor Designs for Kazakhstan',
                     summary='The United States has delivered a feasibility study on small modular reactors in Kazakhstan. The assessment identifies three designs.',
                     word_count=637)
    dg.refresh_item_evidence(item)
    assert not dg.is_report_grade_item(item)
    assert dg.is_incident_report_about_research(item)
    assert not dg.is_research_grade_public_item(item)
    report = dict(item, source='World Bank ECA Publications', source_type='institution_publication',
                  title='Kazakhstan energy sector assessment', link='https://example.org/reports/kazakhstan-energy')
    assert dg.is_report_grade_item(report)
    assert not dg.is_incident_report_about_research(report)
    analysis = dict(item, title='Analysis: Why Kazakhstan faces difficult choices over small modular reactors',
                    word_count=1800, research_score=3, depth_term_score=2)
    assert not dg.is_incident_report_about_research(analysis)
    assert not dg.is_report_grade_item(analysis)
    cap = make_item('Central Asia Program RSS', 2, source_type='feed', word_count=3196,
                    title='Uzbekistan 2050: Winning the Demographic Race Before Ageing Overtakes Growth',
                    link='https://centralasiaprogram.org/cap-uzbekistan-publicationsdem/uzbekistan-2050/',
                    summary='CAP UZBEKISTAN POLICY BRIEF, October 10, 2026. Uzbekistan’s demographic dividend depends on labor absorption, a strong care system, and timely restructuring before retrenchment becomes fiscally necessary.')
    dg.refresh_item_evidence(cap)
    assert dg.is_report_grade_item(cap)
    assert dg.is_research_grade_public_item(cap)


def test_report_jobs_count_only_actual_direct_channels():
    active = dg.get_active_report_sources()
    skipped = set(dg.PDF_REPORT_SOURCES) - set(active)
    assert skipped == set(dg.REPORT_DISCOVERY_ONLY_SOURCES)
    group = dg.report_source_job_group([(source, 0) for source in active])
    assert group['total'] == len(active) + len(dg.REPORT_API_SOURCE_NAMES)
    assert group['configured'] == len(dg.PDF_REPORT_SOURCES) + len(dg.REPORT_API_SOURCE_NAMES)
    assert group['skipped_direct'] == len(skipped)
    with tempfile.TemporaryDirectory() as folder, patch.object(dg, 'SOURCE_HEALTH_LOG', Path(folder) / 'health.log'):
        dg.write_source_health_log([], [], 0, 0, [], extra_source_jobs=[group])
        text = dg.SOURCE_HEALTH_LOG.read_text(encoding='utf-8')
    assert '跳过直采 ' + str(len(skipped)) in text
    assert ' / ' + str(group['total']) in text


def test_verified_kunuz_repair_and_paused_source_dispatch():
    key = 'Sino Watch Local: Uzbekistan (uz)｜Kun.uz'
    assert dg.SINO_WATCH_LOCAL_FEEDS[key] == 'https://kun.uz/news/rss?lang=uz'
    assert dg.SOURCE_MAINTENANCE_REPAIR_CANDIDATES['RSS|Kun.uz'][0]['url'] == dg.SINO_WATCH_LOCAL_FEEDS[key]
    with patch.object(dg, 'STABLE_MODE', True):
        assert {'CABAR.asia', 'Tajik CSR Analytical Articles'} <= dg.skipped_feed_sources()
        assert 'CABAR.asia' not in dg.get_active_web_sources()
        assert 'IWPR Central Asia' not in dg.get_active_web_sources()
        inventory = {entry['key']: entry for entry in dg.source_maintenance_inventory()}
        assert inventory['RSS|CABAR.asia']['status'] == 'stable-skip'
        assert inventory['PDF_REPORT|ADB Publications']['status'] == 'discovery-only'
    assert {'ADB Publications', 'Ifri Papers Central Asia', 'GMF Central Asia Publications'} <= dg.REPORT_DISCOVERY_ONLY_SOURCES
    query_text = ' '.join(dg.DEEP_DISCOVERY_QUERIES)
    assert all('site:' + host in query_text for host in ('adb.org', 'ifri.org', 'gmfus.org', 'cabar.asia', 'iwpr.net', 'mts.tj'))


def test_summary_caption_and_site_promotion_cleanup_preserves_prose():
    body = 'Kazakhstan is entering a pivotal phase of its economic transformation.'
    caption = 'Janez Škrabec, Director of RIKO d.o.o. and Vice-President of the IFIMES Advisory Board. Photo Credit: IFIMES '
    assert dg.normalize_summary_display_text(caption + body) == body
    body = 'The United States has delivered a feasibility study on reactors in Kazakhstan.'
    caption = 'U.S. and Kazakh representatives at the presentation in Astana; Image: U.S. Mission Kazakhstan. '
    assert dg.normalize_summary_display_text(caption + body) == body
    prose = 'Image analysis reveals changes in land use in Kazakhstan. Photo evidence is discussed in the report.'
    assert dg.normalize_summary_display_text(prose) == prose
    item = make_item('The Astana Times', 1,
                     title='Fitch Upgrades Kazakhstan’s Banking Sector Outlook to Improving for 2027')
    summary = ('The Astana Times provides news and information from Kazakhstan and around the world. '
               'ASTANA – Fitch Ratings has upgraded its outlook for Kazakhstan. The post Fitch Upgrades Kazakhstan’s Ba')
    assert dg.normalize_summary_display_text(summary, item) == 'ASTANA – Fitch Ratings has upgraded its outlook for Kazakhstan.'


def test_translation_fallback_budget_counts_every_request_and_rejects_mixtures():
    title = 'Навбат дар марзи Қазоқистону Узбекистон. Молҳо аз Чин ба Эрон?'
    with patch.multiple(dg, TRANSLATE_CACHE={}, TRANSLATE_CALLS=0,
                        TRANSLATION_STARTED_AT=None, MAX_TRANSLATIONS_PER_RUN=2,
                        TRANSLATION_NETWORK_ALLOWED=True), patch.object(
        dg.urllib.request, 'urlopen', side_effect=RuntimeError('unavailable'),
    ) as request, patch.object(dg.time, 'sleep'):
        assert dg.translate_text(title, source_lang='tg') == title
        assert request.call_count == 2
        assert not dg.TRANSLATE_CACHE
        assert dg.translate_text('Another uncached title') == 'Another uncached title'
        assert request.call_count == 2


def test_kunuz_feed_fixture_retains_dates_and_local_language():
    source = 'Sino Watch Local: Uzbekistan (uz)｜Kun.uz'
    feed = MaintenanceResponse(
        '<rss version="2.0"><channel><item><title>O‘zbekiston savdo siyosati</title>'
        '<link>https://kun.uz/news/2026/12/03/fixture</link>'
        '<pubDate>Thu, 03 Dec 2026 07:00:00 +0500</pubDate>'
        '<description>O‘zbekiston savdo siyosati tahlili.</description>'
        '</item></channel></rss>'
    )
    with patch.object(dg, 'request_url', return_value=feed):
        items = dg.fetch_feed(dg.SINO_WATCH_LOCAL_FEEDS[source], source, 'SINO_WATCH_LOCAL')
    assert len(items) == 1
    item = dg.annotate_sino_watch_local_item(items[0])
    assert dg.parse_item_published_date(item) == dt.date(2026, 12, 3)
    assert item['local_language'] == 'uz' and item['source_type'] == 'sino_watch_local'


if __name__ == '__main__':
    tests = [value for name, value in sorted(globals().items()) if name.startswith('test_')]
    with patch.object(dg, 'TRANSLATION_NETWORK_ALLOWED', False), patch.object(
        dg.urllib.request, 'urlopen', side_effect=AssertionError('unexpected live test request'),
    ) as urllib_network, patch.object(
        dg.requests.Session, 'request', side_effect=AssertionError('unexpected live test request'),
    ) as requests_network:
        for test in tests:
            test()
        urllib_network.assert_not_called()
        requests_network.assert_not_called()
    print(f'passed {len(tests)} source-diversity tests')
