"""Build a public discovery feed from publisher metadata only."""
import concurrent.futures
import datetime as dt
import email.utils
import json
import pathlib
import re
import urllib.parse
import urllib.request
from xml.etree import ElementTree as ET

SOURCES = [
    ('macro', 'Federal Reserve', 'https://www.federalreserve.gov/feeds/press_all.xml', 'federalreserve.gov'),
    ('macro', 'ECB', 'https://www.ecb.europa.eu/rss/press.html', 'ecb.europa.eu'),
    ('us', 'CNBC', 'https://www.cnbc.com/id/100003114/device/rss/rss.html', 'cnbc.com'),
    ('us', 'MarketWatch', 'https://feeds.content.dowjones.io/public/rss/mw_topstories', 'marketwatch.com'),
    ('korea', '연합뉴스', 'https://www.yna.co.kr/rss/economy.xml', 'yna.co.kr'),
    ('korea', '한국경제', 'https://www.hankyung.com/feed/finance', 'hankyung.com'),
    ('crypto', 'CoinDesk', 'https://www.coindesk.com/arc/outboundfeeds/rss/', 'coindesk.com'),
]
SECTIONS = {'macro': '매크로', 'us': '미국 증시', 'korea': '한국 증시', 'crypto': '암호화폐'}
UTC = dt.timezone.utc

def instant(value):
    try:
        return email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError, OverflowError):
        return dt.datetime.fromisoformat(value.replace('Z', '+00:00'))

def parse(raw, spec, now):
    group, label, _, domain = spec
    if len(raw) > 2_000_000 or re.search(br'<!DOCTYPE|<!ENTITY', raw, re.I):
        raise ValueError('invalid xml')
    for entry in ET.fromstring(raw).iter():
        if entry.tag.split('}')[-1] not in ('item', 'entry'):
            continue
        fields = {c.tag.split('}')[-1]: (c.get('href') or c.text or '').strip() for c in entry}
        try:
            title = ' '.join(fields.get('title','').split())
            url = urllib.parse.urlsplit(fields.get('link',''))
            published = instant(fields.get('pubDate') or fields.get('published') or fields.get('date') or '')
            if not published.tzinfo or not dt.timedelta(0) <= now - published <= dt.timedelta(hours=72):
                continue
            host = url.hostname or ''
            if not (host == domain or host.endswith('.'+domain)) or url.scheme != 'https' or url.username is not None or url.port is not None:
                continue
            if not 4 <= len(title) <= 300 or '<' in title or len(url.path) < 2 or len(url.geturl()) > 1500:
                continue
            yield dict(title=title, url=url._replace(fragment='').geturl(), source=label,
                       publishedAt=published.astimezone(UTC).isoformat().replace('+00:00','Z'))
        except (TypeError, ValueError, OverflowError):
            continue

def fetch(spec, now):
    try:
        request = urllib.request.Request(spec[2], headers={'User-Agent':'ReadizNews/1.0 (public RSS reader)'})
        with urllib.request.urlopen(request, timeout=10) as response:
            rows = list(parse(response.read(2_000_001), spec, now))
        print(spec[1], len(rows))
        return rows
    except Exception as error:
        print(spec[1], type(error).__name__, getattr(error, 'code', ''))
        return []

def build(batches):
    groups = {key: [] for key in SECTIONS}
    seen = set()
    ordered = [sorted(rows, key=lambda row: row['publishedAt'], reverse=True) for rows in batches]
    for i in range(max(map(len, ordered), default=0)):
        for spec, rows in zip(SOURCES, ordered):
            items = groups[spec[0]]
            if len(items) >= 4 or len(rows) <= i or rows[i]['url'] in seen:
                continue
            seen.add(rows[i]['url'])
            items.append(rows[i])
    if len(seen) < 4 or sum(bool(rows) for rows in groups.values()) < 2:
        raise ValueError('not enough recent sources, retaining last published file')
    return [dict(id=k,title=SECTIONS[k],items=items) for k,items in groups.items()]

if __name__ == '__main__':
    now = dt.datetime.now(UTC)
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        sections = build(list(pool.map(lambda spec: fetch(spec, now), SOURCES)))
    dest = pathlib.Path('news-candidate.json')
    if dest.exists() and json.loads(dest.read_text()).get('sections') == sections:
        print('unchanged')
    else:
        data = dict(updatedAt=now.isoformat().replace('+00:00','Z'), sections=sections)
        temp = dest.with_suffix('.tmp')
        temp.write_text(json.dumps(data, ensure_ascii=False, indent=2)+'\n', encoding='utf-8')
        temp.replace(dest)
