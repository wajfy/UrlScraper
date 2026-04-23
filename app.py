from playwright.sync_api import sync_playwright, TimeoutError as PlaywrightTimeoutError
import time
import threading
from urllib.parse import urlparse
import re
from concurrent.futures import ThreadPoolExecutor
import psycopg2
import requests
import os
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.environ["DATABASE_URL"]
SCRAPE_RETRY_COUNT = 3
SCRAPE_RETRY_DELAY_SECONDS = 2
# How many consecutive missing episodes to tolerate before ending a season
# (handles combined/skipped episodes like s01e06+07 → no s01e07)
MAX_CONSECUTIVE_MISSING = 3

# Thread-safe in-memory caches — avoids repeated TVMaze API calls for the same series
# across the 8 concurrent workers processing episodes of the same show.
_series_cache: dict = {}
_episode_map_cache: dict = {}
_cache_lock = threading.Lock()


# ─── Database ────────────────────────────────────────────────────────────────

def get_db_connection():
    conn = psycopg2.connect(DATABASE_URL)
    cursor = conn.cursor()
    return conn, cursor


def get_or_create_source_type(cursor, name: str | None):
    if not name:
        return None
    cursor.execute("SELECT id FROM source_types WHERE name = %s", (name,))
    row = cursor.fetchone()
    if row:
        return row[0]
    cursor.execute("INSERT INTO source_types (name) VALUES (%s) RETURNING id", (name,))
    return cursor.fetchone()[0]


# ─── URL / slug helpers ───────────────────────────────────────────────────────

def parse_episode_url(url):
    path = urlparse(url).path
    parts = path.strip("/").split("/")
    series_slug = parts[1]
    episode_part = parts[2]
    series_name = series_slug.replace("-", " ").title()
    match = re.match(r"s(\d+)e(\d+)", episode_part, re.IGNORECASE)
    if not match:
        raise ValueError(f"Invalid episode format in URL: {url}")
    season_number = int(match.group(1))
    episode_number = int(match.group(2))
    episode_name = f"S{season_number:02d}E{episode_number:02d}"
    return series_name, episode_name, season_number, episode_number, series_slug


def title_to_slug(title: str) -> str:
    slug = title.lower()
    slug = slug.replace("&", "and")
    slug = re.sub(r"['\u2019]", "", slug)
    slug = re.sub(r"[^a-z0-9\s-]", " ", slug)
    slug = re.sub(r"\s+", "-", slug.strip())
    slug = re.sub(r"-+", "-", slug).strip("-")
    return slug


def strip_html(html: str):
    if not html:
        return None
    return re.sub(r"<[^>]+>", "", html)


# ─── TVMaze API ───────────────────────────────────────────────────────────────

def search_show(name: str, year: int = None):
    url = f"https://api.tvmaze.com/search/shows?q={name}"
    response = requests.get(url, timeout=10)
    if response.status_code != 200:
        return None
    data = response.json()
    if not data:
        return None
    if year:
        for item in data:
            show = item["show"]
            premiered = show.get("premiered") or ""
            if premiered.startswith(str(year)):
                return show
    return data[0]["show"]


def get_series_data(name: str, slug: str = None):
    cache_key = slug or name
    with _cache_lock:
        if cache_key in _series_cache:
            return _series_cache[cache_key]

    year = None
    if slug:
        year_match = re.search(r'-(\d{4})$', slug)
        if year_match:
            year = int(year_match.group(1))

    show = search_show(name, year)
    if not show and slug:
        show = search_show(slug, year)

    if not show:
        print(f"No TVMaze data found for '{name}'")
        with _cache_lock:
            _series_cache[cache_key] = None
        return None

    result = {
        "id": show.get("id"),
        "name": show.get("name"),
        "description": strip_html(show.get("summary")),
        "image_url": show.get("image", {}).get("medium") if show.get("image") else None,
        "year": int(show["premiered"][:4]) if show.get("premiered") else None,
        "imdb_rating": show.get("rating", {}).get("average"),
        "imdb_id": (show.get("externals") or {}).get("imdb"),
    }
    with _cache_lock:
        _series_cache[cache_key] = result
    return result


def get_tvmaze_episodes(tvmaze_id: int) -> list:
    with _cache_lock:
        if tvmaze_id in _episode_map_cache:
            return _episode_map_cache[tvmaze_id]

    url = f"https://api.tvmaze.com/shows/{tvmaze_id}/episodes"
    res = requests.get(url, timeout=10)
    episodes = res.json() if res.status_code == 200 else []

    ep_map = {}
    for ep in episodes:
        season = ep.get("season")
        number = ep.get("number")
        if season is not None and number is not None:
            ep_map[(season, number)] = ep

    with _cache_lock:
        _episode_map_cache[tvmaze_id] = ep_map
    return ep_map


# ─── Scraper ──────────────────────────────────────────────────────────────────

def scrape_episode_urls(episode_url):
    print(f"Scraping {episode_url}")

    for attempt in range(1, SCRAPE_RETRY_COUNT + 1):
        try:
            with sync_playwright() as p:
                browser = p.chromium.launch(headless=True)
                page = browser.new_page()
                page.goto(episode_url, wait_until="domcontentloaded", timeout=15000)
                time.sleep(0.3)

                all_groups = page.locator("div.LangGroup")
                langs = []
                for i in range(all_groups.count()):
                    classes = (all_groups.nth(i).get_attribute("class") or "").split()
                    lang_code = next(
                        (c.replace("LangGroup", "") for c in classes
                         if c.startswith("LangGroup") and c != "LangGroup"),
                        None
                    )
                    if lang_code and lang_code not in langs:
                        langs.append(lang_code)

                print(f"Found languages: {langs}")
                results = []

                for lang in langs:
                    group = page.locator(f"div.LangGroup.LangGroup{lang}")
                    if group.count() == 0:
                        continue

                    if lang != langs[0]:
                        try:
                            page.locator(f"div.LangHeader.lang{lang}").first.click()
                            time.sleep(1)
                        except Exception:
                            print(f"{lang} LangHeader not found, skipping")
                            continue

                    sources = group.locator("a.source_link")
                    for i in range(sources.count()):
                        source = sources.nth(i)
                        source_name = (source.get_attribute("class") or "").replace("source_link", "").strip()
                        print(f"  Clicking: {source_name} | {lang}")
                        source.click()

                        iframe_url = None
                        for frame in page.frames:
                            try:
                                el = frame.query_selector("#page_content iframe")
                                if el:
                                    iframe_url = el.get_attribute("src")
                                    break
                            except Exception:
                                continue

                        if iframe_url:
                            results.append({"lang": lang, "source_name": source_name, "url": iframe_url})

                return results

        except PlaywrightTimeoutError:
            print(f"Timeout ({attempt}/{SCRAPE_RETRY_COUNT}): {episode_url}")
        except Exception as e:
            print(f"Error ({attempt}/{SCRAPE_RETRY_COUNT}): {episode_url} — {e}")

        if attempt < SCRAPE_RETRY_COUNT:
            time.sleep(SCRAPE_RETRY_DELAY_SECONDS)

    print(f"Giving up after {SCRAPE_RETRY_COUNT} attempts: {episode_url}")
    return []


# ─── DB insert ────────────────────────────────────────────────────────────────

def insert_episode_data(ep_url, series_data=None, episodes_data=None):
    conn, cursor = get_db_connection()
    try:
        series_name, episode_name, season_number, episode_number, series_slug = parse_episode_url(ep_url)

        # Use pre-fetched data if provided (avoids redundant API calls across threads)
        if series_data is None:
            series_data = get_series_data(series_name, series_slug)
        if episodes_data is None:
            episodes_data = get_tvmaze_episodes(series_data["id"]) if series_data and series_data.get("id") else {}

        key = (season_number, episode_number)
        episode_data = episodes_data.get(key)
        episode_summary = strip_html(episode_data.get("summary")) if episode_data else None
        episode_name_full = (episode_data.get("name") if episode_data else None) or episode_name

        sd = series_data or {}

        # --- Series: insert or update with fresh TVMaze data ---
        cursor.execute("""
            INSERT INTO Series(name, image_url, description, slug, imdb_rating)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
        """, (series_name, sd.get("image_url"), sd.get("description"), series_slug, sd.get("imdb_rating")))

        # Update fields that may have been missing on first insert
        if sd.get("imdb_rating") is not None or sd.get("image_url") or sd.get("description"):
            cursor.execute("""
                UPDATE Series SET
                    imdb_rating = COALESCE(imdb_rating, %s),
                    image_url   = COALESCE(image_url, %s),
                    description = COALESCE(description, %s)
                WHERE name = %s
            """, (sd.get("imdb_rating"), sd.get("image_url"), sd.get("description"), series_name))

        cursor.execute("SELECT id FROM Series WHERE name = %s", (series_name,))
        series_id = cursor.fetchone()[0]

        # --- Episode ---
        cursor.execute("""
            INSERT INTO Episodes(name, series_id, season_number, episode_number, description)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (series_id, season_number, episode_number) DO NOTHING
        """, (episode_name_full, series_id, season_number, episode_number, episode_summary))

        cursor.execute("""
            SELECT id FROM Episodes
            WHERE series_id = %s AND season_number = %s AND episode_number = %s
        """, (series_id, season_number, episode_number))
        episode_id = cursor.fetchone()[0]

        # --- Skip check: all season-level languages have 2+ sources ---
        cursor.execute("""
            SELECT DISTINCT s.lang
            FROM Sources s
            JOIN Episodes e ON e.id = s.episode_id
            WHERE e.series_id = %s AND s.lang IS NOT NULL
        """, (series_id,))
        series_langs = {row[0] for row in cursor.fetchall()}

        cursor.execute("""
            SELECT lang, COUNT(*) FROM Sources
            WHERE episode_id = %s AND lang IS NOT NULL
            GROUP BY lang
        """, (episode_id,))
        ep_lang_counts = {lang: cnt for lang, cnt in cursor.fetchall()}

        if series_langs and series_langs == set(ep_lang_counts.keys()) and all(cnt >= 2 for cnt in ep_lang_counts.values()):
            print(f"Skip (complete): {ep_url}")
            conn.commit()
            return

        # --- Sources ---
        urls = scrape_episode_urls(ep_url)
        if urls:
            cursor.execute("DELETE FROM Sources WHERE episode_id = %s", (episode_id,))
            for src in urls:
                source_type_id = get_or_create_source_type(cursor, src.get("source_name"))
                cursor.execute("""
                    INSERT INTO Sources(episode_id, url, lang, source_type_id)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (episode_id, url) DO NOTHING
                """, (episode_id, src["url"], src["lang"], source_type_id))

        conn.commit()
    finally:
        conn.close()


# ─── Episode URL discovery ────────────────────────────────────────────────────

def episode_exists(page, url):
    try:
        response = page.goto(url, wait_until="domcontentloaded", timeout=10000)
        if not response or response.status != 200:
            return False
        return page.locator("a.source_link").count() > 0
    except Exception:
        return False


def generate_episode_urls(series_slug):
    base = "https://svetserialu.io/serial"
    valid_urls = []

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()

        season = 1
        while True:
            print(f"\nSeason {season}")
            first_url = f"{base}/{series_slug}/s{season:02d}e01"
            if not episode_exists(page, first_url):
                break
            episode = 1
            consecutive_missing = 0
            while True:
                url = f"{base}/{series_slug}/s{season:02d}e{episode:02d}"
                print(f"  Testing {url}")
                if episode_exists(page, url):
                    valid_urls.append(url)
                    consecutive_missing = 0
                    episode += 1
                else:
                    consecutive_missing += 1
                    print(f"  Missing ({consecutive_missing}/{MAX_CONSECUTIVE_MISSING}): {url}")
                    if consecutive_missing >= MAX_CONSECUTIVE_MISSING:
                        break
                    episode += 1
            season += 1

    return valid_urls


# ─── Run helpers ─────────────────────────────────────────────────────────────

def process_episode(args):
    ep_url, series_data, episodes_data = args
    insert_episode_data(ep_url, series_data, episodes_data)
    return ep_url


def run_for_slug(series_slug: str):
    episodes = generate_episode_urls(series_slug)
    if not episodes:
        print(f"No episodes found for '{series_slug}', skipping.")
        return

    # Fetch TVMaze data once for the whole series before spawning threads
    series_name = series_slug.replace("-", " ").title()
    series_data = get_series_data(series_name, series_slug)
    episodes_data = get_tvmaze_episodes(series_data["id"]) if series_data and series_data.get("id") else {}

    args = [(ep, series_data, episodes_data) for ep in episodes]
    with ThreadPoolExecutor(max_workers=8) as executor:
        list(executor.map(process_episode, args))


# ─── Fix helpers ─────────────────────────────────────────────────────────────

def get_imdb_series(limit=None, offset=0):
    conn, cursor = get_db_connection()
    try:
        query = """
            SELECT title_name, rating FROM imdb
            WHERE rating IS NOT NULL AND title_name IS NOT NULL
            AND title_type IN ('tvSeries', 'tvMiniSeries')
            ORDER BY rating DESC
        """
        params = []
        if limit:
            query += " LIMIT %s"
            params.append(limit)
        if offset:
            query += " OFFSET %s"
            params.append(offset)
        cursor.execute(query, params)
        return cursor.fetchall()
    finally:
        conn.close()


def get_slugs_for_fix():
    """
    Returns slugs of series that have episodes with:
    - no sources at all, OR
    - missing a language that other episodes in the same season have
    Ordered by number of broken episodes descending.
    """
    conn, cursor = get_db_connection()
    try:
        cursor.execute("""
            WITH season_langs AS (
                SELECT DISTINCT e.series_id, e.season_number, src.lang
                FROM Episodes e
                JOIN Sources src ON src.episode_id = e.id
                WHERE src.lang IS NOT NULL AND e.season_number IS NOT NULL
            ),
            episodes_missing_lang AS (
                SELECT DISTINCT e.series_id
                FROM season_langs sl
                JOIN Episodes e ON e.series_id = sl.series_id AND e.season_number = sl.season_number
                WHERE NOT EXISTS (
                    SELECT 1 FROM Sources src
                    WHERE src.episode_id = e.id AND src.lang = sl.lang
                )
            ),
            episodes_no_sources AS (
                SELECT DISTINCT series_id FROM Episodes e
                WHERE NOT EXISTS (SELECT 1 FROM Sources src WHERE src.episode_id = e.id)
            )
            SELECT s.slug, COUNT(DISTINCT e.id) AS broken_count
            FROM Series s
            JOIN Episodes e ON e.series_id = s.id
            WHERE s.id IN (
                SELECT series_id FROM episodes_missing_lang
                UNION
                SELECT series_id FROM episodes_no_sources
            )
            GROUP BY s.slug
            ORDER BY broken_count DESC
        """)
        rows = cursor.fetchall()
        for slug, count in rows:
            print(f"  {slug}: {count} episode(s) need fixing")
        return [row[0] for row in rows]
    finally:
        conn.close()


# ─── Entry point ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import sys

    if len(sys.argv) < 2:
        print("Usage:")
        print("  python app.py <series-slug>            # import a single series")
        print("  python app.py -all [max]               # import top N from imdb table")
        print("  python app.py -all <skip> <max>        # skip first N, then import next M")
        print("  python app.py -fix                     # re-scrape series with missing sources/languages")
        sys.exit(1)

    cmd = sys.argv[1]

    if cmd == "-all":
        if len(sys.argv) >= 4:
            offset, limit = int(sys.argv[2]), int(sys.argv[3])
        elif len(sys.argv) == 3:
            offset, limit = 0, int(sys.argv[2])
        else:
            offset, limit = 0, None

        series_list = get_imdb_series(limit, offset)
        print(f"Processing {len(series_list)} series from imdb table...")
        for i, (title_name, rating) in enumerate(series_list, 1):
            print(f"\n[{i}/{len(series_list)}] {title_name} (rating: {rating})")
            show = search_show(title_name)
            if not show:
                print(f"  Not found on TVMaze, skipping")
                continue
            slug = title_to_slug(show["name"])
            print(f"  Slug: {slug}")
            run_for_slug(slug)

    elif cmd == "-fix":
        print("Finding series that need fixing...")
        slugs = get_slugs_for_fix()
        print(f"\nFound {len(slugs)} series to fix.")
        for i, slug in enumerate(slugs, 1):
            print(f"\n[{i}/{len(slugs)}] Fixing: {slug}")
            run_for_slug(slug)

    else:
        run_for_slug(cmd)

    print("\nDone.")
