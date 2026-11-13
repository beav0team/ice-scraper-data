#!/usr/bin/env python3
"""
Welipro ICE scraper - FAST parallel version with proxy rotation support
Uses ThreadPoolExecutor to scrape multiple pages concurrently.
Includes proxy rotation, exponential backoff, and request rate limiting.
"""
import subprocess, re, time, json, csv, html, os, sys, random
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock

OUTPUT_FILE = '/tmp/opencode/ice_data.csv'
CHECKPOINT_FILE = '/tmp/opencode/scraper_checkpoint.json'
PROXY_FILE = '/tmp/opencode/proxies.txt'  # Optional: one proxy per line (http://ip:port)
MAX_WORKERS = 8  # Reduced from 15 to be gentler
BATCH_SIZE = 25   # Save checkpoint more frequently
REQUEST_DELAY_MIN = 0.5  # Min delay between requests (seconds)
REQUEST_DELAY_MAX = 2.0  # Max delay between requests (seconds)
MAX_RETRIES = 5
BACKOFF_BASE = 2  # Exponential backoff base

stats_lock = Lock()
csv_lock = Lock()
proxy_lock = Lock()

stats = {
    'cities_done': 0,
    'cities_total': 0,
    'pages_scraped': 0,
    'companies_found': 0,
    'errors': 0,
    'retries': 0,
    'start_time': datetime.now().isoformat()
}

# Proxy rotation state
proxies = []
proxy_index = 0

def load_proxies():
    """Load proxies from file. One per line: http://user:pass@ip:port or http://ip:port"""
    global proxies
    if os.path.exists(PROXY_FILE):
        with open(PROXY_FILE, 'r') as f:
            proxies = [line.strip() for line in f if line.strip()]
        print(f"Loaded {len(proxies)} proxies")
    else:
        print("No proxy file found at {PROXY_FILE}. Running without proxies.")
        print(f"  Create {PROXY_FILE} with one proxy per line to enable rotation.")

def get_next_proxy():
    """Round-robin proxy selection."""
    global proxy_index
    with proxy_lock:
        if not proxies:
            return None
        proxy = proxies[proxy_index % len(proxies)]
        proxy_index += 1
        return proxy

def load_checkpoint():
    if os.path.exists(CHECKPOINT_FILE):
        with open(CHECKPOINT_FILE, 'r') as f:
            return json.load(f)
    return {'completed_cities': [], 'current_city': None, 'current_page': 1, 'completed_pages': {}}

def save_checkpoint(cp):
    with open(CHECKPOINT_FILE, 'w') as f:
        json.dump(cp, f, indent=2)

def init_csv():
    if not os.path.exists(OUTPUT_FILE):
        with open(OUTPUT_FILE, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(['ice', 'nom', 'rc', 'ville', 'forme_juridique', 'annee', 'statut', 'url_welipro', 'ville_source'])

def append_csv(rows):
    with csv_lock:
        with open(OUTPUT_FILE, 'a', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            for row in rows:
                writer.writerow(row)

def html_unescape(text):
    return html.unescape(text).strip()

def fetch(url, retries=MAX_RETRIES):
    """Fetch a URL with curl, with proxy rotation and exponential backoff."""
    for attempt in range(retries):
        proxy = get_next_proxy()
        cmd = [
            'curl', '-s', '-L', '--max-time', '15', '--connect-timeout', '10',
            '-H', 'User-Agent: Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36',
            '-H', 'Accept: text/html,application/xhtml+xml',
            '-H', 'Accept-Language: fr-FR,fr;q=0.9',
            url
        ]
        if proxy:
            cmd.insert(3, '--proxy')
            cmd.insert(4, proxy)
        
        try:
            result = subprocess.run(
                cmd,
                capture_output=True, text=True, timeout=20
            )
            
            if result.returncode == 0 and result.stdout and len(result.stdout) > 500:
                # Check for block indicators
                if 'bloqué' in result.stdout.lower() or 'blocked' in result.stdout.lower() or 'captcha' in result.stdout.lower():
                    with stats_lock:
                        stats['errors'] += 1
                    wait = BACKOFF_BASE ** attempt + random.uniform(0, 1)
                    time.sleep(wait)
                    continue
                return result.stdout
            elif attempt < retries - 1:
                wait = BACKOFF_BASE ** attempt + random.uniform(0, 1)
                time.sleep(wait)
        except Exception:
            if attempt < retries - 1:
                wait = BACKOFF_BASE ** attempt + random.uniform(0, 1)
                time.sleep(wait)
    
    with stats_lock:
        stats['errors'] += 1
    return None

def parse_city_listing(page, ville_source):
    """Parse a city listing page, return list of company dicts."""
    companies = []
    card_pattern = re.compile(
        r'<a href="(https://maroc\.welipro\.com/c/[^"]+)"[^>]*><span class="">([^<]+)</span></a>\s*</div>\s*'
        r'<p class="data font-mono text-\[0\.8125rem\] text-ink[^>]*>\s*'
        r'<span class="font-sans text-ink-3[^>]*>ICE</span>\s*([0-9]{15})\s*</p>\s*'
        r'<p class="data[^>]*>\s*<span class="sr-only">RC</span>\s*'
        r'<span class="font-mono">([^<]+)</span>\s*<span class="text-ink-3">([^<]+)</span>',
        re.DOTALL
    )
    
    for m in card_pattern.finditer(page):
        url_welipro = m.group(1)
        nom = html_unescape(m.group(2))
        ice = m.group(3).strip()
        rc = m.group(4).strip()
        ville_rc = html_unescape(m.group(5))
        
        id_match = re.search(r'-(\d+)$', url_welipro)
        company_id = id_match.group(1) if id_match else ''
        
        companies.append({
            'ice': ice,
            'nom': nom,
            'rc': rc,
            'ville': ville_rc,
            'url_welipro': url_welipro,
            'company_id': company_id,
            'ville_source': ville_source
        })
    
    return companies

def scrape_page(args):
    """Scrape a single page - worker function."""
    city_url, page_num, ville_name = args
    url = f"{city_url}?page={page_num}" if page_num > 1 else city_url
    
    # Random delay between requests to avoid rate limiting
    time.sleep(random.uniform(REQUEST_DELAY_MIN, REQUEST_DELAY_MAX))
    
    page = fetch(url)
    if not page:
        return page_num, [], True  # error
    companies = parse_city_listing(page, ville_name)
    return page_num, companies, False

def get_city_pages(city_url):
    """Get total number of pages for a city."""
    page = fetch(city_url)
    if not page:
        return 0, []
    page_nums = re.findall(r'[?&]page=(\d+)', page)
    max_page = max([int(p) for p in page_nums]) if page_nums else 1
    companies = parse_city_listing(page, city_url)
    return max_page, companies

def get_cities():
    """Get list of all cities."""
    page = fetch('https://maroc.welipro.com/villes')
    if not page:
        return []
    cities = []
    for m in re.finditer(r'href="(https://maroc\.welipro\.com/v/[^"]+)"', page):
        url = m.group(1)
        ville_match = re.search(r'href="https://maroc\.welipro\.com/v/[^"]+"[^>]*>([^<]+)</a>', page[m.start():m.start()+200])
        ville_name = ville_match.group(1).strip() if ville_match else url.split('/')[-1]
        cities.append((ville_name, url))
    return cities

def scrape_city(city_url, ville_name, cp):
    """Scrape all pages of a city in parallel."""
    if city_url in cp.get('completed_cities', []):
        print(f"SKIP: {ville_name} (already done)")
        return 0
    
    print(f"\n{'='*60}")
    print(f"CITY: {ville_name} ({city_url})")
    print(f"{'='*60}")
    
    max_page, first_page_companies = get_city_pages(city_url)
    if max_page == 0:
        print(f"  Failed to load city page")
        with stats_lock:
            stats['errors'] += 1
        return 0
    
    print(f"  Pages: 1 to {max_page}")
    print(f"  Page 1: {len(first_page_companies)} companies")
    
    all_companies = list(first_page_companies)
    
    if first_page_companies:
        append_csv([(c['ice'], c['nom'], c['rc'], c['ville'], '', '', '', c['url_welipro'], c['ville_source']) for c in first_page_companies])
    
    page_args = [(city_url, p, ville_name) for p in range(2, max_page + 1)]
    
    completed_pages = cp.get('completed_pages', {}).get(city_url, set())
    if isinstance(completed_pages, list):
        completed_pages = set(completed_pages)
    
    remaining_args = [a for a in page_args if a[1] not in completed_pages]
    
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(scrape_page, args): args for args in remaining_args}
        
        for future in as_completed(futures):
            page_num, companies, is_error = future.result()
            
            with stats_lock:
                stats['pages_scraped'] += 1
                if is_error:
                    stats['errors'] += 1
                else:
                    stats['companies_found'] += len(companies)
                    all_companies.extend(companies)
                    
                    if companies:
                        append_csv([(c['ice'], c['nom'], c['rc'], c['ville'], '', '', '', c['url_welipro'], c['ville_source']) for c in companies])
                    
                    if stats['pages_scraped'] % BATCH_SIZE == 0:
                        completed_pages.add(page_num)
                        cp.setdefault('completed_pages', {})[city_url] = list(completed_pages)
                        cp['current_city'] = city_url
                        cp['current_page'] = page_num
                        save_checkpoint(cp)
            
            if is_error:
                print(f"  Page {page_num}: ERROR")
            else:
                print(f"  Page {page_num}: {len(companies)} companies (total: {len(all_companies)})")
    
    cp['completed_cities'].append(city_url)
    cp['current_city'] = None
    cp['current_page'] = max_page
    if city_url in cp.get('completed_pages', {}):
        del cp['completed_pages'][city_url]
    save_checkpoint(cp)
    
    with stats_lock:
        stats['cities_done'] += 1
    
    print(f"\n  DONE: {ville_name} - {len(all_companies)} companies total")
    return len(all_companies)

def main():
    load_proxies()
    init_csv()
    
    cp = load_checkpoint()
    completed = set(cp.get('completed_cities', []))
    
    print("Getting city list...")
    cities = get_cities()
    print(f"Found {len(cities)} cities")
    print(f"Already completed: {len(completed)}")
    print(f"Workers: {MAX_WORKERS}, Proxy rotation: {'ON' if proxies else 'OFF'}")
    
    with stats_lock:
        stats['cities_total'] = len(cities)
    
    for ville_name, city_url in cities:
        if city_url in completed:
            continue
        scrape_city(city_url, ville_name, cp)
        completed.add(city_url)
        
        with stats_lock:
            elapsed = (datetime.now() - datetime.fromisoformat(stats['start_time'])).total_seconds()
            rate = stats['companies_found'] / max(elapsed, 1) * 60
            print(f"\n  Progress: {stats['cities_done']}/{stats['cities_total']} cities, "
                  f"{stats['companies_found']} companies, {stats['errors']} errors, "
                  f"{stats['retries']} retries, {elapsed:.0f}s elapsed, ~{rate:.0f} companies/min")
        
        time.sleep(2)
    
    print(f"\n{'='*60}")
    print(f"SCRAPING COMPLETE")
    print(f"Cities: {stats['cities_done']}/{stats['cities_total']}")
    print(f"Companies: {stats['companies_found']}")
    print(f"Errors: {stats['errors']}")
    print(f"Output: {OUTPUT_FILE}")
    print(f"{'='*60}")

if __name__ == '__main__':
    main()