# ICE Registry Scraper — Morocco

Scrapes ICE (Identifiant Commun de l'Entreprise) data for Moroccan companies from [Welipro](https://maroc.welipro.com/).

## Data

- **1,223,341 companies** across 79 Moroccan cities
- **Source:** Welipro business directory (independent, not affiliated with DGI/OMPIC)
- **Format:** CSV (138 MB) and SQLite (252 MB) — both tracked with Git LFS

## Files

| File | Size | Description |
|------|------|-------------|
| `ice_data.csv` | 138 MB | Raw CSV export |
| `ice.db` | 252 MB | SQLite database with indexes |
| `ice_scraper_fast.py` | 15 KB | Parallel scraper script (8 workers) |
| `ice_search_server.py` | 5 KB | HTTP search server for the data |
| `ice_search.html` | 4 KB | Web UI for searching |

## CSV Columns

| Column | Description |
|--------|-------------|
| `ice` | 15-digit ICE number |
| `nom` | Company name |
| `rc` | Registre de Commerce number |
| `ville` | City |
| `forme_juridique` | Legal form (often empty) |
| `annee` | Registration year (often empty) |
| `statut` | Status (often empty) |
| `url_welipro` | Link to Welipro company page |
| `ville_source` | City page key |

**Note:** Address, telephone, IF, CNSS, patente, and website are NOT included — those require visiting each company's individual detail page on Welipro.

## Usage

### Scraper
```bash
python3 ice_scraper_fast.py
```
Scrapes all cities from Welipro. Uses proxy rotation (add proxies to `proxies.txt`) and exponential backoff.

### Search server
```bash
python3 ice_search_server.py
```
Starts a web server at `http://localhost:8081/` with a search UI.

### Search API
```bash
curl "http://localhost:8081/api/search?type=ice&q=001534931000016"
curl "http://localhost:8081/api/search?type=nom&q=BANQUE"
curl "http://localhost:8081/api/stats"
```

## Disclaimer

Welipro is **not an official source** — they are an independent directory and state they are not affiliated with DGI or OMPIC. Data may be incomplete or outdated. Verify critical information on [ice.gov.ma](https://ice.gov.ma) (official DGI portal).
