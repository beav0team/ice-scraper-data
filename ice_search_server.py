#!/usr/bin/env python3
"""
ICE Registry Search Server
Serves a web interface to search the scraped ICE data from SQLite.
"""
import http.server
import socketserver
import sqlite3
import json
import urllib.parse
import os

DB_PATH = '/tmp/opencode/ice.db'
PORT = 8081

def query_ice(search_type, search_value, limit=50):
    """Query the ICE registry database."""
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    
    if search_type == 'ice':
        sql = "SELECT * FROM ice_registry WHERE ice = ? LIMIT ?"
        params = [search_value, limit]
    elif search_type == 'nom':
        sql = "SELECT * FROM ice_registry WHERE nom LIKE ? LIMIT ?"
        params = [f'%{search_value}%', limit]
    elif search_type == 'rc':
        sql = "SELECT * FROM ice_registry WHERE rc = ? LIMIT ?"
        params = [search_value, limit]
    elif search_type == 'ville':
        sql = "SELECT * FROM ice_registry WHERE ville = ? LIMIT ?"
        params = [search_value, limit]
    else:
        return []
    
    rows = conn.execute(sql, params).fetchall()
    conn.close()
    return [dict(row) for row in rows]

def get_stats():
    """Get database statistics."""
    conn = sqlite3.connect(DB_PATH)
    total = conn.execute("SELECT COUNT(*) FROM ice_registry").fetchone()[0]
    cities = conn.execute("SELECT COUNT(DISTINCT ville) FROM ice_registry").fetchone()[0]
    conn.close()
    return total, cities

class ICEHandler(http.server.SimpleHTTPRequestHandler):
    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        
        # Serve static files from /tmp/opencode
        if path == '/':
            self.send_response(200)
            self.send_header('Content-type', 'text/html')
            self.end_headers()
            with open('/tmp/opencode/ice_search.html', 'r', encoding='utf-8') as f:
                self.wfile.write(f.read().encode('utf-8'))
            return
        
        # API endpoints
        elif path == '/api/stats':
            total, cities = get_stats()
            self.send_response(200)
            self.send_header('Content-type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'total': total, 'cities': cities}).encode('utf-8'))
            return
        
        elif path.startswith('/api/search'):
            params = urllib.parse.parse_qs(parsed.query)
            search_type = params.get('type', ['ice'])[0]
            search_value = params.get('q', [''])[0]
            limit = int(params.get('limit', ['50'])[0])
            
            if not search_value:
                self.send_response(400)
                self.end_headers()
                self.wfile.write(json.dumps({'error': 'Missing search value'}).encode('utf-8'))
                return
            
            results = query_ice(search_type, search_value, limit)
            self.send_response(200)
            self.send_header('Content-type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'results': results, 'count': len(results)}).encode('utf-8'))
            return
        
        else:
            # Serve static files
            self.path = path
            super().do_GET()

if __name__ == '__main__':
    total, cities = get_stats()
    print(f"ICE Registry loaded: {total:,} companies, {cities} cities")
    print(f"Server starting on port {PORT}...")
    
    with socketserver.TCPServer(("", PORT), ICEHandler) as httpd:
        print(f"Search UI: http://localhost:{PORT}/")
        print(f"API: http://localhost:{PORT}/api/search?type=ice&q=001534931000016")
        httpd.serve_forever()