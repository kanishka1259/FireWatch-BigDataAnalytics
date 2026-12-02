import re
import sys

def resolve():
    with open('webapp/templates/index.html', 'r', encoding='utf-8') as f:
        text = f.read()

    # Normalize CRLF to LF
    is_crlf = '\r\n' in text
    text = text.replace('\r\n', '\n')

    # Conflict 1
    c1_pattern = re.compile(
        r'<<<<<<< HEAD\n\s*<div class="pill-badge" id="spark-status-badge"><span class="dot-green" id="spark-status-dot"></span> <span id="spark-status-text">PySpark Engine Ready</span></div>\n'
        r'\s*<a href="http://localhost:4040"[^\n]+\n'
        r'\s*<div class="pill-badge" id="badge-records">9\.5M Hotspots</div>\n'
        r'\s*<div class="pill-badge" style="border-color: rgba\(168, 85, 247, 0\.4\); color: #c084fc;">NoSQL DocStore</div>\n'
        r'=======\n'
        r'\s*<div class="pill-badge"><span class="dot-green"></span> PySpark 4\.2 Cluster Ready</div>\n'
        r'\s*<div class="pill-badge" id="badge-records">9,511,402 Telemetry Records</div>\n'
        r'\s*<div class="pill-badge" style="border-color: rgba\(168, 85, 247, 0\.4\); color: #c084fc;">NoSQL DocStore Active</div>\n'
        r'>>>>>>> [^\n]+\n'
    )
    c1_replacement = (
        '            <div class="pill-badge" id="spark-status-badge"><span class="dot-green" id="spark-status-dot"></span> <span id="spark-status-text">PySpark 4.2 Cluster Ready</span></div>\n'
        '            <a href="http://localhost:4040" target="_blank" class="pill-badge" id="spark-ui-btn" style="text-decoration:none; color:#38bdf8; border-color:rgba(56,189,248,0.4);"><span style="font-size:0.9rem;">🌐</span> Spark Web UI (:4040)</a>\n'
        '            <div class="pill-badge" id="badge-records">9,511,402 Telemetry Records</div>\n'
        '            <div class="pill-badge" style="border-color: rgba(168, 85, 247, 0.4); color: #c084fc;">NoSQL DocStore Active</div>\n'
    )
    text, n1 = c1_pattern.subn(c1_replacement, text)
    print(f"Conflict 1 replaced: {n1}")

    # Conflict 2
    c2_pattern = re.compile(
        r'<<<<<<< HEAD\n\s*<div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 0\.85rem; flex-wrap: wrap; gap: 0\.5rem;">\n'
        r'[\s\S]*?=======\n'
        r'[\s\S]*?>>>>>>> [^\n]+\n'
    )
    c2_replacement = (
        '                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 0.85rem; flex-wrap: wrap; gap: 0.6rem;">\n'
        '                    <div>\n'
        '                        <span style="font-weight: 700; font-size: 0.95rem; color: #fff;">🌍 Global Earth Satellite Telemetry Map</span>\n'
        '                        <div style="font-size: 0.74rem; color: var(--text-muted);">Photographic Earth satellite globe & active wildfire cluster density</div>\n'
        '                    </div>\n'
        '                    <div style="display: flex; gap: 0.5rem; flex-wrap: wrap; align-items: center;">\n'
        '                        <!-- Globe vs Dark Mode Layer Switcher -->\n'
        '                        <div style="display: flex; background: rgba(255,255,255,0.06); border: 1px solid var(--border-subtle); border-radius: 9999px; padding: 2px;">\n'
        '                            <button type="button" onclick="setMapLayer(\'satellite\')" class="pill-badge btn-map-layer active-layer" id="btnLayer-satellite" style="cursor: pointer; border: none; font-size: 0.72rem; padding: 0.25rem 0.65rem;">🛰️ Globe Satellite</button>\n'
        '                            <button type="button" onclick="setMapLayer(\'dark\')" class="pill-badge btn-map-layer" id="btnLayer-dark" style="cursor: pointer; border: none; background: transparent; font-size: 0.72rem; padding: 0.25rem 0.65rem;">🌑 Dark Canvas</button>\n'
        '                        </div>\n'
        '                        <!-- Severity Filters -->\n'
    )
    text, n2 = c2_pattern.subn(c2_replacement, text)
    print(f"Conflict 2 replaced: {n2}")

    # Conflict 3
    c3_pattern = re.compile(
        r'<<<<<<< HEAD\n\s*let map, markerGroup, currentTileLayer, allHotspots = \[\];\n[\s\S]*?=======\n\s*let map, markerGroup, allHotspots = \[\];\n\s*let tileLayers = \{\};\n>>>>>>> [^\n]+\n'
    )
    c3_replacement = (
        '        let map, markerGroup, allHotspots = [];\n'
        '        let tileLayers = {};\n\n'
        '        function setMapLayer(type) {\n'
        '            if (!map || !tileLayers.satellite || !tileLayers.dark) return;\n'
        '            if (type === \'satellite\') {\n'
        '                map.removeLayer(tileLayers.dark);\n'
        '                tileLayers.satellite.addTo(map);\n'
        '                document.getElementById(\'btnLayer-satellite\')?.classList.add(\'active-layer\');\n'
        '                document.getElementById(\'btnLayer-dark\')?.classList.remove(\'active-layer\');\n'
        '            } else {\n'
        '                map.removeLayer(tileLayers.satellite);\n'
        '                tileLayers.dark.addTo(map);\n'
        '                document.getElementById(\'btnLayer-dark\')?.classList.add(\'active-layer\');\n'
        '                document.getElementById(\'btnLayer-satellite\')?.classList.remove(\'active-layer\');\n'
        '            }\n'
        '        }\n'
    )
    text, n3 = c3_pattern.subn(c3_replacement, text)
    print(f"Conflict 3 replaced: {n3}")

    # Conflict 4
    c4_pattern = re.compile(
        r'<<<<<<< HEAD\n\s*maxZoom: 18\n\s*\}\);\n\n\s*// Set default dark canvas \(No API Key Required\)\n\s*setTileLayer\(\'dark\'\);\n=======\n'
        r'[\s\S]*?tileLayers\.satellite\.addTo\(map\);\n>>>>>>> [^\n]+\n'
    )
    c4_replacement = (
        '                maxZoom: 18,\n'
        '                worldCopyJump: true\n'
        '            });\n\n'
        '            // 1. Real Photographic Satellite Globe of Earth (Esri World Imagery - NO API Key Required)\n'
        '            tileLayers.satellite = L.tileLayer(\'https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}\', {\n'
        '                attribution: \'&copy; NASA FIRMS & Esri World Imagery (Photographic Satellite Earth)\',\n'
        '                maxZoom: 18\n'
        '            });\n\n'
        '            // 2. High-Tech Dark Canvas (Esri Dark Canvas - NO API Key Required)\n'
        '            tileLayers.dark = L.tileLayer(\'https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}\', {\n'
        '                attribution: \'&copy; Esri Dark Canvas &mdash; Hotspot Telemetry\',\n'
        '                maxZoom: 16\n'
        '            });\n\n'
        '            // Default to Real Photographic Satellite Globe\n'
        '            tileLayers.satellite.addTo(map);\n'
    )
    text, n4 = c4_pattern.subn(c4_replacement, text)
    print(f"Conflict 4 replaced: {n4}")

    # Conflict 5
    # Keep BOTH PySpark live controller functions AND Operational Intelligence / Modal functions
    c5_match = re.search(r'<<<<<<< HEAD\n([\s\S]*?)=======\n([\s\S]*?)>>>>>>> [^\n]+\n', text)
    if c5_match:
        head_code = c5_match.group(1)
        remote_code = c5_match.group(2)
        combined_code = head_code + '\n' + remote_code
        text = text[:c5_match.start()] + combined_code + text[c5_match.end():]
        print("Conflict 5 replaced: 1")
    else:
        print("Conflict 5 NOT matched!")

    # Check for any remaining conflict markers
    remaining = [line for line in text.split('\n') if any(m in line for m in ['<<<<<<<', '=======', '>>>>>>>'])]
    if remaining:
        print(f"ERROR: {len(remaining)} conflict markers still present: {remaining}")
        sys.exit(1)

    if is_crlf:
        text = text.replace('\n', '\r\n')

    with open('webapp/templates/index.html', 'w', encoding='utf-8') as f:
        f.write(text)

    print("SUCCESS: index.html fully resolved with 0 remaining conflicts.")

if __name__ == '__main__':
    resolve()
