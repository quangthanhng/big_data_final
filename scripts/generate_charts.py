#!/usr/bin/env python3
"""
Generate publication-quality SVG charts for Big Data Final Report and Slides.
Pure Python standard library — zero third-party dependencies required.

Strictly labels [MEASURED] vs [ESTIMATED] in chart titles/subtitles so visual
outputs never misrepresent analytical estimates as measured cluster benchmarks.
"""
import os

DOCS_IMG_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "../docs/images"))
os.makedirs(DOCS_IMG_DIR, exist_ok=True)

# ----------------------------------------------------------------------
# 1. Chart 1: Storage Benchmark (CSV vs Parquet) — [MEASURED]
# ----------------------------------------------------------------------
def generate_chart1_storage():
    svg = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 800 450" width="100%" height="100%" style="background:#ffffff; font-family:-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif;">
    <rect width="800" height="450" fill="#f8fafc" rx="12"/>
    <text x="400" y="42" text-anchor="middle" font-size="21" font-weight="bold" fill="#0f172a">Experiment 1: Storage Footprint &amp; Query Latency [MEASURED]</text>
    <text x="400" y="67" text-anchor="middle" font-size="13" fill="#047857" font-weight="600">[MEASURED — experiment1_storage_benchmark.json] 10,075,199 rows | 3 Workers (1200m exec) | Median of 3 runs</text>

    <!-- Subplot 1: File Size (MB) -->
    <g transform="translate(50, 100)">
        <text x="140" y="30" text-anchor="middle" font-size="16" font-weight="bold" fill="#1e293b">Disk Footprint (MB, Data Only)</text>
        <line x1="40" y1="260" x2="280" y2="260" stroke="#cbd5e1" stroke-width="2"/>
        
        <line x1="40" y1="200" x2="280" y2="200" stroke="#f1f5f9" stroke-width="1"/>
        <text x="35" y="205" text-anchor="end" font-size="11" fill="#94a3b8">333</text>
        <line x1="40" y1="140" x2="280" y2="140" stroke="#f1f5f9" stroke-width="1"/>
        <text x="35" y="145" text-anchor="end" font-size="11" fill="#94a3b8">667</text>
        <line x1="40" y1="80" x2="280" y2="80" stroke="#f1f5f9" stroke-width="1"/>
        <text x="35" y="85" text-anchor="end" font-size="11" fill="#94a3b8">1000</text>
        
        <!-- CSV: 933.85 MB -> height = 933.85 * 0.18 = 168.1 -> y = 92 -->
        <rect x="75" y="92" width="60" height="168" fill="#ef4444" rx="4"/>
        <text x="105" y="82" text-anchor="middle" font-size="13" font-weight="bold" fill="#b91c1c">933.9 MB</text>
        <text x="105" y="280" text-anchor="middle" font-size="13" font-weight="600" fill="#334155">Raw CSV</text>
        
        <!-- Parquet: 143.10 MB -> height = 143.10 * 0.18 = 25.8 -> y = 234 -->
        <rect x="185" y="234" width="60" height="26" fill="#10b981" rx="4"/>
        <text x="215" y="224" text-anchor="middle" font-size="13" font-weight="bold" fill="#047857">143.1 MB</text>
        <text x="215" y="280" text-anchor="middle" font-size="13" font-weight="600" fill="#334155">Parquet</text>

        <rect x="148" y="120" width="134" height="28" rx="14" fill="#d1fae5"/>
        <text x="215" y="139" text-anchor="middle" font-size="12" font-weight="bold" fill="#065f46">↓ 84.7% (6.53×)</text>
    </g>

    <!-- Subplot 2: Median Query Latency (s) -->
    <g transform="translate(390, 100)">
        <text x="180" y="30" text-anchor="middle" font-size="16" font-weight="bold" fill="#1e293b">Median Query Latency (Seconds)</text>
        <line x1="40" y1="260" x2="350" y2="260" stroke="#cbd5e1" stroke-width="2"/>

        <line x1="40" y1="200" x2="350" y2="200" stroke="#f1f5f9" stroke-width="1"/>
        <text x="35" y="205" text-anchor="end" font-size="11" fill="#94a3b8">6s</text>
        <line x1="40" y1="140" x2="350" y2="140" stroke="#f1f5f9" stroke-width="1"/>
        <text x="35" y="145" text-anchor="end" font-size="11" fill="#94a3b8">12s</text>
        <line x1="40" y1="80" x2="350" y2="80" stroke="#f1f5f9" stroke-width="1"/>
        <text x="35" y="85" text-anchor="end" font-size="11" fill="#94a3b8">18s</text>

        <!-- Scale: 18s = 180px (1s = 10px) -->
        <!-- Query A CSV: 16.22s -> 162px -> y=98 -->
        <rect x="60" y="98" width="46" height="162" fill="#f97316" rx="4"/>
        <text x="83" y="88" text-anchor="middle" font-size="12" font-weight="bold" fill="#c2410c">16.22s</text>
        <!-- Query A Parquet: 1.09s -> 11px -> y=249 -->
        <rect x="114" y="249" width="46" height="11" fill="#3b82f6" rx="3"/>
        <text x="137" y="239" text-anchor="middle" font-size="12" font-weight="bold" fill="#1d4ed8">1.09s</text>
        <text x="110" y="280" text-anchor="middle" font-size="12" font-weight="600" fill="#334155">Query A (Full)</text>
        <text x="110" y="296" text-anchor="middle" font-size="11" font-weight="bold" fill="#1e40af">14.9× Faster</text>

        <!-- Query B CSV: 13.14s -> 131px -> y=129 -->
        <rect x="210" y="129" width="46" height="131" fill="#f97316" rx="4"/>
        <text x="233" y="119" text-anchor="middle" font-size="12" font-weight="bold" fill="#c2410c">13.14s</text>
        <!-- Query B Parquet: 0.46s -> 5px -> y=255 -->
        <rect x="264" y="255" width="46" height="5" fill="#3b82f6" rx="2"/>
        <text x="287" y="245" text-anchor="middle" font-size="12" font-weight="bold" fill="#1d4ed8">0.46s</text>
        <text x="260" y="280" text-anchor="middle" font-size="12" font-weight="600" fill="#334155">Query B (Filter)</text>
        <text x="260" y="296" text-anchor="middle" font-size="11" font-weight="bold" fill="#1e40af">28.6× Faster</text>
    </g>

    <text x="400" y="428" text-anchor="middle" font-size="12" fill="#64748b">Measured Result: Snappy Parquet shrinks storage by 84.7% and delivers 14.9×–28.6× speedup via column pruning &amp; pushdown.</text>
</svg>"""
    with open(os.path.join(DOCS_IMG_DIR, "chart1_storage_io.svg"), "w") as f:
        f.write(svg)
    print("✅ Created chart1_storage_io.svg")

# ----------------------------------------------------------------------
# 2. Chart 2: Model Accuracy vs Training Cost Trade-off — [MEASURED]
# ----------------------------------------------------------------------
def generate_chart2_models():
    svg = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 800 450" width="100%" height="100%" style="background:#ffffff; font-family:-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif;">
    <rect width="800" height="450" fill="#f8fafc" rx="12"/>
    <text x="400" y="42" text-anchor="middle" font-size="21" font-weight="bold" fill="#0f172a">Experiment 2: Accuracy (NWRMSLE) vs. Training Time [MEASURED]</text>
    <text x="400" y="67" text-anchor="middle" font-size="13" fill="#047857" font-weight="600">[MEASURED — experiment2_full.json] 9.35M Train / 299k Test (2 Workers, 4 Cores, 1.2GB Executor)</text>

    <!-- Axes -->
    <g transform="translate(100, 90)">
        <line x1="0" y1="270" x2="620" y2="270" stroke="#94a3b8" stroke-width="2"/>
        <line x1="0" y1="0" x2="0" y2="270" stroke="#94a3b8" stroke-width="2"/>
        
        <text x="310" y="315" text-anchor="middle" font-size="14" font-weight="bold" fill="#334155">Training Time (Categorical / Increasing Order)</text>
        <text x="-135" y="-60" transform="rotate(-90)" text-anchor="middle" font-size="14" font-weight="bold" fill="#334155">NWRMSLE (Lower is Better ↓)</text>
        
        <line x1="0" y1="0" x2="620" y2="0" stroke="#e2e8f0" stroke-dasharray="4"/>
        <text x="-10" y="5" text-anchor="end" font-size="11" fill="#64748b">0.65</text>
        <line x1="0" y1="90" x2="620" y2="90" stroke="#e2e8f0" stroke-dasharray="4"/>
        <text x="-10" y="95" text-anchor="end" font-size="11" fill="#64748b">0.60</text>
        <line x1="0" y1="180" x2="620" y2="180" stroke="#e2e8f0" stroke-dasharray="4"/>
        <text x="-10" y="185" text-anchor="end" font-size="11" fill="#64748b">0.55</text>
        <line x1="0" y1="270" x2="620" y2="270" stroke="#e2e8f0" stroke-dasharray="4"/>
        <text x="-10" y="275" text-anchor="end" font-size="11" fill="#64748b">0.50</text>

        <polyline points="50,36 210,183 380,229 550,233" fill="none" stroke="#6366f1" stroke-width="3" stroke-dasharray="6,4"/>

        <!-- Baseline -->
        <circle cx="50" cy="36" r="8" fill="#64748b"/>
        <text x="50" y="22" text-anchor="middle" font-size="12" font-weight="bold" fill="#475569">Baseline (0 s)</text>
        <text x="50" y="55" text-anchor="middle" font-size="11" fill="#475569">NWRMSLE: 0.6301</text>

        <!-- Linear Regression -->
        <circle cx="210" cy="183" r="8" fill="#3b82f6"/>
        <text x="210" y="165" text-anchor="middle" font-size="12" font-weight="bold" fill="#1d4ed8">Linear Reg (2.9 min)</text>
        <text x="210" y="202" text-anchor="middle" font-size="11" fill="#1e40af">NWRMSLE: 0.5481</text>

        <!-- Random Forest -->
        <circle cx="380" cy="229" r="11" fill="#10b981" stroke="#059669" stroke-width="3"/>
        <text x="380" y="200" text-anchor="middle" font-size="13" font-weight="bold" fill="#047857">★ Random Forest (21.6 min)</text>
        <text x="380" y="252" text-anchor="middle" font-size="12" font-weight="bold" fill="#065f46">NWRMSLE: 0.5229</text>
        <rect x="325" y="145" width="115" height="24" rx="12" fill="#d1fae5"/>
        <text x="382" y="161" text-anchor="middle" font-size="11" font-weight="bold" fill="#065f46">Best Trade-off</text>

        <!-- GBT -->
        <circle cx="550" cy="233" r="8" fill="#ef4444"/>
        <text x="550" y="215" text-anchor="middle" font-size="12" font-weight="bold" fill="#b91c1c">GBT (186.8 min / 3.1 h)</text>
        <text x="550" y="254" text-anchor="middle" font-size="11" fill="#991b1b">NWRMSLE: 0.5206</text>
        <rect x="495" y="265" width="115" height="24" rx="12" fill="#fee2e2"/>
        <text x="552" y="281" text-anchor="middle" font-size="11" font-weight="bold" fill="#991b1b">8.7× Slower for 0.4%</text>
    </g>

    <text x="400" y="425" text-anchor="middle" font-size="12" fill="#64748b">Measured Result: RF trains trees in parallel; GBT is sequential (~180 distributed passes), causing extreme overhead.</text>
</svg>"""
    with open(os.path.join(DOCS_IMG_DIR, "chart2_model_tradeoff.svg"), "w") as f:
        f.write(svg)
    print("✅ Created chart2_model_tradeoff.svg")

# ----------------------------------------------------------------------
# 3. Chart 3: Data Scalability Benchmark (Exp 3) — [MEASURED]
# ----------------------------------------------------------------------
def generate_chart3_scalability():
    svg = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 800 450" width="100%" height="100%" style="background:#ffffff; font-family:-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif;">
    <rect width="800" height="450" fill="#f8fafc" rx="12"/>
    <text x="400" y="42" text-anchor="middle" font-size="21" font-weight="bold" fill="#0f172a">Experiment 3: Data Scalability &amp; Stage Breakdown [MEASURED]</text>
    <text x="400" y="67" text-anchor="middle" font-size="13" fill="#047857" font-weight="600">[MEASURED — pipeline_runs.csv] 2 Workers (4 Cores, 1.2GB/exec) | Random Forest (30 trees, depth 10)</text>

    <!-- Legend -->
    <g transform="translate(170, 90)">
        <rect x="0" y="0" width="16" height="12" fill="#3b82f6" rx="2"/>
        <text x="24" y="11" font-size="12" fill="#334155">Parquet Read I/O</text>
        <rect x="150" y="0" width="16" height="12" fill="#8b5cf6" rx="2"/>
        <text x="174" y="11" font-size="12" fill="#334155">Feature Eng (Window Shuffle)</text>
        <rect x="370" y="0" width="16" height="12" fill="#10b981" rx="2"/>
        <text x="394" y="11" font-size="12" fill="#334155">RF Training + Eval</text>
    </g>

    <!-- Chart Body -->
    <g transform="translate(100, 120)">
        <line x1="40" y1="240" x2="580" y2="240" stroke="#94a3b8" stroke-width="2"/>
        <line x1="40" y1="0" x2="40" y2="240" stroke="#94a3b8" stroke-width="2"/>

        <!-- Y Axis: 0 to 500 s -> 240 px (1s = 0.48 px) -->
        <text x="30" y="245" text-anchor="end" font-size="11" fill="#64748b">0</text>
        <line x1="35" y1="192" x2="580" y2="192" stroke="#f1f5f9" stroke-width="1"/>
        <text x="30" y="197" text-anchor="end" font-size="11" fill="#64748b">100s</text>
        <line x1="35" y1="144" x2="580" y2="144" stroke="#f1f5f9" stroke-width="1"/>
        <text x="30" y="149" text-anchor="end" font-size="11" fill="#64748b">200s</text>
        <line x1="35" y1="96" x2="580" y2="96" stroke="#f1f5f9" stroke-width="1"/>
        <text x="30" y="101" text-anchor="end" font-size="11" fill="#64748b">300s</text>
        <line x1="35" y1="48" x2="580" y2="48" stroke="#f1f5f9" stroke-width="1"/>
        <text x="30" y="53" text-anchor="end" font-size="11" fill="#64748b">400s</text>
        <line x1="35" y1="0" x2="580" y2="0" stroke="#f1f5f9" stroke-width="1"/>
        <text x="30" y="5" text-anchor="end" font-size="11" fill="#64748b">500s</text>

        <!-- Bar 1: 2M (1.90M feats) | Read=4.06s (2px), FE=17.63s (8px), Train+Eval=76.96s (37px), Total=98.90s (47px) -->
        <g transform="translate(90, 0)">
            <rect x="0" y="238" width="75" height="2" fill="#3b82f6"/>
            <rect x="0" y="230" width="75" height="8" fill="#8b5cf6"/>
            <rect x="0" y="193" width="75" height="37" fill="#10b981" rx="3"/>
            <text x="37" y="182" text-anchor="middle" font-size="12" font-weight="bold" fill="#0f172a">98.9s (1.6m)</text>
            <text x="37" y="260" text-anchor="middle" font-size="13" font-weight="600" fill="#334155">1.90M Feats</text>
            <text x="37" y="277" text-anchor="middle" font-size="11" fill="#64748b">NWRMSLE: 0.5216</text>
        </g>

        <!-- Bar 2: 5M (4.78M feats) | Read=3.30s (2px), FE=23.91s (11px), Train+Eval=194.11s (93px), Total=221.49s (106px) -->
        <g transform="translate(255, 0)">
            <rect x="0" y="238" width="75" height="2" fill="#3b82f6"/>
            <rect x="0" y="227" width="75" height="11" fill="#8b5cf6"/>
            <rect x="0" y="134" width="75" height="93" fill="#10b981" rx="3"/>
            <text x="37" y="123" text-anchor="middle" font-size="12" font-weight="bold" fill="#0f172a">221.5s (3.7m)</text>
            <text x="37" y="260" text-anchor="middle" font-size="13" font-weight="600" fill="#334155">4.78M Feats</text>
            <text x="37" y="277" text-anchor="middle" font-size="11" fill="#64748b">NWRMSLE: 0.5252</text>
        </g>

        <!-- Bar 3: 10M (9.59M feats) | Read=3.27s (2px), FE=32.26s (15px), Train+Eval=397.67s (191px), Total=433.41s (208px) -->
        <g transform="translate(420, 0)">
            <rect x="0" y="238" width="75" height="2" fill="#3b82f6"/>
            <rect x="0" y="223" width="75" height="15" fill="#8b5cf6"/>
            <rect x="0" y="32" width="75" height="191" fill="#10b981" rx="3"/>
            <text x="37" y="21" text-anchor="middle" font-size="12" font-weight="bold" fill="#0f172a">433.4s (7.2m)</text>
            <text x="37" y="260" text-anchor="middle" font-size="13" font-weight="600" fill="#334155">9.59M Feats</text>
            <text x="37" y="277" text-anchor="middle" font-size="11" fill="#64748b">NWRMSLE: 0.5234</text>
        </g>

        <line x1="127" y1="193" x2="457" y2="32" stroke="#ef4444" stroke-width="2" stroke-dasharray="4"/>
    </g>

    <text x="400" y="425" text-anchor="middle" font-size="12" fill="#64748b">Measured Result: 5.06× rows → 4.38× runtime (sub-linear overhead amortization); RF train = 75%–90% of time.</text>
</svg>"""
    with open(os.path.join(DOCS_IMG_DIR, "chart3_data_scalability.svg"), "w") as f:
        f.write(svg)
    print("✅ Created chart3_data_scalability.svg")

# ----------------------------------------------------------------------
# 4. Chart 4: Horizontal Resource Scaling & Speedup (Exp 4) — [MEASURED]
# ----------------------------------------------------------------------
def generate_chart4_scaling():
    svg = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 800 450" width="100%" height="100%" style="background:#ffffff; font-family:-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif;">
    <rect width="800" height="450" fill="#f8fafc" rx="12"/>
    <text x="400" y="42" text-anchor="middle" font-size="21" font-weight="bold" fill="#0f172a">Experiment 4: Horizontal Scaling on Single Docker Host [MEASURED]</text>
    <text x="400" y="67" text-anchor="middle" font-size="13" fill="#047857" font-weight="600">[MEASURED — pipeline_runs.csv] 9.65M Feats | 1W (2C) vs 2W (4C) vs 3W (6 vCPU on 4-CPU Host)</text>

    <!-- Subplot 1: Total Runtime (s) -->
    <g transform="translate(60, 100)">
        <text x="140" y="25" text-anchor="middle" font-size="15" font-weight="bold" fill="#1e293b">Measured Runtime (Seconds)</text>
        <line x1="40" y1="240" x2="280" y2="240" stroke="#cbd5e1" stroke-width="2"/>
        
        <!-- Y Axis: 0 to 600s -> 240px (1s = 0.4px) -->
        <text x="35" y="245" text-anchor="end" font-size="11" fill="#94a3b8">0</text>
        <line x1="40" y1="160" x2="280" y2="160" stroke="#f1f5f9" stroke-width="1"/>
        <text x="35" y="165" text-anchor="end" font-size="11" fill="#94a3b8">200s</text>
        <line x1="40" y1="80" x2="280" y2="80" stroke="#f1f5f9" stroke-width="1"/>
        <text x="35" y="85" text-anchor="end" font-size="11" fill="#94a3b8">400s</text>

        <!-- 1W: 519.51s -> 208px -> y=32 -->
        <rect x="65" y="32" width="50" height="208" fill="#f59e0b" rx="4"/>
        <text x="90" y="23" text-anchor="middle" font-size="12" font-weight="bold" fill="#b45309">519.5s</text>
        <text x="90" y="260" text-anchor="middle" font-size="12" font-weight="600" fill="#334155">1 Worker</text>
        <text x="90" y="275" text-anchor="middle" font-size="10" fill="#64748b">(2 Cores)</text>

        <!-- 2W: 432.02s -> 173px -> y=67 -->
        <rect x="145" y="67" width="50" height="173" fill="#10b981" rx="4"/>
        <text x="170" y="58" text-anchor="middle" font-size="12" font-weight="bold" fill="#047857">432.0s ★</text>
        <text x="170" y="260" text-anchor="middle" font-size="12" font-weight="600" fill="#334155">2 Workers</text>
        <text x="170" y="275" text-anchor="middle" font-size="10" fill="#047857">(4 Cores Opt)</text>

        <!-- 3W: 527.42s -> 211px -> y=29 -->
        <rect x="225" y="29" width="50" height="211" fill="#ef4444" rx="4"/>
        <text x="250" y="20" text-anchor="middle" font-size="12" font-weight="bold" fill="#b91c1c">527.4s</text>
        <text x="250" y="260" text-anchor="middle" font-size="12" font-weight="600" fill="#334155">3 Workers</text>
        <text x="250" y="275" text-anchor="middle" font-size="10" fill="#b91c1c">(6 vCPU &gt; 4)</text>
    </g>

    <!-- Subplot 2: Measured Speedup vs Ideal -->
    <g transform="translate(420, 100)">
        <text x="160" y="25" text-anchor="middle" font-size="15" font-weight="bold" fill="#1e293b">Measured Speedup vs. Ideal</text>
        <line x1="50" y1="240" x2="290" y2="240" stroke="#cbd5e1" stroke-width="2"/>
        <line x1="50" y1="40" x2="50" y2="240" stroke="#cbd5e1" stroke-width="2"/>

        <!-- Y Axis: 0x to 3.5x -> 200px (1x = 57px) -->
        <text x="42" y="245" text-anchor="end" font-size="11" fill="#94a3b8">0x</text>
        <line x1="50" y1="183" x2="290" y2="183" stroke="#f1f5f9" stroke-width="1"/>
        <text x="42" y="188" text-anchor="end" font-size="11" fill="#94a3b8">1.0x</text>
        <line x1="50" y1="126" x2="290" y2="126" stroke="#f1f5f9" stroke-width="1"/>
        <text x="42" y="131" text-anchor="end" font-size="11" fill="#94a3b8">2.0x</text>
        <line x1="50" y1="69" x2="290" y2="69" stroke="#f1f5f9" stroke-width="1"/>
        <text x="42" y="74" text-anchor="end" font-size="11" fill="#94a3b8">3.0x</text>

        <!-- Ideal Linear -->
        <line x1="80" y1="183" x2="260" y2="69" stroke="#94a3b8" stroke-width="2" stroke-dasharray="6,4"/>
        <text x="270" y="65" font-size="11" fill="#94a3b8">Ideal (3.0×)</text>

        <!-- Actual Measured Speedup: 1W=1.00x (y=183), 2W=1.20x (y=240 - 1.20*57 = 171.6 -> 172), 3W=0.99x (y=184) -->
        <polyline points="80,183 170,172 260,184" fill="none" stroke="#2563eb" stroke-width="3"/>
        
        <circle cx="80" cy="183" r="6" fill="#2563eb"/>
        <text x="80" y="169" text-anchor="middle" font-size="12" font-weight="bold" fill="#1e40af">1.00×</text>
        <text x="80" y="260" text-anchor="middle" font-size="12" font-weight="600" fill="#334155">1 W</text>
        <text x="80" y="275" text-anchor="middle" font-size="10" fill="#64748b">Baseline</text>

        <circle cx="170" cy="172" r="7" fill="#10b981" stroke="#047857" stroke-width="2"/>
        <text x="170" y="156" text-anchor="middle" font-size="12" font-weight="bold" fill="#047857">1.20× Peak</text>
        <text x="170" y="260" text-anchor="middle" font-size="12" font-weight="600" fill="#334155">2 W</text>
        <text x="170" y="275" text-anchor="middle" font-size="10" fill="#047857">4/4 Host CPUs</text>

        <circle cx="260" cy="184" r="6" fill="#ef4444"/>
        <text x="260" y="168" text-anchor="middle" font-size="12" font-weight="bold" fill="#b91c1c">0.99×</text>
        <text x="260" y="260" text-anchor="middle" font-size="12" font-weight="600" fill="#334155">3 W</text>
        <text x="260" y="275" text-anchor="middle" font-size="10" fill="#b91c1c">Oversubscribed</text>
    </g>

    <text x="400" y="425" text-anchor="middle" font-size="12" fill="#64748b">Key Insight: 2W hits 1.20× peak on the 4-CPU Docker VM; 3W oversubscribes 6 vCPUs onto 4 physical CPUs + adds bridge shuffle.</text>
</svg>"""
    with open(os.path.join(DOCS_IMG_DIR, "chart4_resource_scaling.svg"), "w") as f:
        f.write(svg)
    print("✅ Created chart4_resource_scaling.svg")

if __name__ == "__main__":
    generate_chart1_storage()
    generate_chart2_models()
    generate_chart3_scalability()
    generate_chart4_scaling()
    print("🎉 All 4 charts successfully updated in docs/images/!")
