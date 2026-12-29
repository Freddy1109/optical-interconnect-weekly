#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
光通訊產業分類架構、供應鏈圖譜與摘要格式化模組 (Optical Interconnect Taxonomy)
==========================================================================
完整對應參考週報《Optical Interconnect Weekly | Executive Summary》六大類別與四大產業觀察維度：
1. 終端客戶（雷射供應與AI雲端需求）
2. 主動元件（高功率光源與VCSEL）
3. 被動元件（FAU 與高精度光學件）
4. 光引擎與光模組（3.2T / 6.4T 進展）
5. 製造與檢測（高功測試與晶粒測試）
6. 市場與技術（需求預測與供應鏈布局）

四大觀察維度：
- 需求面｜產品面｜製造面｜供應鏈
"""

import re
from typing import Any, Dict, List, Tuple

CATEGORIES: List[Dict[str, Any]] = [
    {
        "id": "end_customer",
        "name": "終端客戶",
        "subtitle": "雷射供應與AI雲端需求",
        "icon": "server",
        "color": "#1a56a8",
        "keywords": [
            "aws", "amazon", "oracle", "google", "alphabet", "meta", "microsoft", "azure",
            "nvidia", "輝達", "amd", "broadcom", "博通", "openai", "xai", "anthropic",
            "csp", "hyperscaler", "雲端巨頭", "雲端服務", "ai資料中心", "ai 資料中心",
            "ai基礎設施", "ai 基礎設施", "ai infrastructure", "capex", "資本支出",
            "stmicro", "意法半導體", "scale-out", "scale-up", "光互連合作", "rubin",
            "blackwell", "spectrum-x", "quantum-x", "tpu", "trainium", "mtia", "asic",
        ],
    },
    {
        "id": "active",
        "name": "主動元件",
        "subtitle": "高功率光源與VCSEL",
        "icon": "chip",
        "color": "#1a56a8",
        "keywords": [
            "cw laser", "cw雷射", "cw 雷射", "高功率雷射", "雷射晶片", "雷射二極體",
            "eml", "dfb", "vcsel", "pcsel", "inp", "磷化銦", "磊晶", "epiwafer",
            "photodiode", "pd晶片", "光源", "els", "external laser", "外置光源",
            "源杰", "源傑", "光環", "聯亞", "全新", "環宇", "華星光", "長光華芯",
            "lumentum", "coherent", "axt", "axti", "macom", "sumitomo electric",
            "住友電工", "古河電工", "furukawa", "mitsubishi electric", "三菱電機",
            "broadcom laser", "laser diode", "indium phosphide", "dml", "soa",
        ],
    },
    {
        "id": "passive",
        "name": "被動元件",
        "subtitle": "FAU 與高精度光學件",
        "icon": "fiber",
        "color": "#1a56a8",
        "keywords": [
            "fau", "fiber array", "光纖陣列", "v-groove", "v型槽", "v槽", "mpo",
            "mt ferrule", "插芯", "光纖連接器", "光學元件", "微透鏡", "microlens",
            "濾光片", "隔離器", "isolator", "法拉第", "保偏光纖", "pm fiber",
            "空芯光纖", "hollow-core", "hcf", "光纖纜線", "ocs", "光交換機", "光開關",
            "天孚", "天孚通信", "光聖", "上詮", "波若威", "聯光通", "先進光",
            "太辰光", "仕佳光子", "康寧", "corning", "senko", "us conec", "合聖",
            "前鼎", "眾達", "光被動", "被動元件", "光耦合元件",
        ],
    },
    {
        "id": "module",
        "name": "光引擎與光模組",
        "subtitle": "3.2T / 6.4T 進展",
        "icon": "module",
        "color": "#1a56a8",
        "keywords": [
            "光引擎", "optical engine", "oe", "光模組", "光收發模組", "transceiver",
            "cpo", "npo", "lpo", "lro", "矽光子", "矽光", "silicon photonics", "siph",
            "pic", "eic", "3d異質整合", "異質整合", "coupe", "台積電", "tsmc",
            "1.6t", "3.2t", "6.4t", "800g", "1.6tbps", "3.2tbps", "6.4tbps", "400g",
            "中際旭創", "旭創", "innolight", "新易盛", "eoptolink", "光迅", "accelink",
            "義禾", "英偉芯", "聯鈞", "智邦", "訊芯", "日月光", "ase", "marvell",
            "fabrinet", "aaoi", "applied optoelectronics", "ayar labs", "celestial ai",
            "lightmatter", "ranovus", "nubix", "enablence", "cisco", "acacia", "arista",
            "co-packaged optics", "near-packaged optics", "pluggable", "可插拔",
        ],
    },
    {
        "id": "testing",
        "name": "製造與檢測",
        "subtitle": "高功測試與晶粒測試",
        "icon": "testing",
        "color": "#1a56a8",
        "keywords": [
            "200g/lane", "224g", "448g", "光電測試", "晶粒測試", "die-level", "die level",
            "wafer-level", "晶圓級測試", "測試光源", "insertion", "光耦合", "主動對準",
            "active alignment", "自動化組裝", "封裝前測試", "量測", "檢測", "探針卡",
            "probe card", "點測", "分選", "燒錄", "老化測試", "burn-in", "良率",
            "閎康", "keysight", "是德", "光焱", "光焱科技", "旺矽", "穎崴", "致茂",
            "均豪", "志聖", "惠特", "汎銓", "宜特", "exfo", "viavi", "formfactor",
            "ficontec", "mycronic", "advantest", "teradyne", "anritsu", "安立知",
            "矽格", "京元電", "矽品", "封測", "先進封裝測試",
        ],
    },
    {
        "id": "market",
        "name": "市場與技術",
        "subtitle": "需求預測與供應鏈布局",
        "icon": "chart",
        "color": "#1a56a8",
        "keywords": [
            "trendforce", "集邦", "lightcounting", "yole", "omdia", "gartner", "idc",
            "資策會", "mic", "工研院", "itri", "semi", "矽光子聯盟", "ofc", "ecoc",
            "cioe", "光博會", "市場規模", "需求預測", "預估", "出貨量", "滲透率", "cagr",
            "非中供應鏈", "去中化", "供應鏈多元化", "出口管制", "美中科技管制", "關稅",
            "tariff", "export control", "白皮書", "路線圖", "roadmap", "標準組織",
            "oif", "ieee", "產業展望", "供需缺口", "缺貨", "漲價", "產能瓶頸",
        ],
    },
]

CATEGORY_MAP: Dict[str, Dict[str, Any]] = {c["id"]: c for c in CATEGORIES}
CATEGORY_ORDER: List[str] = [c["id"] for c in CATEGORIES]

# 必須至少命中一項光通訊核心詞彙，避免混入無關半導體或大盤雜訊
OPTICAL_CORE_GATES: List[str] = [
    "光通訊", "光通信", "矽光子", "矽光", "cpo", "npo", "lpo", "fau", "v-groove",
    "光引擎", "光模組", "光收發", "光互連", "光學互連", "optical interconnect",
    "optical transceiver", "silicon photonics", "co-packaged optics", "photonics",
    "optical engine", "cw laser", "cw雷射", "vcsel", "pcsel", "eml", "dfb", "磷化銦",
    "inp", "fiber array", "光纖陣列", "光纖", "空芯光纖", "hollow-core", "mpo",
    "1.6t", "3.2t", "6.4t", "800g", "200g/lane", "224g", "光電測試", "光耦合",
    "雷射晶片", "雷射二極體", "高功率雷射", "die-level", "coupe", "光交換", "ocs",
    "聯亞", "光聖", "上詮", "波若威", "華星光", "光環", "聯光通", "聯鈞", "眾達",
    "前鼎", "合聖", "訊芯", "光焱", "天孚", "源杰", "中際旭創", "旭創", "新易盛",
    "光迅", "太辰光", "仕佳光子", "lumentum", "coherent", "fabrinet", "aaoi",
    "ayar labs", "celestial ai", "lightmatter", "corning", "ficontec", "exfo",
    "lightcounting", "ofc", "ecoc", "cioe",
]

# 技術規格標籤與商業成熟度對照（英文縮寫嚴格使用單字邊界，避免如 tokenpost 誤判為 NPO）
TECH_SPECS: List[Dict[str, str]] = [
    {"tag": "CPO", "patterns": r"(?<![a-z0-9])cpo(?![a-z0-9])|co-packaged optics|共同封裝光學|共封裝光學", "maturity": "認證中 / 早期試產", "stage_code": "cert"},
    {"tag": "NPO", "patterns": r"(?<![a-z0-9])npo(?![a-z0-9])|near-packaged optics|近封裝光學", "maturity": "認證中 / 2026-27 放量", "stage_code": "cert"},
    {"tag": "LPO", "patterns": r"(?<![a-z0-9])lpo(?![a-z0-9])|linear-drive|線性驅動", "maturity": "小量導入 / 認證中", "stage_code": "cert"},
    {"tag": "800G", "patterns": r"(?<![a-z0-9])800g(?:bps)?(?![a-z0-9])", "maturity": "已量產（主力出貨）", "stage_code": "mass"},
    {"tag": "1.6T", "patterns": r"(?<![a-z0-9])1\.6t(?:bps)?(?![a-z0-9])", "maturity": "量產爬坡（2026 主軸）", "stage_code": "mass"},
    {"tag": "3.2T", "patterns": r"(?<![a-z0-9])3\.2t(?:bps)?(?![a-z0-9])", "maturity": "工程驗證 / 2027 目標", "stage_code": "cert"},
    {"tag": "6.4T", "patterns": r"(?<![a-z0-9])6\.4t(?:bps)?(?![a-z0-9])", "maturity": "遠期藍圖 / 2027-28+", "stage_code": "future"},
    {"tag": "SiPh/PIC", "patterns": r"矽光子|矽光|silicon photonics|(?<![a-z0-9])siph(?![a-z0-9])|(?<![a-z0-9])pic(?![a-z0-9])|coupe", "maturity": "量產擴張 / 3D 整合中", "stage_code": "mass"},
    {"tag": "CW Laser", "patterns": r"cw laser|cw雷射|cw 雷射|高功率雷射|外置光源|(?<![a-z0-9])els(?![a-z0-9])", "maturity": "已量產（供需吃緊）", "stage_code": "mass"},
    {"tag": "EML/InP", "patterns": r"(?<![a-z0-9])eml(?![a-z0-9])|磷化銦|(?<![a-z0-9])inp(?![a-z0-9])|indium phosphide", "maturity": "已量產（產能瓶頸）", "stage_code": "mass"},
    {"tag": "VCSEL/PCSEL", "patterns": r"(?<![a-z0-9])vcsel(?![a-z0-9])|(?<![a-z0-9])pcsel(?![a-z0-9])", "maturity": "VCSEL 已量產 / PCSEL 研發中", "stage_code": "cert"},
    {"tag": "FAU/V-Groove", "patterns": r"(?<![a-z0-9])fau(?![a-z0-9])|fiber array|光纖陣列|v-groove|v型槽|v槽", "maturity": "認證中 / 客製化擴產", "stage_code": "cert"},
    {"tag": "200G/lane", "patterns": r"200g/lane|(?<![a-z0-9])224g(?![a-z0-9])|(?<![a-z0-9])448g(?![a-z0-9])", "maturity": "量產導入 / 測試升級", "stage_code": "mass"},
    {"tag": "Die-Level測試", "patterns": r"die-level|die level|晶粒測試|wafer-level|光電測試|封裝前測試", "maturity": "認證中 / 設備放量", "stage_code": "cert"},
    {"tag": "空芯光纖/OCS", "patterns": r"空芯光纖|hollow-core|(?<![a-z0-9])ocs(?![a-z0-9])|光交換|光開關", "maturity": "早期導入 / 認證中", "stage_code": "future"},
]

# 跨市場光通訊關鍵供應鏈廠商圖譜（用於事件實體識別與影響對照表）
SUPPLY_CHAIN_ENTITIES: List[Dict[str, Any]] = [
    # 終端客戶 / AI 系統
    {"name": "NVIDIA 輝達", "ticker": "NVDA (US)", "region": "US", "cat": "end_customer", "role": "AI 算力與 CPO 交換器架構定義者", "aliases": ["nvidia", "輝達", "nvda"]},
    {"name": "AWS (Amazon)", "ticker": "AMZN (US)", "region": "US", "cat": "end_customer", "role": "超大規模雲端 AI 光互連買方", "aliases": ["aws", "amazon", "亞馬遜"]},
    {"name": "Oracle 甲骨文", "ticker": "ORCL (US)", "region": "US", "cat": "end_customer", "role": "AI 基礎設施高速擴張客戶", "aliases": ["oracle", "甲骨文"]},
    {"name": "Google / Alphabet", "ticker": "GOOGL (US)", "region": "US", "cat": "end_customer", "role": "OCS 光交換機與 TPU 光互連領導者", "aliases": ["google", "alphabet", "谷歌"]},
    {"name": "Meta", "ticker": "META (US)", "region": "US", "cat": "end_customer", "role": "開放光網路與 800G/1.6T 採購主力", "aliases": ["meta"]},
    {"name": "Microsoft 微軟", "ticker": "MSFT (US)", "region": "US", "cat": "end_customer", "role": "Azure AI 資料中心與空芯光纖推動者", "aliases": ["microsoft", "微軟", "azure"]},
    {"name": "Broadcom 博通", "ticker": "AVGO (US)", "region": "US", "cat": "end_customer", "role": "交換器 ASIC 與 Bailly CPO 平台龍頭", "aliases": ["broadcom", "博通", "avgo"]},
    {"name": "STMicroelectronics", "ticker": "STM (EU)", "region": "EU", "cat": "end_customer", "role": "矽光 PIC 製程與 AWS 光互連夥伴", "aliases": ["stmicroelectronics", "stmicro", "意法半導體"]},

    # 主動元件（雷射 / InP / 磊晶）
    {"name": "聯亞", "ticker": "3081.TW", "region": "TW", "cat": "active", "role": "台灣 InP 矽光雷射磊晶片核心廠", "aliases": ["聯亞", "3081"]},
    {"name": "光環", "ticker": "3234.TW", "region": "TW", "cat": "active", "role": "CW Laser / VCSEL / PCSEL 光源廠", "aliases": ["光環", "3234"]},
    {"name": "全新", "ticker": "2455.TW", "region": "TW", "cat": "active", "role": "InP / GaAs 光電子磊晶片供應商", "aliases": ["全新", "2455"]},
    {"name": "環宇-KY", "ticker": "4991.TW", "region": "TW", "cat": "active", "role": "高速 PD / 光電化合物代工", "aliases": ["環宇", "4991"]},
    {"name": "華星光", "ticker": "4979.TW", "region": "TW", "cat": "active", "role": "CW Laser 封裝與 800G 光引擎代工", "aliases": ["華星光", "4979"]},
    {"name": "Lumentum", "ticker": "LITE (US)", "region": "US", "cat": "active", "role": "全球 EML / 高功率 CW 雷射晶片龍頭", "aliases": ["lumentum", "lite"]},
    {"name": "Coherent", "ticker": "COHR (US)", "region": "US", "cat": "active", "role": "InP 雷射與高速光收發器垂直巨頭", "aliases": ["coherent", "cohr"]},
    {"name": "AXT", "ticker": "AXTI (US)", "region": "US", "cat": "active", "role": "上游 InP 磷化銦基板供應商", "aliases": ["axt", "axti"]},
    {"name": "源杰科技", "ticker": "688498.SH", "region": "CN", "cat": "active", "role": "中國高功率 CW / EML 雷射晶片領先廠", "aliases": ["源杰", "源傑"]},
    {"name": "住友電工", "ticker": "5802.T", "region": "JP", "cat": "active", "role": "日本 InP 基板、EML 與光纖巨頭", "aliases": ["住友電工", "sumitomo electric", "5802"]},
    {"name": "古河電工", "ticker": "5801.T", "region": "JP", "cat": "active", "role": "日本高功率泵浦與 CW 雷射主力", "aliases": ["古河電工", "furukawa", "5801"]},

    # 被動元件（FAU / V-Groove / MPO / 光纖）
    {"name": "光聖", "ticker": "6442.TW", "region": "TW", "cat": "passive", "role": "美系 CSP 高芯數光被動纜線與連接器主力", "aliases": ["光聖", "6442"]},
    {"name": "上詮", "ticker": "3363.TW", "region": "TW", "cat": "passive", "role": "台積電 CPO 聯盟 ReLFACon FAU 關鍵夥伴", "aliases": ["上詮", "3363"]},
    {"name": "波若威", "ticker": "3163.TW", "region": "TW", "cat": "passive", "role": "FAU / 光分歧器與 CPO 光學套件廠", "aliases": ["波若威", "3163"]},
    {"name": "聯光通", "ticker": "4903.TW", "region": "TW", "cat": "passive", "role": "客製化 FAU（與工研院合作）與光纖元件", "aliases": ["聯光通", "4903"]},
    {"name": "先進光", "ticker": "3362.TW", "region": "TW", "cat": "passive", "role": "高精度光學件與 V-Groove 送樣切入", "aliases": ["先進光", "3362"]},
    {"name": "合聖", "ticker": "7928.TW", "region": "TW", "cat": "passive", "role": "高階光通訊精密零組件與連接方案", "aliases": ["合聖", "7928"]},
    {"name": "天孚通信", "ticker": "300394.SZ", "region": "CN", "cat": "passive", "role": "全球光引擎與 CPO 配套被動元件龍頭", "aliases": ["天孚", "天孚通信"]},
    {"name": "Corning 康寧", "ticker": "GLW (US)", "region": "US", "cat": "passive", "role": "AI 資料中心高密度光纖與 CPO 光學連接", "aliases": ["corning", "康寧", "glw"]},
    {"name": "太辰光", "ticker": "300570.SZ", "region": "CN", "cat": "passive", "role": "MPO 連接器與 MT 插芯主要供應商", "aliases": ["太辰光"]},

    # 光引擎與光模組
    {"name": "台積電 TSMC", "ticker": "2330.TW / TSM", "region": "TW", "cat": "module", "role": "COUPE 矽光製程與 CoWoS-CPO 異質整合核心", "aliases": ["台積電", "tsmc", "coupe", "2330"]},
    {"name": "聯鈞", "ticker": "3450.TW", "region": "TW", "cat": "module", "role": "AOC / 光收發器封裝與雷射代工主力", "aliases": ["聯鈞", "3450"]},
    {"name": "眾達-KY", "ticker": "4977.TW", "region": "TW", "cat": "module", "role": "博通光模組與外置光源模組合作廠", "aliases": ["眾達", "4977"]},
    {"name": "訊芯-KY", "ticker": "6451.TW", "region": "TW", "cat": "module", "role": "高速光收發 SiP 與 CPO 封裝佈局", "aliases": ["訊芯", "6451"]},
    {"name": "日月光投控", "ticker": "3711.TW", "region": "TW", "cat": "module", "role": "VIPack 先進封裝與矽光異質整合", "aliases": ["日月光", "ase", "3711"]},
    {"name": "智邦", "ticker": "2345.TW", "region": "TW", "cat": "module", "role": "800G/1.6T AI 交換器與 CPO 系統整合", "aliases": ["智邦", "2345"]},
    {"name": "中際旭創 InnoLight", "ticker": "300308.SZ", "region": "CN", "cat": "module", "role": "全球 800G/1.6T 光模組市佔龍頭", "aliases": ["中際旭創", "旭創", "innolight"]},
    {"name": "新易盛 Eoptolink", "ticker": "300502.SZ", "region": "CN", "cat": "module", "role": "高速 800G/1.6T/LPO 與 6.4T NPO 積極擴張廠", "aliases": ["新易盛", "eoptolink"]},
    {"name": "Fabrinet", "ticker": "FN (US)", "region": "US", "cat": "module", "role": "非中高速光模組與矽光製造代工龍頭", "aliases": ["fabrinet"]},
    {"name": "AAOI", "ticker": "AAOI (US)", "region": "US", "cat": "module", "role": "美系 800G/1.6T 雷射與光模組供應商", "aliases": ["aaoi", "applied optoelectronics"]},
    {"name": "Marvell", "ticker": "MRVL (US)", "region": "US", "cat": "module", "role": "光通訊 DSP、矽光光引擎與 3.2T 方案", "aliases": ["marvell", "mrvl"]},
    {"name": "Ayar Labs / Lightmatter", "ticker": "Private (US)", "region": "US", "cat": "module", "role": "新創光學 I/O 與 CPO 光引擎先鋒", "aliases": ["ayar labs", "lightmatter", "celestial ai"]},
    {"name": "義禾 / 英偉芯", "ticker": "Private (CN)", "region": "CN", "cat": "module", "role": "矽光 PIC 與 3.2T/6.4T 3D 異質整合光引擎", "aliases": ["義禾", "英偉芯"]},

    # 製造與檢測
    {"name": "閎康", "ticker": "3587.TW", "region": "TW", "cat": "testing", "role": "半導體材料分析與 200G/lane 光電測試平台", "aliases": ["閎康", "3587"]},
    {"name": "光焱科技", "ticker": "7728.TW", "region": "TW", "cat": "testing", "role": "矽光晶粒級（Die-Level）光電測試光源設備", "aliases": ["光焱", "光焱科技", "7728"]},
    {"name": "旺矽", "ticker": "6223.TW", "region": "TW", "cat": "testing", "role": "矽光子晶圓測試探針卡與光電探針系統", "aliases": ["旺矽", "6223"]},
    {"name": "穎崴", "ticker": "6515.TW", "region": "TW", "cat": "testing", "role": "CPO 光電共測插座與高頻測試介面", "aliases": ["穎崴", "6515"]},
    {"name": "致茂", "ticker": "2360.TW", "region": "TW", "cat": "testing", "role": "SLT 測試與光子量測設備", "aliases": ["致茂", "2360"]},
    {"name": "惠特", "ticker": "6706.TW", "region": "TW", "cat": "testing", "role": "雷射點測分選與矽光子點測設備", "aliases": ["惠特", "6706"]},
    {"name": "Keysight 是德", "ticker": "KEYS (US)", "region": "US", "cat": "testing", "role": "200G/lane 與 1.6T/3.2T 高速光電量測儀器龍頭", "aliases": ["keysight", "是德"]},
    {"name": "ficonTEC", "ticker": "Private (EU)", "region": "EU", "cat": "testing", "role": "全球矽光耦合與自動化組裝設備龍頭", "aliases": ["ficontec"]},
    {"name": "EXFO / Viavi", "ticker": "US/CA", "region": "US", "cat": "testing", "role": "光網路與收發器量測儀器大廠", "aliases": ["exfo", "viavi", "formfactor"]},

    # 市場與研究機構
    {"name": "TrendForce 集邦", "ticker": "Research", "region": "GLOBAL", "cat": "market", "role": "CPO / NPO / AI 伺服器供應鏈市調機構", "aliases": ["trendforce", "集邦"]},
    {"name": "LightCounting", "ticker": "Research", "region": "GLOBAL", "cat": "market", "role": "全球權威光通訊市場研究機構", "aliases": ["lightcounting"]},
    {"name": "Yole / Omdia", "ticker": "Research", "region": "GLOBAL", "cat": "market", "role": "矽光子與化合物半導體市調機構", "aliases": ["yole", "omdia"]},
    {"name": "資策會 MIC / 工研院", "ticker": "Research", "region": "TW", "cat": "market", "role": "台灣產業政策、非中供應鏈與矽光技術智庫", "aliases": ["資策會", "mic", "工研院", "itri"]},
]


def _kw_match(kw: str, text: str) -> bool:
    if len(kw) <= 4 and kw.isascii() and kw.replace("-", "").isalnum():
        return bool(re.search(rf"(?<![a-z0-9]){re.escape(kw)}(?![a-z0-9])", text))
    return kw in text


def is_optical_relevant(title: str, snippet: str = "") -> Tuple[bool, int]:
    """嚴格判斷新聞是否屬於光通訊／矽光子／AI光互連產業，回傳 (是否通過, 相關分數)"""
    t_low = (title or "").lower()
    text = f"{t_low} {(snippet or '').lower()}"
    score = 0
    for kw in OPTICAL_CORE_GATES:
        if _kw_match(kw, t_low):
            score += 3
        elif _kw_match(kw, text):
            score += 1
    if score == 0:
        return False, 0
    hard_noise = ["bepicolombo", "spacecraft", "推進器", "太空船", "軌道器", "水星探測", "與光通訊產業無關", "與光通訊無關"]
    if any(hn in text for hn in hard_noise):
        return False, 0
    noise_words = ["眼科", "近視", "雷射美容", "醫美", "皮秒", "除毛", "手機鏡頭", "單眼相機", "led路燈", "舞台燈光"]
    if any(nw in text for nw in noise_words) and score < 5:
        return False, 0
    return True, score


def classify_category(title: str, snippet: str = "", hint_cat: str = "") -> str:
    """將光通訊新聞精準分類至六大類別"""
    t_low = (title or "").lower()
    s_low = (snippet or "").lower()
    best_cat = hint_cat if hint_cat in CATEGORY_MAP else "module"
    best_score = -1

    for cat in CATEGORIES:
        cid = cat["id"]
        sc = 0
        for kw in cat["keywords"]:
            if _kw_match(kw, t_low):
                sc += 4
            elif _kw_match(kw, s_low):
                sc += 1
        if hint_cat == cid:
            sc += 2
        if sc > best_score:
            best_score = sc
            best_cat = cid
    return best_cat


def extract_entities(text: str) -> List[Dict[str, str]]:
    """從文字中擷取涉及的光通訊供應鏈廠商"""
    low = f" {(text or '').lower()} "
    found: List[Dict[str, str]] = []
    seen = set()
    for ent in SUPPLY_CHAIN_ENTITIES:
        if ent["name"] in seen:
            continue
        for alias in ent["aliases"]:
            a = alias.lower()
            if len(a) <= 3 and a.isascii():
                if re.search(rf"(?<![a-z0-9]){re.escape(a.strip())}(?![a-z0-9])", low):
                    found.append({"name": ent["name"], "ticker": ent["ticker"], "region": ent["region"], "cat": ent["cat"], "role": ent["role"]})
                    seen.add(ent["name"])
                    break
            else:
                if a in low:
                    found.append({"name": ent["name"], "ticker": ent["ticker"], "region": ent["region"], "cat": ent["cat"], "role": ent["role"]})
                    seen.add(ent["name"])
                    break
    return found


def extract_tech_tags(text: str) -> List[str]:
    """從文字中擷取關鍵光通訊技術規格標籤"""
    low = (text or "").lower()
    tags: List[str] = []
    for spec in TECH_SPECS:
        if re.search(spec["patterns"], low, re.IGNORECASE):
            tags.append(spec["tag"])
    return tags[:6]


def extract_numbers_and_timelines(text: str) -> List[str]:
    """擷取金額、出貨量、年份季度等關鍵量化數據"""
    if not text:
        return []
    patterns = [
        r"202[6-9]\s*(?:Q[1-4]|H[12]|上半年|下半年|年)?",
        r"(?:RMB|USD|US\$|NT\$|新台幣|人民幣|美元|\$)\s*[0-9,.]+\s*(?:億|千萬|百萬|萬|B|M|billion|million)?",
        r"[0-9,.]+\s*(?:萬顆|億顆|萬支|億元|億美元|%|倍|Tbps|Gbps|G/lane)",
    ]
    hits: List[str] = []
    seen = set()
    for pat in patterns:
        for m in re.findall(pat, text, flags=re.IGNORECASE):
            s = re.sub(r"\s+", " ", m).strip()
            if s and s not in seen:
                seen.add(s)
                hits.append(s)
    return hits[:6]


def clean_headline_title(raw_title: str) -> Tuple[str, str]:
    """清理 Google News 結尾媒體名稱，回傳 (乾淨標題, 來源媒體)"""
    t = re.sub(r"\s+", " ", (raw_title or "")).strip()
    source = ""
    for sep in (" - ", " | ", "｜", " — "):
        if sep in t:
            parts = t.rsplit(sep, 1)
            if 1 <= len(parts[1].strip()) <= 28 and len(parts[0].strip()) >= 8:
                t = parts[0].strip()
                source = parts[1].strip()
                break
    return t, source


def format_executive_bullet(title: str, snippet: str = "", entities: List[Dict[str, str]] = None) -> str:
    """
    將新聞標題／摘要精煉成類似參考圖《Executive Summary》的一句話重點格式：
    例如：「光聖：深化美系 CSP 光被動供應，受惠高速光互連擴建需求。」
    """
    clean_t, _ = clean_headline_title(title)
    # 去除多餘括號宣傳字樣
    clean_t = re.sub(r"【[^】]{1,16}】", "", clean_t).strip()
    clean_t = re.sub(r"\[[^\]]{1,16}\]", "", clean_t).strip()
    clean_t = re.sub(r"\s+", " ", clean_t)
    if len(clean_t) > 95:
        clean_t = clean_t[:92].rstrip(" ,，、；;:") + "…"
    # 補齊中文句號（若為中文標題）
    has_cjk = bool(re.search(r"[\u4e00-\u9fff]", clean_t))
    if has_cjk and not clean_t.endswith(("。", "！", "？", "…")):
        clean_t += "。"
    return clean_t


def _norm_compare(text: str) -> str:
    return re.sub(r"[\s\W_]+", "", (text or "").lower())


def is_redundant_snippet(title: str, snippet: str, source: str = "") -> bool:
    """判斷 RSS snippet 是否僅為『標題 + 來源媒體』的重複字串（常見於 Google News RSS）"""
    s = (snippet or "").strip()
    if not s:
        return True
    ns = _norm_compare(s)
    nt = _norm_compare(title)
    nsrc = _norm_compare(source)
    if not ns:
        return True
    if ns == nt or (nsrc and ns == nt + nsrc) or (nsrc and ns == nsrc + nt):
        return True
    # 若去除標題與來源後剩餘有效字元不足 18 字，視為沒有實質補充內容
    rem = ns
    if nt and nt in rem:
        rem = rem.replace(nt, "", 1)
    if nsrc and nsrc in rem:
        rem = rem.replace(nsrc, "", 1)
    return len(rem) < 18


def build_fallback_brief(item: Dict[str, Any]) -> str:
    """在尚未經 Gemini 生成 AI 導讀前，建立具閱讀判斷價值的多行繁中內容簡述（避免重複標題）"""
    title = (item.get("title") or "").strip()
    bullet = (item.get("bullet") or "").strip()
    snippet = (item.get("snippet") or "").strip()
    source = (item.get("source") or "").strip()
    cat_id = item.get("category") or "module"
    cat_info = CATEGORY_MAP.get(cat_id) or {}
    cat_name = cat_info.get("name") or item.get("category_name") or "光通訊產業"
    cat_sub = cat_info.get("subtitle") or ""

    parts: List[str] = []

    if snippet and not is_redundant_snippet(title, snippet, source):
        parts.append(snippet[:360] + ("…" if len(snippet) > 360 else ""))
    else:
        lang = item.get("lang") or ""
        lang_label = "英文報導" if lang.startswith("en") else ("簡中報導" if lang == "zh-CN" else "新聞報導")
        if title and _norm_compare(title) != _norm_compare(bullet):
            parts.append(f"【{source or '來源'}{lang_label}】原文聚焦「{title}」，歸類於光通訊「{cat_name}（{cat_sub}）」環節。")
        else:
            parts.append(f"【{source or '來源'}{lang_label}】聚焦光通訊「{cat_name}（{cat_sub}）」領域動態。")

    # 補充涉及廠商與其在光通訊供應鏈的角色
    ent_names = item.get("entities") or []
    if ent_names:
        ent_lookup = {e["name"]: e for e in SUPPLY_CHAIN_ENTITIES}
        ent_descs = []
        for name in ent_names[:3]:
            info = ent_lookup.get(name)
            if info:
                ent_descs.append(f"{name}（{info['role']}）")
            else:
                ent_descs.append(name)
        parts.append("涉及關鍵廠商：" + "、".join(ent_descs) + "。")

    # 補充技術規格與商業成熟度
    tech_tags = item.get("tech_tags") or []
    if tech_tags:
        spec_lookup = {s["tag"]: s["maturity"] for s in TECH_SPECS}
        spec_descs = [f"{t}（{spec_lookup[t]}）" if t in spec_lookup else t for t in tech_tags[:3]]
        parts.append("相關技術與進度：" + "、".join(spec_descs) + "。")

    # 補充關鍵數字／時程
    metrics = item.get("metrics") or []
    if metrics:
        parts.append("文內關鍵數據／時程：" + "、".join(metrics[:4]) + "。")

    return "\n".join(parts)
