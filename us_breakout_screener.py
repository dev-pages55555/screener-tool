from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import re
import socket
import threading
import time
import urllib.request
import webbrowser
import pandas as pd
import yfinance as yf

PORT = 8765

RAW_WATCHLIST = [
    # --- 既存ウォッチリスト（146銘柄） ---
    "NVDA", "AMD", "ARM", "MRVL", "MU", "SMCI", "VRT", "AVGO", "QCOM", "INTC",
    "TSM", "ASML", "AMAT", "LRCX", "ON", "MCHP", "SWKS", "CRUS", "ALAB", "CRDO",
    "PLTR", "NET", "DDOG", "CRWD", "ZS", "OKTA", "SNOW", "MDB", "PATH", "GTLB",
    "IOT", "TWLO", "DOCU", "ZM", "TEAM", "HUBS", "BILL", "TOST", "FOUR", "GDDY",
    "WIX", "APP", "DUOL", "TTD", "ROKU", "U", "RBLX", "DT", "ESTC", "S",
    "CYBR", "TENB", "VRNS", "QLYS", "BOX", "DBX", "FIVN", "RNG", "ASAN", "MNDY",
    "HOOD", "SOFI", "AFRM", "UPST", "SHOP", "XYZ", "COIN", "PYPL", "NU", "MELI",
    "SE", "GRAB", "CPNG", "PDD", "BABA", "JD", "FUTU", "TIGR", "PINS", "SNAP",
    "UBER", "LYFT", "DASH", "ABNB", "DKNG", "EXPE", "BKNG", "CHWY", "ETSY", "EBAY",
    "W", "CVNA", "KMX", "CARG", "CELH", "ELF", "ONON", "HIMS", "CAVA", "SG",
    "BROS", "SHAK", "CROX", "DECK", "ANF", "LULU", "NKE", "UAA", "SKX", "BIRK",
    "WRBY", "YETI", "ULTA", "CMG", "WING", "TXRH", "DPZ", "SBUX", "MCD", "KO",
    "PEP", "MNST", "KVUE", "RKLB", "ASTS", "LUNR", "IONQ", "RGTI", "QBTS", "SOUN",
    "BBAI", "ETN", "GEV", "CEG", "VST", "OKLO", "SMR", "CCJ", "UEC", "NXE",
    "ENPH", "FSLR", "NEE", "TSLA", "RIVN", "LCID", "XPEV", "NIO", "LI", "F", "GM",

    # --- 追加プール：半導体・ハードウェア・精密機器 ---
    "TER", "ENTG", "ONTO", "ACLS", "FORM", "COHR", "LITE", "FN", "FLEX", "JBL",
    "CLS", "SANM", "VSH", "DIOD", "SLAB", "SYNA", "POWI", "SMTC", "RMBS", "LSCC",
    "MPWR", "NXPI", "TXN", "ADI", "KLAC", "SNPS", "CDNS", "KEYS", "TRMB", "ZBRA",
    "CGNX", "NOVT", "OLED", "WOLF", "AEIS", "MKSI", "UCTT", "ICHR", "AMKR", "SITM",

    # --- 追加プール：クラウド・SaaS・ITサービス ---
    "FTNT", "PANW", "AKAM", "FFIV", "GEN", "CHKP", "RPD", "VRRM", "MANH", "BSY",
    "PTC", "TYL", "GWRE", "PCOR", "NCNO", "WK", "APPF", "BL", "QTWO", "ALTR",
    "CFLT", "BRZE", "FRSH", "KVYO", "CWAN", "PEGA", "NICE", "GLOB", "EPAM", "DAVA",
    "KD", "CTSH", "IT", "ACN", "NOW", "CRM", "WDAY", "VEEV", "INTU", "ADSK",
    "ADBE", "ORCL", "IBM", "CSCO", "ANET", "NTAP", "PSTG", "HPE", "DELL", "NTNX",

    # --- 追加プール：フィンテック・金融・保険・取引所 ---
    "ALLY", "SYF", "COF", "AXP", "V", "MA", "FIS", "FISV", "GPN", "WEX",
    "CPAY", "EEFT", "WU", "MORN", "FDS", "MSCI", "SPGI", "ICE", "CME", "NDAQ",
    "CBOE", "MKTX", "IBKR", "SCHW", "LPLA", "SF", "RJF", "EVR", "MC", "HLI",
    "PIPR", "JEF", "STEP", "OWL", "APO", "KKR", "BX", "CG", "ARES", "TPG",
    "KNSL", "RLI", "WRB", "AJG", "BRO", "ERIE", "RYAN", "AFL", "MET", "PRU",

    # --- 追加プール：ヘルスケア・医療機器・バイオ ---
    "ISRG", "DXCM", "PODD", "TNDM", "INSP", "IRTC", "PEN", "GMED", "NVST", "ALGN",
    "HOLX", "STE", "TFX", "ICUI", "HAE", "MASI", "NEOG", "EXAS", "NTRA", "GH",
    "TWST", "BEAM", "CRSP", "NTLA", "VRTX", "REGN", "AMGN", "GILD", "BIIB", "ALNY",
    "INCY", "NBIX", "UTHR", "EXEL", "HALO", "PTCT", "ACAD", "ARWR", "IONS", "SRPT",
    "BMRN", "RARE", "FOLD", "ARGX", "PCVX", "VKTX", "MDGL", "CYTK", "KRYS", "DOCS",
    "TDOC", "OSCR", "UNH", "ELV", "CI", "HUM", "CNC", "MOH", "HCA", "THC",
    "UHS", "ENSG", "ACHC", "CHE", "BIO", "MTD", "WAT", "A", "ILMN", "RVTY",

    # --- 追加プール：消費財・小売・外食・レジャー ---
    "WMT", "TGT", "COST", "BJ", "DG", "DLTR", "FIVE", "OLLI", "TSCO", "HD",
    "LOW", "FND", "RH", "WSM", "BBY", "GME", "DKS", "ASO", "FL", "BOOT",
    "SHOO", "TPR", "CPRI", "RL", "PVH", "VFC", "LEVI", "GAP", "AEO", "URBN",
    "BBWI", "VSCO", "EL", "COTY", "EPC", "CL", "PG", "CHD", "CLX", "KMB",
    "KDP", "STZ", "SAM", "TAP", "DEO", "HSY", "MDLZ", "GIS", "CPB", "CAG",
    "SJM", "HRL", "TSN", "PPC", "CALM", "FIZZ", "SFM", "KR", "ACI", "GO",
    "USFD", "SYY", "PFGC", "CHEF", "EAT", "DRI", "CAKE", "BLMN", "PLAY", "JACK",
    "WEN", "QSR", "YUM", "PZZA", "PTLO", "MAR", "HLT", "H", "WH", "CHH",
    "RCL", "CCL", "NCLH", "VIK", "DAL", "UAL", "AAL", "LUV", "ALK", "JBLU",
    "SKYW", "TRIP", "MMYT", "TCOM", "LVS", "MGM", "WYNN", "CZR", "PENN", "BYD",
    "RRR", "CHDN", "FUN", "MTN", "PLNT", "GOLF", "MODG", "BC", "PII", "HOG",
    "THO", "WGO", "LCII", "PATK",

    # --- 追加プール：インフラ・建設・防衛・エネルギー・資源 ---
    "CAT", "DE", "URI", "AOS", "TT", "CARR", "JCI", "LII", "WSO", "AAON",
    "FIX", "EME", "MTZ", "PWR", "MYRG", "PRIM", "DY", "STRL", "ROAD", "VMC",
    "MLM", "EXP", "USLM", "BLD", "IBP", "TREX", "FBIN", "MAS", "OC", "AWI",
    "JELD", "DHI", "LEN", "PHM", "NVR", "TOL", "KBH", "TMHC", "MTH", "MHO",
    "CCS", "LGIH", "GRBK", "CVCO", "SKY", "GE", "HON", "MMM", "EMR", "ROK",
    "AME", "PH", "ITW", "DOV", "IR", "XYL", "IEX", "NDSN", "GGG", "ITT",
    "FLS", "CR", "CW", "RBC", "TRN", "WAB", "GNRC", "HUBB", "AYI", "NVT",
    "ATKR", "ENS", "MOD", "SPXC", "FELE", "MLI", "UFPI", "BCC", "LPX", "WFG",
    "CLF", "NUE", "STLD", "RS", "CMC", "ATI", "CRS", "FCX", "SCCO", "AA",
    "CENX", "MP", "ALB", "SQM", "LAC", "SGML", "LMT", "RTX", "NOC", "GD",
    "BA", "LHX", "TDG", "HWM", "HEI", "AXON", "KTOS", "AVAV", "MRC", "LDOS",
    "SAIC", "BAH", "CACI", "PSN", "KBR", "J", "ACM", "TTEK", "WCN", "WM",
    "RSG", "CWST", "CLH", "XOM", "CVX", "COP", "EOG", "DVN", "FANG", "APA",
    "OXY", "CTRA", "EQT", "AR", "RRC", "EXE", "SLB", "HAL", "BKR", "NOV",
    "FTI", "CHX", "WHD", "LBRT", "HP", "PTEN", "RIG", "VAL", "NE", "TDW",
    "OII", "HLX", "MPC", "VLO", "PSX", "PBF", "DINO", "DK", "PARR", "KMI",
    "WMB", "OKE", "TRGP", "LNG", "ET", "EPD", "MPLX", "PAA", "DTM", "AM",
    "WES", "SEDG", "RUN", "ARRY", "NXT", "SHLS", "CWEN", "BEP", "AES", "SO",
    "DUK", "D", "AEP", "EXC", "SRE", "PCG", "EIX", "PEG", "XEL", "ED",
    "WEC", "ES", "AWK", "WTRG"
]


def fetch_sp_mid_small(include_small_cap=False):
    urls = ["https://en.wikipedia.org/wiki/List_of_S%26P_400_companies"]
    if include_small_cap:
        urls.append("https://en.wikipedia.org/wiki/List_of_S%26P_600_companies")
    extra = []
    for url in urls:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            html = urllib.request.urlopen(req, timeout=10).read().decode("utf-8", errors="ignore")
            try:
                for df in pd.read_html(io.StringIO(html)):
                    col = next((c for c in ["Symbol", "Ticker symbol"] if c in df.columns), None)
                    if col:
                        extra.extend(
                            df[col].dropna().astype(str).str.strip().str.replace(".", "-", regex=False).tolist()
                        )
                        break
            except Exception:
                tbl = re.search(r'<table[^>]*id="constituents"[^>]*>(.*?)</table>', html, re.S)
                target = tbl.group(1) if tbl else html
                rows = re.findall(
                    r'<tr[^>]*>\s*<td[^>]*>(?:<a[^>]*>)?([A-Z]{1,5}(?:\.[A-Z])?)(?:</a>)?</td>',
                    target,
                    re.S,
                )
                extra.extend([r.replace(".", "-") for r in rows])
        except Exception as e:
            print(f"追加銘柄の取得スキップ: {e}")
    return extra


# include_small_cap=True にすると S&P 600（小型株約600社）も追加されます
WATCHLIST = list(dict.fromkeys(RAW_WATCHLIST + fetch_sp_mid_small(include_small_cap=True)))


def get_local_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def fetch_stock_detail(ticker, tech_metrics=None):
    tk = yf.Ticker(ticker)
    info = tk.info

    price = None
    if tech_metrics and "price" in tech_metrics:
        price = tech_metrics["price"]
    else:
        hist = tk.history(period="5d")
        if not hist.empty:
            price = float(hist["Close"].iloc[-1])
        else:
            price = info.get("currentPrice") or info.get("regularMarketPrice")

    if not price:
        return None

    roe = info.get("returnOnEquity")
    rev_growth = info.get("revenueGrowth")
    eps_growth = info.get("earningsGrowth") or info.get("earningsQuarterlyGrowth")
    per = info.get("forwardPE") or info.get("trailingPE")
    name = info.get("shortName") or ticker
    long_name = info.get("longName") or name
    sector = info.get("sector") or "N/A"
    website = info.get("website") or ""

    today = datetime.now().date()
    earnings_str = "不明"
    earnings_warn = False
    try:
        cal = tk.calendar
        if isinstance(cal, dict) and "Earnings Date" in cal:
            ed_list = cal["Earnings Date"]
            if ed_list:
                next_ed = ed_list[0]
                if hasattr(next_ed, "date"):
                    next_ed = next_ed.date()
                days_until = (next_ed - today).days
                earnings_str = f"{next_ed} ({days_until}日後)"
                if 0 <= days_until < 14:
                    earnings_warn = True
    except Exception:
        pass

    return {
        "ticker": ticker,
        "name": str(name),
        "longName": str(long_name),
        "sector": sector,
        "website": str(website),
        "price": round(float(price), 2),
        "stopLoss": round(float(price) * 0.92, 2),
        "highRatio": round(tech_metrics["ratio_to_high"] * 100, 1) if tech_metrics else None,
        "return3m": round(tech_metrics["return_3m"] * 100, 1) if tech_metrics else None,
        "volRatio": round(tech_metrics["vol_ratio"], 2) if tech_metrics else None,
        "roe": round(roe * 100, 1) if roe is not None else None,
        "revGrowth": round(rev_growth * 100, 1) if rev_growth is not None else None,
        "epsGrowth": round(eps_growth * 100, 1) if eps_growth is not None else None,
        "per": round(per, 1) if per is not None else None,
        "earnings": earnings_str,
        "earningsWarn": earnings_warn,
    }


def run_screening(max_price=150.0, min_roe=10.0, max_per=45.0):
    tickers = WATCHLIST
    data = yf.download(
        tickers, period="1y", group_by="ticker", auto_adjust=True, progress=False
    )
    available = set(data.columns.get_level_values(0))
    tech_passed = []

    for ticker in tickers:
        if ticker not in available:
            continue
        try:
            df = data[ticker].dropna()
            if len(df) < 130:
                continue
            close = df["Close"]
            volume = df["Volume"]
            current_price = float(close.iloc[-1])
            high_52w = float(df["High"].max())
            price_3m_ago = float(close.iloc[-63])

            if current_price > max_price:
                continue
            ratio_to_high = current_price / high_52w
            if ratio_to_high < 0.97:  # 52週高値まであと3%以内に接近している銘柄だけ残す
                continue
            return_3m = (current_price - price_3m_ago) / price_3m_ago
            if return_3m < 0.12:
                continue

            # 高値から落ちてきた銘柄を弾き、下から上向きに接近中の銘柄だけ通す
            ma_5d = float(close.tail(5).mean())
            price_5d_ago = float(close.iloc[-6])
            if not (current_price >= ma_5d and current_price > price_5d_ago):
                continue
            ma_13w = float(close.tail(65).mean())
            ma_26w = float(close.tail(130).mean())
            if not (current_price > ma_13w > ma_26w):
                continue

            vol_5d = float(volume.tail(5).mean())
            vol_50d = float(volume.tail(50).mean())
            vol_ratio = vol_5d / vol_50d if vol_50d > 0 else 0

            tech_passed.append({
                "ticker": ticker,
                "price": current_price,
                "ratio_to_high": ratio_to_high,
                "return_3m": return_3m,
                "vol_ratio": vol_ratio,
            })
        except Exception:
            continue

    # 高値に近い順で並べ、アクセス制限防止のため上位40銘柄を詳細取得
    tech_passed.sort(key=lambda x: -x["ratio_to_high"])
    tech_passed = tech_passed[:40]

    results = []
    for item in tech_passed:
        try:
            detail = fetch_stock_detail(item["ticker"], item)
            if not detail:
                continue
            is_strict = (
                detail["roe"] is not None
                and detail["roe"] >= min_roe
                and detail["revGrowth"] is not None
                and detail["revGrowth"] >= 10.0
                and detail["epsGrowth"] is not None
                and detail["epsGrowth"] >= 15.0
                and detail["per"] is not None
                and 0 < detail["per"] <= max_per
            )
            detail["matchType"] = "★完全一致" if is_strict else "〇チャート一致"
            results.append(detail)
            time.sleep(0.25)
        except Exception:
            continue

    results.sort(
        key=lambda x: (
            0 if x["matchType"] == "★完全一致" else 1,
            -(x["highRatio"] or 0),
        )
    )
    return results


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="ja">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>新高値ブレイク＋ROE 統合トレードスタジオ</title>
<style>
  :root {
    --bg: #0b1120;
    --card: #151f32;
    --card-hover: #1e293b;
    --border: #2a3954;
    --text: #f1f5f9;
    --muted: #94a3b8;
    --accent: #38bdf8;
    --green: #10b981;
    --red: #f43f5e;
    --yellow: #f59e0b;
    --purple: #a78bfa;
  }
- { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "Hiragino Sans", "Meiryo", sans-serif;
    background: var(--bg);
    color: var(--text);
    line-height: 1.5;
    padding-bottom: 50px;
  }
  header {
    background: #0f172a;
    border-bottom: 1px solid var(--border);
    padding: 16px 24px;
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: center;
    gap: 12px;
    position: sticky;
    top: 0;
    z-index: 100;
  }
  .logo { font-size: 1.15rem; font-weight: 800; color: var(--accent); }
  .logo span { color: var(--text); font-weight: 600; font-size: 0.9rem; margin-left: 8px; }
  .tabs { display: flex; gap: 8px; flex-wrap: wrap; }
  .tab-btn {
    background: var(--card);
    color: var(--muted);
    border: 1px solid var(--border);
    padding: 9px 16px;
    border-radius: 8px;
    cursor: pointer;
    font-weight: 700;
    font-size: 0.9rem;
    transition: all 0.15s;
  }
  .tab-btn:hover { color: var(--text); border-color: var(--accent); }
  .tab-btn.active {
    background: var(--accent);
    color: #09101d;
    border-color: var(--accent);
  }
  .container { max-width: 1150px; margin: 24px auto; padding: 0 18px; }
  .panel { display: none; }
  .panel.active { display: block; }

  .card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 20px;
    margin-bottom: 20px;
  }
  .card-title { font-size: 1.05rem; font-weight: 700; margin-bottom: 14px; display: flex; align-items: center; gap: 8px; }

  .controls { display: flex; flex-wrap: wrap; gap: 14px; align-items: flex-end; }
  .field { display: flex; flex-direction: column; gap: 5px; }
  .field label { font-size: 0.8rem; color: var(--muted); font-weight: 600; }
  .field input {
    background: #0b1120;
    border: 1px solid var(--border);
    color: var(--text);
    padding: 8px 12px;
    border-radius: 8px;
    width: 120px;
    font-size: 0.95rem;
    font-weight: 700;
  }
  .btn {
    background: var(--accent);
    color: #09101d;
    border: none;
    padding: 10px 20px;
    border-radius: 8px;
    font-weight: 800;
    font-size: 0.95rem;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 6px;
    text-decoration: none;
    transition: opacity 0.15s;
  }
  .btn:hover { opacity: 0.88; }
  .btn:disabled { opacity: 0.5; cursor: not-allowed; }
  .btn-green { background: var(--green); color: #052e16; }
  .btn-yellow { background: var(--yellow); color: #1c1917; }
  .btn-purple { background: var(--purple); color: #1e1b4b; }
  .btn-outline { background: transparent; color: var(--text); border: 1px solid var(--border); }
  .btn-outline:hover { border-color: var(--accent); color: var(--accent); }
  .btn-sm { padding: 6px 12px; font-size: 0.82rem; }

  table { width: 100%; border-collapse: collapse; margin-top: 10px; font-size: 0.88rem; }
  th, td { padding: 11px 10px; text-align: left; border-bottom: 1px solid var(--border); white-space: nowrap; }
  th { color: var(--muted); font-size: 0.78rem; text-transform: uppercase; }
  tr:hover { background: var(--card-hover); }
  .badge {
    display: inline-block;
    padding: 3px 8px;
    border-radius: 6px;
    font-size: 0.76rem;
    font-weight: 800;
  }
  .badge-star { background: rgba(16, 185, 129, 0.2); color: var(--green); border: 1px solid var(--green); }
  .badge-ok { background: rgba(56, 189, 248, 0.15); color: var(--accent); }
  .badge-warn { background: rgba(244, 63, 94, 0.2); color: var(--red); margin-left: 4px; }

  .ticker-bar { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 18px; }
  .ticker-pill {
    background: var(--card);
    border: 1px solid var(--border);
    color: var(--text);
    padding: 8px 16px;
    border-radius: 999px;
    cursor: pointer;
    font-weight: 700;
    font-size: 0.9rem;
  }
  .ticker-pill.active { background: var(--accent); color: #09101d; border-color: var(--accent); }

  .grid-2 { display: grid; grid-template-columns: 1.4fr 1fr; gap: 20px; }
  @media (max-width: 820px) { .grid-2 { grid-template-columns: 1fr; } }

  .metric-grid { display: grid; grid-template-columns: repeat(3, 1fr); gap: 10px; margin: 16px 0; }
  .metric-box { background: #0b1120; padding: 12px; border-radius: 8px; border: 1px solid var(--border); }
  .metric-label { font-size: 0.75rem; color: var(--muted); }
  .metric-val { font-size: 1.15rem; font-weight: 800; margin-top: 2px; }

  .research-group { margin-top: 16px; padding-top: 14px; border-top: 1px solid var(--border); }
  .research-title { font-size: 0.8rem; color: var(--muted); font-weight: 700; margin-bottom: 8px; }
  .action-row { display: flex; flex-wrap: wrap; gap: 8px; }

  .stop-box {
    background: rgba(244, 63, 94, 0.1);
    border: 1px solid rgba(244, 63, 94, 0.4);
    border-radius: 10px;
    padding: 14px;
    margin-top: 14px;
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 10px;
  }

  textarea {
    width: 100%;
    min-height: 130px;
    background: #0b1120;
    color: var(--text);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 12px;
    font-family: monospace;
    font-size: 0.92rem;
    margin-bottom: 12px;
  }
  .toast {
    position: fixed;
    bottom: 24px;
    right: 24px;
    background: var(--green);
    color: #052e16;
    padding: 12px 20px;
    border-radius: 8px;
    font-weight: 800;
    display: none;
    z-index: 999;
    box-shadow: 0 8px 24px rgba(0,0,0,0.4);
  }
  .spinner {
    display: inline-block;
    width: 16px;
    height: 16px;
    border: 3px solid rgba(9,16,29,0.3);
    border-top-color: #09101d;
    border-radius: 50%;
    animation: spin 0.8s linear infinite;
  }
  @keyframes spin { to { transform: rotate(360deg); } }

  /* スマホ画面幅（768px以下）専用の自動調整（PC画面には影響しません） */
  @media (max-width: 768px) {
    header { padding: 12px 14px; }
    .logo { font-size: 1rem; }
    .logo span { display: block; margin-left: 0; font-size: 0.78rem; }
    .tabs { width: 100%; }
    .tab-btn { flex: 1; padding: 8px 6px; font-size: 0.78rem; text-align: center; }
    .container { margin: 14px auto; padding: 0 12px; }
    .card { padding: 14px; }
    .controls { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
    .controls .btn { grid-column: 1 / -1; width: 100%; }
    .field input { width: 100%; }
    .metric-grid { grid-template-columns: repeat(2, 1fr); }
    .action-row .btn { flex: 1 1 calc(50% - 8px); font-size: 0.82rem; padding: 9px 10px; }
    .ticker-bar { flex-wrap: nowrap; overflow-x: auto; padding-bottom: 6px; -webkit-overflow-scrolling: touch; }
    .ticker-pill { flex-shrink: 0; }
    .toast { left: 14px; right: 14px; text-align: center; }
  }
</style>
</head>
<body>

<header>
  <div class="logo">📈 新高値ブレイク＋ROE スタジオ <span>米国1株トレード専用（__POOL_COUNT__社監視）</span></div>
  <div class="tabs">
    <button class="tab-btn active" onclick="switchTab('tab-screen', this)">🔍 ① 自動スクリーニング</button>
    <button class="tab-btn" onclick="switchTab('tab-analyze', this)">📰 ② ニュース・SNS・注文</button>
    <button class="tab-btn" onclick="switchTab('tab-paste', this)">📋 ③ 貼付・追加</button>
  </div>
</header>

<div class="container">

  <!-- TAB 1: スクリーニング画面 -->
  <div id="tab-screen" class="panel active">
    <div class="card">
      <div class="card-title">⚙️ スクリーニング条件（本のルール＋2.4万円予算）</div>
      <div class="controls">
        <div class="field">
          <label>株価上限 ($)</label>
          <input type="number" id="cfg-price" value="150" step="5">
        </div>
        <div class="field">
          <label>最低 ROE (%)</label>
          <input type="number" id="cfg-roe" value="10" step="1">
        </div>
        <div class="field">
          <label>上限 PER (倍)</label>
          <input type="number" id="cfg-per" value="45" step="5">
        </div>
        <button class="btn" id="btn-scan" onclick="runScan()">🚀 __POOL_COUNT__社を最新データでスキャン</button>
      </div>
      <p id="scan-status" style="margin-top:10px; font-size:0.85rem; color:var(--muted);">
        ※ ボタンを押すとYahoo Financeから__POOL_COUNT__社の最新株価・52週高値・ROE・決算日を自動取得します（約20〜35秒）。
      </p>
    </div>

    <div class="card">
      <div class="card-title">📋 抽出候補リスト（クリックでニュース・SNS・逆指値画面へ移動）</div>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr>
              <th>判定</th>
              <th>コード</th>
              <th>銘柄名</th>
              <th>現在値</th>
              <th>逆指値(-8%)</th>
              <th>高値比</th>
              <th>ROE</th>
              <th>売上増 / 利益増</th>
              <th>PER</th>
              <th>次回決算</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody id="screen-tbody"></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB 2: ニュース・チャート・注文計算画面 -->
  <div id="tab-analyze" class="panel">
    <div class="ticker-bar" id="ticker-pills"></div>

    <div class="grid-2">
      <div class="card" id="detail-card"></div>

      <div class="card">
        <div class="card-title">🧮 iSPEED 注文＆損切り計算機</div>
        <div class="controls" style="margin-bottom:14px;">
          <div class="field">
            <label>1回の投資予算 (円)</label>
            <input type="number" id="calc-budget" value="24000" step="1000" oninput="renderDetail()">
          </div>
          <div class="field">
            <label>ドル円レート (円/$)</label>
            <input type="number" id="calc-fx" value="155" step="1" oninput="renderDetail()">
          </div>
        </div>
        <div id="calc-output"></div>
      </div>
    </div>
  </div>

  <!-- TAB 3: 貼付・銘柄追加画面 -->
  <div id="tab-paste" class="panel">
    <div class="card">
      <div class="card-title">📋 銘柄コード貼り付け・クイック追加</div>
      <p style="font-size:0.88rem; color:var(--muted); margin-bottom:12px;">
        気になる米国株のティッカー（例：<code>NVDA</code> や <code>PLTR, SOFI, HIMS</code>）や、スクリーニング結果のテキストをそのまま貼り付けてボタンを押すと、最新株価・逆指値・ニュース＆SNS検索リンクを自動生成して分析画面を開きます。
      </p>
      <textarea id="paste-input" placeholder="例：NVDA, PLTR, DUOL&#10;またはティッカーを含むテキストをそのまま貼り付け..."></textarea>
      <button class="btn btn-green" id="btn-paste" onclick="importPasted()">✨ 読み込んでニュース・注文画面へ移動</button>
    </div>
  </div>

</div>

<div class="toast" id="toast">コピーしました！</div>

<script>
  const POOL_COUNT = __POOL_COUNT__;

  let stocks = [
    {
      ticker: "ELF", name: "e.l.f. Beauty, Inc.", longName: "e.l.f. Beauty, Inc.",
      sector: "Consumer Defensive", website: "https://www.elfbeauty.com",
      price: 111.21, stopLoss: 102.31, highRatio: 90.3, return3m: 12.9, volRatio: 1.09,
      roe: 7.3, revGrowth: 51.4, epsGrowth: 900.0, per: 26.5,
      earnings: "2027-02-04 (78日後)", earningsWarn: false, matchType: "〇チャート一致"
    },
    {
      ticker: "BILL", name: "BILL Holdings, Inc.", longName: "BILL Holdings, Inc.",
      sector: "Technology", website: "https://www.bill.com",
      price: 64.88, stopLoss: 59.69, highRatio: 99.1, return3m: 36.9, volRatio: 1.85,
      roe: 1.4, revGrowth: 12.5, epsGrowth: null, per: 14.0,
      earnings: "2027-02-05 (79日後)", earningsWarn: false, matchType: "〇チャート一致"
    },
    {
      ticker: "BOX", name: "Box, Inc.", longName: "Box, Inc.",
      sector: "Technology", website: "https://www.box.com",
      price: 42.92, stopLoss: 39.49, highRatio: 95.6, return3m: 30.5, volRatio: 0.59,
      roe: 70.2, revGrowth: 9.2, epsGrowth: 80.0, per: 24.7,
      earnings: "2026-12-02 (14日後)", earningsWarn: true, matchType: "〇チャート一致"
    }
  ];

  let selectedTicker = "ELF";

  function getCleanCompanyName(name) {
    return (name || "")
      .replace(/,?\s*\b(Inc|Incorporated|Corp|Corporation|Holdings|Holding|Ltd|Limited|Company|Co|Group|PLC|NV|SA|AG)\b\.?/gi, "")
      .replace(/\s+/g, " ")
      .trim();
  }

  function switchTab(tabId, btnEl) {
    document.querySelectorAll('.panel').forEach(p => p.classList.remove('active'));
    document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
    document.getElementById(tabId).classList.add('active');
    if (btnEl) {
      btnEl.classList.add('active');
    } else {
      const idx = tabId === 'tab-screen' ? 0 : tabId === 'tab-analyze' ? 1 : 2;
      document.querySelectorAll('.tab-btn')[idx].classList.add('active');
    }
    if (tabId === 'tab-analyze') {
      renderPills();
      renderDetail();
    }
  }

  function showToast(msg) {
    const t = document.getElementById('toast');
    t.textContent = msg;
    t.style.display = 'block';
    setTimeout(() => { t.style.display = 'none'; }, 2200);
  }

  function copyText(txt, label) {
    navigator.clipboard.writeText(String(txt));
    showToast(`${label} (${txt}) をコピーしました！`);
  }

  function renderTable() {
    const tbody = document.getElementById('screen-tbody');
    if (!stocks.length) {
      tbody.innerHTML = '<tr><td colspan="11" style="text-align:center;color:var(--muted);">該当銘柄がありません。条件を少し緩めて再スキャンしてください。</td></tr>';
      return;
    }
    tbody.innerHTML = stocks.map(s => {
      const badgeCls = s.matchType.includes('完全') ? 'badge-star' : 'badge-ok';
      const warnHtml = s.earningsWarn ? '<span class="badge badge-warn">⚠️決算直前</span>' : '';
      return `
        <tr>
          <td><span class="badge ${badgeCls}">${s.matchType}</span>${warnHtml}</td>
          <td style="font-weight:800;color:var(--accent);">${s.ticker}</td>
          <td>${s.name.slice(0, 20)}</td>
          <td style="font-weight:700;">$${s.price.toFixed(2)}</td>
          <td style="color:var(--red);font-weight:700;">$${s.stopLoss.toFixed(2)}</td>
          <td>${s.highRatio !== null ? s.highRatio + '%' : '-'}</td>
          <td>${s.roe !== null ? s.roe + '%' : '-'}</td>
          <td>${s.revGrowth !== null ? '+' + s.revGrowth + '%' : '-'} / ${s.epsGrowth !== null ? '+' + s.epsGrowth + '%' : '-'}</td>
          <td>${s.per !== null ? s.per + '倍' : '-'}</td>
          <td style="font-size:0.8rem;">${s.earnings}</td>
          <td>
            <button class="btn btn-sm" onclick="openAnalyze('${s.ticker}')">📰 分析・SNS →</button>
          </td>
        </tr>
      `;
    }).join('');
  }

  function openAnalyze(ticker) {
    selectedTicker = ticker;
    switchTab('tab-analyze');
  }

  function renderPills() {
    const bar = document.getElementById('ticker-pills');
    bar.innerHTML = stocks.map(s => `
      <button class="ticker-pill ${s.ticker === selectedTicker ? 'active' : ''}" onclick="selectTicker('${s.ticker}')">
        ${s.ticker} ($${s.price.toFixed(2)})
      </button>
    `).join('');
  }

  function selectTicker(ticker) {
    selectedTicker = ticker;
    renderPills();
    renderDetail();
  }

  function renderDetail() {
    const s = stocks.find(x => x.ticker === selectedTicker) || stocks[0];
    if (!s) return;
    selectedTicker = s.ticker;

    const cleanName = getCleanCompanyName(s.longName || s.name) || s.ticker;

    // 株式・チャート系リンク
    const jpNewsUrl = `https://www.google.com/search?q=${encodeURIComponent(s.ticker + ' ' + cleanName + ' 株 ニュース 決算')}&tbm=nws`;
    const usNewsUrl = `https://finance.yahoo.com/quote/${encodeURIComponent(s.ticker)}/news/`;
    const chartUrl = `https://www.tradingview.com/chart/?symbol=${encodeURIComponent(s.ticker)}&interval=W`;

    // 株以外のSNS・口コミ・公式サイトリンク
    const officialSiteUrl = s.website && s.website.startsWith('http')
      ? s.website
      : `https://www.google.com/search?q=${encodeURIComponent(cleanName + ' official website')}`;
    const xSearchUrl = `https://x.com/search?q=${encodeURIComponent('"' + cleanName + '"')}&src=typed_query&f=live`;
    const redditUrl = `https://www.google.com/search?q=${encodeURIComponent('site:reddit.com "' + cleanName + '"')}`;
    const generalNewsUrl = `https://www.google.com/search?q=${encodeURIComponent('"' + cleanName + '" -stock -share -nasdaq -nyse')}&tbm=nws`;
    const tiktokUrl = `https://www.tiktok.com/search?q=${encodeURIComponent(cleanName)}`;

    document.getElementById('detail-card').innerHTML = `
      <div style="display:flex; justify-content:space-between; align-items:flex-start; flex-wrap:wrap; gap:10px;">
        <div>
          <span class="badge badge-ok">${s.sector}</span>
          ${s.earningsWarn ? '<span class="badge badge-warn">⚠️決算2週間以内</span>' : ''}
          <h2 style="font-size:1.5rem; margin-top:6px;">${s.ticker} <span style="font-size:1rem; color:var(--muted); font-weight:500;">${s.name}</span></h2>
        </div>
        <div style="text-align:right;">
          <div style="font-size:0.78rem; color:var(--muted);">現在株価</div>
          <div style="font-size:1.7rem; font-weight:800; color:var(--accent);">$${s.price.toFixed(2)}</div>
        </div>
      </div>

      <div class="metric-grid">
        <div class="metric-box"><div class="metric-label">ROE (基準10%+)</div><div class="metric-val">${s.roe !== null ? s.roe + '%' : '-'}</div></div>
        <div class="metric-box"><div class="metric-label">売上成長 (基準10%+)</div><div class="metric-val">${s.revGrowth !== null ? '+' + s.revGrowth + '%' : '-'}</div></div>
        <div class="metric-box"><div class="metric-label">利益成長 (基準15%+)</div><div class="metric-val">${s.epsGrowth !== null ? '+' + s.epsGrowth + '%' : '-'}</div></div>
        <div class="metric-box"><div class="metric-label">予想PER (買い45倍以下)</div><div class="metric-val">${s.per !== null ? s.per + '倍' : '-'}</div></div>
        <div class="metric-box"><div class="metric-label">52週高値比</div><div class="metric-val">${s.highRatio !== null ? s.highRatio + '%' : '-'}</div></div>
        <div class="metric-box"><div class="metric-label">次回決算日</div><div class="metric-val" style="font-size:0.92rem;">${s.earnings}</div></div>
      </div>

      <div class="stop-box">
        <div>
          <div style="font-size:0.8rem; color:#fda4af; font-weight:700;">🛡️ iSPEED 逆指値（−8%損切りライン）</div>
          <div style="font-size:1.35rem; font-weight:800; color:var(--red);">$${s.stopLoss.toFixed(2)}</div>
        </div>
        <button class="btn btn-outline btn-sm" onclick="copyText('${s.stopLoss.toFixed(2)}', '逆指値価格')">📋 逆指値価格をコピー</button>
      </div>

      <div class="research-group">
        <div class="research-title">📈 チャート・株式ニュース</div>
        <div class="action-row">
          <a class="btn btn-yellow btn-sm" href="${chartUrl}" target="_blank" rel="noopener">📈 週足チャート</a>
          <a class="btn btn-green btn-sm" href="${jpNewsUrl}" target="_blank" rel="noopener">📰 日本語株ニュース</a>
          <a class="btn btn-outline btn-sm" href="${usNewsUrl}" target="_blank" rel="noopener">🇺🇸 Yahoo英語ニュース</a>
        </div>
      </div>

      <div class="research-group">
        <div class="research-title">🔍 株以外の一次情報・一般SNS口コミ（検索名: ${cleanName}）</div>
        <div class="action-row">
          <a class="btn btn-purple btn-sm" href="${officialSiteUrl}" target="_blank" rel="noopener">🏢 公式サイト</a>
          <a class="btn btn-outline btn-sm" href="${xSearchUrl}" target="_blank" rel="noopener">𝕏 Xで一般口コミ</a>
          <a class="btn btn-outline btn-sm" href="${redditUrl}" target="_blank" rel="noopener">🗣️ Reddit本音検索</a>
          <a class="btn btn-outline btn-sm" href="${generalNewsUrl}" target="_blank" rel="noopener">🌐 英語一般ニュース</a>
          <a class="btn btn-outline btn-sm" href="${tiktokUrl}" target="_blank" rel="noopener">📱 TikTok検索</a>
        </div>
      </div>
    `;

    const budgetJpy = parseFloat(document.getElementById('calc-budget').value) || 24000;
    const fx = parseFloat(document.getElementById('calc-fx').value) || 155;
    const costPerShareJpy = s.price * fx;
    const shares = Math.floor(budgetJpy / costPerShareJpy);
    const totalJpy = Math.round(shares * costPerShareJpy);
    const maxLossJpy = Math.round(shares * (s.price - s.stopLoss) * fx);
    const doubleProfitJpy = totalJpy;

    document.getElementById('calc-output').innerHTML = `
      <div class="metric-box" style="margin-bottom:10px;">
        <div class="metric-label">購入可能株数（1株 ≈ ${Math.round(costPerShareJpy).toLocaleString()}円）</div>
        <div class="metric-val" style="color:${shares >= 1 ? 'var(--green)' : 'var(--red)'};">
          ${shares >= 1 ? shares + ' 株（合計 約' + totalJpy.toLocaleString() + '円）' : '予算オーバー（あと約' + Math.round(costPerShareJpy - budgetJpy).toLocaleString() + '円必要）'}
        </div>
      </div>
      <div class="metric-box" style="margin-bottom:10px;">
        <div class="metric-label">−8% 逆指値で損切りされた場合の最大損失</div>
        <div class="metric-val" style="color:var(--red);">約 -${(shares >= 1 ? maxLossJpy : Math.round((s.price - s.stopLoss) * fx)).toLocaleString()} 円</div>
      </div>
      <div class="metric-box">
        <div class="metric-label">株価2倍（＋100%）達成時の想定利益</div>
        <div class="metric-val" style="color:var(--accent);">約 +${(shares >= 1 ? doubleProfitJpy : Math.round(costPerShareJpy)).toLocaleString()} 円</div>
      </div>
    `;
  }

  async function runScan() {
    const btn = document.getElementById('btn-scan');
    const status = document.getElementById('scan-status');
    btn.disabled = true;
    btn.innerHTML = '<span class="spinner"></span> スキャン実行中...';
    status.textContent = `${POOL_COUNT}社の最新株価・ROE・決算日を取得しています。20〜35秒ほどお待ちください...`;

    try {
      const res = await fetch('/api/scan', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          max_price: parseFloat(document.getElementById('cfg-price').value) || 150,
          min_roe: parseFloat(document.getElementById('cfg-roe').value) || 10,
          max_per: parseFloat(document.getElementById('cfg-per').value) || 45
        })
      });
      const data = await res.json();
      if (data.stocks && data.stocks.length > 0) {
        stocks = data.stocks;
        selectedTicker = stocks[0].ticker;
        status.textContent = `完了！ ${POOL_COUNT}社中 ${stocks.length}銘柄が条件にヒットしました。`;
      } else {
        stocks = [];
        status.textContent = '現在条件を満たす銘柄が0件でした。株価上限やPERを少し緩めて再実行してください。';
      }
      renderTable();
    } catch (e) {
      status.textContent = 'エラーが発生しました: ' + e.message;
    } finally {
      btn.disabled = false;
      btn.innerHTML = `🚀 ${POOL_COUNT}社を最新データでスキャン`;
    }
  }

  async function importPasted() {
    const raw = document.getElementById('paste-input').value.toUpperCase();
    const matches = raw.match(/\b[A-Z]{1,5}\b/g);
    if (!matches || matches.length === 0) {
      alert('ティッカー（例: NVDA, PLTR）が見つかりませんでした。');
      return;
    }
    const ignore = new Set(['USD', 'ROE', 'PER', 'EPS', 'OK', 'N/A', 'INC', 'CORP']);
    const uniqueTickers = [...new Set(matches)].filter(t => !ignore.has(t)).slice(0, 10);

    const btn = document.getElementById('btn-paste');
    btn.disabled = true;
    btn.innerHTML = '<span class="spinner"></span> 情報取得中...';

    try {
      const res = await fetch('/api/lookup', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ tickers: uniqueTickers })
      });
      const data = await res.json();
      if (data.stocks && data.stocks.length > 0) {
        data.stocks.forEach(ns => {
          ns.matchType = '📌手動追加';
          const idx = stocks.findIndex(x => x.ticker === ns.ticker);
          if (idx >= 0) stocks[idx] = ns;
          else stocks.unshift(ns);
        });
        selectedTicker = data.stocks[0].ticker;
        renderTable();
        switchTab('tab-analyze');
        showToast(`${data.stocks.length}銘柄を追加しました！`);
      } else {
        alert('有効な米国株データが見つかりませんでした。ティッカーを確認してください。');
      }
    } catch (e) {
      alert('通信エラー: ' + e.message);
    } finally {
      btn.disabled = false;
      btn.innerHTML = '✨ 読み込んでニュース・注文画面へ移動';
    }
  }

  renderTable();
</script>
</body>
</html>
"""

HTML_PAGE = HTML_TEMPLATE.replace("__POOL_COUNT__", str(len(WATCHLIST)))


class TradeStudioHandler(BaseHTTPRequestHandler):

    def log_message(self, format, *args):
        pass

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.end_headers()
        self.wfile.write(HTML_PAGE.encode("utf-8"))

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}

        if self.path == "/api/scan":
            results = run_screening(
                max_price=float(body.get("max_price", 150.0)),
                min_roe=float(body.get("min_roe", 10.0)),
                max_per=float(body.get("max_per", 45.0)),
            )
            self._send_json({"stocks": results})
        elif self.path == "/api/lookup":
            tickers = body.get("tickers", [])
            found = []
            for t in tickers:
                try:
                    d = fetch_stock_detail(t)
                    if d:
                        found.append(d)
                except Exception:
                    continue
            self._send_json({"stocks": found})
        else:
            self.send_response(404)
            self.end_headers()

    def _send_json(self, obj):
        payload = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.end_headers()
        self.wfile.write(payload)


def export_static_html(output_path="index.html"):
    results = run_screening(max_price=150.0, min_roe=10.0, max_per=45.0)
    updated_at = datetime.now().strftime("%Y-%m-%d %H:%M JST")
    stocks_json = json.dumps(results, ensure_ascii=False).replace("</", "<\\/")
    first_ticker = json.dumps(results[0]["ticker"] if results else "", ensure_ascii=False)

    html = HTML_PAGE
    html = re.sub(
        r"let stocks = \[[\s\S]*?\];",
        lambda _: f"let stocks = {stocks_json};",
        html,
        count=1,
    )
    html = html.replace('let selectedTicker = "ELF";', f"let selectedTicker = {first_ticker};", 1)
    status_msg = (
        f"最終更新: {updated_at}（{len(WATCHLIST)}社中 {len(results)}銘柄ヒット）<br>"
        "※ 毎朝自動更新されます。手動更新はGitHubのActionsから実行してください（この画面のボタンはPC専用です）。"
    )
    html = re.sub(
        r'(<p id="scan-status"[^>]*>)[\s\S]*?(</p>)',
        lambda m: f"{m.group(1)}{status_msg}{m.group(2)}",
        html,
        count=1,
    )

    with open(output_path, "w", encoding="utf-8") as f:
        f.write(html)
    print(f"{output_path} を書き出しました（{len(results)}銘柄 / {updated_at}）")


if __name__ == "__main__":
    import sys

    if "--export-html" in sys.argv:
        export_static_html()
    else:
        server = ThreadingHTTPServer(("0.0.0.0", PORT), TradeStudioHandler)
        pc_url = f"http://127.0.0.1:{PORT}"
        local_ip = get_local_ip()
        mobile_url = f"http://{local_ip}:{PORT}"

        print(f"トレードスタジオを起動しました（監視プール: {len(WATCHLIST)}社）")
        print(f"・PC用URL    : {pc_url}")
        print(f"・スマホ用URL: {mobile_url}  ※同じWi-Fi内のスマホから開けます")
        print("※ この黒い画面を閉じるとツールが終了します。")

        threading.Timer(0.8, lambda: webbrowser.open(pc_url)).start()
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            server.server_close()
