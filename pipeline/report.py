"""Render a standalone Arabic report from the two Gold exports."""
import csv
from datetime import datetime, timezone
from html import escape
from decimal import Decimal


def render(folder, target):
    with (folder / "gold_latest.csv").open(encoding="utf8") as f:
        latest = list(csv.DictReader(f))
    with (folder / "gold_daily.csv").open(encoding="utf8") as f:
        daily = list(csv.DictReader(f))
    top = max(Decimal(r["price"]) for r in latest)
    last = max(r["quoted_at"] for r in latest)
    cards = []
    for r in latest:
        change = r["change_pct"]
        change = f'{float(change):+.2f}%' if change else "لا توجد لقطة سابقة"
        price = Decimal(r["price"])
        cards.append(f"""<article><div class="flex"><b class="ticker">{escape(r['symbol'])}</b>
        <span>{escape(r['quoted_at'][0:10])} · {escape(r['quoted_at'][11:16])} UTC</span></div>
        <div class="flex"><strong>${price:,.2f}</strong><small>{change}</small></div>
        <div class="track"><div style="width:{100*price/top:.2f}%"></div></div></article>""")
    table = []
    for r in reversed(daily):
        prices = "".join(f'<td>{Decimal(r[k]):,.2f}</td>' for k in
                         ('first_price','high_price','low_price','last_price'))
        table.append(f"<tr><th>{escape(r['symbol'])}</th><td>{escape(r['quote_day'])}</td>"
                     f"{prices}<td>{int(r['samples'])}</td></tr>")
    page = """<!doctype html><html lang="ar" dir="rtl"><meta charset="utf-8">
    <meta http-equiv="refresh" content="120">
    <meta name="viewport" content="width=device-width,initial-scale=1"><title>مرصد الأسهم | Stock Lab</title>
    <style>
    *{box-sizing:border-box}body{margin:0;background:#f3f6f5;color:#132d39;font:16px/1.65 "Segoe UI",Tahoma,sans-serif}
    main{max-width:1120px;margin:auto;padding:32px 5%}header{background:#103442;color:#f5fffa;border-radius:18px;padding:24px 30px}
    h1{font-size:clamp(25px,4vw,40px);margin:10px 0}header small{color:#a8ead9}header p{margin:4px 0 0}
    .flex{display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap}
    h2{margin:26px 0 10px;font-size:21px}section{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(315px,100%),1fr));gap:16px}
    article,.pane{background:white;border:1px solid #d6e3e1;border-radius:15px;overflow:auto}article{padding:20px;direction:ltr}
    .ticker{font-size:20px;color:#116754}strong{font-size:34px;margin:8px 0}span,small,footer{font-size:14px;color:#49636b}
    .track{height:9px;background:#e5eeec;border-radius:5px;overflow:hidden}.track div{height:100%;background:#118574}
    table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums;white-space:nowrap}
    th,td{padding:14px;text-align:center;border-bottom:1px solid #e8eeed}thead{background:#e1eeeb}td{direction:ltr}
    footer{padding-top:16px}bdi{font-variant-numeric:tabular-nums}@media print{body{background:white}header{color:#123;background:white}header small{color:#123}}
    </style><main><header><div class="flex"><small>STOCK LAB　/　GOLD</small><small>FINNHUB · @@SOURCE@@</small></div>
    <h1>لقطات أسعار الأسهم</h1><div class="flex"><p>أحدث لقطة في البيانات　<bdi>@@TIME@@ UTC</bdi></p><p>عدد الرموز　@@N@@</p></div>
    <small>آخر إنشاء للوحة　<bdi>@@BUILT@@ UTC</bdi>　·　يُعاد تحميل الصفحة كل دقيقتين</small></header>
    <h2>آخر سعر لكل سهم</h2><section>@@CARDS@@</section><small>الأسعار بالدولار. يقارن طول الشريط السعر بأعلى سعر معروض، ونسبة التغيّر تخص اللقطة السابقة للسهم نفسه.</small>
    <h2>ملخص اللقطات اليومية</h2><div class="pane"><table><thead><tr><th>السهم</th><th>اليوم UTC</th><th>أول سعر</th><th>الأعلى</th><th>الأدنى</th><th>آخر سعر</th><th>اللقطات</th></tr></thead>
    <tbody>@@TABLE@@</tbody></table></div><footer>يعتمد الملخص على اللقطات المسجّلة فقط. عند وجود لقطة واحدة تتساوى الأسعار الأربعة. قد تختلف هذه القيم عن افتتاح البورصة وإغلاقها الرسميين.</footer></main></html>"""
    html = (page.replace("@@SOURCE@@", "DUCKDB" if target=="local" else "SNOWFLAKE")
            .replace("@@BUILT@@", datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
            .replace("@@N@@", str(len(latest))).replace("@@TIME@@", escape(last[:19].replace("T"," ")))
            .replace("@@CARDS@@", "".join(cards)).replace("@@TABLE@@", "".join(table)))
    temp = folder / "dashboard.tmp"
    temp.write_text(html, encoding="utf8")
    temp.replace(folder / "dashboard.html")
