# Volumtard v1 • BTC/USDT Paper Trading Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** รับข้อมูลรายวินาที วางหรือทบทวนแผนไม้ล่วงหน้าทุก 10 นาที และจำลองการจับคู่ตามราคาด้วยทุน 500 USDT

**Architecture:** เก็บข้อมูลตลาดลง SQLite แล้วใช้ตัวคำนวณชุดเดียวกันทั้งการเล่นข้อมูลย้อนหลังและการจำลองสด แยกการตัดสินใจออกจากการตรวจความเสี่ยงและบัญชีจำลอง

**Tech Stack:** Python 3.12+, asyncio, websockets, SQLite, NumPy, pytest

**Spec:** [ข้อกำหนด สูตร และผลทดสอบเบื้องต้น](../specs/2026-12-17-btc-volume.md)

## Global Constraints

- เฉพาะ Spot BTCUSDT จำลอง ห้ามส่งคำสั่งจริง ไม่อ่านกุญแจบัญชี ไม่รวมข้อมูลต่างตลาด
- เวลาเก็บเป็น UTC วินาที ตัดวันความเสี่ยงตาม Asia/Bangkok
- 600 แถวต่อรอบ รอ 2 วินาที วางแผนตามเวลา ตรวจการจับคู่จากเหตุการณ์ถัดไปเท่านั้น ตรวจความเสี่ยงทุกวินาที
- ใช้เงินรวมไม่เกิน 10% ของพอร์ตและไม่เกิน 50 USDT หนึ่งชุดต่อเวลา ไม่เกิน 3 ไม้ที่เริ่มจับคู่ต่อวัน ความเสี่ยงทั้งชุดไม่เกิน 0.2% และ 1 USDT ตามสมมติฐาน หยุดรายวัน 3 และหยุดทั้งระบบเมื่อพอร์ตลดจากจุดสูงสุด 25 USDT
- เก็บข้อมูลดิบ ผลคำนวณ รุ่นโมเดล เหตุผลของการตัดสินใจ และผลจับคู่จำลองแยกตามตลาด
- โฟลเดอร์เริ่มต้นยังไม่มี Git ใช้ขั้น commit เมื่ออยู่ในคลัง Git แล้วเท่านั้น

## Review Focus

1. รายการซ้ำหรือมาช้าอาจบวกปริมาณซ้ำ ต้องรักษาผลรอบที่ปิดแล้ว
2. ขาดหนึ่งวินาทีต้องหยุดสัญญาณ แม้จำนวนแถวรวมจากข้อมูลซ้ำจะครบ 600
3. ตัวอย่างที่ทราบผลตรงเวลาฝึกหรือหลังจากนั้นต้องไม่เข้าชุดฝึก
4. การยกเลิกและรีสตาร์ตระหว่างจับคู่บางส่วนต้องรักษายอดที่ถือ ยอดที่กันและจำนวนไม้เดิม
5. ต้องไม่คิดกำไรจากไม้ที่ยังไม่จับคู่ ห้ามหักค่าธรรมเนียมหรือสเปรดซ้ำ

---

## แผนผังไฟล์

| ไฟล์ที่จะสร้าง | หน้าที่ |
|---|---|
| `pyproject.toml`, `volumtard/__init__.py`, `volumtard/feed.py` | แพ็กเกจ ตัวรับ WebSocket และฐานข้อมูล |
| `volumtard/features.py` | ตรวจความครบถ้วนและคำนวณสมการ |
| `volumtard/model.py` | ฝึกและพยากรณ์ |
| `volumtard/planner.py` | จัดระดับซื้อ ขนาด และงบทั้งชุด |
| `volumtard/paper.py` | จำลองคำสั่งค้างและการจับคู่ ตรวจความเสี่ยงและปิดยอดจริง |
| `volumtard/run.py` | รันย้อนหลัง เก็บข้อมูล และประเมินผล |

### Task 1 • เก็บข้อมูล

**Files:** สร้าง `pyproject.toml`, `volumtard/__init__.py`, `volumtard/feed.py`, `tests/test_feed.py`

**Interfaces:** รับ JSON ที่แกะจาก data ของ WebSocket ตามข้อ 2 สร้าง `ingest(db: sqlite3.Connection, venue: str, event: dict, received_ms: int) -> str`, `async collect(venue: str, path: str) -> None` และ `seconds(db: sqlite3.Connection, venue: str, start: int, end: int) -> list[dict]` ช่วงปิดซ้ายเปิดขวา

- [ ] เขียน `test_duplicate_and_late(db)` ใช้ฐานข้อมูลชั่วคราวและ trade ที่ t=7, T=1000, p=100, q=2, m=false ตรวจ `assert [ingest(db,"th",trade,t) for t in (1100,1200)] == ["ok","duplicate"]` และ `assert ingest(db,"th",dict(trade,t=8),610000) == "late"` ตรวจว่ามูลค่าที่ล็อกยังเท่ากับ 200
- [ ] รัน `python -m pytest tests/test_feed.py -q` ต้องล้มเหลวเพราะยังไม่มี feed
- [ ] สร้างแพ็กเกจและตาราง trades, quotes, seconds พร้อมคีย์เฉพาะตามข้อ 2 ใช้เวลาเครื่องรับสำหรับ bookTicker แยกผลลัพธ์ ok, duplicate, late เก็บสถานะ valid และตรวจช่องว่างเมื่อเชื่อมต่อใหม่ คืน dict มี t, close, base, quote, buy, bid, ask, valid พร้อม open, high, low
- [ ] ติดตั้งด้วย `python -m pip install -e ".[test]"` และรันทดสอบเดิมให้ผ่าน ทดสอบรับข้อมูลสาธารณะตลาดที่เลือก 10 นาทีโดยตรวจเวลาและจำนวนแถว
- [ ] บันทึกด้วย `git add pyproject.toml volumtard/__init__.py volumtard/feed.py tests/test_feed.py` และ `git commit -m "feat: collect public spot data"`

### Task 2 • คำนวณรอบ

**Files:** สร้าง `volumtard/features.py`, `tests/test_features.py`

**Interfaces:** รับผล seconds จาก Task 1 ผ่าน `features(rows: list[dict], end: int) -> list[float] | None` คืน x ตามข้อ 3 หรืองดคำนวณ

- [ ] เขียน `test_gap_and_imbalance()` สร้าง rows ที่ t=0 ถึง 22199 มี valid=True, close=100, base=1, quote=100, buy=60 ทุกแถว ตรวจ `assert features(rows,22200) == pytest.approx([0,.2,0,0,0])` และ `assert features(rows[:-1]+[rows[-2]],22200) is None`
- [ ] รัน `python -m pytest tests/test_features.py -q` ต้องล้มเหลวเพราะยังไม่มี features
- [ ] ตรวจ 37 × 600 วินาทีเรียงต่อกันและ end หาร 600 ลงตัว รวมเฉพาะข้อมูลที่ถูกต้อง ใช้มัธยฐาน 36 รอบที่จบก่อนรอบล่าสุด
- [ ] รันทดสอบเดิมให้ผ่าน รวมกรณี `assert features([],22200) is None`
- [ ] บันทึกด้วย `git add volumtard/features.py tests/test_features.py` และ `git commit -m "feat: derive closed volume features"`

### Task 3 • ฝึกโมเดลตามเวลา

**Files:** สร้าง `volumtard/model.py`, `tests/test_model.py`

**Interfaces:** รับ x จาก Task 2 จัดตัวอย่างเป็น (เวลาสัญญาณ, เวลารู้ผล, x, y) สร้าง `fit(samples: list[tuple[int,int,list[float],float]], cutoff: int) -> Pipeline | None` และ `allow_plan(forecast: float | None, cost: float) -> bool` ใช้เป็นตัวกรองแผนเมื่อไม่มีชุดค้าง

- [ ] เขียน `test_cutoff_and_cost()` กำหนด `x=[0.]*5` และ `s=[(t,t+602,x,.001) for t in range(0,90*86400,600)]` เพิ่มตัวอย่างที่รู้ผลตรง cutoff ด้วย y=99 ตรวจ `assert fit(s+[(7775400,7776000,x,99.)],7776000).predict([x])[0] == pytest.approx(.001)` ตรวจ `assert not allow_plan(.003,.0025)` และ `assert not allow_plan(None,.0025)`
- [ ] รัน `python -m pytest tests/test_model.py -q` ต้องล้มเหลวเพราะยังไม่มี model
- [ ] ใช้ StandardScaler และ Ridge(alpha=1.0) ตามข้อ 3 เฉพาะสัญญาณใน 90 วันก่อน cutoff ที่รู้ผลก่อน cutoff เท่านั้น หากยังเก็บข้อมูลไม่ถึง 90 วันให้ตัวเรียกงดฝึก คืน None เมื่อชุดว่าง
- [ ] รันทดสอบเดิมให้ผ่าน ตรวจเพิ่ม `assert allow_plan(.0035,.0025)` โดยไม่มีการสร้างรายการจับคู่
- [ ] บันทึกด้วย `git add volumtard/model.py tests/test_model.py` และ `git commit -m "feat: fit daily return model"`

### Task 4A • วางไม้ล่วงหน้า

**Files:** สร้าง `volumtard/planner.py`, `tests/test_planner.py`

**Interfaces:** เมื่อ Task 3 อนุญาต สร้าง `plan(account: dict, market: dict, rules: dict) -> list[dict]` ใช้ E,F,D,H,count และ P,ask,ATR14,c กับ tickSize,stepSize,minQty,minNotional และตัวกรองตลาด คืนรายการ price,qty,stop,expires_at,order_id ตามข้อ 4.1–4.2 กำหนด expires_at เป็นขอบถัดไปจาก market["boundary"]

- [ ] เขียน `test_ladder()` ใช้ตัวอย่างข้อ 4.3 ที่ ATR14=600, ask=100001, minQty=0.00001 ตรวจ `assert [x["price"] for x in orders] == [99700,99400,99100]` และ `assert sum(x["price"]*x["qty"] for x in orders) == Decimal("47.712")`
- [ ] รัน `python -m pytest tests/test_planner.py -q` ต้องล้มเหลวเพราะไม่มี planner
- [ ] ใช้ Decimal ปัดลง ตรวจงบรวมทุกไม้ เลือกจำนวนมากสุดที่ผ่านเกณฑ์ หากมีสถานะค้างหรือยังยกเลิกไม่ครบคืนรายการว่าง
- [ ] ทดสอบให้ผ่าน เพิ่มกรณี E=F=D=H เท่ากับ 100, 250, 400, 500 ต้องได้ 0, 1, 2, 3 ไม้ตามลำดับ เมื่อ count=3 หรือ H−E≥25 ต้องได้ 0
- [ ] บันทึกด้วย `git add volumtard/planner.py tests/test_planner.py` และ `git commit -m "feat: budget pending entries as one plan"`

### Task 4B • บัญชีจำลอง

**Files:** สร้าง `volumtard/paper.py`, `tests/test_paper.py`

**Interfaces:** สร้าง `Paper(db: sqlite3.Connection, venue: str)` มี `stage(orders: list[dict]) -> None`, `on_trade(event: dict) -> None`, `tick(row: dict) -> None`, `expire(boundary: int) -> None` และ `state() -> dict` คืน locked, halted, count, equity, reserved, held, pending, tp, stop

- [ ] เขียน `test_no_immediate_fill()` เรียก stage กับแผน Task 4A แล้วตรวจ `assert paper.state()["held"] == 0` และ `assert paper.state()["tp"] is None` หากราคาไม่ผ่านระดับจนหมดรอบ ต้องได้ `assert paper.state()["reserved"] == 0` หลังยืนยันว่ายกเลิกแล้ว
- [ ] รัน `python -m pytest tests/test_paper.py -q` ต้องล้มเหลวเพราะยังไม่มี paper
- [ ] ใช้ Decimal บันทึกเหตุการณ์และบัญชีในธุรกรรม SQLite เดียวกัน ประมวลผลตามข้อ 4.1 และ 4.3 แยกยอดค้างจากยอดถือ คำนวณ TP ทุก fill เก็บเลขรายการที่ประมวลผลแล้ว และตรวจ stop ก่อนวางแผนใหม่
- [ ] ตรวจ `test_partial_restart()` จับคู่ไม้แรก 0.00008 BTC แล้วรีสตาร์ต ส่งรายการเดิมซ้ำและหมดรอบ ต้องเหลือ held=0.00008, count=1, pending=0 หลังยืนยันยกเลิก ตรวจ `test_full_plan()` ครบสามไม้ได้ TP=101371.25 ก่อนปิด ตรวจกรณีขายมีค่าธรรมเนียมฝั่งละ 0.1% ขายได้ที่ราคาเดิม 50 USDT ไม่มี slippage และจ่ายค่าธรรมเนียมเป็น USDT ขาดทุน 0.10 USDT เท่านั้น รันชุดทดสอบเดิมให้ผ่าน
- [ ] บันทึกด้วย `git add volumtard/paper.py tests/test_paper.py` และ `git commit -m "feat: reconcile pending orders and actual fills"`

### Task 5 • ประเมินผลก่อนจำลองสด

**Files:** สร้าง `volumtard/run.py`, `tests/test_run.py`

**Interfaces:** เชื่อม Task 1–4 ผ่าน `run(mode: str, venue: str, path: str) -> dict` รองรับ collect, replay, paper และ `eligible(trades: int, net: float, stress_net: float, positive_windows: int, worst_dd: float) -> bool`

- [ ] เขียน `test_gate()` ตรวจ `assert eligible(100,1,.1,2,24.99)`, `assert not eligible(100,1,0,2,20)` และ `assert not eligible(100,1,.1,2,25)`
- [ ] รัน `python -m pytest tests/test_run.py -q` ต้องล้มเหลวเพราะยังไม่มี run
- [ ] ใช้เวลาจำลองตามข้อมูล เรียก fit รายวัน เรียก expire ก่อนทบทวนแผนทุก 600 วินาที เมื่อไม่มีสถานะและ allow_plan ผ่านจึงเรียก plan และ stage ประมวลผล on_trade ตามลำดับและ tick ทุกวินาที แยกจำนวนแผน ไม้ และชุดที่ปิดจริง สรุป 3 ช่วงตามข้อ 5 ใน JSON พร้อมผลเทียบและต้นทุนสองกรณี หากข้อมูลไม่ครบรายงาน insufficient_data และห้ามสรุปผ่าน
- [ ] รัน `python -m pytest -q` ต้องผ่านทั้งหมด ตรวจ replay ซ้ำในบัญชีจำลองใหม่บนข้อมูลเดิมให้ผลตรงกัน และ `assert run("replay","th",empty_db)["status"] == "insufficient_data"` สำหรับฐานว่าง
- [ ] บันทึกด้วย `git add volumtard/run.py tests/test_run.py` และ `git commit -m "feat: evaluate walk-forward paper results"`

## ผลการพัฒนา

- ใช้งานเก็บข้อมูล บัญชีจำลอง แบบจำลอง Ridge การวางไม้ และการทดสอบย้อนหลังผ่าน CLI ตาม [คู่มือ](../../../README.md)
- ใช้ตัวกรองและราคา BTCUSDT ของตลาดที่เลือก Binance TH ใช้ REST เพราะการทดสอบ WebSocket ได้รับการตอบรับการสมัครโดยยังไม่มีข้อมูลตลาด Binance.com ใช้ WebSocket
- ใช้ NumPy แก้สมการ Ridge โดยตรง และใช้ราคากลางที่ระบบทราบก่อนเวลาตัดสินใจ เวลาเริ่มรับการจับคู่สดอิงเวลาวางแผนจริง การทดสอบย้อนหลังใช้ความหน่วง 2 วินาทีหลังเวลาตัดสินใจ
- ทดสอบการปล่อยวงเงิน การจับคู่บางส่วน การรีสตาร์ต ราคาเสนอเก่าหลังข้อมูลขาด การจำกัดปริมาณขาย และการประเมินความเสี่ยงหลังคำสั่งหมดอายุ โหมดทดสอบย้อนหลังรายงานข้อมูลไม่เพียงพอบนฐานข้อมูลทดสอบสดระยะสั้น
