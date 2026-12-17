# ข้อมูลตลาดย้อนหลัง BTC/USDT

ข้อมูลดิบและผลทดสอบเก็บใน `data/history/` แยกจากฐานข้อมูลจำลองสดและอยู่นอก Git ช่วงปีที่ขอใช้วัน UTC ตั้งแต่ 17 ธันวาคม 2025 ถึง 16 ธันวาคม 2026 รวม 365 วัน

| โฟลเดอร์ | สิ่งที่เก็บ |
|---|---|
| `binance-global-1s/` | แท่งรายวินาทีของ Binance.com Spot พร้อมไฟล์ SHA-256 จากแหล่งต้นทาง |
| `binance-th-1m/` | แท่งรายนาทีของ Binance TH ตรวจเวลาเรียงครบทุกช่วงที่ดึง |
| `binance-th-trade-samples/` | รายการซื้อขายรวมช่วง 5 นาทีแรกของวันเริ่มต้นและวันแรกของแต่ละเดือน |
| `tardis-binance-global/` | รายการซื้อขายและราคาเสนอซื้อ–ขาย Binance.com Spot วันแรกของแต่ละเดือน 12 วัน |

รอบดาวน์โหลดนี้ได้แท่งรายวินาทีครบ 31,536,000 แถว พร้อมตรวจ SHA-256 ทั้ง 42 ไฟล์ ได้แท่งรายนาที Binance TH ครบ 525,600 แถว และรายการซื้อขายดิบของ TH 50,300 รายการจาก 13 ช่วงตัวอย่าง ส่วน Tardis ได้ไฟล์ trades และ quotes ครบ 24 ไฟล์ตามชุดตัวอย่าง

ไฟล์ `*-manifest.json` ระบุช่วงที่ขอ ไฟล์ที่เก็บได้ และข้อผิดพลาดรายไฟล์ ส่วน `global-verified.json` บันทึกผลตรวจลำดับเวลาของแท่งรายวินาทีและจำนวนตัวอย่างฝึกจากราคาซื้อขาย

[ข้อมูล Binance.com](https://github.com/binance/binance-public-data) · [Binance TH API](https://www.binance.th/api-docs/en/#compressed-aggregate-trades-list) · [ข้อมูล Binance Spot ของ Tardis](https://docs.tardis.dev/historical-data-details/binance)

## การทดสอบวางไม้

```powershell
python -m volumtard.historical_probe 2026-11-01
python -m volumtard.historical_probe 2026-11-01 --screened
python -m volumtard.historical_probe 2026-11-01 --ridge-proxy
```

- โหมดเริ่มต้นลองวางไม้ในรอบที่ขนาดและความเสี่ยงผ่านกฎ เพื่อวัดพฤติกรรมการจับคู่
- `--screened` ใช้ตัวกรองปริมาณและแรงซื้อแบบเดิมก่อนวางไม้
- `--ridge-proxy` ฝึกจาก 90 วันก่อนวันทดสอบ ใช้ราคาซื้อขายล่าสุดในแท่ง 1 วินาทีเป็นตัวแทนราคากลางในชุดฝึก แล้วทดสอบการจับคู่บน trades และ quotes จริงของ Tardis ผลเป็นการศึกษาตัวแทนของโมเดลที่ฝึกด้วย bid/ask ต่อเนื่อง
- ทุกวันเริ่มจากทุนจำลอง 500 USDT แยกกัน วันที่ขาดช่วงระหว่างตัวอย่างไม่ถูกนำมาต่อเป็นเส้นพอร์ตเดียว
- เมื่อรายการมาถึงหลังเวลาปิดแท่ง ให้จำลองว่าข้อมูลขาดในวินาทีที่รายการนั้นมาถึงและระงับแผนตามกฎของบัญชีจำลอง
- ไฟล์ `probe-*.json` เก็บเหตุการณ์วางไม้ ยกเลิก จับคู่ และขาย รวมถึงผลสุทธิหลังต้นทุนของแต่ละวัน ใช้ยอดคงเหลือ ณ สิ้นวันสำหรับสถานะที่ยังเปิด

`probe-summary.csv` สรุปจำนวนแผน การจับคู่ขาซื้อ ชุดที่ปิด และผลสุทธิรายวัน

รายงานที่เปิดดูได้จากรีโพซิทอรีมี [ผลทดสอบรายวัน](results/probe-summary.csv), [ช่วงและจำนวนข้อมูลที่ตรวจแล้ว](results/archive-summary.json) และ [ผลคัดกรอง Ridge](results/annual-ridge-proxy-screen.json) ใช้คำสั่งดาวน์โหลดด้านล่างเพื่อสร้างคลังข้อมูลในเครื่อง

## ดึงข้อมูลซ้ำในช่วงเดียวกัน

```powershell
python -m volumtard.historical global --start 2025-12-17 --end 2026-12-17
python -m volumtard.historical th --start 2025-12-17 --end 2026-12-17
python -m volumtard.historical th-trades --start 2025-12-17 --end 2026-12-17
python -m volumtard.historical tardis --start 2025-12-17 --end 2026-12-17
python -m volumtard.historical_features --start 2025-12-17 --end 2026-12-17
python -m volumtard.historical_features --screen-only
```

การทดสอบชุดนี้ใช้ราคาและรายการซื้อขาย Binance.com Spot ผลของ Binance TH ต้องใช้ข้อมูล bid/ask ของ TH จึงจะประเมินการจับคู่ของตลาดนั้นได้

`annual-ridge-proxy-screen.json` ตรวจสัญญาณ Ridge แบบเลื่อนวันฝึกไปข้างหน้าหลังครบช่วงฝึก 90 วัน เปรียบกับเกณฑ์ 0.30% ซึ่งมาจากต้นทุนสมมติ 0.25% และส่วนเผื่อ 0.05% ตัวเลขในรายงานนี้วัดจำนวนคำพยากรณ์ที่ผ่านเกณฑ์เพื่อวางแผน การทดสอบการจับคู่ใช้ไฟล์ trades และ quotes แยกต่างหาก
