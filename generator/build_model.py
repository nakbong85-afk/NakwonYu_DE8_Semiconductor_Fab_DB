"""SMT2020 엑셀(18 MB, 읽는 데 수십 초)을 생성기가 바로 쓰는 JSON으로 한 번 바꿔 둔다.

    python build_model.py ../data/smt2020/SMT_2020_Model_Data_-_LVHM.xlsx ../model/lvhm.json

쓰는 시트: Toolgroups, Route_Product_*, Lotrelease, Breakdown.
쓰지 않는 시트(v1): PM, Setups, Setup_Matrix_*, Transport(평균 7.5분 ± 2.5분을 생성기에 그대로 넣음).
"""
import json
import math
import sys

import pandas as pd


def num(v, default=None):
    """빈 칸(NaN)이면 default."""
    if v is None:
        return default
    try:
        f = float(v)
    except (TypeError, ValueError):
        return default
    return default if math.isnan(f) else f


def main(src, dst):
    xl = pd.ExcelFile(src)

    tg = xl.parse("Toolgroups")
    tg = tg[tg["TOOLGROUP"].notna()]
    toolgroups = {}
    for _, r in tg.iterrows():
        toolgroups[str(r["TOOLGROUP"])] = {
            "area": str(r["AREA"]),
            "tools": int(r["NUMBER OF TOOLS"]),
            "batch": str(r["BATCHCRITERION"]) if pd.notna(r["BATCHCRITERION"]) else None,
        }

    routes = {}
    for sheet in [n for n in xl.sheet_names if n.startswith("Route_")]:
        df = xl.parse(sheet)
        df = df[df["STEP"].notna()]
        steps = []
        for i, (_, r) in enumerate(df.iterrows()):
            no = int(r["STEP"])
            if no != i + 1:
                raise SystemExit(f"{sheet}: 단계 번호가 1부터 이어지지 않음 (행 {i}, STEP {no})")
            if str(r["PT UNITS"]) != "min":
                raise SystemExit(f"{sheet} 단계 {no}: 처리 시간 단위가 min이 아님")
            cqt_to = num(r["STEP FOR CRITICAL QUEUE TIME"])
            steps.append({
                "step": no,
                "name": str(r["STEP DESCRIPTION"]),
                "area": str(r["AREA"]),
                "tg": str(r["TOOLGROUP"]),
                "unit": str(r["PROCESSING UNIT"]),          # Lot | Wafer | Batch
                "mean": num(r["MEAN"], 0.0),                # 분. Wafer면 장당
                "offset": num(r["OFFSET"], 0.0),            # uniform(mean-offset, mean+offset)
                "casc": num(r["CASCADING INTERVAL"]),       # Wafer: 다음 장이 들어가는 간격(분)
                "bmin": num(r["BATCH MINIMUM"]),            # Batch: 장 수
                "bmax": num(r["BATCH MAXIMUM"]),
                "rework_p": num(r["REWORK PROBABILITY in %"], 0.0),
                "rework_to": int(num(r["STEP FOR REWORK"], 0)) or None,
                "sample_p": num(r["PROCESSING PROBABILITY in % (Sampling)"], 100.0),
                "cqt_to": int(cqt_to) if cqt_to else None,
                "cqt_min": num(r["CQT"], 0.0) * 60 if cqt_to else None,   # 시트는 hr
            })
        product = sheet.replace("Route_", "")
        routes[product] = steps

    lr = xl.parse("Lotrelease")
    lr = lr[lr["PRODUCT NAME"].notna()]
    releases = []
    for _, r in lr.iterrows():
        if str(r["R UNITS"]) != "min":
            raise SystemExit("lot 투입 간격 단위가 min이 아님")
        due_min = (pd.Timestamp(r["DUE DATE"]) - pd.Timestamp(r["START DATE"])).total_seconds() / 60
        name = str(r["LOT NAME/TYPE"])
        releases.append({
            "product": str(r["PRODUCT NAME"]),
            "route": str(r["ROUTE NAME"]).replace("Route_", ""),
            "lot_type": "SuperHot" if name.startswith("SuperHot") else "Hot" if name.startswith("Hot") else "Regular",
            "priority": int(r["PRIORITY"]),
            "wafers": int(r["WAFERS PER LOT"]),
            "interval_min": float(r["RELEASE INTERVAL"]),
            "lots_per_release": int(r["LOTS PER RELEASE"]),
            "due_min": round(due_min, 1),
        })

    bd = xl.parse("Breakdown")
    bd = bd[bd["DOWN EVENT NAME"].notna()]
    breakdowns = {}
    for _, r in bd.iterrows():
        if str(r["MTTF UNITS"]) != "min" or str(r["MTTR UNITS"]) != "min":
            raise SystemExit("고장 시간 단위가 min이 아님")
        breakdowns[str(r["TYPE NAME"])] = {"mttf_min": float(r["MTTF"]), "mttr_min": float(r["MTTR"])}

    model = {"source": src.replace("\\", "/").split("/")[-1], "toolgroups": toolgroups,
             "routes": routes, "releases": releases, "breakdowns": breakdowns}
    with open(dst, "w", encoding="utf-8") as f:
        json.dump(model, f, ensure_ascii=False)
    print(f"{dst}: 장비 그룹 {len(toolgroups)}, 장비 {sum(t['tools'] for t in toolgroups.values())}대, "
          f"제품 {len(routes)}, 단계 {sum(len(s) for s in routes.values())}, 투입 규칙 {len(releases)}, 고장 규칙 {len(breakdowns)}")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main(sys.argv[1], sys.argv[2])
