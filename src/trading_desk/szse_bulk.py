"""SZSE fund_jjgm: keep both response bodies; only Excel is in individual shares."""
import base64
import hashlib
import io
import json
import re
import zipfile
from datetime import date
from decimal import Decimal

import openpyxl

CONTRACT = "szse-fund-jjgm-day-v1"
LIMIT = 2_000_000


def evidence(page: bytes, workbook: bytes, scope: list[str]) -> dict:
    def wrap(body):
        return {"sha256": hashlib.sha256(body).hexdigest(),
                "base64": base64.b64encode(body).decode("ascii")}
    return {"contract": CONTRACT, "scope": scope, "page": wrap(page), "xlsx": wrap(workbook)}


def _body(part):
    data = base64.b64decode(part["base64"], validate=True)
    if len(data) > LIMIT or hashlib.sha256(data).hexdigest() != part["sha256"]:
        raise ValueError("SZSE bulk evidence hash or size")
    return data


def read_day(bundle, day):
    if bundle.get("contract") != CONTRACT or date.fromisoformat(day).isoformat() != day:
        raise ValueError("SZSE bulk identity")
    scope = bundle["scope"]
    if not scope or scope != sorted(set(scope)) or not all(re.fullmatch("[0-9]{6}", c) for c in scope):
        raise ValueError("SZSE bulk scope")
    page, = json.loads(_body(bundle["page"]))
    meta = page["metadata"]
    if (meta["catalogid"] != "fund_jjgm" or meta["excel"] != "xlsx"
            or [(x["name"], x["defaultValue"]) for x in meta["conditions"]] !=
            [("txtDm", ""), ("txtStart", day), ("txtEnd", day)]
            or "万份" not in meta["cols"]["current_size"] or not page["data"]):
        raise ValueError("SZSE bulk page identity")
    raw = _body(bundle["xlsx"])
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        if len(archive.infolist()) > 128 or sum(i.file_size for i in archive.infolist()) > 16_000_000:
            raise ValueError("SZSE bulk expanded size")
    book = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, keep_links=False)
    try:
        if book.sheetnames != ["基金规模"]:
            raise ValueError("SZSE bulk sheet")
        sheet = book.active
        # The exchange writes a misleading A1 dimension even for full workbooks.
        sheet.reset_dimensions()
        rows = sheet.iter_rows(values_only=True, max_col=4, max_row=5002)
        if next(rows) != ("日期", "基金代码", "基金简称", "基金规模(份)"):
            raise ValueError("SZSE bulk header or unit")
        funds = {}
        for stamp, code, name, shares in rows:
            if (stamp != day or not re.fullmatch("[0-9]{6}", str(code))
                    or str(code) in funds or not isinstance(name, str) or not name.strip()
                    or not re.fullmatch(r"[0-9]{1,16}(?:\.0+)?", str(shares))):
                raise ValueError("SZSE bulk row identity or shares")
            funds[str(code)] = (name.strip(), int(Decimal(str(shares))))
    finally:
        book.close()
    if len(funds) != int(meta["recordcount"]) or len(funds) > 5000:
        raise ValueError("SZSE bulk incomplete workbook")
    for row in page["data"]:
        name, shares = funds[row["fund_code"]]
        displayed = Decimal(str(row["current_size"]).replace(",", "")) * 10000
        if (row["size_date"] != day or name != row["security_short_name"].strip()
                or abs(displayed - shares) >= 100):
            raise ValueError("SZSE bulk JSON/Excel conflict")
    selected = {code: funds[code] for code in scope if code in funds}
    if not selected or any(value <= 0 for _, value in selected.values()):
        raise ValueError("SZSE bulk empty or nonpositive ETF")
    return selected


def verified_rows(payload, day):
    if (payload.get("source") != "深圳证券交易所" or payload.get("dataset") != "etf_scale"
            or payload.get("requestedDate") != day or "responses" in payload
            or payload.get("endpoint") not in {"https://www.szse.cn/api/report/ShowReport/data",
                                               "https://fund.szse.cn/api/report/ShowReport/data"}
            or payload.get("excelEndpoint") != payload["endpoint"].removesuffix("/data")
            or payload.get("queryRange") != {"start": day, "end": day}):
        raise ValueError("SZSE bulk source identity")
    funds = read_day(payload["bulk"], day)
    if len(funds) != payload.get("matchingRowCount") or len(payload["bulk"]["scope"]) != payload.get("codeCount"):
        raise ValueError("SZSE bulk count")
    return [dict(trade_date=day, market="SZSE", instrument_code=c, instrument_name=n,
                 shares=v, nav=None) for c, (n, v) in funds.items()]
