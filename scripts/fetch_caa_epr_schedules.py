"""Fetch and parse official Circular Action Alliance (CAA) 2027 state EPR fee schedules.

Directly downloads and parses the official PDF schedules published by CAA for:
  - California SB 54 (2027 Preliminary Producer Fees + 2027 Incentive Mechanism)
  - Colorado HB 22-1355 (2027 Final Producer Dues)
  - Oregon SB 582 (2027 Final Producer Fees & Base Rates pre-$80M reserve drawdown)
  - Washington SB 5284 (2027 Early Startup Fees)

And documents enacted statutory states without published per-pound fee schedules:
  - Maine (LD 1541, non-CAA DEP stewardship RFP pending)
  - Minnesota (HF 3911, CAA invoicing starts Feb 2029)
  - Maryland (SB 901, CAA plans due Jul 2028)

Outputs (all NaN-free UTF-8 JSON under web/public/data/real/):
  - caa_epr_schedules.json
  - resin_epr_rates.json
"""

from __future__ import annotations

import json
import re
import statistics
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional

import pymupdf as fitz

REPO_ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = REPO_ROOT / "web" / "public" / "data" / "real"

PDF_URLS = {
    "california_2027": "https://circularactionalliance.org/wp-content/uploads/2026/11/CA-2027FeeSchedule_1126-1.pdf",
    "california_2027_incentive": "https://circularactionalliance.org/wp-content/uploads/2026/11/2027IncentiveMechanismSchedule.pdf",
    "colorado_2027": "https://circularactionalliance.org/wp-content/uploads/2026/11/CO-2027DuesSchedule_1126.pdf",
    "oregon_2027": "https://circularactionalliance.org/wp-content/uploads/2026/11/OR-2027FeeSchedule_1126.pdf",
    "washington_2027_early": "https://circularactionalliance.org/wp-content/uploads/2026/11/WA-2027EarlyFeeSchedule_100126.pdf",
}


def _fetch_pdf_doc(url: str) -> fitz.Document:
    req = urllib.request.Request(url, headers={"User-Agent": "EcoMetrics/2.0"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        data = resp.read()
    return fitz.open(stream=data, filetype="pdf")


def _parse_money(raw: str) -> Optional[float]:
    cleaned = (raw or "").replace("$", "").replace(",", "").strip()
    if not cleaned:
        return None
    return round(float(cleaned), 4)


def _clean_text(raw: Optional[str]) -> str:
    txt = " ".join((raw or "").split())
    # Strip PDF underline continuation glyph ("_ ") and normalize curly quotes
    txt = re.sub(r"\s*_\s*", " ", txt)
    txt = txt.replace(chr(0x2019), "'").replace(chr(0x2018), "'").replace(chr(0x2013), "-").replace(chr(0x2014), "-")
    return " ".join(txt.split())


def _write_json(path: Path, payload: Any, compact: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if compact:
        text = json.dumps(payload, separators=(",", ":"), allow_nan=False)
    else:
        text = json.dumps(payload, indent=2, allow_nan=False)
    path.write_text(text + "\n", encoding="utf-8")


def parse_california_2027() -> List[Dict[str, Any]]:
    doc = _fetch_pdf_doc(PDF_URLS["california_2027"])
    rows: List[Dict[str, Any]] = []
    current_class = ""
    for page in doc:
        for tbl in page.find_tables().tables:
            for raw in tbl.extract():
                c = [_clean_text(x) for x in raw]
                if len(c) != 6:
                    continue
                m = re.match(r"^(\d{2})\s+([A-Z0-9]+)\s*-\s*(.+)$", c[1])
                if not m:
                    continue
                if c[0]:
                    current_class = re.sub(r"\s+Cont'd$", "", c[0]).strip()
                base = _parse_money(c[2])
                if base is None:
                    raise ValueError(f"Missing California base fee on row: {c}")
                reuse = _parse_money(c[3]) or 0.0
                ppmf_w = _parse_money(c[4]) or 0.0
                ppmf_comp = _parse_money(c[5]) or 0.0
                has_plastic = (reuse > 0.0) or (ppmf_w > 0.0) or (ppmf_comp > 0.0)
                code = f"{m.group(1)}_{m.group(2)}"
                rows.append(
                    {
                        "state": "CA",
                        "schedule_year": 2027,
                        "schedule_status": "preliminary_2027",
                        "material_class": current_class,
                        "reporting_code": code,
                        "category": m.group(3).strip(),
                        "list_type": "plastic_component" if has_plastic else "plastic_free",
                        "has_plastic_component": has_plastic,
                        "base_rate_usd_per_lb": base,
                        "reuse_fee_usd_per_lb": reuse,
                        "ppmf_weight_fee_usd_per_lb": ppmf_w,
                        "ppmf_component_fee_usd_per_unit": ppmf_comp,
                        "surcharge_or_drawdown_usd_per_lb": round(reuse + ppmf_w, 4),
                        "final_rate_usd_per_lb": round(base + reuse + ppmf_w, 4),
                    }
                )
    if len(rows) != 95:
        raise RuntimeError(f"Expected 95 rows in CA 2027 PDF, parsed {len(rows)}")
    return rows


def parse_california_incentives() -> Dict[str, Any]:
    doc = _fetch_pdf_doc(PDF_URLS["california_2027_incentive"])
    bonuses: List[Dict[str, Any]] = []
    malus: Dict[str, float] = {}
    for page in doc:
        for tbl in page.find_tables().tables:
            for raw in tbl.extract():
                c = [_clean_text(x) for x in raw]
                if len(c) != 7:
                    continue
                if c[0] == "Estimated Malus Amounts ($/ton)" or c[1] == "Estimated Malus Amounts ($/ton)":
                    v27, v28, v29 = _parse_money(c[4]), _parse_money(c[5]), _parse_money(c[6])
                    if v27 is not None and v28 is not None and v29 is not None:
                        malus = {"2027": v27, "2028": v28, "2029": v29}
                    continue
                if c[0] in ("PROPOSED INCENTIVE RATES", "Bonus Type ($/ton)", ""):
                    if c[0] == "" and c[1] in ("Tier 1 SR Bonus", "Tier 2 SR Bonus", "Reuse/Refill Bonus"):
                        bonuses.append(
                            {
                                "bonus_type": c[1],
                                "target": c[2],
                                "2027_usd_per_ton": _parse_money(c[4]),
                                "2028_usd_per_ton": _parse_money(c[5]),
                                "2029_usd_per_ton": _parse_money(c[6]),
                            }
                        )
                    elif c[0] == "" and c[3] in ("PET", "HDPE - Natural", "HDPE - Color", "LDPE", "PP", "All other polymers"):
                        bonuses.append(
                            {
                                "bonus_type": "PCR Bonus",
                                "target": c[3],
                                "2027_usd_per_ton": _parse_money(c[4]),
                                "2028_usd_per_ton": _parse_money(c[5]),
                                "2029_usd_per_ton": _parse_money(c[6]),
                            }
                        )
                    continue
                if c[0] == "PCR Bonus" and c[3]:
                    bonuses.append(
                        {
                            "bonus_type": "PCR Bonus",
                            "target": c[3],
                            "2027_usd_per_ton": _parse_money(c[4]),
                            "2028_usd_per_ton": _parse_money(c[5]),
                            "2029_usd_per_ton": _parse_money(c[6]),
                        }
                    )
    return {
        "source_pdf_url": PDF_URLS["california_2027_incentive"],
        "bonuses_usd_per_ton": bonuses,
        "estimated_malus_usd_per_ton": malus,
    }


def parse_colorado_2027() -> List[Dict[str, Any]]:
    doc = _fetch_pdf_doc(PDF_URLS["colorado_2027"])
    rows: List[Dict[str, Any]] = []
    current_class = ""
    for page in doc:
        for tbl in page.find_tables().tables:
            for raw in tbl.extract():
                c = [_clean_text(x) for x in raw]
                if len(c) != 8:
                    continue
                if c[2] not in ("MRL", "AML", "N/C") or not c[1]:
                    continue
                if c[0]:
                    current_class = re.sub(r"\s+Cont'd$", "", c[0]).strip()
                base = _parse_money(c[3])
                det_malus = _parse_money(c[4]) or 0.0
                mrl_malus = _parse_money(c[5]) or 0.0
                hrr_bonus = _parse_money(c[6]) or 0.0
                final_dues = _parse_money(c[7])
                if base is None or final_dues is None:
                    raise ValueError(f"Missing Colorado dues on row: {c}")
                rows.append(
                    {
                        "state": "CO",
                        "schedule_year": 2027,
                        "schedule_status": "final_2027",
                        "material_class": current_class,
                        "reporting_code": None,
                        "category": c[1],
                        "list_type": c[2],
                        "base_rate_usd_per_lb": base,
                        "detriments_malus_usd_per_lb": det_malus,
                        "not_on_mrl_malus_usd_per_lb": mrl_malus,
                        "high_recycling_bonus_usd_per_lb": hrr_bonus,
                        "surcharge_or_drawdown_usd_per_lb": round(det_malus + mrl_malus + hrr_bonus, 4),
                        "final_rate_usd_per_lb": final_dues,
                        "ppmf_component_fee_usd_per_unit": 0.0,
                    }
                )
    if len(rows) != 61:
        raise RuntimeError(f"Expected 61 rows in CO 2027 PDF, parsed {len(rows)}")
    return rows


def parse_oregon_2027() -> List[Dict[str, Any]]:
    doc = _fetch_pdf_doc(PDF_URLS["oregon_2027"])
    rows: List[Dict[str, Any]] = []
    current_class = ""
    for page in doc:
        for tbl in page.find_tables().tables:
            for raw in tbl.extract():
                c = [_clean_text(x) for x in raw]
                if len(c) != 7:
                    continue
                if c[2] not in ("USCL", "PRO", "N/A") or not c[1]:
                    continue
                if c[0]:
                    current_class = re.sub(r"\s+Cont'd$", "", c[0]).strip()
                base = _parse_money(c[3])
                sim_dd = _parse_money(c[4]) or 0.0
                other_dd = _parse_money(c[5]) or 0.0
                final_fee = _parse_money(c[6])
                if base is None or final_fee is None:
                    raise ValueError(f"Missing Oregon fee on row: {c}")
                rows.append(
                    {
                        "state": "OR",
                        "schedule_year": 2027,
                        "schedule_status": "final_2027",
                        "material_class": current_class,
                        "reporting_code": None,
                        "category": c[1],
                        "list_type": c[2],
                        "base_rate_usd_per_lb": base,
                        "reserve_drawdown_sim_usd_per_lb": sim_dd,
                        "reserve_drawdown_other_usd_per_lb": other_dd,
                        "surcharge_or_drawdown_usd_per_lb": round(sim_dd + other_dd, 4),
                        "final_rate_usd_per_lb": final_fee,
                        "ppmf_component_fee_usd_per_unit": 0.0,
                    }
                )
    if len(rows) != 62:
        raise RuntimeError(f"Expected 62 rows in OR 2027 PDF, parsed {len(rows)}")
    return rows


def parse_washington_2027_early() -> List[Dict[str, Any]]:
    doc = _fetch_pdf_doc(PDF_URLS["washington_2027_early"])
    rows: List[Dict[str, Any]] = []
    for page in doc:
        for tbl in page.find_tables().tables:
            for raw in tbl.extract():
                c = [_clean_text(x) for x in raw]
                if len(c) != 2 or not re.match(r"^\$\d", c[1]):
                    continue
                rate = _parse_money(c[1])
                if rate is None:
                    raise ValueError(f"Invalid WA fee on row: {c}")
                rows.append(
                    {
                        "state": "WA",
                        "schedule_year": 2027,
                        "schedule_status": "early_fees_2027",
                        "material_class": "Simplified Startup Category",
                        "reporting_code": None,
                        "category": c[0],
                        "list_type": "EARLY",
                        "base_rate_usd_per_lb": rate,
                        "surcharge_or_drawdown_usd_per_lb": 0.0,
                        "final_rate_usd_per_lb": rate,
                        "ppmf_component_fee_usd_per_unit": 0.0,
                    }
                )
    if len(rows) != 8:
        raise RuntimeError(f"Expected 8 rows in WA 2027 Early PDF, parsed {len(rows)}")
    return rows


def _find_ca(rows: List[Dict[str, Any]], code: str) -> Dict[str, Any]:
    for r in rows:
        if r["reporting_code"] == code:
            return r
    raise KeyError(f"Missing CA code {code}")


def _find_cat(rows: List[Dict[str, Any]], needle: str) -> Dict[str, Any]:
    low = needle.lower()
    for r in rows:
        if r["category"].lower() == low:
            return r
    for r in rows:
        if low in r["category"].lower():
            return r
    raise KeyError(f"Missing category matching '{needle}'")


def build_cross_state_canonical_formats(
    ca: List[Dict[str, Any]],
    co: List[Dict[str, Any]],
    or_: List[Dict[str, Any]],
    wa: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Map 11 canonical packaging formats cleanly to exact published CAA 2027 PDF rows."""
    specs = [
        ("Aluminum Cans", "Plastic-free container", "25_M1N", "Aluminum Containers", "Aluminum Containers", "Metal"),
        ("Glass Bottles", "Plastic-free bottle/jar", "25_G1N", "Glass Bottles and Jars & Other Containers", "Glass Bottles and Jars & Other Containers", "Glass & Ceramics"),
        ("Corrugated Cardboard", "Uncoated box/case", "25_PF9N", "Corrugated Cardboard", "Corrugated Cardboard", "Paper/Fiber"),
        ("Uncoated Molded Fiber", "CA all forms; CO/OR foodserviceware", "25_PF14N", "Other Paper Packaging - Molded Pulp Food Serviceware", "Other Paper Packaging - Molded Pulp Food Serviceware", "Paper/Fiber"),
        ("Clear PET Bottles (#1)", "Beverage bottle", "25_P1P", "PET (#1) - Bottles, Jugs, and Jars (Clear/ Natural)", "PET (#1) - Bottles, Jugs, and Jars (Clear/Natural)", "Rigid Plastic"),
        ("Clear HDPE Bottles (#2)", "Dairy / household jug", "25_P6P", "HDPE (#2) - Bottles, Jugs and Jars (Clear/ Natural)", "HDPE (#2) - Bottles, Jugs and Jars (Clear/Natural)", "Rigid Plastic"),
        ("PP Rigid Containers (#5)", "Tub / cup / tray", "25_P41P", "PP (#5) - Containers, Cups, Lids, Plates, Trays, Tubs", "PP (#5) - Bottles, Jugs and Jars", "Rigid Plastic"),
        ("PE Flexible Film (#2/#4)", "Film / bag / wrap", "25_P16P", "HDPE (#2)/LDPE (#4) Flexible and Film Items", "HDPE (#2)/LDPE (#4) Flexible and Film Items", "Flexible Plastic"),
        ("Multi-Layer Laminate Pouches", "Barrier stand-up pouch", "25_P46P", "Plastic Laminates and Other Flexible Plastic Packaging", "Plastic Laminates and Other Flexible Plastic Packaging", "Flexible Plastic"),
        ("EPS Foam Packaging (#6)", "Foamed container / tray", "25_P23P", "PS (#6) - Expanded/Foamed Hinged Containers", "PS (#6) Expanded/Foamed Hinged Containers, Plates, Cups, Tubs, Trays, and Other Foamed Containers", "Rigid Plastic"),
        ("Compostable Plastic (PLA Rigid, ASTM D6400)", "Bio-polymer rigid (25_P44P)", "25_P44P", "Rigid Plastic - Certified to ASTM D6400-23", "PLA, PHA, PHB - Rigid Items", "Compostable Materials"),
    ]
    out: List[Dict[str, Any]] = []
    for label, note, ca_code, co_name, or_name, wa_name in specs:
        ca_r = _find_ca(ca, ca_code)
        co_r = _find_cat(co, co_name)
        or_r = _find_cat(or_, or_name)
        wa_r = _find_cat(wa, wa_name)
        out.append(
            {
                "format": label,
                "archetype_note": note,
                "ca_2027_base": ca_r["base_rate_usd_per_lb"],
                "ca_2027_all_in": ca_r["final_rate_usd_per_lb"],
                "co_2027_final": co_r["final_rate_usd_per_lb"],
                "or_2027_base": or_r["base_rate_usd_per_lb"],
                "or_2027_final": or_r["final_rate_usd_per_lb"],
                "wa_2027_early": wa_r["final_rate_usd_per_lb"],
            }
        )
    return out


def build_resin_epr_rates_from_pdfs(
    ca: List[Dict[str, Any]],
    co: List[Dict[str, Any]],
    or_: List[Dict[str, Any]],
    wa: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """Compute the 6-bucket EMF resin rate card strictly from parsed official CAA 2027 PDFs."""

    def _mean(vals: List[float], digits: int = 2) -> float:
        return round(statistics.mean(vals), digits)

    # California 2027 (All-In weight rate = base + $0.03 Reuse + $0.26 PPMF)
    ca_pet_b = _find_ca(ca, "25_P1P")["final_rate_usd_per_lb"]
    ca_hdpe_pp = _mean(
        [
            _find_ca(ca, "25_P6P")["final_rate_usd_per_lb"],
            _find_ca(ca, "25_P7P")["final_rate_usd_per_lb"],
            _find_ca(ca, "25_P17P")["final_rate_usd_per_lb"],
            _find_ca(ca, "25_P41P")["final_rate_usd_per_lb"],
        ]
    )
    ca_thermo = _mean(
        [
            _find_ca(ca, "25_P38P")["final_rate_usd_per_lb"],
            _find_ca(ca, "25_P39P")["final_rate_usd_per_lb"],
        ]
    )
    ca_flex = _mean(
        [
            _find_ca(ca, "25_P15P")["final_rate_usd_per_lb"],
            _find_ca(ca, "25_P16P")["final_rate_usd_per_lb"],
            _find_ca(ca, "25_P21P")["final_rate_usd_per_lb"],
            _find_ca(ca, "25_P46P")["final_rate_usd_per_lb"],
        ]
    )
    ca_ps = _mean(
        [
            _find_ca(ca, "25_P23P")["final_rate_usd_per_lb"],
            _find_ca(ca, "25_P42P")["final_rate_usd_per_lb"],
            _find_ca(ca, "25_P11P")["final_rate_usd_per_lb"],
            _find_ca(ca, "25_P35P")["final_rate_usd_per_lb"],
        ]
    )
    ca_comp = _mean(
        [
            _find_ca(ca, "25_P44P")["final_rate_usd_per_lb"],
            _find_ca(ca, "25_P45P")["final_rate_usd_per_lb"],
        ]
    )
    ca_rates = {
        "pet_bottles": ca_pet_b,
        "rigid_hdpe_pp": ca_hdpe_pp,
        "pet_thermoforms_other": ca_thermo,
        "flexible_film": ca_flex,
        "ps_eps_pvc_other": ca_ps,
        "compostable": ca_comp,
        "blended_plastic": _mean([ca_pet_b, ca_hdpe_pp, ca_thermo, ca_flex]),
    }

    # Colorado 2027 (Final Dues)
    co_pet_b = _find_cat(co, "PET (#1) - Bottles, Jugs, and Jars (Clear/ Natural)")["final_rate_usd_per_lb"]
    co_hdpe_pp = _mean(
        [
            _find_cat(co, "HDPE (#2) - Bottles, Jugs and Jars (Clear/ Natural)")["final_rate_usd_per_lb"],
            _find_cat(co, "HDPE (#2) - Bottles, Jugs and Jars (Pigmented/Color)")["final_rate_usd_per_lb"],
            _find_cat(co, "PP (#5) - Bottles, Jugs and Jars")["final_rate_usd_per_lb"],
            _find_cat(co, "PP (#5) - Containers, Cups, Lids, Plates, Trays, Tubs")["final_rate_usd_per_lb"],
        ]
    )
    co_thermo = _mean(
        [
            _find_cat(co, "PET (#1) - Other Rigid Containers, Cups, Lids, Plates, Trays, Tubs (Clear/Natural)")["final_rate_usd_per_lb"],
            _find_cat(co, "PET (#1) - Other Rigid Containers, Cups, Lids, Plates, Trays, Tubs (Pigmented/Color)")["final_rate_usd_per_lb"],
            _find_cat(co, "PET (#1) - Other Rigid Items")["final_rate_usd_per_lb"],
        ]
    )
    co_flex = _mean(
        [
            _find_cat(co, "HDPE (#2)/LDPE (#4) Flexible and Film Items")["final_rate_usd_per_lb"],
            _find_cat(co, "PP (#5) Flexible and Film Items")["final_rate_usd_per_lb"],
            _find_cat(co, "Plastic Laminates and Other Flexible Plastic Packaging")["final_rate_usd_per_lb"],
        ]
    )
    co_ps = _mean(
        [
            _find_cat(co, "PS (#6) - White Expanded/Foamed Cushioning")["final_rate_usd_per_lb"],
            _find_cat(co, "PS (#6) - Expanded/Foamed Hinged Containers")["final_rate_usd_per_lb"],
            _find_cat(co, "PS (#6) - Rigid Non-Expanded")["final_rate_usd_per_lb"],
            _find_cat(co, "PVC (#3) - Rigid Items")["final_rate_usd_per_lb"],
        ]
    )
    co_comp = _mean(
        [
            _find_cat(co, "Rigid Plastic - Certified to ASTM D6400-23")["final_rate_usd_per_lb"],
            _find_cat(co, "Flexible Plastic - Certified to ASTM D6400- 23")["final_rate_usd_per_lb"],
        ]
    )
    co_rates = {
        "pet_bottles": co_pet_b,
        "rigid_hdpe_pp": co_hdpe_pp,
        "pet_thermoforms_other": co_thermo,
        "flexible_film": co_flex,
        "ps_eps_pvc_other": co_ps,
        "compostable": co_comp,
        "blended_plastic": _mean([co_pet_b, co_hdpe_pp, co_thermo, co_flex]),
    }

    # Oregon 2027 Base (Pre-Reserve Drawdown) & Final (Net of $80M Reserve)
    or_modes: Dict[str, Dict[str, float]] = {}
    for col_key, mode_key in [("base_rate_usd_per_lb", "oregon_2027_base"), ("final_rate_usd_per_lb", "oregon_2027")]:
        p_b = _find_cat(or_, "PET (#1) - Bottles, Jugs, and Jars (Clear/Natural)")[col_key]
        h_pp = _mean(
            [
                _find_cat(or_, "HDPE (#2) - Bottles, Jugs and Jars (Clear/Natural)")[col_key],
                _find_cat(or_, "HDPE (#2) - Bottles, Jugs and Jars (Pigmented/ Color)")[col_key],
                _find_cat(or_, "PP (#5) - Bottles, Jugs and Jars")[col_key],
                _find_cat(or_, "PP (#5) - Tubs, Pails and Buckets")[col_key],
            ]
        )
        p_th = _mean(
            [
                _find_cat(or_, "PET (#1) - Thermoformed Containers, Cups, Plates, Trays")[col_key],
                _find_cat(or_, "PET (#1) - Bottles, Jugs, and Jars (Pigmented/Color)")[col_key],
                _find_cat(or_, "PET (#1) - Other Rigid Items")[col_key],
            ]
        )
        flx = _mean(
            [
                _find_cat(or_, "HDPE (#2)/LDPE (#4) Flexible and Film Items")[col_key],
                _find_cat(or_, "PP (#5) Flexible and Film Items")[col_key],
                _find_cat(or_, "Plastic Laminates and Other Flexible Plastic Packaging")[col_key],
            ]
        )
        ps_e = _mean(
            [
                _find_cat(or_, "PS (#6) White Expanded/Foamed Cushioning")[col_key],
                _find_cat(or_, "PS (#6) Expanded/Foamed Hinged Containers")[col_key],
                _find_cat(or_, "PS (#6) Rigid Non-Expanded")[col_key],
                _find_cat(or_, "PVC (#3) - Rigid Items")[col_key],
            ]
        )
        cmp_r = _mean(
            [
                _find_cat(or_, "PLA, PHA, PHB - Rigid Items")[col_key],
                _find_cat(or_, "PLA, PHA, PHB - Flexible and Film Items")[col_key],
            ]
        )
        or_modes[mode_key] = {
            "pet_bottles": p_b,
            "rigid_hdpe_pp": h_pp,
            "pet_thermoforms_other": p_th,
            "flexible_film": flx,
            "ps_eps_pvc_other": ps_e,
            "compostable": cmp_r,
            "blended_plastic": _mean([p_b, h_pp, p_th, flx]),
        }

    # Washington 2027 Early Fees (Startup Admin only)
    wa_rig = _find_cat(wa, "Rigid Plastic")["final_rate_usd_per_lb"]
    wa_flx = _find_cat(wa, "Flexible Plastic")["final_rate_usd_per_lb"]
    wa_cmp = _find_cat(wa, "Compostable Materials")["final_rate_usd_per_lb"]
    wa_rates = {
        "pet_bottles": wa_rig,
        "rigid_hdpe_pp": wa_rig,
        "pet_thermoforms_other": wa_rig,
        "flexible_film": wa_flx,
        "ps_eps_pvc_other": wa_rig,
        "compostable": wa_cmp,
        "blended_plastic": _mean([wa_rig, wa_rig, wa_flx], digits=3),
    }

    # US Active EPR Mix: Census 2024 population weights across steady-state active states
    # CA (39.43M=0.794), CO (5.96M=0.120), OR Base pre-reserve (4.27M=0.086)
    mix_rates = {
        k: round(
            0.7940 * ca_rates[k]
            + 0.1200 * co_rates[k]
            + 0.0860 * or_modes["oregon_2027_base"][k],
            3,
        )
        for k in ca_rates
    }

    return {
        "source_note": (
            "Computed directly from Circular Action Alliance (CAA) official 2027 PDF schedules: "
            "California 2027 Preliminary (+$0.03 Reuse + $0.26 PPMF plastic surcharge), "
            "Colorado 2027 Final, Oregon 2027 Base & Final (after ~$80M reserve drawdown), "
            "and Washington 2027 Early Startup Fees. ME, MN, and MD have not yet published per-pound schedules."
        ),
        "buckets": [
            {"key": "pet_bottles_pct", "rate_key": "pet_bottles", "label": "PET Bottles"},
            {"key": "rigid_hdpe_pp_pct", "rate_key": "rigid_hdpe_pp", "label": "Rigid HDPE & PP"},
            {"key": "pet_thermoforms_other_pct", "rate_key": "pet_thermoforms_other", "label": "PET Thermoforms & Other PET"},
            {"key": "flexible_film_pct", "rate_key": "flexible_film", "label": "Flexible Film & Pouches"},
            {"key": "ps_eps_pvc_other_pct", "rate_key": "ps_eps_pvc_other", "label": "PS / EPS / PVC & Other Rigids"},
            {"key": "compostable_pct", "rate_key": "compostable", "label": "Compostable Plastics"},
        ],
        "schedules": {
            "california_2027": {
                "key": "california_2027",
                "label": "California SB 54 (CAA 2027 Prelim, All-In)",
                "status": "preliminary_2027",
                "effective_year": 2027,
                "pdf_url": PDF_URLS["california_2027"],
                "notes": "Base rate plus mandatory +$0.03/lb Reuse + $0.26/lb PPMF weight fee (+$0.29/lb on plastic components; excludes $0.001/component fee). Pending CalRecycle approval.",
                "rates_per_lb": ca_rates,
            },
            "colorado_2027": {
                "key": "colorado_2027",
                "label": "Colorado HB 22-1355 (CAA 2027 Final)",
                "status": "final_2027",
                "effective_year": 2027,
                "pdf_url": PDF_URLS["colorado_2027"],
                "notes": "Final published 2027 CAA producer dues including Detriments, Not-on-MRL, and High Recycling Rate passive modifiers (92c per $1 to collection, MRF & E&O).",
                "rates_per_lb": co_rates,
            },
            "oregon_2027": {
                "key": "oregon_2027",
                "label": "Oregon SB 582 (CAA 2027 Final Net of Reserves)",
                "status": "final_2027",
                "effective_year": 2027,
                "pdf_url": PDF_URLS["oregon_2027"],
                "notes": "Final invoiced 2027 rates after CAA returning ~$80M in program reserves plus $3M SIM fees (turning Aluminum Cans -$0.09/lb and Clear HDPE -$0.04/lb).",
                "rates_per_lb": or_modes["oregon_2027"],
            },
            "oregon_2027_base": {
                "key": "oregon_2027_base",
                "label": "Oregon SB 582 (CAA 2027 Base Pre-Reserve)",
                "status": "final_2027_base",
                "effective_year": 2027,
                "pdf_url": PDF_URLS["oregon_2027"],
                "notes": "Underlying steady-state 2027 Oregon cost allocation before one-time ~$80M reserve credits.",
                "rates_per_lb": or_modes["oregon_2027_base"],
            },
            "washington_2027_early": {
                "key": "washington_2027_early",
                "label": "Washington SB 5284 (CAA 2027 Early Fees)",
                "status": "early_fees_2027",
                "effective_year": 2027,
                "pdf_url": PDF_URLS["washington_2027_early"],
                "notes": "Startup, system-build, and regulatory planning fee only (8 simplified categories). Full material management fees begin in 2030.",
                "rates_per_lb": wa_rates,
            },
            "multi_state_us_mix": {
                "key": "multi_state_us_mix",
                "label": "US Active EPR Mix (Census-Weighted CA/CO/OR Base)",
                "status": "weighted_active_2027",
                "effective_year": 2027,
                "pdf_url": "https://circularactionalliance.org/",
                "notes": "2024 US Census population-weighted blend across steady-state full-program states: 79.4% CA (39.43M), 12.0% CO (5.96M), 8.6% OR Base pre-reserve (4.27M).",
                "rates_per_lb": mix_rates,
            },
        },
    }


def build_polymer_reference_rates(
    ca: List[Dict[str, Any]],
    co: List[Dict[str, Any]],
    or_: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Verbatim CAA 2027 polymer rates keyed directly to NREL polymer categories (no category conflation)."""
    specs = [
        ("PET", "PET (#1) Clear Bottles", "25_P1P", "PET (#1) - Bottles, Jugs, and Jars (Clear/ Natural)", "PET (#1) - Bottles, Jugs, and Jars (Clear/Natural)"),
        ("HDPE", "HDPE (#2) Clear Bottles & Jugs", "25_P6P", "HDPE (#2) - Bottles, Jugs and Jars (Clear/ Natural)", "HDPE (#2) - Bottles, Jugs and Jars (Clear/Natural)"),
        ("PVC", "PVC (#3) Rigid Items", "25_P11P", "PVC (#3) - Rigid Items", "PVC (#3) - Rigid Items"),
        ("LDPE/LLDPE", "PE (#2/#4) Flexible & Film Items", "25_P16P", "HDPE (#2)/LDPE (#4) Flexible and Film Items", "HDPE (#2)/LDPE (#4) Flexible and Film Items"),
        ("PP", "PP (#5) Rigid Containers", "25_P41P", "PP (#5) - Containers, Cups, Lids, Plates, Trays, Tubs", "PP (#5) - Bottles, Jugs and Jars"),
        ("PS", "PS (#6) Expanded/Foamed Containers", "25_P23P", "PS (#6) - Expanded/Foamed Hinged Containers", "PS (#6) Expanded/Foamed Hinged Containers, Plates, Cups, Tubs, Trays, and Other Foamed Containers"),
        ("PLA Rigid", "Compostable PLA/PHA Rigid Items (ASTM D6400)", "25_P44P", "Rigid Plastic - Certified to ASTM D6400-23", "PLA, PHA, PHB - Rigid Items"),
        ("PLA Film", "Compostable PLA/PHA Flexible & Film (ASTM D6400)", "25_P45P", "Flexible Plastic - Certified to ASTM D6400- 23", "PLA, PHA, PHB - Flexible and Film Items"),
    ]
    rows: List[Dict[str, Any]] = []
    for polymer, desc, ca_code, co_cat, or_cat in specs:
        ca_r = _find_ca(ca, ca_code)
        co_r = _find_cat(co, co_cat)
        or_r = _find_cat(or_, or_cat)
        pop_mix = round(
            0.7940 * float(ca_r["final_rate_usd_per_lb"])
            + 0.1200 * float(co_r["final_rate_usd_per_lb"])
            + 0.0860 * float(or_r["base_rate_usd_per_lb"]),
            3,
        )
        rows.append(
            {
                "polymer": polymer,
                "reference_category": desc,
                "ca_code": ca_code,
                "ca_category": ca_r["category"],
                "ca_2027_base": ca_r["base_rate_usd_per_lb"],
                "ca_2027_all_in": ca_r["final_rate_usd_per_lb"],
                "co_2027_final": co_r["final_rate_usd_per_lb"],
                "or_2027_base": or_r["base_rate_usd_per_lb"],
                "or_2027_final": or_r["final_rate_usd_per_lb"],
                "us_epr_pop_weighted_usd_per_lb": pop_mix,
            }
        )
    return rows


def build_california_component_fee_sensitivity() -> List[Dict[str, Any]]:
    """Quantify CA SB 54's $0.001/component fee expressed per pound across unit masses."""
    archetypes = [
        ("Single-serve wrapper / sachet", 5.0),
        ("Flexible snack pouch / bag", 10.0),
        ("Beverage bottle / clam tray", 20.0),
        ("Rigid tub / dairy container", 45.0),
        ("Heavy rigid crate / insulated liner", 380.0),
    ]
    out: List[Dict[str, Any]] = []
    for label, grams in archetypes:
        units_per_lb = 453.59237 / grams
        out.append(
            {
                "archetype": label,
                "unit_mass_g": grams,
                "units_per_lb": round(units_per_lb, 2),
                "component_fee_usd_per_unit": 0.001,
                "effective_adder_usd_per_lb": round(units_per_lb * 0.001, 4),
            }
        )
    return out


def main() -> None:
    ca = parse_california_2027()
    ca_inc = parse_california_incentives()
    co = parse_colorado_2027()
    or_ = parse_oregon_2027()
    wa = parse_washington_2027_early()

    canonical = build_cross_state_canonical_formats(ca, co, or_, wa)
    resin_rates = build_resin_epr_rates_from_pdfs(ca, co, or_, wa)
    poly_refs = build_polymer_reference_rates(ca, co, or_)
    comp_sens = build_california_component_fee_sensitivity()

    schedules_payload = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source_name": "Circular Action Alliance (CAA) Official 2027 Producer Fee & Dues Schedules (CA, CO, OR, WA)",
        "source_url": "https://circularactionalliance.org/",
        "total_published_line_items": len(ca) + len(co) + len(or_) + len(wa),
        "enacted_states": [
            {
                "state_abbr": "CA",
                "state_name": "California",
                "statute": "SB 54",
                "enacted_year": 2022,
                "pro": "Circular Action Alliance",
                "schedule_status": "preliminary_2027",
                "schedule_label": "Preliminary 2027 Producer Fees",
                "category_count": len(ca),
                "effective_year": 2027,
                "dollar_allocation_summary": "59c regulatory (49c PPMF, 5c CalRecycle, 5c closure), 29c ops, 12c admin",
                "pdf_url": PDF_URLS["california_2027"],
                "portal_url": "https://circularactionalliance.org/ca-2027-producer-fees/",
                "status_note": "95 categories published Oct 1, 2026 (non-binding pending CalRecycle approval). Layers +$0.03/lb Reuse + $0.26/lb PPMF + $0.001/unit onto all plastic components.",
            },
            {
                "state_abbr": "CO",
                "state_name": "Colorado",
                "statute": "HB 22-1355",
                "enacted_year": 2022,
                "pro": "Circular Action Alliance",
                "schedule_status": "final_2027",
                "schedule_label": "Final 2027 Producer Dues",
                "category_count": len(co),
                "effective_year": 2027,
                "dollar_allocation_summary": "92c direct ops (67c collection, 18c MRF processing, 7c E&O), <1c CDPHE, 8c admin",
                "pdf_url": PDF_URLS["colorado_2027"],
                "portal_url": "https://circularactionalliance.org/co-2027-producer-dues/",
                "status_note": "61 categories published Oct 1, 2026. Steepest recyclability spread ($0.10/lb corrugated and $0.18/lb PET to $2.09/lb EPS foodservice).",
            },
            {
                "state_abbr": "OR",
                "state_name": "Oregon",
                "statute": "SB 582",
                "enacted_year": 2021,
                "pro": "Circular Action Alliance",
                "schedule_status": "final_2027",
                "schedule_label": "Final 2027 Producer Fees",
                "category_count": len(or_),
                "effective_year": 2027,
                "dollar_allocation_summary": "88c direct ops (40c MRF processing, 37c collection, 11c E&O); ~$80M reserve returned",
                "pdf_url": PDF_URLS["oregon_2027"],
                "portal_url": "https://circularactionalliance.org/or-2027-producer-fees/",
                "status_note": "62 categories published Oct 1, 2026. Returns ~$80M in reserves + $3M SIM fees, creating negative net credits on Aluminum (-$0.09/lb) and Clear HDPE (-$0.04/lb).",
            },
            {
                "state_abbr": "WA",
                "state_name": "Washington",
                "statute": "SB 5284",
                "enacted_year": 2025,
                "pro": "Circular Action Alliance",
                "schedule_status": "early_fees_2027",
                "schedule_label": "2027 Early Startup Fees",
                "category_count": len(wa),
                "effective_year": 2027,
                "dollar_allocation_summary": "Program startup, needs assessment & regulatory recovery only ($0.002-$0.030/lb)",
                "pdf_url": PDF_URLS["washington_2027_early"],
                "portal_url": "https://circularactionalliance.org/wa-2027-early-fees/",
                "status_note": "8 simplified categories published Oct 1, 2026. Covers program buildout only; full material management fees start in 2030.",
            },
            {
                "state_abbr": "MN",
                "state_name": "Minnesota",
                "statute": "HF 3911",
                "enacted_year": 2024,
                "pro": "Circular Action Alliance",
                "schedule_status": "not_published",
                "schedule_label": "Not Yet Published (2029 Launch)",
                "category_count": 0,
                "effective_year": 2029,
                "dollar_allocation_summary": "Invoicing begins Feb 2029 after needs assessment & producer registration",
                "pdf_url": None,
                "portal_url": "https://circularactionalliance.org/minnesota/",
                "status_note": "Enacted in May 2024. Producer registration and supply reporting are active; no per-pound material fee schedule has been published.",
            },
            {
                "state_abbr": "MD",
                "state_name": "Maryland",
                "statute": "SB 901",
                "enacted_year": 2025,
                "pro": "Circular Action Alliance",
                "schedule_status": "not_published",
                "schedule_label": "Not Yet Published (Plans Due 2028)",
                "category_count": 0,
                "effective_year": 2029,
                "dollar_allocation_summary": "Needs assessment & CAA program plan due Jul 2028",
                "pdf_url": None,
                "portal_url": "https://circularactionalliance.org/maryland/",
                "status_note": "Enacted in May 2025. CAA is designated PRO; no per-pound producer fee schedule has been published.",
            },
            {
                "state_abbr": "ME",
                "state_name": "Maine",
                "statute": "LD 1541",
                "enacted_year": 2021,
                "pro": "Maine DEP (SO Pending)",
                "schedule_status": "not_published",
                "schedule_label": "Not Yet Published (RFP Pending)",
                "category_count": 0,
                "effective_year": None,
                "dollar_allocation_summary": "Non-CAA DEP stewardship model; initial SO RFP closed with 0 bids",
                "pdf_url": None,
                "portal_url": "https://www.maine.gov/dep/waste/recycle/epr.html",
                "status_note": "CAA declined to bid on Maine's Stewardship Organization RFP. Maine DEP is revising and re-issuing the RFP; no fee schedule exists yet.",
            },
        ],
        "cross_state_canonical_formats": canonical,
        "polymer_reference_rates": poly_refs,
        "california_incentives_2027": ca_inc,
        "california_component_fee_sensitivity": comp_sens,
        "schedules": {
            "california_2027": {
                "state": "CA",
                "status": "preliminary_2027",
                "published_date": "2026-10-01",
                "source_pdf_url": PDF_URLS["california_2027"],
                "row_count": len(ca),
                "rows": ca,
            },
            "colorado_2027": {
                "state": "CO",
                "status": "final_2027",
                "published_date": "2026-10-01",
                "source_pdf_url": PDF_URLS["colorado_2027"],
                "row_count": len(co),
                "rows": co,
            },
            "oregon_2027": {
                "state": "OR",
                "status": "final_2027",
                "published_date": "2026-10-01",
                "source_pdf_url": PDF_URLS["oregon_2027"],
                "row_count": len(or_),
                "rows": or_,
            },
            "washington_2027_early": {
                "state": "WA",
                "status": "early_fees_2027",
                "published_date": "2026-10-01",
                "source_pdf_url": PDF_URLS["washington_2027_early"],
                "row_count": len(wa),
                "rows": wa,
            },
        },
    }

    _write_json(OUT_DIR / "caa_epr_schedules.json", schedules_payload)
    _write_json(OUT_DIR / "resin_epr_rates.json", resin_rates)

    print(
        f"Parsed {schedules_payload['total_published_line_items']} official CAA 2027 rows "
        f"(CA={len(ca)}, CO={len(co)}, OR={len(or_)}, WA={len(wa)})"
    )
    print(f"Written {OUT_DIR / 'caa_epr_schedules.json'}")
    print(f"Written {OUT_DIR / 'resin_epr_rates.json'}")
    for skey, s in resin_rates["schedules"].items():
        print(f"  {skey:22s}: {s['rates_per_lb']}")


if __name__ == "__main__":
    main()
