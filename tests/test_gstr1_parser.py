"""GSTR-1 return form (portal PDF/Excel layout): every table row must keep its values and header details."""
import io
import os
import sys

import openpyxl
import pandas as pd
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app  # noqa: E402

GSTIN = "33ABCDE1234F1Z5"
HEADER = {1: "Description", 4: "No. of\nrecords", 5: "Document\nType", 7: "Value (₹)", 8: "Integrated Tax (₹)",
          9: "Central Tax (₹)", 10: "State/UT Tax (₹)", 12: "Cess (₹)"}


def _form(title="FORM GSTR-1"):
    """Synthetic form with the same merged-cell layout as the portal export."""
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Sheet1"

    def put(r, cells, merges=()):
        for c, v in cells.items():
            ws.cell(r, c, v)
        for a, b in merges:
            ws.merge_cells(start_row=r, start_column=a, end_row=r, end_column=b)

    table = ((1, 3), (5, 6), (10, 11), (12, 13))
    full = ((1, 13),)
    put(1, {1: title}, full)
    put(5, {11: "Financial year", 13: "2023-24"}, ((11, 12),))
    put(6, {11: "Tax period", 13: "January"}, ((11, 12),))
    put(8, {1: 1, 2: "GSTIN", 6: GSTIN}, ((2, 5), (6, 13)))
    put(9, {1: 2, 2: "(a)", 3: "Legal name of the registered person", 6: "ACME PRIVATE LIMITED"}, ((3, 5), (6, 13)))
    put(10, {2: "(b)", 3: "Trade name if any", 6: "ACME TRADERS"}, ((3, 5), (6, 13)))
    put(11, {2: "(c)", 3: "ARN", 6: "AA330124000000X"}, ((3, 5), (6, 13)))
    put(12, {2: "(d)", 3: "ARN date", 6: "12/02/2024"}, ((3, 5), (6, 13)))
    put(14, HEADER, table)
    put(15, {1: "4A - Taxable outward supplies - B2B Regular"}, full)
    put(16, {1: "Total", 4: 11, 5: "Invoice", 7: "8,80,000.50", 8: 71820, 9: 43290, 10: 43291, 12: 5}, table)
    put(18, {1: "6A – Exports (with/without payment)"}, full)
    put(19, {1: "- EXPWP", 4: 2, 5: "Invoice", 7: 100, 8: 18, 12: 0}, table)
    put(20, {11: "IP Address: 1.2.3.4"}, ((11, 13),))
    put(22, HEADER, table)
    put(23, {1: "9B - Credit/Debit Notes (Registered) – CDNR"}, full)
    put(24, {1: "Notes issued in table 4 - B2B Regular"}, full)
    put(25, {1: "Net Total (Debit notes – Credit notes)", 4: 1, 5: "Note", 7: -50, 8: -9, 9: 0, 10: 0, 12: 0}, table)
    put(27, {1: "11A(1), 11A(2) - Advances received"}, full)
    put(28, {1: "Total", 4: 0, 5: "Net Value", 7: 0, 8: 0, 9: 0, 10: 0, 12: 0}, table)
    put(30, {1: "Total Liability (Outward supplies other than Reverse charge)", 7: 880000, 8: 71820, 9: 43290,
             10: 43290, 12: 0}, table)
    put(32, {1: "Verification:"}, full)
    put(33, {1: "Date: 12/02/2024"}, full)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


@pytest.fixture
def read(tmp_path):
    def _read(raw, name="return.xlsx"):   # neutral name: the form is recognised by content
        path = tmp_path / name
        path.write_bytes(raw)
        return app.ReadAllSheetsS3(str(path), bucket="unused")
    return _read


def test_table_values_land_in_their_own_columns(read):
    (label, df), = read(_form()).items()
    assert "gstr" in label.lower()          # routes the sheet to TAXSYS
    assert df.attrs["return_type"] == "GSTR1"
    assert df["tablecode"].tolist() == ["4A", "6A", "9B", "11A(1), 11A(2)", "TOTAL"]
    row = df.iloc[0]
    assert row[["taxablevalue", "igstvalue", "cgstvalue", "sgstvalue", "cessvalue"]].tolist() == \
        [880000.50, 71820, 43290, 43291, 5]
    assert row["no_of_records"] == 11
    assert row["documenttype"] == "Invoice"
    assert row["nature_of_supplies"] == "Total"
    assert row["section"] == "4A - Taxable outward supplies - B2B Regular"


def test_sub_rows_sub_headings_and_negative_notes(read):
    (_, df), = read(_form()).items()
    assert df.iloc[1]["tablecodesub"] == "EXPWP"
    assert pd.isna(df.iloc[1]["cgstvalue"])  # not applicable to exports, never another column's number
    note = df.iloc[2]
    assert note["taxablevalue"] == -50
    assert note["tablecodesub"] == "B2B Regular"
    assert "Notes issued in table 4" in note["nature_of_supplies"]


def test_header_details_on_every_row(read):
    (_, df), = read(_form()).items()
    expected = {"returnperiod": "January", "linkref": "AA330124000000X", "linktype": "ARN", "arn_date": "2024-02-12",
                "taxpayeridentificationnumber": GSTIN, "supplierlegalname": "ACME PRIVATE LIMITED",
                "suppliertradename": "ACME TRADERS"}
    for col, val in expected.items():
        assert (df[col] == val).all(), col
    meta = df.attrs["metadata"]
    assert (meta["gstin"], meta["legal_name"], meta["financial_year"], meta["fiscalyear"]) == \
        (GSTIN, "ACME PRIVATE LIMITED", "2023-24", "2023-24")


def test_other_forms_are_not_treated_as_gstr1(read):
    for df in read(_form("FORM GSTR-3B")).values():
        assert df.attrs.get("return_type") != "GSTR1"


def test_theme_covers_every_parsed_column(read):
    (_, df), = read(_form()).items()
    sources = {src for src, _ in app.GSTR1_THEME_FIELDS.values()}
    assert set(df.columns) == sources


def test_theme_registers_only_missing_fields(monkeypatch):
    """theme_mapping has no primary key in legacy tenants, so re-inserting would duplicate the theme."""
    written = []
    monkeypatch.setattr(app, "execute_data_operation_on_postgres",
                        lambda t, df, *a, **k: written.append(df))

    class Cur:
        def __init__(self, have): self.have = have
        def execute(self, *a): pass
        def fetchall(self): return [(h,) for h in self.have]

    app.ensure_gstr1_theme("T1", "DTFOWS", None, Cur([]))
    assert set(written[0]["targetfieldname"]) == set(app.GSTR1_THEME_FIELDS)
    dates = written[0][written[0]["targetfielddatatype"] == "DATE"]
    assert dates["DataFormat"].tolist() == ["YYYY-MM-DD"] * 2
    app.ensure_gstr1_theme("T1", "DTFOWS", None, Cur([t.upper() for t in app.GSTR1_THEME_FIELDS]))
    assert len(written) == 1


@pytest.mark.parametrize("period, year, expected", [
    ("January", "2023-24", ("2024-01-01", "2024-01-31")),
    ("February", "2023-24", ("2024-02-01", "2024-02-29")),   # leap year
    ("April", "2023-24", ("2023-04-01", "2023-04-30")),      # Apr-Dec fall in the first year
    ("Jan-Mar", "2023-24", ("2024-01-01", "2024-03-31")),    # quarterly filer
    ("", "2023-24", (None, None)),
    ("January", "", (None, None)),
])
def test_tax_period_dates(period, year, expected):
    assert app.gst_period_dates(period, year) == expected


def test_period_dates_on_every_row(read):
    (_, df), = read(_form()).items()
    assert (df["forprdfrom"] == "2024-01-01").all()
    assert (df["forprdto"] == "2024-01-31").all()
