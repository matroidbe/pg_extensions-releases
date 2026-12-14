# pg-sheet-app

A spreadsheet in the browser over live Postgres tables, on top of
[pg_sheet](../../extensions/pg_sheet/README.md). Design:
[design/sheet_app](../../design/sheet_app/README.md).

## Run it

You need a PostgreSQL 18 database with pg_sheet 0.4.0 (`CREATE EXTENSION
pg_sheet`), Rust and Node.

```bash
cd crates/sheet_app
(cd web && npm ci && npm run build)      # the page; it is compiled into the program
cargo build --release -p sheet_app
DATABASE_URL=postgres://me@localhost/mydb ../../target/release/pg-sheet-app
```

Then open http://localhost:8765.

The app has no login and listens on this machine only: whoever can reach the
port has the rights of the database user. To use it on another machine, go
through SSH: `ssh -L 8765:localhost:8765 me@server`.

Connections are not encrypted (no TLS), so connect to a database on the same
machine or through a tunnel.

## Use it

- **New sheet** makes a sheet on a table with a `uuid` column `id`. **Import
  Excel**, or dropping a file on the page, makes a new table.
- Grey columns are raw data and locked. White ones are for typing. Green ones are
  calculated; change the formula in the bar, for every row at once.
- Formulas are written as in Excel: `=[@revenue]*[@conf]`, or `=C2*E2` on row 2.
- **Pivot** makes a pivot of the sheet. Click a column, or drag it to Rows,
  Columns, Values or Filter. Click a number to see the rows behind it. Pivots go along to Excel as pivot
  tables.
- **Chart** makes a chart of the sheet, or of the pivot that is shown. Choose
  its kind and the columns in the panel. Charts go along to Excel as charts.
- **Values** in the side panel are single values for formulas, such as a VAT
  rate: `=[@revenue]*vat_rate`. Changing one calculates every sheet again.
  `[revenue]` is the whole column and `prices[sku]` a column of another sheet:
  `=XLOOKUP([@sku],prices[sku],prices[price])`.
- **Download for Excel**, edit, and **Upload changes** brings formulas and inputs
  back. Changed raw data is refused.
- The side panel shows who changed the selected cell, when and why, or how a
  calculated column's formula changed. When a sheet requires reasons
  (`pgsheet.require_reason`), the app asks for one before saving. Notices for
  the sheet's owner, such as a renamed source column, show above the sheet.
- With pg_prob, `=SIM.TRIANGULAR([@low],[@likely],[@high])` makes an uncertain
  value: the grid shows its mean (≈ 110), and the side panel its low, likely and
  high value, a histogram and the chance above a number you type.
- **Simulation** adds up such a column: the expected total, its likely range,
  the chance to reach a target, a range per group, and the rows that drive the
  uncertainty most.

## Work on it

`npm run dev` in `web` serves the page with live reload, next to a running
`pg-sheet-app`. `./test.sh` runs everything against a throwaway Postgres, with
the page in a headless Chromium. It is not part of CI yet.
