//! Write one worksheet with one Excel Table.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::io::{Cursor, Write as _};

use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, DateTime, ZipWriter};

use crate::chart::{drawing, ChartOut, Place, SourceOut};
use crate::pivot::PivotOut;
use crate::text::escape;
use crate::{column_letters, parse_cell, Value, MAX_COLUMNS, MAX_ROWS, MAX_TEXT};

/// How a column shows its numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    General,
    Date,
    DateTime,
}

impl Format {
    /// Index into the `cellXfs` of [`styles`].
    fn style(self) -> usize {
        match self {
            Self::General => 0,
            Self::Date => 1,
            Self::DateTime => 2,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub format: Format,
    pub hidden: bool,
    /// Marks columns that are not meant to be edited.
    pub shaded: bool,
    /// A calculated column's formula, without `=`.
    pub formula: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct OutCell {
    pub value: Value,
    /// Without `=`. `value` is then its result.
    pub formula: Option<String>,
}

/// A value that formulas use by its name.
#[derive(Debug, Clone)]
pub struct NamedValue {
    /// See [`crate::refs::is_name`].
    pub name: String,
    pub value: Value,
    pub format: Format,
}

#[derive(Debug)]
pub struct TableFile {
    /// Names the worksheet and the table, adapted to Excel's rules.
    pub name: String,
    pub columns: Vec<Column>,
    /// One cell per column.
    pub rows: Vec<Vec<OutCell>>,
    /// On a worksheet of their own.
    pub names: Vec<NamedValue>,
    /// Over the table, each on a worksheet of its own.
    pub pivots: Vec<PivotOut>,
    /// Over the table or the pivots, together on one worksheet.
    pub charts: Vec<ChartOut>,
    /// A custom document property: name and value.
    pub property: (String, String),
}

impl TableFile {
    /// Excel's name for the table: a letter, then letters, digits, `_`.
    pub fn table_name(name: &str) -> String {
        let mut table: String = name
            .chars()
            .map(|c| if c.is_alphanumeric() { c } else { '_' })
            .collect();
        let looks_like_cell = parse_cell(&table).is_some()
            || matches!(table.to_ascii_uppercase().as_str(), "R" | "C" | "RC")
            || is_r1c1(&table);
        if looks_like_cell || !table.starts_with(|c: char| c.is_alphabetic() || c == '_') {
            table.insert_str(0, "t_");
        }
        table
    }

    fn names_sheet(&self) -> &'static str {
        match self.sheet_name().to_lowercase().as_str() {
            "values" => "Named values",
            _ => "Values",
        }
    }

    /// In the order of the alphabet, which Excel wants.
    fn defined_names(&self) -> String {
        let mut names: Vec<(String, usize)> = self
            .names
            .iter()
            .zip(2..)
            .map(|(n, row)| (n.name.to_lowercase(), row))
            .collect();
        names.sort();
        let sheet = self.names_sheet();
        names
            .iter()
            .map(|(name, row)| {
                format!(
                    r#"<definedName name="{}">'{sheet}'!$B${row}</definedName>"#,
                    escape(name)
                )
            })
            .collect()
    }

    /// Names for the worksheets of the pivots: no two the same, and not that
    /// of another worksheet.
    fn pivot_sheets(&self) -> Vec<String> {
        let mut taken: Vec<String> = vec![self.sheet_name().to_lowercase()];
        if !self.names.is_empty() {
            taken.push(self.names_sheet().to_lowercase());
        }
        let mut names = Vec::new();
        for pivot in &self.pivots {
            let base = sheet_name(&pivot.name);
            let mut name = base.clone();
            let mut number = 2;
            while taken.contains(&name.to_lowercase()) {
                let suffix = format!(" ({number})");
                let room = 31 - suffix.encode_utf16().count();
                name = format!("{}{suffix}", cut_units(&base, room));
                number += 1;
            }
            taken.push(name.to_lowercase());
            names.push(name);
        }
        names
    }

    fn sheet_name(&self) -> String {
        sheet_name(&self.name)
    }

    /// The worksheet of the charts: `Charts`, unless another has that name.
    fn charts_sheet(&self, pivot_sheets: &[String]) -> String {
        let mut taken: Vec<String> = pivot_sheets.iter().map(|s| s.to_lowercase()).collect();
        taken.push(self.sheet_name().to_lowercase());
        if !self.names.is_empty() {
            taken.push(self.names_sheet().to_lowercase());
        }
        let mut name = "Charts".to_string();
        let mut number = 2;
        while taken.contains(&name.to_lowercase()) {
            name = format!("Charts ({number})");
            number += 1;
        }
        name
    }
}

/// The worksheet with the named values: names in A, values in B.
fn names_sheet(names: &[NamedValue]) -> Result<String, String> {
    let mut xml = format!(
        r#"{XML}<worksheet xmlns="{MAIN}"><cols><col min="1" max="2" width="24" customWidth="1"/></cols><sheetData>"#
    );
    let text = |text: &str| OutCell {
        value: Value::Text(text.to_string()),
        formula: None,
    };
    let _ = write!(xml, r#"<row r="1">"#);
    write_cell(&mut xml, &text("Name"), "A1", 0)?;
    write_cell(&mut xml, &text("Value"), "B1", 0)?;
    xml.push_str("</row>");
    for (i, named) in names.iter().enumerate() {
        let row = i + 2;
        let value = OutCell {
            value: named.value.clone(),
            formula: None,
        };
        let _ = write!(xml, r#"<row r="{row}">"#);
        write_cell(&mut xml, &text(&named.name), &format!("A{row}"), 0)?;
        write_cell(&mut xml, &value, &format!("B{row}"), named.format.style())
            .map_err(|e| format!("Named value '{}': {e}", named.name))?;
        xml.push_str("</row>");
    }
    xml.push_str("</sheetData></worksheet>");
    Ok(xml)
}

/// A worksheet name that Excel accepts.
fn sheet_name(name: &str) -> String {
    let name: String = name
        .chars()
        .map(|c| match c {
            '[' | ']' | ':' | '*' | '?' | '/' | '\\' | '\'' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    cut_units(&name, 31)
}

/// At most `units` UTF-16 units, as Excel counts.
fn cut_units(text: &str, units: usize) -> String {
    let mut used = 0;
    text.chars()
        .take_while(|c| {
            used += c.len_utf16();
            used <= units
        })
        .collect()
}

/// `R1C1` and the like name cells too.
pub(crate) fn is_r1c1(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    match upper.strip_prefix('R') {
        Some(rest) => match rest.split_once('C') {
            Some((row, column)) => digits(row) && digits(column),
            None => digits(rest),
        },
        None => upper.strip_prefix('C').is_some_and(digits),
    }
}

const XML: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>"#;
const MAIN: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
const DOC_RELS: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
const PKG_RELS: &str = "http://schemas.openxmlformats.org/package/2006/relationships";

/// The file's bytes. Errors name the cell or column that does not fit.
pub fn write(file: &TableFile) -> Result<Vec<u8>, String> {
    if file.rows.len() >= MAX_ROWS {
        return Err(format!(
            "{} rows do not fit in an Excel worksheet; filter the sheet to fewer than {MAX_ROWS}",
            file.rows.len()
        ));
    }
    if file.columns.is_empty() || file.columns.len() > MAX_COLUMNS {
        return Err(format!("{} columns do not fit", file.columns.len()));
    }
    let mut seen = HashSet::new();
    for column in &file.columns {
        if !seen.insert(column.name.to_lowercase()) {
            return Err(format!(
                "Two columns are named '{}'; Excel does not tell upper and lower case apart",
                column.name
            ));
        }
    }

    let table = TableFile::table_name(&file.name);
    // Excel wants at least one row below the header
    let last_row = file.rows.len().max(1) + 1;
    let area = format!("A1:{}{last_row}", column_letters(file.columns.len() - 1));

    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default()
        .compression_method(CompressionMethod::Deflated)
        .last_modified_time(DateTime::default());
    for chart in &file.charts {
        match &chart.source {
            SourceOut::Pivot(p) if *p >= file.pivots.len() => {
                return Err(format!(
                    "Chart '{}' is over a pivot that is not in the file",
                    chart.name
                ));
            }
            SourceOut::Table { categories, series } => {
                if categories
                    .iter()
                    .chain(series)
                    .any(|c| *c >= file.columns.len())
                {
                    return Err(format!(
                        "Chart '{}' is over a column that is not in the file",
                        chart.name
                    ));
                }
            }
            SourceOut::Pivot(_) => {}
        }
    }
    let mut part = |path: &str, content: &str| {
        zip.start_file(path, options)
            .map_err(|e| e.to_string())
            .and_then(|()| zip.write_all(content.as_bytes()).map_err(|e| e.to_string()))
    };

    let has_names = !file.names.is_empty();
    let if_names = |text: String| if has_names { text } else { String::new() };
    // Pivot i is on worksheet sheet{3+i}.xml, with table and cache i+1
    let pivot_sheets = file.pivot_sheets();
    let (mut types, mut sheets, mut rels, mut caches) =
        (String::new(), String::new(), String::new(), String::new());
    for (i, sheet) in pivot_sheets.iter().enumerate() {
        let n = i + 1;
        let _ = write!(
            types,
            r#"<Override PartName="/xl/worksheets/sheet{}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/><Override PartName="/xl/pivotTables/pivotTable{n}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.pivotTable+xml"/><Override PartName="/xl/pivotCache/pivotCacheDefinition{n}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.pivotCacheDefinition+xml"/>"#,
            n + 2
        );
        let _ = write!(
            sheets,
            r#"<sheet name="{}" sheetId="{}" r:id="rIdP{n}"/>"#,
            escape(sheet),
            n + 2
        );
        let _ = write!(
            rels,
            r#"<Relationship Id="rIdP{n}" Type="{DOC_RELS}/worksheet" Target="worksheets/sheet{}.xml"/><Relationship Id="rIdC{n}" Type="{DOC_RELS}/pivotCacheDefinition" Target="pivotCache/pivotCacheDefinition{n}.xml"/>"#,
            n + 2
        );
        let _ = write!(caches, r#"<pivotCache cacheId="{n}" r:id="rIdC{n}"/>"#);
    }
    if !caches.is_empty() {
        caches = format!("<pivotCaches>{caches}</pivotCaches>");
    }
    // The charts are on the worksheet after the pivots, with drawing 1
    let charts_number = pivot_sheets.len() + 3;
    let charts_sheet = file.charts_sheet(&pivot_sheets);
    if !file.charts.is_empty() {
        let _ = write!(
            types,
            r#"<Override PartName="/xl/worksheets/sheet{charts_number}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/><Override PartName="/xl/drawings/drawing1.xml" ContentType="application/vnd.openxmlformats-officedocument.drawing+xml"/>"#
        );
        for k in 1..=file.charts.len() {
            let _ = write!(
                types,
                r#"<Override PartName="/xl/charts/chart{k}.xml" ContentType="application/vnd.openxmlformats-officedocument.drawingml.chart+xml"/>"#
            );
        }
        let _ = write!(
            sheets,
            r#"<sheet name="{}" sheetId="{charts_number}" r:id="rIdCharts"/>"#,
            escape(&charts_sheet)
        );
        let _ = write!(
            rels,
            r#"<Relationship Id="rIdCharts" Type="{DOC_RELS}/worksheet" Target="worksheets/sheet{charts_number}.xml"/>"#
        );
    }
    // Charts of each pivot, numbered from 0 in the pivot
    let pivot_charts = |p: usize| {
        file.charts
            .iter()
            .filter(|c| c.source == SourceOut::Pivot(p))
            .count()
    };
    part(
        "[Content_Types].xml",
        &format!(
            r#"{XML}<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>{names}<Override PartName="/xl/tables/table1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.table+xml"/><Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/><Override PartName="/docProps/custom.xml" ContentType="application/vnd.openxmlformats-officedocument.custom-properties+xml"/>{types}</Types>"#,
            names = if_names(r#"<Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>"#.to_string())
        ),
    )?;
    part(
        "_rels/.rels",
        &format!(
            r#"{XML}<Relationships xmlns="{PKG_RELS}"><Relationship Id="rId1" Type="{DOC_RELS}/officeDocument" Target="xl/workbook.xml"/><Relationship Id="rId2" Type="{DOC_RELS}/custom-properties" Target="docProps/custom.xml"/></Relationships>"#
        ),
    )?;
    part(
        "docProps/custom.xml",
        &format!(
            r#"{XML}<Properties xmlns="http://schemas.openxmlformats.org/officeDocument/2006/custom-properties" xmlns:vt="http://schemas.openxmlformats.org/officeDocument/2006/docPropsVTypes"><property fmtid="{{D5CDD505-2E9C-101B-9397-08002B2CF9AE}}" pid="2" name="{}"><vt:lpwstr>{}</vt:lpwstr></property></Properties>"#,
            escape(&file.property.0),
            escape(&file.property.1)
        ),
    )?;
    part(
        "xl/workbook.xml",
        &format!(
            r#"{XML}<workbook xmlns="{MAIN}" xmlns:r="{DOC_RELS}"><sheets><sheet name="{}" sheetId="1" r:id="rId1"/>{}{sheets}</sheets>{}<calcPr calcId="191029" fullCalcOnLoad="1"/>{caches}</workbook>"#,
            escape(&file.sheet_name()),
            if_names(format!(
                r#"<sheet name="{}" sheetId="2" r:id="rId3"/>"#,
                file.names_sheet()
            )),
            if_names(format!(
                "<definedNames>{}</definedNames>",
                file.defined_names()
            )),
        ),
    )?;
    part(
        "xl/_rels/workbook.xml.rels",
        &format!(
            r#"{XML}<Relationships xmlns="{PKG_RELS}"><Relationship Id="rId1" Type="{DOC_RELS}/worksheet" Target="worksheets/sheet1.xml"/><Relationship Id="rId2" Type="{DOC_RELS}/styles" Target="styles.xml"/>{}{rels}</Relationships>"#,
            if_names(format!(
                r#"<Relationship Id="rId3" Type="{DOC_RELS}/worksheet" Target="worksheets/sheet2.xml"/>"#
            ))
        ),
    )?;
    part(
        "xl/worksheets/_rels/sheet1.xml.rels",
        &format!(
            r#"{XML}<Relationships xmlns="{PKG_RELS}"><Relationship Id="rId1" Type="{DOC_RELS}/table" Target="../tables/table1.xml"/></Relationships>"#
        ),
    )?;
    part("xl/styles.xml", &styles())?;
    if has_names {
        part("xl/worksheets/sheet2.xml", &names_sheet(&file.names)?)?;
    }
    for (i, pivot) in file.pivots.iter().enumerate() {
        let n = i + 1;
        part(
            &format!("xl/worksheets/sheet{}.xml", n + 2),
            &format!(
                r#"{XML}<worksheet xmlns="{MAIN}" xmlns:r="{DOC_RELS}"><cols><col min="1" max="1" width="28" customWidth="1"/><col min="2" max="60" width="14" customWidth="1"/></cols>{}</worksheet>"#,
                pivot.sheet()
            ),
        )?;
        part(
            &format!("xl/worksheets/_rels/sheet{}.xml.rels", n + 2),
            &format!(
                r#"{XML}<Relationships xmlns="{PKG_RELS}"><Relationship Id="rId1" Type="{DOC_RELS}/pivotTable" Target="../pivotTables/pivotTable{n}.xml"/></Relationships>"#
            ),
        )?;
        part(
            &format!("xl/pivotTables/pivotTable{n}.xml"),
            &format!("{XML}{}", pivot.table(n, pivot_charts(i))),
        )?;
        part(
            &format!("xl/pivotTables/_rels/pivotTable{n}.xml.rels"),
            &format!(
                r#"{XML}<Relationships xmlns="{PKG_RELS}"><Relationship Id="rId1" Type="{DOC_RELS}/pivotCacheDefinition" Target="../pivotCache/pivotCacheDefinition{n}.xml"/></Relationships>"#
            ),
        )?;
        part(
            &format!("xl/pivotCache/pivotCacheDefinition{n}.xml"),
            &format!("{XML}{}", pivot.cache(&table)),
        )?;
    }

    if !file.charts.is_empty() {
        part(
            &format!("xl/worksheets/sheet{charts_number}.xml"),
            &format!(
                r#"{XML}<worksheet xmlns="{MAIN}" xmlns:r="{DOC_RELS}"><sheetViews><sheetView workbookViewId="0" showGridLines="0"/></sheetViews><sheetData/><drawing r:id="rId1"/></worksheet>"#
            ),
        )?;
        part(
            &format!("xl/worksheets/_rels/sheet{charts_number}.xml.rels"),
            &format!(
                r#"{XML}<Relationships xmlns="{PKG_RELS}"><Relationship Id="rId1" Type="{DOC_RELS}/drawing" Target="../drawings/drawing1.xml"/></Relationships>"#
            ),
        )?;
        part(
            "xl/drawings/drawing1.xml",
            &format!("{XML}{}", drawing(&file.charts)),
        )?;
        let mut links = String::new();
        for k in 1..=file.charts.len() {
            let _ = write!(
                links,
                r#"<Relationship Id="rId{k}" Type="{DOC_RELS}/chart" Target="../charts/chart{k}.xml"/>"#
            );
        }
        part(
            "xl/drawings/_rels/drawing1.xml.rels",
            &format!(r#"{XML}<Relationships xmlns="{PKG_RELS}">{links}</Relationships>"#),
        )?;
        let table_sheet = file.sheet_name();
        let mut formats = vec![0; file.pivots.len()];
        for (k, chart) in file.charts.iter().enumerate() {
            let place = match &chart.source {
                SourceOut::Table { .. } => Place::Table {
                    sheet: &table_sheet,
                    rows: file.rows.len(),
                },
                SourceOut::Pivot(p) => {
                    let pivot = &file.pivots[*p];
                    formats[*p] += 1;
                    Place::Pivot {
                        source: format!("[{table_sheet}.xlsx]{}!{}", pivot_sheets[*p], pivot.name),
                        sheet: &pivot_sheets[*p],
                        first_row: pivot.first_data_row(),
                        format: formats[*p] - 1,
                    }
                }
            };
            part(
                &format!("xl/charts/chart{}.xml", k + 1),
                &format!("{XML}{}", chart.xml(&place)),
            )?;
        }
    }

    let mut columns = String::new();
    for (i, column) in file.columns.iter().enumerate() {
        let name = escape(&column.name);
        let _ = match &column.formula {
            Some(f) => write!(
                columns,
                r#"<tableColumn id="{0}" name="{name}"><calculatedColumnFormula>{1}</calculatedColumnFormula></tableColumn>"#,
                i + 1,
                escape(f)
            ),
            None => write!(columns, r#"<tableColumn id="{}" name="{name}"/>"#, i + 1),
        };
    }
    part(
        "xl/tables/table1.xml",
        &format!(
            r#"{XML}<table xmlns="{MAIN}" id="1" name="{table}" displayName="{table}" ref="{area}" totalsRowShown="0"><autoFilter ref="{area}"/><tableColumns count="{}">{columns}</tableColumns><tableStyleInfo name="TableStyleMedium2" showFirstColumn="0" showLastColumn="0" showRowStripes="0" showColumnStripes="0"/></table>"#,
            file.columns.len()
        ),
    )?;

    // Not large_file(): Excel calls a file with ZIP64 damaged. Over 4 GB the
    // write fails instead.
    zip.start_file("xl/worksheets/sheet1.xml", options)
        .map_err(|e| e.to_string())?;
    let mut xml = format!(
        r#"{XML}<worksheet xmlns="{MAIN}" xmlns:r="{DOC_RELS}"><dimension ref="{area}"/><sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/></sheetView></sheetViews><cols>"#
    );
    for (i, column) in file.columns.iter().enumerate() {
        let hidden = if column.hidden { r#" hidden="1""# } else { "" };
        let _ = write!(
            xml,
            r#"<col min="{0}" max="{0}" width="16" customWidth="1" style="{1}"{hidden}/>"#,
            i + 1,
            style(column)
        );
    }
    xml.push_str(r#"</cols><sheetData><row r="1">"#);
    for (i, column) in file.columns.iter().enumerate() {
        let _ = write!(
            xml,
            r#"<c r="{}1" t="inlineStr"><is><t xml:space="preserve">{}</t></is></c>"#,
            column_letters(i),
            escape(&column.name)
        );
    }
    xml.push_str("</row>");
    let letters: Vec<String> = (0..file.columns.len()).map(column_letters).collect();
    for (i, row) in file.rows.iter().enumerate() {
        let number = i + 2;
        let _ = write!(xml, r#"<row r="{number}">"#);
        for ((cell, column), letters) in row.iter().zip(&file.columns).zip(&letters) {
            write_cell(&mut xml, cell, &format!("{letters}{number}"), style(column))
                .map_err(|e| format!("Column '{}', row {number}: {e}", column.name))?;
        }
        xml.push_str("</row>");
        if xml.len() > 1 << 20 {
            zip.write_all(xml.as_bytes()).map_err(|e| e.to_string())?;
            xml.clear();
        }
    }
    xml.push_str(
        r#"</sheetData><tableParts count="1"><tablePart r:id="rId1"/></tableParts></worksheet>"#,
    );
    zip.write_all(xml.as_bytes()).map_err(|e| e.to_string())?;
    zip.finish()
        .map(Cursor::into_inner)
        .map_err(|e| e.to_string())
}

fn write_cell(xml: &mut String, cell: &OutCell, at: &str, style: usize) -> Result<(), String> {
    if let Value::Text(text) = &cell.value {
        if text.encode_utf16().count() > MAX_TEXT {
            return Err(format!("the text is longer than {MAX_TEXT} characters"));
        }
    }
    let formula = match &cell.formula {
        Some(f) => format!("<f>{}</f>", escape(f)),
        None => String::new(),
    };
    let (kind, value) = match &cell.value {
        Value::Empty if formula.is_empty() => {
            let _ = write!(xml, r#"<c r="{at}" s="{style}"/>"#);
            return Ok(());
        }
        Value::Empty => ("", String::new()),
        // {:?} writes very large and small numbers with an exponent
        Value::Number(n) if n.is_finite() => {
            let digits = format!("{n:?}");
            ("", format!("<v>{}</v>", digits.trim_end_matches(".0")))
        }
        Value::Number(_) => return Err("the number is not finite".to_string()),
        Value::Bool(b) => (r#" t="b""#, format!("<v>{}</v>", u8::from(*b))),
        Value::Error(e) => (r#" t="e""#, format!("<v>{}</v>", escape(e))),
        Value::Text(t) if formula.is_empty() => (
            r#" t="inlineStr""#,
            format!(r#"<is><t xml:space="preserve">{}</t></is>"#, escape(t)),
        ),
        Value::Text(t) => (r#" t="str""#, format!("<v>{}</v>", escape(t))),
    };
    let _ = write!(xml, r#"<c r="{at}" s="{style}"{kind}>{formula}{value}</c>"#);
    Ok(())
}

/// Index into the `cellXfs` of [`styles`].
fn style(column: &Column) -> usize {
    column.format.style() + if column.shaded { 3 } else { 0 }
}

fn styles() -> String {
    let mut formats = String::new();
    for fill in [0, 2] {
        for number_format in [0, 14, 22] {
            let _ = write!(
                formats,
                r#"<xf numFmtId="{number_format}" fontId="0" fillId="{fill}" borderId="0" xfId="0" applyNumberFormat="1" applyFill="1"/>"#
            );
        }
    }
    format!(
        r#"{XML}<styleSheet xmlns="{MAIN}"><fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts><fills count="3"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill><fill><patternFill patternType="solid"><fgColor rgb="FFF2F2F2"/></patternFill></fill></fills><borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders><cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs><cellXfs count="6">{formats}</cellXfs><cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles></styleSheet>"#
    )
}
