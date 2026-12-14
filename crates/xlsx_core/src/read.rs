//! Read cells, formulas and tables. Files are untrusted.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Cursor, Read};

use quick_xml::events::{BytesStart, Event};
use quick_xml::Reader;
use zip::ZipArchive;

use crate::chart::{read_drawing, ReadChart};
use crate::pivot::{AxisField, CacheField, DataField, Group, ReadPivot};
use crate::text::unescape;
use crate::{parse_cell, Value, MAX_COLUMNS, MAX_ROWS};

/// Unpacked size of one part. A worksheet of 100 MB has millions of cells.
const MAX_PART: u64 = 1 << 30;
const MAX_PARTS: usize = 10_000;
const MAX_CELLS: usize = 10_000_000;
/// All cell texts and formulas together. Cells share texts in the file, so a
/// small file can stand for very much text.
const MAX_CELL_TEXT: usize = 1 << 30;

/// Day 0 of files made by old versions of Excel for Mac.
const DAYS_1900_TO_1904: f64 = 1462.0;

#[derive(Debug, Default)]
pub struct Workbook {
    /// Custom document properties.
    pub properties: HashMap<String, String>,
    pub sheets: Vec<Sheet>,
    /// Names for cells, ranges, values or formulas.
    pub names: Vec<DefinedName>,
    /// The file asks for a calculation when it is opened: the results of its
    /// formulas may be missing or wrong.
    pub needs_calculation: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DefinedName {
    pub name: String,
    /// What it stands for, without `=`: `Inputs!$B$2`.
    pub text: String,
    /// Index of the only worksheet that can use it without a prefix.
    pub sheet: Option<usize>,
}

#[derive(Debug, Default)]
pub struct Sheet {
    pub name: String,
    /// Cells that hold something, in file order.
    pub cells: Vec<ReadCell>,
    pub tables: Vec<Table>,
    /// Has pictures, shapes or other drawings that are not charts.
    pub has_drawing: bool,
    pub pivots: Vec<ReadPivot>,
    pub charts: Vec<ReadChart>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReadCell {
    /// Zero-based.
    pub row: usize,
    pub column: usize,
    /// A formula's last result, if it has one.
    pub value: Value,
    pub formula: Option<Formula>,
    /// The number is shown as a date.
    pub is_date: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Formula {
    /// Without `=`.
    pub text: String,
    /// The zero-based (row, column) that relative references count from. Not
    /// the cell itself for a formula shared between cells.
    pub written_for: (usize, usize),
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Table {
    pub name: String,
    /// Zero-based, inclusive: the header and the last row of data.
    pub first: (usize, usize),
    pub last: (usize, usize),
    /// Calculated columns, by position in the table.
    pub formulas: Vec<Option<String>>,
}

pub(crate) type Zip<'a> = ZipArchive<Cursor<&'a [u8]>>;
pub(crate) type Xml<'a> = Reader<Box<dyn BufRead + 'a>>;

/// Read a file. Errors say what is wrong with it.
pub fn read(bytes: &[u8]) -> Result<Workbook, String> {
    let mut zip =
        ZipArchive::new(Cursor::new(bytes)).map_err(|e| format!("Not an .xlsx file: {e}"))?;
    if zip.len() > MAX_PARTS {
        return Err(format!("The file has more than {MAX_PARTS} parts"));
    }

    let package = relationships(&mut zip, "")?;
    let main = package
        .iter()
        .find(|r| r.kind == "officeDocument")
        .ok_or("Not an .xlsx file: it has no workbook")?
        .target
        .clone();
    let mut workbook = Workbook::default();
    if let Some(part) = package.iter().find(|r| r.kind == "custom-properties") {
        workbook.properties = properties(&mut zip, &part.target)?;
    }

    let parts = relationships(&mut zip, &main)?;
    let by_kind = |kind: &str| parts.iter().find(|r| r.kind == kind);
    let strings = match by_kind("sharedStrings") {
        Some(part) => shared_strings(&mut zip, &part.target)?,
        None => Vec::new(),
    };
    let date_styles = match by_kind("styles") {
        Some(part) => date_styles(&mut zip, &part.target)?,
        None => Vec::new(),
    };

    let mut budget = Budget::default();
    let list = sheet_list(&mut zip, &main)?;
    workbook.needs_calculation = list.needs_calculation;
    workbook.names = list.names;
    for (name, id) in list.sheets {
        let Some(part) = parts.iter().find(|r| r.id == id) else {
            return Err(format!("Worksheet '{name}' has no content"));
        };
        if part.kind != "worksheet" {
            // A sheet that is only a chart
            let (mut charts, mut others) = (Vec::new(), false);
            for related in relationships(&mut zip, &part.target)? {
                if related.kind == "drawing" {
                    let (found, more) = read_drawing(&mut zip, &related.target)?;
                    charts.extend(found);
                    others |= more;
                }
            }
            workbook.sheets.push(Sheet {
                name,
                has_drawing: others,
                charts,
                ..Sheet::default()
            });
            continue;
        }
        let mut sheet = Sheet {
            name,
            cells: cells(&mut zip, &part.target, &strings, &date_styles, &mut budget)?,
            ..Sheet::default()
        };
        if list.since_1904 {
            for cell in sheet.cells.iter_mut().filter(|c| c.is_date) {
                if let Value::Number(n) = &mut cell.value {
                    *n += DAYS_1900_TO_1904;
                }
            }
        }
        for related in relationships(&mut zip, &part.target)? {
            match related.kind.as_str() {
                "table" => sheet.tables.push(table(&mut zip, &related.target)?),
                "drawing" => {
                    let (found, others) = read_drawing(&mut zip, &related.target)?;
                    sheet.charts.extend(found);
                    sheet.has_drawing |= others;
                }
                "pivotTable" => sheet.pivots.push(pivot_table(&mut zip, &related.target)?),
                _ => {}
            }
        }
        workbook.sheets.push(sheet);
    }
    Ok(workbook)
}

#[derive(Default)]
struct Budget {
    cells: usize,
    text: usize,
}

pub(crate) struct Relationship {
    pub(crate) id: String,
    /// The last part of the type, which older and stricter files share.
    pub(crate) kind: String,
    pub(crate) target: String,
}

/// The parts that `part` refers to. The package itself is "".
pub(crate) fn relationships(zip: &mut Zip, part: &str) -> Result<Vec<Relationship>, String> {
    let (folder, name) = part.rsplit_once('/').unwrap_or(("", part));
    let path = if folder.is_empty() {
        format!("_rels/{name}.rels")
    } else {
        format!("{folder}/_rels/{name}.rels")
    };
    if zip.index_for_name(&path).is_none() {
        return Ok(Vec::new());
    }
    let mut found = Vec::new();
    elements(zip, &path, |_, tag| {
        if name_of(tag) == b"Relationship"
            && attribute(tag, "TargetMode")?.as_deref() != Some("External")
        {
            let target = attribute(tag, "Target")?.unwrap_or_default();
            found.push(Relationship {
                id: attribute(tag, "Id")?.unwrap_or_default(),
                kind: attribute(tag, "Type")?
                    .unwrap_or_default()
                    .rsplit('/')
                    .next()
                    .unwrap_or_default()
                    .to_string(),
                target: resolve(folder, &target),
            });
        }
        Ok(())
    })?;
    Ok(found)
}

/// A target as a path in the package.
fn resolve(folder: &str, target: &str) -> String {
    let mut path: Vec<&str> = Vec::new();
    if !target.starts_with('/') {
        path.extend(folder.split('/').filter(|s| !s.is_empty()));
    }
    for segment in target.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                path.pop();
            }
            s => path.push(s),
        }
    }
    path.join("/")
}

pub(crate) fn open<'a>(zip: &'a mut Zip, path: &str) -> Result<Xml<'a>, String> {
    let part = zip
        .by_name(path)
        .map_err(|e| format!("Cannot read {path}: {e}"))?;
    if part.size() > MAX_PART {
        return Err(format!("{path} is too large"));
    }
    // The declared size can be a lie, so the stream is cut off as well
    let mut reader =
        Reader::from_reader(Box::new(BufReader::new(part.take(MAX_PART))) as Box<dyn BufRead + 'a>);
    reader.config_mut().expand_empty_elements = true;
    Ok(reader)
}

pub(crate) fn next<'b>(xml: &mut Xml, buffer: &'b mut Vec<u8>) -> Result<Event<'b>, String> {
    buffer.clear();
    match xml.read_event_into(buffer) {
        Ok(Event::DocType(_)) => Err("The file contains a DTD".to_string()),
        Ok(event) => Ok(event),
        Err(e) => Err(format!("Damaged XML: {e}")),
    }
}

/// Call `visit` for every start tag.
fn elements(
    zip: &mut Zip,
    path: &str,
    mut visit: impl FnMut(&mut Xml, &BytesStart) -> Result<(), String>,
) -> Result<(), String> {
    let mut xml = open(zip, path)?;
    let mut buffer = Vec::new();
    loop {
        match next(&mut xml, &mut buffer)? {
            Event::Start(tag) => visit(&mut xml, &tag.into_owned())?,
            Event::Eof => return Ok(()),
            _ => {}
        }
    }
}

pub(crate) fn name_of<'a>(tag: &'a BytesStart) -> &'a [u8] {
    tag.local_name().into_inner()
}

pub(crate) fn attribute(tag: &BytesStart, name: &str) -> Result<Option<String>, String> {
    for attribute in tag.attributes() {
        let attribute = attribute.map_err(|e| format!("Damaged XML: {e}"))?;
        // r:id and id are different attributes, so the prefix counts
        if attribute.key.as_ref() == name.as_bytes() {
            return attribute
                .unescape_value()
                .map(|v| Some(v.into_owned()))
                .map_err(|e| format!("Damaged XML: {e}"));
        }
    }
    Ok(None)
}

/// Line breaks as XML defines them: \r\n and \r in the file are \n.
fn lines(text: &str) -> String {
    text.replace("\r\n", "\n").replace('\r', "\n")
}

/// All text inside the element that was just opened, up to its end tag.
/// Elements named `skip` are left out.
pub(crate) fn text_of(xml: &mut Xml, skip: &[u8]) -> Result<String, String> {
    let mut text = String::new();
    let mut buffer = Vec::new();
    let (mut depth, mut skipped) = (0usize, 0usize);
    loop {
        match next(xml, &mut buffer)? {
            Event::Start(tag) => {
                depth += 1;
                if skipped > 0 || (!skip.is_empty() && name_of(&tag) == skip) {
                    skipped += 1;
                }
            }
            Event::End(_) => {
                if depth == 0 {
                    return Ok(text);
                }
                depth -= 1;
                skipped = skipped.saturating_sub(1);
            }
            Event::Eof => return Err("Damaged XML: it ends early".to_string()),
            _ if skipped > 0 => {}
            Event::Text(t) => text.push_str(&lines(&t.decode().map_err(|e| e.to_string())?)),
            Event::CData(t) => text.push_str(&lines(&t.decode().map_err(|e| e.to_string())?)),
            Event::GeneralRef(r) => {
                if let Some(c) = r.resolve_char_ref().map_err(|e| e.to_string())? {
                    text.push(c);
                } else {
                    text.push(match r.decode().map_err(|e| e.to_string())?.as_ref() {
                        "amp" => '&',
                        "lt" => '<',
                        "gt" => '>',
                        "quot" => '"',
                        "apos" => '\'',
                        other => return Err(format!("Damaged XML: unknown entity &{other};")),
                    });
                }
            }
            _ => {}
        }
    }
}

fn properties(zip: &mut Zip, path: &str) -> Result<HashMap<String, String>, String> {
    let mut found = HashMap::new();
    elements(zip, path, |xml, tag| {
        if name_of(tag) == b"property" {
            let name = attribute(tag, "name")?.unwrap_or_default();
            found.insert(unescape(&name), unescape(text_of(xml, b"")?.trim()));
        }
        Ok(())
    })?;
    Ok(found)
}

fn shared_strings(zip: &mut Zip, path: &str) -> Result<Vec<String>, String> {
    let mut strings = Vec::new();
    elements(zip, path, |xml, tag| {
        if name_of(tag) == b"si" {
            strings.push(string_item(xml)?);
        }
        Ok(())
    })?;
    Ok(strings)
}

/// The `<t>` texts in an `<si>` or `<is>`, without phonetic hints (`<rPh>`).
fn string_item(xml: &mut Xml) -> Result<String, String> {
    let mut text = String::new();
    let mut buffer = Vec::new();
    let mut depth = 0usize;
    loop {
        match next(xml, &mut buffer)? {
            Event::Start(tag) => match name_of(&tag) {
                b"t" => text.push_str(&unescape(&text_of(xml, b"")?)),
                b"rPh" => {
                    text_of(xml, b"")?;
                }
                _ => depth += 1,
            },
            Event::End(_) if depth == 0 => return Ok(text),
            Event::End(_) => depth -= 1,
            Event::Eof => return Err("Damaged XML: it ends early".to_string()),
            _ => {}
        }
    }
}

/// For each cell style, whether it shows numbers as dates.
fn date_styles(zip: &mut Zip, path: &str) -> Result<Vec<bool>, String> {
    let mut custom: HashMap<String, bool> = HashMap::new();
    let mut styles = Vec::new();
    let mut in_cells = false;
    elements(zip, path, |_, tag| {
        match name_of(tag) {
            b"numFmt" => {
                let id = attribute(tag, "numFmtId")?.unwrap_or_default();
                let code = attribute(tag, "formatCode")?.unwrap_or_default();
                custom.insert(id, is_date_format(&code));
            }
            b"cellStyleXfs" | b"dxfs" | b"cellStyles" => in_cells = false,
            b"cellXfs" => in_cells = true,
            b"xf" if in_cells => {
                let id = attribute(tag, "numFmtId")?.unwrap_or_default();
                styles.push(match custom.get(&id) {
                    Some(is_date) => *is_date,
                    None => {
                        matches!(id.parse().unwrap_or(0), 14..=22 | 27..=36 | 45..=47 | 50..=58)
                    }
                });
            }
            _ => {}
        }
        Ok(())
    })?;
    Ok(styles)
}

/// Whether a number format has date or time parts outside quotes and brackets.
fn is_date_format(code: &str) -> bool {
    let mut chars = code.chars();
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                chars.by_ref().find(|&c| c == '"');
            }
            '[' => {
                chars.by_ref().find(|&c| c == ']');
            }
            '\\' | '_' | '*' => {
                chars.next();
            }
            'd' | 'D' | 'm' | 'M' | 'y' | 'Y' | 'h' | 'H' | 's' | 'S' => return true,
            _ => {}
        }
    }
    false
}

#[derive(Default)]
struct SheetList {
    /// Names and relationship ids.
    sheets: Vec<(String, String)>,
    names: Vec<DefinedName>,
    since_1904: bool,
    needs_calculation: bool,
}

fn sheet_list(zip: &mut Zip, path: &str) -> Result<SheetList, String> {
    let mut list = SheetList::default();
    let is_set = |tag: &BytesStart, name: &str| -> Result<bool, String> {
        Ok(matches!(
            attribute(tag, name)?.as_deref(),
            Some("1" | "true")
        ))
    };
    elements(zip, path, |xml, tag| {
        match name_of(tag) {
            b"workbookPr" => list.since_1904 = is_set(tag, "date1904")?,
            b"calcPr" => list.needs_calculation = is_set(tag, "fullCalcOnLoad")?,
            b"definedName" => {
                let name = unescape(&attribute(tag, "name")?.unwrap_or_default());
                let sheet = attribute(tag, "localSheetId")?.and_then(|id| id.parse().ok());
                let text = unescape(&text_of(xml, b"")?);
                // Excel's own, such as a print area
                if !name.starts_with("_xlnm.") && !text.is_empty() {
                    list.names.push(DefinedName { name, text, sheet });
                }
            }
            _ => {}
        }
        if name_of(tag) == b"sheet" {
            let mut id = None;
            for attribute in tag.attributes().flatten() {
                if attribute.key.prefix().is_some() && attribute.key.local_name().as_ref() == b"id"
                {
                    id = Some(String::from_utf8_lossy(&attribute.value).into_owned());
                }
            }
            list.sheets.push((
                unescape(&attribute(tag, "name")?.unwrap_or_default()),
                id.unwrap_or_default(),
            ));
        }
        Ok(())
    })?;
    Ok(list)
}

fn cells(
    zip: &mut Zip,
    path: &str,
    strings: &[String],
    date_styles: &[bool],
    budget: &mut Budget,
) -> Result<Vec<ReadCell>, String> {
    let mut found = Vec::new();
    let mut shared: HashMap<String, Formula> = HashMap::new();
    // Where the next row and cell go if they do not say
    let (mut row, mut next_row, mut next_column) = (0usize, 0usize, 0usize);
    elements(zip, path, |xml, tag| {
        match name_of(tag) {
            b"row" => {
                row = match attribute(tag, "r")? {
                    Some(r) => r
                        .parse::<usize>()
                        .ok()
                        .and_then(|r| r.checked_sub(1))
                        .ok_or("Damaged worksheet: bad row number")?,
                    None => next_row,
                };
                next_row = row + 1;
                next_column = 0;
            }
            b"c" => {
                let (r, column) = match attribute(tag, "r")? {
                    Some(at) => parse_cell(&at)
                        .ok_or_else(|| format!("Damaged worksheet: bad cell name '{at}'"))?,
                    None => (row, next_column),
                };
                if r >= MAX_ROWS || column >= MAX_COLUMNS {
                    return Err("Damaged worksheet: it has too many cells".to_string());
                }
                next_column = column + 1;
                let style: usize = attribute(tag, "s")?
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                let kind = attribute(tag, "t")?.unwrap_or_default();
                let mut cell = ReadCell {
                    row: r,
                    column,
                    value: Value::Empty,
                    formula: None,
                    is_date: date_styles.get(style).copied().unwrap_or(false),
                };
                read_cell(xml, &mut cell, &kind, strings, &mut shared)?;
                if cell.value == Value::Empty && cell.formula.is_none() {
                    return Ok(()); // only formatting
                }
                budget.cells += 1;
                if let Value::Text(t) = &cell.value {
                    budget.text += t.len();
                }
                budget.text += cell.formula.as_ref().map_or(0, |f| f.text.len());
                if budget.cells > MAX_CELLS || budget.text > MAX_CELL_TEXT {
                    return Err("The file has too many cells".to_string());
                }
                found.push(cell);
            }
            _ => {}
        }
        Ok(())
    })?;
    Ok(found)
}

/// The inside of a `<c>`, up to its end tag.
fn read_cell(
    xml: &mut Xml,
    cell: &mut ReadCell,
    kind: &str,
    strings: &[String],
    shared: &mut HashMap<String, Formula>,
) -> Result<(), String> {
    let mut buffer = Vec::new();
    loop {
        let tag = match next(xml, &mut buffer)? {
            Event::Start(tag) => tag.into_owned(),
            Event::End(_) => return Ok(()),
            Event::Eof => return Err("Damaged XML: it ends early".to_string()),
            _ => continue,
        };
        match name_of(&tag) {
            b"f" => {
                let text = unescape(&text_of(xml, b"")?);
                let id = match attribute(&tag, "t")?.as_deref() {
                    Some("shared") => attribute(&tag, "si")?,
                    _ => None,
                };
                let here = (cell.row, cell.column);
                cell.formula = match id {
                    Some(id) if text.is_empty() => shared.get(&id).cloned(),
                    id => {
                        let formula = Formula {
                            text,
                            written_for: here,
                        };
                        if let Some(id) = id {
                            shared.insert(id, formula.clone());
                        }
                        Some(formula)
                    }
                };
            }
            b"v" => {
                let text = text_of(xml, b"")?;
                cell.value = value(&text, kind, strings)?;
            }
            b"is" => cell.value = Value::Text(string_item(xml)?),
            _ => {
                text_of(xml, b"")?;
            }
        }
    }
}

fn value(text: &str, kind: &str, strings: &[String]) -> Result<Value, String> {
    Ok(match kind {
        "s" => {
            let index: usize = text.trim().parse().unwrap_or(usize::MAX);
            let string = strings.get(index);
            Value::Text(string.ok_or("Damaged worksheet: missing text")?.clone())
        }
        "str" | "inlineStr" | "d" => Value::Text(unescape(text)),
        "b" => Value::Bool(matches!(text.trim(), "1" | "true")),
        "e" => Value::Error(text.trim().to_string()),
        _ if text.trim().is_empty() => Value::Empty,
        _ => match text.trim().parse::<f64>() {
            Ok(n) if n.is_finite() => Value::Number(n),
            _ => return Err(format!("Damaged worksheet: '{text}' is not a number")),
        },
    })
}

fn number_attribute(tag: &BytesStart, name: &str) -> Result<Option<usize>, String> {
    Ok(attribute(tag, name)?.and_then(|v| v.parse().ok()))
}

/// A pivot table and the fields of its cache.
fn pivot_table(zip: &mut Zip, path: &str) -> Result<ReadPivot, String> {
    let mut pivot = ReadPivot::default();
    let mut list = "";
    elements(zip, path, |_, tag| {
        match name_of(tag) {
            // Extensions repeat the element without a name
            b"pivotTableDefinition" if pivot.name.is_empty() => {
                pivot.name = unescape(&attribute(tag, "name")?.unwrap_or_default());
            }
            b"location" => {
                let area = attribute(tag, "ref")?.unwrap_or_default();
                let (first, last) = area.split_once(':').unwrap_or((&area, &area));
                pivot.first = parse_cell(first).unwrap_or_default();
                pivot.last = parse_cell(last).unwrap_or(pivot.first);
                pivot.filter_lines = number_attribute(tag, "rowPageCount")?.unwrap_or(0);
            }
            b"pivotField" => pivot.axes.push(AxisField {
                axis: attribute(tag, "axis")?,
                descending: attribute(tag, "sortType")?.as_deref() == Some("descending"),
                ..AxisField::default()
            }),
            b"item" => {
                let is_value = attribute(tag, "t")?.is_none_or(|t| t == "data");
                if let (Some(field), Some(x), true) =
                    (pivot.axes.last_mut(), number_attribute(tag, "x")?, is_value)
                {
                    let hidden = matches!(attribute(tag, "h")?.as_deref(), Some("1" | "true"));
                    field.items.push((x, hidden));
                }
            }
            b"autoSortScope" => {
                if let Some(field) = pivot.axes.last_mut() {
                    field.by_value = true;
                }
            }
            b"rowFields" => list = "rows",
            b"colFields" => list = "columns",
            b"field" => {
                let x: i64 = attribute(tag, "x")?
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(-1);
                match list {
                    "rows" => pivot.rows.push(x),
                    "columns" => pivot.columns.push(x),
                    _ => {}
                }
            }
            b"pageField" => {
                if let Some(field) = number_attribute(tag, "fld")? {
                    pivot.filters.push((field, number_attribute(tag, "item")?));
                }
            }
            b"dataField" => pivot.values.push(DataField {
                name: unescape(&attribute(tag, "name")?.unwrap_or_default()),
                field: number_attribute(tag, "fld")?.unwrap_or(0),
                function: attribute(tag, "subtotal")?.unwrap_or_else(|| "sum".to_string()),
                show_as: attribute(tag, "showDataAs")?.filter(|s| s != "normal"),
            }),
            b"filter" => pivot.has_other_filters = true,
            _ => {}
        }
        Ok(())
    })?;
    let cache = relationships(zip, path)?
        .into_iter()
        .find(|r| r.kind == "pivotCacheDefinition")
        .ok_or_else(|| format!("Pivot table '{}' has no cache", pivot.name))?;
    pivot_cache(zip, &cache.target, &mut pivot)?;
    Ok(pivot)
}

fn pivot_cache(zip: &mut Zip, path: &str, pivot: &mut ReadPivot) -> Result<(), String> {
    // Which list the values go in: the field's own, or its group's
    let mut in_group = false;
    elements(zip, path, |_, tag| {
        let index = pivot.fields.len().saturating_sub(1);
        match name_of(tag) {
            b"worksheetSource" => {
                pivot.source.sheet = attribute(tag, "sheet")?.map(|s| unescape(&s));
                pivot.source.name = attribute(tag, "name")?.map(|s| unescape(&s));
                pivot.source.range = attribute(tag, "ref")?.and_then(|area| {
                    let (first, last) = area.split_once(':').unwrap_or((&area, &area));
                    Some((parse_cell(first)?, parse_cell(last)?))
                });
            }
            b"cacheField" => {
                in_group = false;
                pivot.fields.push(CacheField {
                    name: unescape(&attribute(tag, "name")?.unwrap_or_default()),
                    from_data: attribute(tag, "databaseField")?.as_deref() != Some("0"),
                    formula: attribute(tag, "formula")?.is_some(),
                    ..CacheField::default()
                });
            }
            b"fieldGroup" => {
                if let Some(field) = pivot.fields.last_mut() {
                    field.group = Some(Group {
                        base: number_attribute(tag, "base")?.unwrap_or(index),
                        by: "discrete".to_string(),
                        items: Vec::new(),
                    });
                }
            }
            b"rangePr" => {
                if let Some(group) = pivot.fields.last_mut().and_then(|f| f.group.as_mut()) {
                    group.by = attribute(tag, "groupBy")?.unwrap_or_else(|| "range".to_string());
                }
            }
            b"groupItems" => in_group = true,
            kind @ (b"s" | b"n" | b"b" | b"d" | b"e" | b"m") => {
                let Some(field) = pivot.fields.last_mut() else {
                    return Ok(());
                };
                let text = unescape(&attribute(tag, "v")?.unwrap_or_default());
                let value = match kind {
                    b"m" => Value::Empty,
                    b"n" => text
                        .parse()
                        .map_or(Value::Text(text.clone()), Value::Number),
                    b"b" => Value::Bool(matches!(text.as_str(), "1" | "true")),
                    b"d" => crate::pivot::day_number(&text)
                        .map_or(Value::Text(text.clone()), Value::Number),
                    b"e" => Value::Error(text.clone()),
                    _ => Value::Text(text.clone()),
                };
                match (&mut field.group, in_group) {
                    (Some(group), true) => group.items.push(text),
                    _ => field.items.push(value),
                }
            }
            _ => {}
        }
        Ok(())
    })
}

fn table(zip: &mut Zip, path: &str) -> Result<Table, String> {
    let mut table = Table::default();
    elements(zip, path, |xml, tag| {
        match name_of(tag) {
            b"table" => {
                table.name = match attribute(tag, "displayName")? {
                    Some(name) => name,
                    None => attribute(tag, "name")?.unwrap_or_default(),
                };
                let area = attribute(tag, "ref")?.unwrap_or_default();
                let (first, last) = area.split_once(':').unwrap_or((&area, &area));
                let (Some(first), Some(last)) = (parse_cell(first), parse_cell(last)) else {
                    return Err(format!("Table '{}' has no valid area", table.name));
                };
                let totals: usize = attribute(tag, "totalsRowCount")?
                    .and_then(|n| n.parse().ok())
                    .unwrap_or(0);
                if attribute(tag, "headerRowCount")?.as_deref() == Some("0") {
                    return Err(format!("Table '{}' has no header row", table.name));
                }
                table.first = first;
                table.last = (last.0.saturating_sub(totals), last.1);
                if table.last.0 < first.0 || last.1 < first.1 {
                    return Err(format!("Table '{}' has no valid area", table.name));
                }
            }
            b"tableColumn" => table.formulas.push(None),
            b"calculatedColumnFormula" => {
                let formula = unescape(&text_of(xml, b"")?);
                if let Some(last) = table.formulas.last_mut() {
                    *last = Some(formula);
                }
            }
            _ => {}
        }
        Ok(())
    })?;
    Ok(table)
}
