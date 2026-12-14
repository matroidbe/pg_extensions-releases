//! Pivot tables: written over the exported table, and read from any file.
//!
//! Written files ask Excel to rebuild the pivot when it opens them, and hold no
//! copy of the data. See design/pg_sheet/pivots.md.

use std::fmt::Write as _;

use crate::text::escape;
use crate::{column_letters, Value};

/// A pivot table to write.
#[derive(Debug, Clone, Default)]
pub struct PivotOut {
    pub name: String,
    /// One per column of the table, in its order.
    pub fields: Vec<FieldOut>,
    /// Positions in `fields`, outer first.
    pub rows: Vec<usize>,
    pub columns: Vec<usize>,
    pub filters: Vec<usize>,
    pub values: Vec<ValueOut>,
    /// Rows by the first value, largest first.
    pub largest: bool,
    /// The table as it looks now, from its top left corner.
    pub cells: Vec<Vec<Value>>,
    /// Lines of `cells` above the first label and the first number.
    pub header_lines: usize,
    pub data_lines_start: usize,
}

#[derive(Debug, Clone, Default)]
pub struct FieldOut {
    pub name: String,
    /// The values in the column, for a field that groups or filters, with
    /// whether they are hidden.
    pub items: Vec<(Value, bool)>,
    pub is_date: bool,
}

#[derive(Debug, Clone)]
pub struct ValueOut {
    pub field: usize,
    /// `sum`, `count`, `average`, `min` or `max`.
    pub function: &'static str,
    pub name: String,
    /// A built-in number format.
    pub format: u32,
}

impl PivotOut {
    /// The first line of the table on its worksheet, zero-based: below the
    /// filters and an empty line.
    fn top(&self) -> usize {
        if self.filters.is_empty() {
            2
        } else {
            self.filters.len() + 1
        }
    }

    /// The first line with a row label, one-based.
    pub(crate) fn first_data_row(&self) -> usize {
        self.top() + self.data_lines_start + 1
    }

    /// The worksheet: filters, then the table.
    pub(crate) fn sheet(&self) -> String {
        let mut xml = String::from(r#"<sheetData>"#);
        let mut line = |row: usize, cells: &[Value]| {
            let _ = write!(xml, r#"<row r="{}">"#, row + 1);
            for (column, value) in cells.iter().enumerate() {
                let at = format!("{}{}", column_letters(column), row + 1);
                let _ = match value {
                    Value::Empty => continue,
                    Value::Number(n) if n.is_finite() => {
                        write!(xml, r#"<c r="{at}"><v>{}</v></c>"#, number(*n))
                    }
                    Value::Bool(b) => {
                        write!(xml, r#"<c r="{at}" t="b"><v>{}</v></c>"#, u8::from(*b))
                    }
                    Value::Number(_) | Value::Error(_) => continue,
                    Value::Text(t) => write!(
                        xml,
                        r#"<c r="{at}" t="inlineStr"><is><t xml:space="preserve">{}</t></is></c>"#,
                        escape(t)
                    ),
                };
            }
            xml.push_str("</row>");
        };
        for (i, &field) in self.filters.iter().enumerate() {
            let items = &self.fields[field].items;
            let shown: Vec<&(Value, bool)> = items.iter().filter(|i| !i.1).collect();
            let choice = match shown.as_slice() {
                [(value, _)] if shown.len() < items.len() => value.clone(),
                _ if shown.len() == items.len() => Value::Text("(All)".to_string()),
                _ => Value::Text("(Multiple Items)".to_string()),
            };
            line(i, &[Value::Text(self.fields[field].name.clone()), choice]);
        }
        for (i, cells) in self.cells.iter().enumerate() {
            line(self.top() + i, cells);
        }
        xml.push_str("</sheetData>");
        xml
    }

    pub(crate) fn cache(&self, table: &str) -> String {
        let mut xml = format!(
            r#"<pivotCacheDefinition xmlns="{MAIN}" xmlns:r="{RELS}" saveData="0" refreshOnLoad="1" createdVersion="6" refreshedVersion="6" minRefreshableVersion="3" recordCount="0"><cacheSource type="worksheet"><worksheetSource name="{}"/></cacheSource><cacheFields count="{}">"#,
            escape(table),
            self.fields.len()
        );
        for field in &self.fields {
            let format = if field.is_date { 14 } else { 0 };
            let _ = write!(
                xml,
                r#"<cacheField name="{}" numFmtId="{format}">{}</cacheField>"#,
                escape(&field.name),
                shared_items(&field.items)
            );
        }
        xml.push_str("</cacheFields></pivotCacheDefinition>");
        xml
    }

    /// `charts`: how many pivot charts show this pivot.
    pub(crate) fn table(&self, cache: usize, charts: usize) -> String {
        let width = self.cells.iter().map(Vec::len).max().unwrap_or(1).max(1);
        let height = self.cells.len().max(1);
        let top = self.top();
        let pages = if self.filters.is_empty() {
            String::new()
        } else {
            format!(r#" rowPageCount="{}" colPageCount="1""#, self.filters.len())
        };
        let mut xml = format!(
            r#"<pivotTableDefinition xmlns="{MAIN}" name="{}" cacheId="{cache}" applyNumberFormats="0" applyBorderFormats="0" applyFontFormats="0" applyPatternFormats="0" applyAlignmentFormats="0" applyWidthHeightFormats="1" dataCaption="Values" updatedVersion="6" minRefreshableVersion="3" useAutoFormatting="1" itemPrintTitles="1" createdVersion="6" indent="0" outline="1" outlineData="1" multipleFieldFilters="0"{}><location ref="A{}:{}{}" firstHeaderRow="{}" firstDataRow="{}" firstDataCol="1"{pages}/><pivotFields count="{}">"#,
            escape(&self.name),
            if charts > 0 {
                format!(r#" chartFormat="{charts}""#)
            } else {
                String::new()
            },
            top + 1,
            column_letters(width - 1),
            top + height,
            self.header_lines,
            self.data_lines_start,
            self.fields.len()
        );
        for (i, field) in self.fields.iter().enumerate() {
            let axis = if self.rows.contains(&i) {
                Some("axisRow")
            } else if self.columns.contains(&i) {
                Some("axisCol")
            } else if self.filters.contains(&i) {
                Some("axisPage")
            } else {
                None
            };
            let data = if self.values.iter().any(|v| v.field == i) {
                r#" dataField="1""#
            } else {
                ""
            };
            let Some(axis) = axis else {
                let _ = write!(xml, r#"<pivotField{data} showAll="0"/>"#);
                continue;
            };
            let largest = self.largest && axis == "axisRow";
            let sort = match (axis, largest) {
                ("axisPage", _) => r#" multipleItemSelectionAllowed="1""#,
                (_, true) => r#" sortType="descending""#,
                _ => r#" sortType="ascending""#,
            };
            let _ = write!(
                xml,
                r#"<pivotField axis="{axis}"{data} showAll="0"{sort}><items count="{}">"#,
                field.items.len() + 1
            );
            for (x, (_, hidden)) in field.items.iter().enumerate() {
                let hidden = if *hidden { r#" h="1""# } else { "" };
                let _ = write!(xml, r#"<item{hidden} x="{x}"/>"#);
            }
            xml.push_str(r#"<item t="default"/></items>"#);
            if largest && !self.values.is_empty() {
                // By the first value
                xml.push_str(r#"<autoSortScope><pivotArea dataOnly="0" outline="0" fieldPosition="0"><references count="1"><reference field="4294967294" count="1" selected="0"><x v="0"/></reference></references></pivotArea></autoSortScope>"#);
            }
            xml.push_str("</pivotField>");
        }
        xml.push_str("</pivotFields>");
        let fields = |list: &[i64]| -> String {
            list.iter()
                .map(|x| format!(r#"<field x="{x}"/>"#))
                .collect()
        };
        if !self.rows.is_empty() {
            let rows: Vec<i64> = self.rows.iter().map(|&r| r as i64).collect();
            let _ = write!(
                xml,
                r#"<rowFields count="{}">{}</rowFields><rowItems count="1"><i><x/></i></rowItems>"#,
                rows.len(),
                fields(&rows)
            );
        } else {
            xml.push_str(r#"<rowItems count="1"><i/></rowItems>"#);
        }
        let mut columns: Vec<i64> = self.columns.iter().map(|&c| c as i64).collect();
        if self.values.len() > 1 {
            columns.push(-2); // the values, side by side
        }
        if !columns.is_empty() {
            let _ = write!(
                xml,
                r#"<colFields count="{}">{}</colFields>"#,
                columns.len(),
                fields(&columns)
            );
        }
        xml.push_str(r#"<colItems count="1"><i/></colItems>"#);
        if !self.filters.is_empty() {
            let _ = write!(xml, r#"<pageFields count="{}">"#, self.filters.len());
            for field in &self.filters {
                let _ = write!(xml, r#"<pageField fld="{field}" hier="-1"/>"#);
            }
            xml.push_str("</pageFields>");
        }
        if !self.values.is_empty() {
            let _ = write!(xml, r#"<dataFields count="{}">"#, self.values.len());
            for value in &self.values {
                let function = match value.function {
                    "sum" => String::new(),
                    other => format!(r#" subtotal="{other}""#),
                };
                let _ = write!(
                    xml,
                    r#"<dataField name="{}" fld="{}"{function} baseField="0" baseItem="0" numFmtId="{}"/>"#,
                    escape(&value.name),
                    value.field,
                    value.format
                );
            }
            xml.push_str("</dataFields>");
        }
        xml.push_str(r#"<pivotTableStyleInfo name="PivotStyleLight16" showRowHeaders="1" showColHeaders="1" showRowStripes="0" showColStripes="0" showLastColumn="1"/></pivotTableDefinition>"#);
        xml
    }
}

const MAIN: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
const RELS: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";

fn number(n: f64) -> String {
    let digits = format!("{n:?}");
    digits.trim_end_matches(".0").to_string()
}

/// `<sharedItems>` with the attributes Excel expects for these kinds of value.
fn shared_items(items: &[(Value, bool)]) -> String {
    if items.is_empty() {
        return r#"<sharedItems containsBlank="1" count="1"><m/></sharedItems>"#.to_string();
    }
    let (mut numbers, mut dates, mut texts, mut bools, mut blank) = (0, 0, 0, 0, false);
    let (mut low, mut high, mut whole, mut long) = (f64::MAX, f64::MIN, true, false);
    let mut list = String::new();
    for (value, _) in items {
        let _ = match value {
            Value::Empty => {
                blank = true;
                write!(list, "<m/>")
            }
            Value::Number(n) => {
                low = low.min(*n);
                high = high.max(*n);
                whole &= n.fract() == 0.0;
                numbers += 1;
                write!(list, r#"<n v="{}"/>"#, number(*n))
            }
            Value::Bool(b) => {
                bools += 1;
                write!(list, r#"<b v="{}"/>"#, u8::from(*b))
            }
            Value::Text(t) if t.starts_with('\u{1}') => {
                // A date, as `\u{1}2026-01-31T00:00:00`
                dates += 1;
                write!(list, r#"<d v="{}"/>"#, escape(&t[1..]))
            }
            Value::Text(t) => {
                texts += 1;
                long |= t.chars().count() > 255;
                write!(list, r#"<s v="{}"/>"#, escape(t))
            }
            Value::Error(e) => write!(list, r#"<e v="{}"/>"#, escape(e)),
        };
    }
    let mut attributes = String::new();
    let kinds = [numbers, dates, texts, bools]
        .iter()
        .filter(|n| **n > 0)
        .count();
    if numbers > 0 && kinds == 1 {
        attributes.push_str(r#" containsSemiMixedTypes="0" containsString="0" containsNumber="1""#);
        if whole {
            attributes.push_str(r#" containsInteger="1""#);
        }
        let _ = write!(
            attributes,
            r#" minValue="{}" maxValue="{}""#,
            number(low),
            number(high)
        );
    } else if dates > 0 && kinds == 1 {
        let first = items.iter().filter_map(|(v, _)| match v {
            Value::Text(t) if t.starts_with('\u{1}') => Some(&t[1..]),
            _ => None,
        });
        let (min, max) = (first.clone().min().unwrap_or(""), first.max().unwrap_or(""));
        let _ = write!(
            attributes,
            r#" containsSemiMixedTypes="0" containsNonDate="0" containsDate="1" containsString="0" minDate="{}" maxDate="{}""#,
            escape(min),
            escape(max)
        );
    } else if kinds > 1 {
        attributes.push_str(r#" containsMixedTypes="1""#);
        if numbers > 0 {
            attributes.push_str(r#" containsNumber="1""#);
        }
        if dates > 0 {
            attributes.push_str(r#" containsDate="1""#);
        }
    }
    if blank {
        attributes.push_str(r#" containsBlank="1""#);
    }
    if long {
        attributes.push_str(r#" longText="1""#);
    }
    format!(
        r#"<sharedItems{attributes} count="{}">{list}</sharedItems>"#,
        items.len()
    )
}

/// A date for [`FieldOut::items`].
pub fn date_item(iso: &str) -> Value {
    Value::Text(format!("\u{1}{iso}"))
}

// =============================================================================
// Reading
// =============================================================================

/// A pivot table in a file.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ReadPivot {
    pub name: String,
    /// Zero-based corners of the table, without its filters.
    pub first: (usize, usize),
    pub last: (usize, usize),
    /// Lines of filters above it.
    pub filter_lines: usize,
    pub source: Source,
    pub fields: Vec<CacheField>,
    pub axes: Vec<AxisField>,
    /// Positions in `fields`; -2 stands for the values.
    pub rows: Vec<i64>,
    pub columns: Vec<i64>,
    /// Field, and the one item chosen if there is one.
    pub filters: Vec<(usize, Option<usize>)>,
    pub values: Vec<DataField>,
    /// Filters by label or value, which are not read.
    pub has_other_filters: bool,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Source {
    pub sheet: Option<String>,
    /// Zero-based corners.
    pub range: Option<((usize, usize), (usize, usize))>,
    /// A table or a defined name.
    pub name: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct CacheField {
    pub name: String,
    /// Dates are day numbers.
    pub items: Vec<Value>,
    /// Calculated, or a group of another field.
    pub from_data: bool,
    pub formula: bool,
    pub group: Option<Group>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Group {
    pub base: usize,
    /// `years`, `quarters`, `months`, `days`... or `range` for numbers.
    pub by: String,
    pub items: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct AxisField {
    pub axis: Option<String>,
    /// Index into the field's items, or into its group's; and hidden.
    pub items: Vec<(usize, bool)>,
    pub descending: bool,
    /// Sorted by a value rather than by label.
    pub by_value: bool,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct DataField {
    pub name: String,
    pub field: usize,
    pub function: String,
    /// "Show values as", such as `percentOfTotal`.
    pub show_as: Option<String>,
}

/// Day number of an ISO date such as `2016-01-06T00:00:00`, as in Excel.
pub fn day_number(iso: &str) -> Option<f64> {
    let (date, time) = iso.split_once('T').unwrap_or((iso, ""));
    let mut parts = date.splitn(3, '-').map(|p| p.parse::<i64>());
    let (year, month, day) = (
        parts.next()?.ok()?,
        parts.next()?.ok()?,
        parts.next()?.ok()?,
    );
    // Days from 1970-01-01, by Howard Hinnant's method
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let mut seconds = 0.0;
    for (i, part) in time.split(':').enumerate().take(3) {
        seconds += part.parse::<f64>().unwrap_or(0.0) * [3600.0, 60.0, 1.0][i];
    }
    Some(days as f64 + 25_569.0 + seconds / 86_400.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn day_numbers() {
        assert_eq!(day_number("1970-01-01T00:00:00"), Some(25_569.0));
        assert_eq!(day_number("2026-01-31T12:00:00"), Some(46_053.5));
        assert_eq!(day_number("1900-03-01"), Some(61.0));
        assert_eq!(day_number("x"), None);
    }

    #[test]
    fn kinds_of_items() {
        let items = |values: Vec<Value>| values.into_iter().map(|v| (v, false)).collect::<Vec<_>>();
        assert_eq!(
            shared_items(&items(vec![
                Value::Number(1.0),
                Value::Number(2.5),
                Value::Empty
            ])),
            r#"<sharedItems containsSemiMixedTypes="0" containsString="0" containsNumber="1" minValue="1" maxValue="2.5" containsBlank="1" count="3"><n v="1"/><n v="2.5"/><m/></sharedItems>"#
        );
        assert_eq!(
            shared_items(&items(vec![date_item("2026-01-31T00:00:00")])),
            r#"<sharedItems containsSemiMixedTypes="0" containsNonDate="0" containsDate="1" containsString="0" minDate="2026-01-31T00:00:00" maxDate="2026-01-31T00:00:00" count="1"><d v="2026-01-31T00:00:00"/></sharedItems>"#
        );
        assert_eq!(
            shared_items(&items(vec![Value::Text("a<".into()), Value::Bool(true)])),
            r#"<sharedItems containsMixedTypes="1" count="2"><s v="a&lt;"/><b v="1"/></sharedItems>"#
        );
    }
}
