//! Charts: written over the exported table or its pivots, and read from any
//! file. See design/pg_sheet/charts.md.
//!
//! Only what a chart is made of is kept: its kind, data and titles. Written
//! charts get our own colours.

use std::fmt::Write as _;

use quick_xml::events::Event;

use crate::read::{attribute, name_of, next, open, relationships, text_of, Zip};
use crate::text::escape;
use crate::{column_letters, parse_cell, Value};

/// The colours of the series, in this order, as in the app.
pub const COLOURS: [&str; 8] = [
    "257DE0", "F47230", "00B894", "F2A600", "EE7FAC", "008A17", "6A4CE2", "EC4647",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Column,
    Bar,
    Line,
    Area,
    Pie,
    Scatter,
}

impl Kind {
    pub fn word(self) -> &'static str {
        match self {
            Self::Column => "column",
            Self::Bar => "bar",
            Self::Line => "line",
            Self::Area => "area",
            Self::Pie => "pie",
            Self::Scatter => "scatter",
        }
    }

    pub fn of_word(word: &str) -> Option<Self> {
        [
            Self::Column,
            Self::Bar,
            Self::Line,
            Self::Area,
            Self::Pie,
            Self::Scatter,
        ]
        .into_iter()
        .find(|k| k.word() == word)
    }
}

// =============================================================================
// Writing
// =============================================================================

/// A chart to write.
#[derive(Debug, Clone)]
pub struct ChartOut {
    pub name: String,
    pub kind: Kind,
    pub stacked: bool,
    pub title: Option<String>,
    /// The axis of the categories.
    pub x_title: Option<String>,
    /// The axis of the values.
    pub y_title: Option<String>,
    pub source: SourceOut,
    /// The current labels, one per point. Over a pivot, its row labels joined.
    pub categories: Vec<Value>,
    pub series: Vec<SeriesOut>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SourceOut {
    /// Columns of the exported table, by position.
    Table {
        categories: Option<usize>,
        series: Vec<usize>,
    },
    /// A pivot of the file, by position.
    Pivot(usize),
}

#[derive(Debug, Clone)]
pub struct SeriesOut {
    pub name: String,
    pub values: Vec<Option<f64>>,
}

/// Where the data of a chart is in the file.
pub(crate) enum Place<'a> {
    Table {
        sheet: &'a str,
        rows: usize,
    },
    Pivot {
        /// `[file.xlsx]sheet!pivot`, as Excel writes it.
        source: String,
        sheet: &'a str,
        /// The first line with labels, one-based.
        first_row: usize,
        format: usize,
    },
}

/// `'sheet'!$A$1`, or a range with `last`.
fn reference(sheet: &str, column: usize, row: usize, last: Option<usize>) -> String {
    let letters = column_letters(column);
    let sheet = sheet.replace('\'', "''");
    match last {
        Some(last) => format!("'{sheet}'!${letters}${row}:${letters}${last}"),
        None => format!("'{sheet}'!${letters}${row}"),
    }
}

fn number(n: f64) -> String {
    let digits = format!("{n:?}");
    digits.trim_end_matches(".0").to_string()
}

fn label(value: &Value) -> Option<String> {
    match value {
        Value::Empty => None,
        Value::Number(n) => Some(number(*n)),
        Value::Bool(b) => Some(if *b { "TRUE" } else { "FALSE" }.to_string()),
        Value::Text(t) | Value::Error(t) => Some(t.clone()),
    }
}

fn text_cache(f: &str, items: &[Option<String>]) -> String {
    let mut xml = format!(
        r#"<c:strRef><c:f>{}</c:f><c:strCache><c:ptCount val="{}"/>"#,
        escape(f),
        items.len()
    );
    for (i, item) in items.iter().enumerate() {
        if let Some(text) = item {
            let _ = write!(xml, r#"<c:pt idx="{i}"><c:v>{}</c:v></c:pt>"#, escape(text));
        }
    }
    xml.push_str("</c:strCache></c:strRef>");
    xml
}

fn number_cache(f: &str, items: &[Option<f64>]) -> String {
    let mut xml = format!(
        r#"<c:numRef><c:f>{}</c:f><c:numCache><c:formatCode>General</c:formatCode><c:ptCount val="{}"/>"#,
        escape(f),
        items.len()
    );
    for (i, item) in items.iter().enumerate() {
        if let Some(n) = item.filter(|n| n.is_finite()) {
            let _ = write!(xml, r#"<c:pt idx="{i}"><c:v>{}</c:v></c:pt>"#, number(n));
        }
    }
    xml.push_str("</c:numCache></c:numRef>");
    xml
}

/// Numbers stay numbers; any text makes them all labels.
fn categories_cache(f: &str, values: &[Value]) -> String {
    let numbers: Option<Vec<Option<f64>>> = values
        .iter()
        .map(|v| match v {
            Value::Number(n) => Some(Some(*n)),
            Value::Empty => Some(None),
            _ => None,
        })
        .collect();
    match numbers {
        Some(numbers) if numbers.iter().any(Option::is_some) => number_cache(f, &numbers),
        _ => text_cache(f, &values.iter().map(label).collect::<Vec<_>>()),
    }
}

const TEXT: &str = r#"<c:txPr><a:bodyPr/><a:lstStyle/><a:p><a:pPr><a:defRPr sz="900"><a:solidFill><a:srgbClr val="4B5563"/></a:solidFill></a:defRPr></a:pPr><a:endParaRPr lang="en-US"/></a:p></c:txPr>"#;

fn title(text: &str, size: u32) -> String {
    format!(
        r#"<c:title><c:tx><c:rich><a:bodyPr/><a:lstStyle/><a:p><a:pPr><a:defRPr sz="{size}" b="0"/></a:pPr><a:r><a:rPr lang="en-US" sz="{size}" b="0"><a:solidFill><a:srgbClr val="111827"/></a:solidFill></a:rPr><a:t>{}</a:t></a:r></a:p></c:rich></c:tx><c:overlay val="0"/></c:title>"#,
        escape(text)
    )
}

fn fill(colour: &str) -> String {
    format!(r#"<a:solidFill><a:srgbClr val="{colour}"/></a:solidFill>"#)
}

impl ChartOut {
    /// The references of the categories and of each series' name and values.
    fn references(&self, place: &Place) -> (Option<String>, Vec<(String, String)>) {
        let count = self.categories.len().max(1);
        match (place, &self.source) {
            (Place::Table { sheet, rows }, SourceOut::Table { categories, series }) => {
                let last = Some(rows.max(&1) + 1);
                let categories = categories.map(|c| reference(sheet, c, 2, last));
                let series = series
                    .iter()
                    .map(|&c| (reference(sheet, c, 1, None), reference(sheet, c, 2, last)))
                    .collect();
                (categories, series)
            }
            (
                Place::Pivot {
                    sheet, first_row, ..
                },
                _,
            ) => {
                let last = Some(first_row + count - 1);
                let categories = Some(reference(sheet, 0, *first_row, last));
                let series = (0..self.series.len())
                    .map(|i| {
                        (
                            reference(sheet, i + 1, first_row.saturating_sub(1).max(1), None),
                            reference(sheet, i + 1, *first_row, last),
                        )
                    })
                    .collect();
                (categories, series)
            }
            (Place::Table { .. }, SourceOut::Pivot(_)) => (None, Vec::new()),
        }
    }

    fn series_xml(&self, place: &Place) -> String {
        let (categories, references) = self.references(place);
        let mut xml = String::new();
        for (i, (series, (name_ref, values_ref))) in self.series.iter().zip(references).enumerate()
        {
            let colour = COLOURS[i % COLOURS.len()];
            let _ = write!(
                xml,
                r#"<c:ser><c:idx val="{i}"/><c:order val="{i}"/><c:tx>{}</c:tx>"#,
                text_cache(&name_ref, &[Some(series.name.clone())])
            );
            let looks = match self.kind {
                Kind::Column | Kind::Bar => format!(
                    r#"<c:spPr>{}</c:spPr><c:invertIfNegative val="0"/>"#,
                    fill(colour)
                ),
                Kind::Area => format!(r#"<c:spPr>{}</c:spPr>"#, fill(colour)),
                Kind::Line => format!(
                    r#"<c:spPr><a:ln w="28575" cap="rnd">{}<a:round/></a:ln></c:spPr><c:marker><c:symbol val="none"/></c:marker>"#,
                    fill(colour)
                ),
                Kind::Scatter => format!(
                    r#"<c:spPr><a:ln w="25400"><a:noFill/></a:ln></c:spPr><c:marker><c:symbol val="circle"/><c:size val="6"/><c:spPr>{}<a:ln><a:noFill/></a:ln></c:spPr></c:marker>"#,
                    fill(colour)
                ),
                Kind::Pie => {
                    let mut slices = String::new();
                    for (p, colour) in COLOURS.iter().enumerate().take(self.categories.len()) {
                        let _ = write!(
                            slices,
                            r#"<c:dPt><c:idx val="{p}"/><c:bubble3D val="0"/><c:spPr>{}<a:ln w="19050"><a:solidFill><a:srgbClr val="FFFFFF"/></a:solidFill></a:ln></c:spPr></c:dPt>"#,
                            fill(colour)
                        );
                    }
                    slices
                }
            };
            xml.push_str(&looks);
            let values = number_cache(&values_ref, &series.values);
            if self.kind == Kind::Scatter {
                let x: Vec<Option<f64>> = self
                    .categories
                    .iter()
                    .map(|v| match v {
                        Value::Number(n) => Some(*n),
                        _ => None,
                    })
                    .collect();
                if let Some(f) = &categories {
                    let _ = write!(xml, "<c:xVal>{}</c:xVal>", number_cache(f, &x));
                }
                let _ = write!(xml, r#"<c:yVal>{values}</c:yVal><c:smooth val="0"/>"#);
            } else {
                if let Some(f) = &categories {
                    let _ = write!(
                        xml,
                        "<c:cat>{}</c:cat>",
                        categories_cache(f, &self.categories)
                    );
                }
                let _ = write!(xml, "<c:val>{values}</c:val>");
                if self.kind == Kind::Line {
                    xml.push_str(r#"<c:smooth val="0"/>"#);
                }
            }
            xml.push_str("</c:ser>");
        }
        xml
    }

    fn axis(&self, kind: &str, id: u32, cross: u32, position: &str, grid: bool) -> String {
        let text = if position == "b" {
            &self.x_title
        } else {
            &self.y_title
        };
        let text = match (self.kind, kind) {
            // A bar chart has its categories on the left
            (Kind::Bar, "catAx") => &self.x_title,
            (Kind::Bar, _) => &self.y_title,
            _ => text,
        };
        let grid = if grid {
            r#"<c:majorGridlines><c:spPr><a:ln w="9525"><a:solidFill><a:srgbClr val="E5E7EB"/></a:solidFill></a:ln></c:spPr></c:majorGridlines>"#
        } else {
            ""
        };
        let line = if kind == "catAx" {
            r#"<c:spPr><a:ln w="9525"><a:solidFill><a:srgbClr val="D1D5DB"/></a:solidFill></a:ln></c:spPr>"#
        } else {
            r#"<c:spPr><a:ln><a:noFill/></a:ln></c:spPr>"#
        };
        let end = match (kind, self.kind) {
            ("catAx", _) => {
                r#"<c:crosses val="autoZero"/><c:auto val="1"/><c:lblAlgn val="ctr"/><c:lblOffset val="100"/><c:noMultiLvlLbl val="0"/>"#
            }
            (_, Kind::Scatter) => r#"<c:crosses val="autoZero"/><c:crossBetween val="midCat"/>"#,
            _ => r#"<c:crosses val="autoZero"/><c:crossBetween val="between"/>"#,
        };
        format!(
            r#"<c:{kind}><c:axId val="{id}"/><c:scaling><c:orientation val="minMax"/></c:scaling><c:delete val="0"/><c:axPos val="{position}"/>{grid}{}<c:numFmt formatCode="General" sourceLinked="1"/><c:majorTickMark val="none"/><c:minorTickMark val="none"/><c:tickLblPos val="nextTo"/>{line}{TEXT}<c:crossAx val="{cross}"/>{end}</c:{kind}>"#,
            text.as_deref().map(|t| title(t, 1000)).unwrap_or_default()
        )
    }

    /// The chart part.
    pub(crate) fn xml(&self, place: &Place) -> String {
        let series = self.series_xml(place);
        let axes = "<c:axId val=\"1\"/><c:axId val=\"2\"/>";
        let (group, axes) = match self.kind {
            Kind::Column | Kind::Bar => {
                let (grouping, overlap) = if self.stacked {
                    ("stacked", 100)
                } else {
                    ("clustered", -10)
                };
                let direction = if self.kind == Kind::Bar { "bar" } else { "col" };
                let (categories, values) = if self.kind == Kind::Bar {
                    ("l", "b")
                } else {
                    ("b", "l")
                };
                (
                    format!(
                        r#"<c:barChart><c:barDir val="{direction}"/><c:grouping val="{grouping}"/><c:varyColors val="0"/>{series}<c:gapWidth val="60"/><c:overlap val="{overlap}"/>{axes}</c:barChart>"#
                    ),
                    self.axis("catAx", 1, 2, categories, false)
                        + &self.axis("valAx", 2, 1, values, true),
                )
            }
            Kind::Line | Kind::Area => {
                let grouping = if self.stacked { "stacked" } else { "standard" };
                let name = if self.kind == Kind::Line {
                    "lineChart"
                } else {
                    "areaChart"
                };
                let marker = if self.kind == Kind::Line {
                    r#"<c:marker val="1"/>"#
                } else {
                    ""
                };
                (
                    format!(
                        r#"<c:{name}><c:grouping val="{grouping}"/><c:varyColors val="0"/>{series}{marker}{axes}</c:{name}>"#
                    ),
                    self.axis("catAx", 1, 2, "b", false) + &self.axis("valAx", 2, 1, "l", true),
                )
            }
            Kind::Pie => (
                format!(
                    r#"<c:pieChart><c:varyColors val="1"/>{series}<c:firstSliceAng val="0"/></c:pieChart>"#
                ),
                String::new(),
            ),
            Kind::Scatter => (
                format!(
                    r#"<c:scatterChart><c:scatterStyle val="lineMarker"/><c:varyColors val="0"/>{series}{axes}</c:scatterChart>"#
                ),
                self.axis("valAx", 1, 2, "b", false) + &self.axis("valAx", 2, 1, "l", true),
            ),
        };
        let pivot = match place {
            Place::Pivot { source, format, .. } => format!(
                r#"<c:pivotSource><c:name>{}</c:name><c:fmtId val="{format}"/></c:pivotSource>"#,
                escape(source)
            ),
            Place::Table { .. } => String::new(),
        };
        let heading = match &self.title {
            Some(text) => title(text, 1300) + r#"<c:autoTitleDeleted val="0"/>"#,
            None => r#"<c:autoTitleDeleted val="1"/>"#.to_string(),
        };
        let legend = if self.series.len() > 1 || self.kind == Kind::Pie {
            format!(r#"<c:legend><c:legendPos val="b"/><c:overlay val="0"/>{TEXT}</c:legend>"#)
        } else {
            String::new()
        };
        format!(
            r#"<c:chartSpace xmlns:c="{CHART}" xmlns:a="{DRAWING}" xmlns:r="{RELS}"><c:date1904 val="0"/><c:lang val="en-US"/><c:roundedCorners val="0"/>{pivot}<c:chart>{heading}<c:plotArea><c:layout/>{group}{axes}</c:plotArea>{legend}<c:plotVisOnly val="1"/><c:dispBlanksAs val="gap"/></c:chart><c:spPr><a:solidFill><a:srgbClr val="FFFFFF"/></a:solidFill><a:ln><a:noFill/></a:ln></c:spPr>{TEXT}</c:chartSpace>"#
        )
    }
}

/// The drawing of the charts worksheet: one chart below the other.
pub(crate) fn drawing(charts: &[ChartOut]) -> String {
    let mut xml = format!(r#"<xdr:wsDr xmlns:xdr="{SHEET_DRAWING}" xmlns:a="{DRAWING}">"#);
    for (i, chart) in charts.iter().enumerate() {
        let top = i * 22 + 1;
        let _ = write!(
            xml,
            r#"<xdr:twoCellAnchor editAs="oneCell"><xdr:from><xdr:col>1</xdr:col><xdr:colOff>0</xdr:colOff><xdr:row>{top}</xdr:row><xdr:rowOff>0</xdr:rowOff></xdr:from><xdr:to><xdr:col>11</xdr:col><xdr:colOff>0</xdr:colOff><xdr:row>{}</xdr:row><xdr:rowOff>0</xdr:rowOff></xdr:to><xdr:graphicFrame macro=""><xdr:nvGraphicFramePr><xdr:cNvPr id="{}" name="{}"/><xdr:cNvGraphicFramePr/></xdr:nvGraphicFramePr><xdr:xfrm><a:off x="0" y="0"/><a:ext cx="0" cy="0"/></xdr:xfrm><a:graphic><a:graphicData uri="{CHART}"><c:chart xmlns:c="{CHART}" xmlns:r="{RELS}" r:id="rId{}"/></a:graphicData></a:graphic></xdr:graphicFrame><xdr:clientData/></xdr:twoCellAnchor>"#,
            top + 20,
            i + 2,
            escape(&chart.name),
            i + 1
        );
    }
    xml.push_str("</xdr:wsDr>");
    xml
}

const CHART: &str = "http://schemas.openxmlformats.org/drawingml/2006/chart";
const DRAWING: &str = "http://schemas.openxmlformats.org/drawingml/2006/main";
const SHEET_DRAWING: &str = "http://schemas.openxmlformats.org/drawingml/2006/spreadsheetDrawing";
const RELS: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";

// =============================================================================
// Reading
// =============================================================================

/// A chart as the file has it.
#[derive(Debug, Clone, PartialEq)]
pub struct ReadChart {
    /// Its name in the drawing, such as `Chart 3`.
    pub name: String,
    /// Why it cannot be kept, if so.
    pub kind: Result<Kind, String>,
    /// What changes when it is kept, such as `3-D drawn flat`.
    pub notes: Vec<String>,
    pub stacked: bool,
    pub title: Option<String>,
    pub x_title: Option<String>,
    pub y_title: Option<String>,
    /// The pivot table of a pivot chart: worksheet and name.
    pub pivot: Option<(String, String)>,
    pub series: Vec<ReadSeries>,
}

impl Default for ReadChart {
    fn default() -> Self {
        Self {
            name: String::new(),
            kind: Err("it shows no data".to_string()),
            notes: Vec::new(),
            stacked: false,
            title: None,
            x_title: None,
            y_title: None,
            pivot: None,
            series: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ReadSeries {
    /// Its name as text, from the file or from the cache of `name_ref`.
    pub name: Option<String>,
    pub name_ref: Option<String>,
    /// References without `=`, such as `Data!$A$2:$A$9`.
    pub categories: Option<String>,
    pub values: Option<String>,
}

/// A range in one worksheet: its name and its first and last cell, zero-based.
pub type Range = (Option<String>, (usize, usize), (usize, usize));

/// `'My sheet'!$A$2:$A$9`, `Data!B3` or `A1:A4`.
pub fn range(text: &str) -> Option<Range> {
    let text = text.trim().trim_start_matches('=');
    let (sheet, cells) = match text.rfind('!') {
        Some(at) => {
            let sheet = &text[..at];
            let sheet = match sheet.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
                Some(quoted) => quoted.replace("''", "'"),
                None => sheet.to_string(),
            };
            (Some(sheet), &text[at + 1..])
        }
        None => (None, text),
    };
    let (first, last) = cells.split_once(':').unwrap_or((cells, cells));
    let cell = |c: &str| parse_cell(&c.replace('$', ""));
    Some((sheet, cell(first)?, cell(last)?))
}

/// `[Book1.xlsx]Sheet 2!PivotTable1` as worksheet and pivot table.
fn pivot_source(text: &str) -> Option<(String, String)> {
    let text = match text.strip_prefix('[') {
        Some(rest) => &rest[rest.find(']')? + 1..],
        None => text,
    };
    let (sheet, pivot) = text.rsplit_once('!')?;
    let sheet = match sheet.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
        Some(quoted) => quoted.replace("''", "'"),
        None => sheet.to_string(),
    };
    Some((sheet, pivot.to_string()))
}

/// The charts of a drawing, in its order, and whether it holds anything else:
/// pictures, shapes or other frames.
pub(crate) fn read_drawing(zip: &mut Zip, path: &str) -> Result<(Vec<ReadChart>, bool), String> {
    let mut found: Vec<(String, String)> = Vec::new();
    let (mut frames, mut others) = (0, false);
    let mut name = String::new();
    let mut xml = open(zip, path)?;
    let mut buffer = Vec::new();
    loop {
        match next(&mut xml, &mut buffer)? {
            Event::Start(tag) => match name_of(&tag) {
                b"cNvPr" => name = attribute(&tag, "name")?.unwrap_or_default(),
                b"graphicFrame" => frames += 1,
                b"pic" | b"sp" | b"cxnSp" => others = true,
                b"chart" => {
                    if let Some(id) = attribute(&tag, "r:id")? {
                        found.push((name.clone(), id));
                    }
                }
                _ => {}
            },
            Event::Eof => break,
            _ => {}
        }
    }
    drop(xml);
    let related = relationships(zip, path)?;
    let mut charts = Vec::new();
    let others = others || frames > found.len();
    for (name, id) in found {
        if let Some(part) = related.iter().find(|r| r.id == id && r.kind == "chart") {
            charts.push(read_chart(zip, &part.target, name)?);
        }
    }
    Ok((charts, others))
}

#[derive(Default)]
struct Axis {
    kind: Vec<u8>,
    position: String,
    title: Option<String>,
}

/// The text of a title, from its words or from the cache of its cell.
fn title_text(xml: &mut crate::read::Xml) -> Result<Option<String>, String> {
    let text = text_of(xml, b"f")?;
    let text = text.trim();
    Ok((!text.is_empty()).then(|| text.to_string()))
}

fn read_chart(zip: &mut Zip, path: &str, name: String) -> Result<ReadChart, String> {
    let mut chart = ReadChart {
        name,
        ..ReadChart::default()
    };
    let mut groups: Vec<Vec<u8>> = Vec::new();
    let (mut direction, mut grouping) = (String::new(), String::new());
    let mut axes: Vec<Axis> = Vec::new();
    let mut stack: Vec<Vec<u8>> = Vec::new();
    let mut xml = open(zip, path)?;
    let mut buffer = Vec::new();
    loop {
        let tag = match next(&mut xml, &mut buffer)? {
            Event::Start(tag) => tag.into_owned(),
            Event::End(_) => {
                stack.pop();
                continue;
            }
            Event::Eof => break,
            _ => continue,
        };
        let name = name_of(&tag).to_vec();
        let parent = stack.last().map(Vec::as_slice).unwrap_or_default();
        let is_axis = matches!(parent, b"catAx" | b"valAx" | b"dateAx" | b"serAx");
        // Inside a series: tx, cat, val, xVal or yVal, unless in a label
        let part = || {
            stack
                .iter()
                .rev()
                .take_while(|e| !matches!(e.as_slice(), b"dLbls" | b"dLbl" | b"trendline"))
                .find(|e| matches!(e.as_slice(), b"tx" | b"cat" | b"val" | b"xVal" | b"yVal"))
                .filter(|_| stack.iter().any(|e| e == b"ser"))
                .cloned()
        };
        match (parent, name.as_slice()) {
            (b"pivotSource", b"name") => {
                chart.pivot = pivot_source(text_of(&mut xml, b"")?.trim());
                continue;
            }
            (b"chart", b"title") => {
                chart.title = title_text(&mut xml)?;
                continue;
            }
            (_, b"title") if is_axis => {
                if let Some(axis) = axes.last_mut() {
                    axis.title = title_text(&mut xml)?;
                }
                continue;
            }
            (b"plotArea", group) if group.ends_with(b"Chart") => groups.push(group.to_vec()),
            (b"plotArea", b"catAx" | b"valAx" | b"dateAx" | b"serAx") => axes.push(Axis {
                kind: name.clone(),
                ..Axis::default()
            }),
            (_, b"axPos") if is_axis => {
                if let Some(axis) = axes.last_mut() {
                    axis.position = attribute(&tag, "val")?.unwrap_or_default();
                }
            }
            (group, b"barDir") if group.ends_with(b"Chart") => {
                direction = attribute(&tag, "val")?.unwrap_or_default();
            }
            (group, b"grouping") if group.ends_with(b"Chart") => {
                grouping = attribute(&tag, "val")?.unwrap_or_default();
            }
            (group, b"ser") if group.ends_with(b"Chart") => {
                chart.series.push(ReadSeries::default());
            }
            (_, b"f" | b"v") => {
                if let (Some(part), Some(series)) = (part(), chart.series.last_mut()) {
                    let text = text_of(&mut xml, b"")?;
                    match (part.as_slice(), name.as_slice()) {
                        (b"tx", b"f") => series.name_ref = Some(text),
                        (b"tx", b"v") => series.name = Some(text),
                        (b"cat" | b"xVal", b"f") => series.categories = Some(text),
                        (b"val" | b"yVal", b"f") => series.values = Some(text),
                        _ => {}
                    }
                    continue;
                }
            }
            _ => {}
        }
        stack.push(name);
    }

    chart.kind = match groups.as_slice() {
        [] => Err("it shows no data".to_string()),
        [_, _, ..] => Err("it combines kinds of chart, or has a second axis".to_string()),
        [group] => kind_of(group, &direction, &mut chart.notes),
    };
    if matches!(grouping.as_str(), "stacked" | "percentStacked") {
        if chart.kind == Ok(Kind::Line) {
            chart
                .notes
                .push("stacked lines are drawn apart".to_string());
        } else {
            chart.stacked = true;
        }
        if grouping == "percentStacked" {
            chart.notes.push("100% stacked is stacked".to_string());
        }
    }
    let title = |kinds: &[&[u8]], positions: &[&str]| {
        axes.iter()
            .find(|a| {
                kinds.contains(&a.kind.as_slice())
                    && (positions.is_empty() || positions.contains(&a.position.as_str()))
            })
            .and_then(|a| a.title.clone())
    };
    if chart.kind == Ok(Kind::Scatter) {
        chart.x_title = title(&[b"valAx"], &["b", "t"]);
        chart.y_title = title(&[b"valAx"], &["l", "r"]);
    } else {
        chart.x_title = title(&[b"catAx", b"dateAx"], &[]);
        chart.y_title = title(&[b"valAx"], &[]);
    }
    Ok(chart)
}

fn kind_of(group: &[u8], direction: &str, notes: &mut Vec<String>) -> Result<Kind, String> {
    let flat = |kind: Kind, notes: &mut Vec<String>| {
        notes.push("3-D is drawn flat".to_string());
        Ok(kind)
    };
    let bar = if direction == "bar" {
        Kind::Bar
    } else {
        Kind::Column
    };
    match group {
        b"barChart" => Ok(bar),
        b"bar3DChart" => flat(bar, notes),
        b"lineChart" => Ok(Kind::Line),
        b"line3DChart" => flat(Kind::Line, notes),
        b"areaChart" => Ok(Kind::Area),
        b"area3DChart" => flat(Kind::Area, notes),
        b"pieChart" => Ok(Kind::Pie),
        b"pie3DChart" => flat(Kind::Pie, notes),
        b"doughnutChart" | b"ofPieChart" => {
            notes.push("a doughnut or pie of pie is a pie".to_string());
            Ok(Kind::Pie)
        }
        b"scatterChart" => Ok(Kind::Scatter),
        other => Err(format!(
            "a {} chart is not supported",
            String::from_utf8_lossy(other)
                .trim_end_matches("Chart")
                .trim_end_matches("3D")
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges() {
        assert_eq!(
            range("'My ''data'''!$A$2:$A$9"),
            Some((Some("My 'data'".to_string()), (1, 0), (8, 0)))
        );
        assert_eq!(
            range("Data!B3"),
            Some((Some("Data".to_string()), (2, 1), (2, 1)))
        );
        assert_eq!(range("A1:B4"), Some((None, (0, 0), (3, 1))));
        assert_eq!(range("Data!$A:$A"), None);
    }

    #[test]
    fn pivot_sources() {
        assert_eq!(
            pivot_source("[Cost de Servei.xlsx]Resum !TablaDinámica2"),
            Some(("Resum ".to_string(), "TablaDinámica2".to_string()))
        );
        assert_eq!(
            pivot_source("'It''s'!Sales"),
            Some(("It's".to_string(), "Sales".to_string()))
        );
    }

    #[test]
    fn kinds() {
        let mut notes = Vec::new();
        assert_eq!(kind_of(b"barChart", "bar", &mut notes), Ok(Kind::Bar));
        assert_eq!(kind_of(b"bar3DChart", "col", &mut notes), Ok(Kind::Column));
        assert_eq!(notes, ["3-D is drawn flat"]);
        assert_eq!(
            kind_of(b"radarChart", "", &mut notes),
            Err("a radar chart is not supported".to_string())
        );
        assert_eq!(Kind::of_word("scatter"), Some(Kind::Scatter));
        assert_eq!(Kind::of_word("donut"), None);
    }
}
