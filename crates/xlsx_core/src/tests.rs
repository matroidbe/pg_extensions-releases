use std::io::{Cursor, Write};

use zip::write::SimpleFileOptions;

use crate::*;

fn column(name: &str, formula: Option<&str>) -> Column {
    Column {
        name: name.to_string(),
        format: Format::General,
        hidden: false,
        shaded: false,
        formula: formula.map(str::to_string),
    }
}

fn file(columns: Vec<Column>, rows: Vec<Vec<OutCell>>) -> TableFile {
    TableFile {
        name: "deals".to_string(),
        columns,
        rows,
        names: Vec::new(),
        pivots: Vec::new(),
        charts: Vec::new(),
        property: ("pgsheet".to_string(), "a:b <&>".to_string()),
    }
}

fn plain(value: Value) -> OutCell {
    OutCell {
        value,
        formula: None,
    }
}

#[test]
fn named_values() {
    let value = |name: &str, value, format| NamedValue {
        name: name.to_string(),
        value,
        format,
    };
    let mut out = file(vec![column("a", Some("rate*2"))], vec![]);
    out.name = "Values".to_string();
    out.names = vec![
        value("rate", Value::Number(0.21), Format::General),
        value("from", Value::Number(46000.0), Format::Date),
        value(
            "currency",
            Value::Text("€ <x>".to_string()),
            Format::General,
        ),
    ];
    let book = read(&write(&out).unwrap()).unwrap();
    assert_eq!(book.sheets[1].name, "Named values");
    let names: Vec<_> = book
        .names
        .iter()
        .map(|n| (&n.name[..], &n.text[..]))
        .collect();
    assert_eq!(
        names,
        [
            ("currency", "'Named values'!$B$4"),
            ("from", "'Named values'!$B$3"),
            ("rate", "'Named values'!$B$2"),
        ]
    );
    let cells: Vec<_> = book.sheets[1]
        .cells
        .iter()
        .filter(|c| c.column == 1)
        .collect();
    assert_eq!(cells[1].value, Value::Number(0.21));
    assert!(cells[2].is_date);
    assert_eq!(cells[3].value, Value::Text("€ <x>".to_string()));
    // Nothing extra without names
    let book = read(&write(&file(vec![column("a", None)], vec![])).unwrap()).unwrap();
    assert_eq!((book.sheets.len(), book.names.len()), (1, 0));
}

#[test]
fn written_files_read_back() {
    let text = "line 1\nline 2\t<&>\"' _x0041_ \u{1} é😀 ";
    let values = [
        Value::Number(0.1 + 0.2),
        Value::Number(-1.5e300),
        Value::Number(5e-324),
        Value::Number(9007199254740991.0),
        Value::Text(text.to_string()),
        Value::Text("  ".to_string()),
        Value::Bool(true),
        Value::Bool(false),
    ];
    let mut date = column("due", None);
    date.format = Format::Date;
    let mut rows: Vec<Vec<OutCell>> = values
        .iter()
        .map(|v| {
            vec![
                plain(v.clone()),
                plain(Value::Number(46000.0)),
                OutCell {
                    value: v.clone(),
                    formula: Some("IF(1<2,\"a\"\"b\",\"\")".to_string()),
                },
            ]
        })
        .collect();
    rows.push(vec![
        plain(Value::Empty),
        plain(Value::Empty),
        OutCell {
            value: Value::Error("#DIV/0!".to_string()),
            formula: Some("1/0".to_string()),
        },
    ]);
    let bytes = write(&file(
        vec![column(text, None), date, column("calc", Some("1/0"))],
        rows,
    ))
    .unwrap();

    let book = read(&bytes).unwrap();
    assert_eq!(book.properties["pgsheet"], "a:b <&>");
    let sheet = &book.sheets[0];
    assert_eq!(sheet.name, "deals");
    assert!(!sheet.has_drawing);
    assert_eq!(
        sheet.tables,
        [Table {
            name: "deals".to_string(),
            first: (0, 0),
            last: (9, 2),
            formulas: vec![None, None, Some("1/0".to_string())],
        }]
    );
    let at = |row, column| {
        sheet
            .cells
            .iter()
            .find(|c| (c.row, c.column) == (row, column))
    };
    assert_eq!(at(0, 0).unwrap().value, Value::Text(text.to_string()));
    for (i, value) in values.iter().enumerate() {
        assert_eq!(&at(i + 1, 0).unwrap().value, value);
        assert!(at(i + 1, 1).unwrap().is_date);
        let calculated = at(i + 1, 2).unwrap();
        assert_eq!(&calculated.value, value);
        assert!(!calculated.is_date);
        let formula = calculated.formula.as_ref().unwrap();
        assert_eq!(formula.text, "IF(1<2,\"a\"\"b\",\"\")");
        assert_eq!(formula.written_for, (i + 1, 2));
    }
    assert_eq!(at(9, 0), None);
    assert_eq!(at(9, 2).unwrap().value, Value::Error("#DIV/0!".into()));
}

#[test]
fn an_empty_table_still_has_a_row() {
    let bytes = write(&file(vec![column("id", None)], vec![])).unwrap();
    let book = read(&bytes).unwrap();
    assert_eq!(book.sheets[0].tables[0].last, (1, 0));
    assert_eq!(book.sheets[0].cells.len(), 1);
}

#[test]
fn what_excel_cannot_hold_is_refused() {
    let error = write(&file(
        vec![column("Name", None), column("name", None)],
        vec![],
    ));
    assert!(error.unwrap_err().contains("upper and lower case"));

    let long = plain(Value::Text("é".repeat(MAX_TEXT + 1)));
    let error = write(&file(vec![column("note", None)], vec![vec![long]]));
    assert_eq!(
        error.unwrap_err(),
        "Column 'note', row 2: the text is longer than 32767 characters"
    );

    let error = write(&file(
        vec![column("x", None)],
        vec![vec![plain(Value::Number(f64::NAN))]],
    ));
    assert!(error.unwrap_err().contains("not finite"));
}

#[test]
fn table_names() {
    for (name, table) in [
        ("pipeline", "pipeline"),
        ("my sheet-1", "my_sheet_1"),
        ("q1", "t_q1"),
        ("2026", "t_2026"),
        ("R", "t_R"),
        ("r1c1", "t_r1c1"),
        ("région", "région"),
        ("revenue2", "revenue2"),
    ] {
        assert_eq!(TableFile::table_name(name), table);
    }
}

/// A file from named parts, as other programs write them.
fn package(parts: &[(&str, &str)]) -> Vec<u8> {
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for (path, content) in parts {
        zip.start_file(*path, SimpleFileOptions::default()).unwrap();
        zip.write_all(content.as_bytes()).unwrap();
    }
    zip.finish().unwrap().into_inner()
}

const ROOT: &str = r#"<Relationships><Relationship Id="x" Type="http://purl.oclc.org/ooxml/officeDocument/relationships/officeDocument" Target="/xl/workbook.xml"/></Relationships>"#;
const BOOK: &str = r#"<x:workbook xmlns:x="m" xmlns:rel="r"><x:sheets><x:sheet name="A &amp; B" sheetId="1" rel:id="s1"/></x:sheets></x:workbook>"#;
const BOOK_RELS: &str = r#"<Relationships><Relationship Id="s1" Type="a/worksheet" Target="/xl/worksheets/one.xml"/><Relationship Id="s2" Type="a/sharedStrings" Target="strings.xml"/><Relationship Id="s3" Type="a/styles" Target="./styles.xml"/></Relationships>"#;

fn foreign(sheet: &str, strings: &str) -> Result<Workbook, String> {
    read(&package(&[
        ("_rels/.rels", ROOT),
        ("xl/workbook.xml", BOOK),
        ("xl/_rels/workbook.xml.rels", BOOK_RELS),
        ("xl/strings.xml", strings),
        (
            "xl/styles.xml",
            r#"<s><numFmts><numFmt numFmtId="164" formatCode="yyyy\-mm"/><numFmt numFmtId="165" formatCode="0.0 &quot;days&quot;[Red]"/></numFmts><cellStyleXfs><xf numFmtId="14"/></cellStyleXfs><cellXfs><xf numFmtId="0"/><xf numFmtId="164"/><xf numFmtId="165"/></cellXfs></s>"#,
        ),
        ("xl/worksheets/one.xml", sheet),
    ]))
}

/// Prefixes, absolute targets, shared and rich strings, shared formulas and
/// cells without a position.
#[test]
fn reads_other_writers_dialects() {
    let book = foreign(
        r#"<x:worksheet xmlns:x="m"><x:sheetData>
             <x:row><x:c t="s"><x:v>1</x:v></x:c><x:c s="1"><x:v>46000</x:v></x:c><x:c s="2"><x:v>1</x:v></x:c></x:row>
             <x:row r="5"><x:c r="B5"><x:f t="shared" si="0" ref="B5:B6">A5*2</x:f><x:v>4</x:v></x:c></x:row>
             <x:row><x:c r="B6"><x:f t="shared" si="0"/><x:v>6</x:v></x:c><x:c t="str"><x:f>"x"</x:f><x:v>x</x:v></x:c></x:row>
           </x:sheetData></x:worksheet>"#,
        "<sst><si><t>no</t></si><si><r><t>ri</t></r><r><rPr><b/></rPr><t xml:space=\"preserve\">ch &#233;&lt;</t></r><rPh><t>hint</t></rPh></si></sst>",
    )
    .unwrap();
    let sheet = &book.sheets[0];
    assert_eq!(sheet.name, "A & B");
    let summary: Vec<_> = sheet
        .cells
        .iter()
        .map(|c| {
            (
                c.row,
                c.column,
                c.is_date,
                c.formula.as_ref().map(|f| (f.text.as_str(), f.written_for)),
            )
        })
        .collect();
    assert_eq!(
        summary,
        [
            (0, 0, false, None),
            (0, 1, true, None),
            (0, 2, false, None),
            (4, 1, false, Some(("A5*2", (4, 1)))),
            (5, 1, false, Some(("A5*2", (4, 1)))),
            (5, 2, false, Some(("\"x\"", (5, 2)))),
        ]
    );
    assert_eq!(sheet.cells[0].value, Value::Text("rich é<".to_string()));
}

#[test]
fn hostile_files_are_errors() {
    assert!(read(b"not a zip")
        .unwrap_err()
        .contains("Not an .xlsx file"));
    assert!(read(&package(&[("a.txt", "x")]))
        .unwrap_err()
        .contains("no workbook"));
    for (sheet, reason) in [
        ("<!DOCTYPE x [<!ENTITY a \"b\">]><worksheet/>", "DTD"),
        (
            "<worksheet><sheetData><row><c t=\"str\"><v>&a;</v></c></row></sheetData></worksheet>",
            "entity",
        ),
        ("<worksheet><c r=\"A0\"/></worksheet>", "bad cell name"),
        ("<worksheet><row r=\"0\"/></worksheet>", "bad row"),
        (
            "<worksheet><c r=\"A1\"><v>nan</v></c></worksheet>",
            "not a number",
        ),
        (
            "<worksheet><c t=\"s\"><v>9</v></c></worksheet>",
            "missing text",
        ),
        ("<worksheet><c r=\"A1\"><v>1", "Damaged XML"),
        ("<worksheet></sheet>", "Damaged XML"),
    ] {
        let error = foreign(sheet, "<sst/>").expect_err(sheet);
        assert!(error.contains(reason), "{sheet}: {error}");
    }
}

/// Not only the first bytes of a damaged file are checked.
#[test]
fn damaged_files_do_not_panic() {
    let rows = vec![vec![plain(Value::Text("abc".into()))]; 20];
    let bytes = write(&file(vec![column("a", None)], rows)).unwrap();
    for i in (0..bytes.len()).step_by(7) {
        let mut damaged = bytes.clone();
        damaged[i] ^= 0x55;
        let _ = read(&damaged);
        let _ = read(&bytes[..i]);
    }
}

/// Excel offers to "recover" a file that uses ZIP64, whatever is in it. Each
/// part's header starts with the zip version it needs: 4.5 is ZIP64.
#[test]
fn excel_does_not_get_zip64() {
    let bytes = write(&file(vec![column("id", None)], vec![])).unwrap();
    for signature in [&b"PK\x03\x04"[..], b"PK\x01\x02"] {
        let version = if signature[2] == 3 { 4 } else { 6 };
        let versions: Vec<u8> = (0..bytes.len())
            .filter(|&i| bytes[i..].starts_with(signature))
            .map(|i| bytes[i + version])
            .collect();
        assert_eq!(versions, [20; 9]);
    }
}

/// Excel ends lines in its XML with \r\n, which XML says to read as \n. A
/// real \r is written as _x000D_.
#[test]
fn line_breaks_as_excel_writes_them() {
    let book = foreign(
        "<worksheet><row><c t=\"s\"><v>0</v></c><c t=\"str\"><f>\"a\r\nb\"</f><v>a\r\nb</v></c></row></worksheet>",
        "<sst><si><t>one\r\ntwo_x000D_\r\nthree\rfour&#13;</t></si></sst>",
    )
    .unwrap();
    let cells = &book.sheets[0].cells;
    assert_eq!(
        cells[0].value,
        Value::Text("one\ntwo\r\nthree\nfour\r".into())
    );
    assert_eq!(cells[1].value, Value::Text("a\nb".into()));
    assert_eq!(cells[1].formula.as_ref().unwrap().text, "\"a\nb\"");
}

/// Old Excel for Mac counts days from 1904.
#[test]
fn dates_since_1904() {
    let book = BOOK.replace("<x:sheets>", "<x:workbookPr date1904=\"1\"/><x:sheets>");
    let sheet = r#"<worksheet><row><c s="0"><v>10</v></c><c s="1"><v>10</v></c></row></worksheet>"#;
    let bytes = package(&[
        ("_rels/.rels", ROOT),
        ("xl/workbook.xml", &book),
        ("xl/_rels/workbook.xml.rels", BOOK_RELS),
        ("xl/strings.xml", "<sst/>"),
        (
            "xl/styles.xml",
            r#"<s><cellXfs><xf numFmtId="0"/><xf numFmtId="14"/></cellXfs></s>"#,
        ),
        ("xl/worksheets/one.xml", sheet),
    ]);
    let cells = read(&bytes).unwrap().sheets.remove(0).cells;
    assert_eq!(cells[0].value, Value::Number(10.0));
    assert_eq!(cells[1].value, Value::Number(1472.0));
}

/// Programs that cannot calculate store 0 and ask for a calculation.
#[test]
fn says_whether_results_can_be_trusted() {
    let saved = foreign("<worksheet/>", "<sst/>").unwrap();
    assert!(!saved.needs_calculation);
    let ours = read(&write(&file(vec![column("a", None)], vec![])).unwrap()).unwrap();
    assert!(ours.needs_calculation);
}

#[test]
fn pivots_read_back() {
    use crate::pivot::*;
    let field = |name: &str, items: Vec<(Value, bool)>| FieldOut {
        name: name.to_string(),
        items,
        is_date: false,
    };
    let text = |t: &str, hidden| (Value::Text(t.to_string()), hidden);
    let mut out = file(
        vec![
            column("stage", None),
            column("owner", None),
            column("net", None),
        ],
        vec![vec![
            plain(Value::Text("Won".into())),
            plain(Value::Text("Ann".into())),
            plain(Value::Number(5.0)),
        ]],
    );
    out.pivots = vec![PivotOut {
        name: "By stage".to_string(),
        fields: vec![
            field(
                "stage",
                vec![
                    text("Lost", true),
                    text("Won", false),
                    (Value::Empty, false),
                ],
            ),
            field("owner", vec![text("Ann", false)]),
            field("net", vec![]),
        ],
        rows: vec![0],
        columns: vec![],
        filters: vec![1],
        values: vec![
            ValueOut {
                field: 2,
                function: "sum",
                name: "Sum of net".into(),
                format: 4,
            },
            ValueOut {
                field: 2,
                function: "count",
                name: "Count of net".into(),
                format: 3,
            },
        ],
        largest: true,
        cells: vec![
            vec![
                Value::Text("Row Labels".into()),
                Value::Text("Sum of net".into()),
                Value::Text("Count of net".into()),
            ],
            vec![
                Value::Text("Won".into()),
                Value::Number(5.0),
                Value::Number(1.0),
            ],
            vec![
                Value::Text("Grand Total".into()),
                Value::Number(5.0),
                Value::Number(1.0),
            ],
        ],
        header_lines: 0,
        data_lines_start: 1,
    }];
    out.name = "deals".to_string();
    let book = read(&write(&out).unwrap()).unwrap();
    assert_eq!(book.sheets[1].name, "By stage");
    let pivot = &book.sheets[1].pivots[0];
    assert_eq!(pivot.name, "By stage");
    assert_eq!(
        (pivot.first, pivot.last, pivot.filter_lines),
        ((2, 0), (4, 2), 1)
    );
    assert_eq!(pivot.source.name.as_deref(), Some("deals"));
    assert_eq!(
        pivot.fields[0].items,
        [
            Value::Text("Lost".into()),
            Value::Text("Won".into()),
            Value::Empty
        ]
    );
    assert_eq!(pivot.axes[0].items, [(0, true), (1, false), (2, false)]);
    assert!(pivot.axes[0].descending && pivot.axes[0].by_value);
    assert_eq!(
        (pivot.rows.clone(), pivot.columns.clone()),
        (vec![0], vec![-2])
    );
    assert_eq!(pivot.filters, [(1, None)]);
    let functions: Vec<&str> = pivot.values.iter().map(|v| v.function.as_str()).collect();
    assert_eq!(functions, ["sum", "count"]);
    let at = |row, column| {
        book.sheets[1]
            .cells
            .iter()
            .find(|c| (c.row, c.column) == (row, column))
            .map(|c| c.value.clone())
    };
    assert_eq!(at(0, 1), Some(Value::Text("(All)".into())));
    assert_eq!(at(3, 1), Some(Value::Number(5.0)));
}

#[test]
fn charts_read_back() {
    use crate::chart::*;
    use crate::pivot::*;
    let mut out = file(
        vec![column("stage", None), column("net", None)],
        vec![
            vec![plain(Value::Text("Won".into())), plain(Value::Number(5.0))],
            vec![plain(Value::Text("Lost".into())), plain(Value::Empty)],
        ],
    );
    out.name = "my deals".to_string();
    out.pivots = vec![PivotOut {
        name: "By stage".to_string(),
        fields: vec![
            FieldOut {
                name: "stage".into(),
                items: vec![
                    (Value::Text("Lost".into()), false),
                    (Value::Text("Won".into()), false),
                ],
                is_date: false,
            },
            FieldOut {
                name: "net".into(),
                ..FieldOut::default()
            },
        ],
        rows: vec![0],
        values: vec![ValueOut {
            field: 1,
            function: "sum",
            name: "Sum of net".into(),
            format: 0,
        }],
        cells: vec![
            vec![
                Value::Text("Row Labels".into()),
                Value::Text("Sum of net".into()),
            ],
            vec![Value::Text("Lost".into()), Value::Empty],
            vec![Value::Text("Won".into()), Value::Number(5.0)],
        ],
        data_lines_start: 1,
        ..PivotOut::default()
    }];
    out.charts = vec![
        ChartOut {
            name: "Net per deal".into(),
            kind: Kind::Bar,
            stacked: true,
            title: Some("Net <per> deal".into()),
            x_title: Some("Deal".into()),
            y_title: Some("EUR".into()),
            source: SourceOut::Table {
                categories: Some(0),
                series: vec![1],
            },
            categories: vec![Value::Text("Won".into()), Value::Text("Lost".into())],
            series: vec![SeriesOut {
                name: "net".into(),
                values: vec![Some(5.0), None],
            }],
        },
        ChartOut {
            name: "Share".into(),
            kind: Kind::Pie,
            stacked: false,
            title: None,
            x_title: None,
            y_title: None,
            source: SourceOut::Pivot(0),
            categories: vec![Value::Text("Lost".into()), Value::Text("Won".into())],
            series: vec![SeriesOut {
                name: "Sum of net".into(),
                values: vec![None, Some(5.0)],
            }],
        },
    ];
    let bytes = write(&out).unwrap();
    let book = read(&bytes).unwrap();
    let names: Vec<&str> = book.sheets.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["my deals", "By stage", "Charts"]);
    let charts = &book.sheets[2].charts;
    assert_eq!(charts.len(), 2);
    assert!(!book.sheets[2].has_drawing, "charts are not other drawings");
    let bar = &charts[0];
    assert_eq!(bar.name, "Net per deal");
    assert_eq!(bar.kind, Ok(Kind::Bar));
    assert!(bar.stacked && bar.notes.is_empty() && bar.pivot.is_none());
    assert_eq!(bar.title.as_deref(), Some("Net <per> deal"));
    assert_eq!(
        (bar.x_title.as_deref(), bar.y_title.as_deref()),
        (Some("Deal"), Some("EUR"))
    );
    assert_eq!(
        bar.series,
        [ReadSeries {
            name: Some("net".into()),
            name_ref: Some("'my deals'!$B$1".into()),
            categories: Some("'my deals'!$A$2:$A$3".into()),
            values: Some("'my deals'!$B$2:$B$3".into()),
        }]
    );
    let pie = &charts[1];
    assert_eq!((pie.kind.clone(), pie.title.clone()), (Ok(Kind::Pie), None));
    assert_eq!(pie.pivot, Some(("By stage".into(), "By stage".into())));
    assert_eq!(
        pie.series[0].categories.as_deref(),
        Some("'By stage'!$A$4:$A$5")
    );
    // The pivot knows that a chart shows it
    let mut zip = zip::ZipArchive::new(Cursor::new(&bytes)).unwrap();
    let mut pivot_part = String::new();
    std::io::Read::read_to_string(
        &mut zip.by_name("xl/pivotTables/pivotTable1.xml").unwrap(),
        &mut pivot_part,
    )
    .unwrap();
    assert!(pivot_part.contains(r#"chartFormat="1""#));
    // A chart over a column that is not there
    out.charts[0].source = SourceOut::Table {
        categories: None,
        series: vec![7],
    };
    assert!(write(&out).unwrap_err().contains("not in the file"));
}

/// Charts that other programs made, from CHART_SAMPLES (a folder), if given.
#[test]
fn charts_of_others() {
    let Ok(folder) = std::env::var("CHART_SAMPLES") else {
        return;
    };
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        let book = read(&std::fs::read(&path).unwrap()).unwrap();
        for sheet in &book.sheets {
            for chart in &sheet.charts {
                println!("{:?} {}: {chart:?}", path.file_name().unwrap(), sheet.name);
            }
        }
    }
}

/// Files that Excel saved, from PIVOT_SAMPLES (a folder), if given.
#[test]
fn pivots_of_excel() {
    let Ok(folder) = std::env::var("PIVOT_SAMPLES") else {
        return;
    };
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        let book = read(&std::fs::read(&path).unwrap()).unwrap();
        for sheet in &book.sheets {
            for p in &sheet.pivots {
                let fields: Vec<String> = p
                    .fields
                    .iter()
                    .map(|f| {
                        let group = f
                            .group
                            .as_ref()
                            .map(|g| format!(" by {} of {}", g.by, g.base))
                            .unwrap_or_default();
                        format!("{}({}){group}", f.name, f.items.len())
                    })
                    .collect();
                println!("{:?} {}: {:?} rows {:?} cols {:?} filters {:?} values {:?} other {}\n   fields {:?}",
                    path.file_name().unwrap(), p.name, p.source, p.rows, p.columns, p.filters,
                    p.values.iter().map(|v| (&v.name, &v.function, &v.show_as)).collect::<Vec<_>>(), p.has_other_filters, fields);
            }
        }
    }
}
