//! Charts in Excel files, both ways. See design/pg_sheet/charts.md.

use serde_json::Value as Json;
use xlsx_core::chart::{ChartOut, ReadChart, SeriesOut, SourceOut};
use xlsx_core::{OutCell, Value};

use crate::charts::{self, ChartKind, Definition, MAX_SERIES};

// =============================================================================
// Export
// =============================================================================

/// A chart of the exported sheet. `None` if what it shows is not in the file.
///
/// `columns` are those of the file, `rows` its cells, and `pivots` the names
/// of the pivots in the file, in order.
pub fn to_file(
    name: &str,
    definition: &Definition,
    columns: &[String],
    rows: &[Vec<OutCell>],
    pivots: &[String],
) -> Result<Option<ChartOut>, String> {
    let mut chart = ChartOut {
        name: name.to_string(),
        kind: definition.kind.to_file(),
        stacked: definition.stacked,
        title: definition.title.clone(),
        x_title: definition.x_title.clone(),
        y_title: definition.y_title.clone(),
        source: SourceOut::Pivot(0),
        categories: Vec::new(),
        series: Vec::new(),
    };
    if let Some(pivot) = &definition.pivot {
        let Some(index) = pivots.iter().position(|p| p == pivot) else {
            return Ok(None);
        };
        chart.source = SourceOut::Pivot(index);
        let read = charts::read(name)?;
        for labels in read["categories"].as_array().into_iter().flatten() {
            let labels: Vec<String> = labels
                .as_array()
                .into_iter()
                .flatten()
                .map(|l| l.as_str().map_or_else(|| l.to_string(), str::to_string))
                .collect();
            chart.categories.push(Value::Text(labels.join(" - ")));
        }
        for series in read["series"].as_array().into_iter().flatten() {
            chart.series.push(SeriesOut {
                name: series["name"].as_str().unwrap_or_default().to_string(),
                values: numbers(&series["values"]),
            });
        }
        return Ok(Some(chart));
    }

    let position = |column: &String| -> Result<usize, String> {
        columns
            .iter()
            .position(|c| c == column)
            .ok_or_else(|| format!("column '{column}' is not in the file"))
    };
    let categories = definition.categories.as_ref().map(position).transpose()?;
    let mut series = Vec::new();
    for column in &definition.series {
        let at = position(column)?;
        series.push(at);
        chart.series.push(SeriesOut {
            name: column.clone(),
            values: rows
                .iter()
                .map(|row| match row[at].value {
                    Value::Number(n) => Some(n),
                    _ => None,
                })
                .collect(),
        });
    }
    chart.categories = match categories {
        Some(at) => rows.iter().map(|row| row[at].value.clone()).collect(),
        None => vec![Value::Empty; rows.len()],
    };
    chart.source = SourceOut::Table { categories, series };
    Ok(Some(chart))
}

fn numbers(values: &Json) -> Vec<Option<f64>> {
    let list = values.as_array().cloned().unwrap_or_default();
    list.iter().map(Json::as_f64).collect()
}

// =============================================================================
// Import
// =============================================================================

/// A chart from a file, for a sheet.
#[derive(Debug, PartialEq)]
pub struct Found {
    pub sheet: String,
    pub definition: Definition,
    pub notes: Vec<String>,
}

/// What a chart in a file shows, in our terms. An error says why it is left
/// out.
///
/// `column_at` gives the sheet and column of a reference such as
/// `Data!$B$2:$B$9`, or why there is none. `pivot_of` gives the pivot and its
/// sheet for a pivot table on a worksheet.
pub fn from_file(
    chart: &ReadChart,
    column_at: &dyn Fn(&str) -> Result<(String, String), String>,
    pivot_of: &dyn Fn(&str, &str) -> Option<(String, String)>,
) -> Result<Found, String> {
    let kind = ChartKind::of_file(chart.kind.clone()?);
    let mut notes = chart.notes.clone();
    let mut definition = Definition {
        kind,
        pivot: None,
        categories: None,
        series: Vec::new(),
        stacked: chart.stacked,
        title: chart.title.clone(),
        x_title: chart.x_title.clone(),
        y_title: chart.y_title.clone(),
    };
    if let Some((worksheet, table)) = &chart.pivot {
        let (pivot, sheet) = pivot_of(worksheet, table)
            .ok_or("its pivot table did not become a pivot here".to_string())?;
        definition.pivot = Some(pivot);
        return Ok(Found {
            sheet,
            definition,
            notes,
        });
    }

    let mut series = chart.series.iter();
    if kind == ChartKind::Pie && chart.series.len() > 1 {
        notes.push("a pie shows its first series only".to_string());
        series = chart.series[..1].iter();
    }
    if series.len() > MAX_SERIES {
        return Err(format!("it has more than {MAX_SERIES} series"));
    }
    let mut sheet: Option<String> = None;
    let mut same_sheet = |found: String| -> Result<(), String> {
        match &sheet {
            Some(s) if *s != found => Err("its series are over more than one table".to_string()),
            _ => {
                sheet = Some(found);
                Ok(())
            }
        }
    };
    let first_categories = chart.series.first().and_then(|s| s.categories.clone());
    for one in series {
        let values = one
            .values
            .as_deref()
            .ok_or("a series has no values".to_string())?;
        let (of, column) = column_at(values)?;
        same_sheet(of)?;
        definition.series.push(column);
        if one.categories != first_categories {
            notes.push(
                "its series have different categories; those of the first are used".to_string(),
            );
        }
    }
    if let Some(categories) = &first_categories {
        let (of, column) = column_at(categories)?;
        same_sheet(of)?;
        definition.categories = Some(column);
    }
    notes.dedup();
    let sheet = sheet.ok_or("it has no series".to_string())?;
    Ok(Found {
        sheet,
        definition,
        notes,
    })
}

/// The name for a chart from a file: its own, unless that is Excel's default
/// such as `Chart 3`; then its title, or the worksheet's name.
pub fn wanted_name(chart: &ReadChart, worksheet: &str) -> String {
    let name = chart.name.trim();
    let default = match name.rsplit_once(' ') {
        Some((word, number)) => !word.contains(' ') && number.chars().all(|c| c.is_ascii_digit()),
        None => name.is_empty(),
    };
    let wanted = match (default, &chart.title) {
        (false, _) => name.to_string(),
        (true, Some(title)) => title.trim().to_string(),
        (true, None) => format!("{worksheet} chart"),
    };
    crate::ident::cut(&wanted, 90).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use xlsx_core::chart::{Kind, ReadSeries};

    fn series(values: &str, categories: Option<&str>) -> ReadSeries {
        ReadSeries {
            name: None,
            name_ref: None,
            categories: categories.map(str::to_string),
            values: Some(values.to_string()),
        }
    }

    fn column_at(text: &str) -> Result<(String, String), String> {
        match text {
            "D!$B$2:$B$4" => Ok(("deals".into(), "net".into())),
            "D!$C$2:$C$4" => Ok(("deals".into(), "gross".into())),
            "D!$A$2:$A$4" => Ok(("deals".into(), "stage".into())),
            "E!$A$2:$A$4" => Ok(("other".into(), "x".into())),
            _ => Err("its data is not a whole column of a table".into()),
        }
    }

    fn pivot_of(sheet: &str, table: &str) -> Option<(String, String)> {
        (sheet, table)
            .eq(&("P", "PivotTable1"))
            .then(|| ("By stage".to_string(), "deals".to_string()))
    }

    #[test]
    fn charts_over_columns() {
        let chart = ReadChart {
            name: "Chart 1".into(),
            kind: Ok(Kind::Pie),
            series: vec![
                series("D!$B$2:$B$4", Some("D!$A$2:$A$4")),
                series("D!$C$2:$C$4", Some("D!$A$2:$A$4")),
            ],
            title: Some("Share".into()),
            ..ReadChart::default()
        };
        let found = from_file(&chart, &column_at, &pivot_of).unwrap();
        assert_eq!(found.sheet, "deals");
        assert_eq!(found.definition.series, ["net"]);
        assert_eq!(found.definition.categories.as_deref(), Some("stage"));
        assert_eq!(found.notes, ["a pie shows its first series only"]);
        assert_eq!(wanted_name(&chart, "Data"), "Share");

        let mut apart = chart.clone();
        apart.kind = Ok(Kind::Column);
        apart.series[1].values = Some("E!$A$2:$A$4".into());
        assert_eq!(
            from_file(&apart, &column_at, &pivot_of).unwrap_err(),
            "its series are over more than one table"
        );
        apart.series[1].values = Some("D!$C$2:$C$3".into());
        assert!(from_file(&apart, &column_at, &pivot_of)
            .unwrap_err()
            .contains("whole column"));
        apart.kind = Err("a radar chart is not supported".into());
        assert_eq!(
            from_file(&apart, &column_at, &pivot_of).unwrap_err(),
            "a radar chart is not supported"
        );
    }

    #[test]
    fn pivot_charts() {
        let mut chart = ReadChart {
            name: "Revenue".into(),
            kind: Ok(Kind::Bar),
            stacked: true,
            pivot: Some(("P".into(), "PivotTable1".into())),
            series: vec![series("P!$B$4:$B$6", Some("P!$A$4:$A$6"))],
            ..ReadChart::default()
        };
        let found = from_file(&chart, &column_at, &pivot_of).unwrap();
        assert_eq!(
            (found.sheet.as_str(), found.definition.pivot.as_deref()),
            ("deals", Some("By stage"))
        );
        assert!(found.definition.series.is_empty() && found.definition.stacked);
        assert_eq!(wanted_name(&chart, "P"), "Revenue");
        chart.pivot = Some(("P".into(), "Other".into()));
        assert!(from_file(&chart, &column_at, &pivot_of).is_err());
    }

    #[test]
    fn names() {
        let named = |name: &str, title: Option<&str>| ReadChart {
            name: name.into(),
            title: title.map(str::to_string),
            ..ReadChart::default()
        };
        assert_eq!(
            wanted_name(&named("Grafiek 12", None), "Data"),
            "Data chart"
        );
        assert_eq!(wanted_name(&named("Chart 2", Some(" Net ")), "Data"), "Net");
        assert_eq!(
            wanted_name(&named("Net per month", Some("x")), "Data"),
            "Net per month"
        );
    }
}
