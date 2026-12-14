//! Cells outside the tables of an imported file, where formulas use them.
//!
//! A value becomes a named value, a formula becomes part of the formula that
//! uses it. See design/pg_sheet/names.md.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};

use pgrx::prelude::*;
use serde_json::json;
use xlsx_core::refs::{self, Outside};
use xlsx_core::{Formula, ReadCell, Value, Workbook};

use crate::import::{sheet_position, simple_name, whole_columns, Area, Plan, FIRST_DATE};
use crate::names;
use crate::translate::Kind;
use crate::xlsx::{cell_name, date_text, digits_15};

/// Loose formulas that use each other may be nested this deep.
const MAX_NESTING: usize = 8;

/// A loose formula is written out everywhere it is used.
const MAX_LENGTH: usize = 8_000;

/// Worksheet, row and column.
type Place = (usize, usize, usize);

/// What a named value was made from.
#[derive(Clone, PartialEq, Eq, Hash)]
enum Origin {
    Cell(Place),
    /// A name in the file that stands for a value, not for a cell.
    Name(String),
}

pub struct Loose<'a> {
    book: &'a Workbook,
    /// Cells outside the tables.
    cells: HashMap<Place, &'a ReadCell>,
    /// Names in the file for single cells.
    labels: HashMap<Place, &'a str>,
    /// Named values made for this file. Those that turn out not to be needed
    /// are removed at the end.
    made: RefCell<HashMap<Origin, String>>,
    nesting: Cell<usize>,
}

impl<'a> Loose<'a> {
    pub fn new(book: &'a Workbook, areas: &[Area]) -> Self {
        let mut cells = HashMap::new();
        for (index, sheet) in book.sheets.iter().enumerate() {
            let mine: Vec<&Area> = areas.iter().filter(|a| a.sheet == index).collect();
            for cell in &sheet.cells {
                let at = (cell.row, cell.column);
                if !mine.iter().any(|a| a.cells.contains_key(&at)) {
                    cells.insert((index, cell.row, cell.column), cell);
                }
            }
        }
        let mut labels = HashMap::new();
        for name in &book.names {
            let place = refs::single_cell(&name.text).and_then(|(sheet, row, column)| {
                Some((sheet_position(book, &sheet?)?, row, column))
            });
            if let Some(place) = place {
                labels.entry(place).or_insert(name.name.as_str());
            }
        }
        Self {
            book,
            cells,
            labels,
            made: RefCell::default(),
            nesting: Cell::new(0),
        }
    }

    /// What stands for a value outside the table of `plans[index]`, for a
    /// formula on worksheet `here`.
    pub fn value(
        &self,
        plans: &[Plan],
        index: usize,
        here: usize,
        wanted: &Outside,
    ) -> Result<String, String> {
        if self.nesting.get() == MAX_NESTING {
            return Err("which leads through too many other cells, or back to itself".to_string());
        }
        self.nesting.set(self.nesting.get() + 1);
        let value = match wanted {
            Outside::Cell { sheet, row, column } => {
                let sheet = match sheet {
                    None => Some(here),
                    Some(name) => sheet_position(self.book, name),
                };
                match sheet {
                    Some(sheet) => self.cell(plans, index, (sheet, *row, *column)),
                    None => Err("but there is no such worksheet".to_string()),
                }
            }
            Outside::Name { sheet, name } => self.name(plans, index, here, sheet.as_deref(), name),
        };
        self.nesting.set(self.nesting.get() - 1);
        value
    }

    fn cell(&self, plans: &[Plan], index: usize, place: Place) -> Result<String, String> {
        let (sheet, row, column) = place;
        let inside = plans.iter().map(|p| p.area).find(|a| {
            a.sheet == sheet
                && (a.first_column..=a.last_column).contains(&column)
                && (a.header..=*a.rows.last().unwrap_or(&a.header)).contains(&row)
        });
        if let Some(area) = inside {
            return match area.value(row, column) {
                Value::Text(t) if row == area.header => Ok(quoted(t)),
                _ => Err("which is a row of a table, and rows have no fixed place".to_string()),
            };
        }
        let cell = self.cells.get(&place).ok_or("which is empty")?;
        let is_value = |f: &&Formula| !matches!(f.text.as_str(), "TRUE()" | "FALSE()");
        if let Some(formula) = cell.formula.as_ref().filter(is_value) {
            return self
                .formula(plans, index, place, formula)
                .map_err(|e| format!("whose formula cannot be used: {e}"));
        }
        self.named(Origin::Cell(place), &cell.value, cell.is_date)
    }

    fn name(
        &self,
        plans: &[Plan],
        index: usize,
        here: usize,
        sheet: Option<&str>,
        name: &str,
    ) -> Result<String, String> {
        let scope = match sheet {
            Some(sheet) => sheet_position(self.book, sheet),
            None => Some(here),
        };
        let mut found: Vec<_> = self
            .book
            .names
            .iter()
            .filter(|n| n.name.to_lowercase() == name.to_lowercase())
            .filter(|n| n.sheet.is_none() || n.sheet == scope)
            .collect();
        // A worksheet's own name goes before one of the whole file
        found.sort_by_key(|n| n.sheet.is_none());
        let defined = found.first().ok_or("which the file does not define")?;

        let text = defined.text.trim();
        let constant = match (text.parse::<f64>(), text.strip_prefix('"')) {
            (Ok(n), _) if n.is_finite() => Some(Value::Number(n)),
            (_, Some(rest)) => rest
                .strip_suffix('"')
                .filter(|t| !t.contains('"'))
                .map(|t| Value::Text(t.to_string())),
            _ => None,
        };
        if let Some(value) = constant {
            return self.named(Origin::Name(defined.name.to_lowercase()), &value, false);
        }
        // References that move along with the cell that uses the name would
        // mean something else in every row
        let at = |row, column| {
            let formula = Formula {
                text: text.to_string(),
                written_for: (0, 0),
            };
            self.formula(plans, index, (here, row, column), &formula)
        };
        let value = at(0, 0).map_err(|e| format!("which cannot be used: {e}"))?;
        if at(1, 1).as_ref() != Ok(&value) {
            return Err("which stands for another cell in every row".to_string());
        }
        Ok(value)
    }

    /// A loose formula, for use inside the formula of a column.
    fn formula(
        &self,
        plans: &[Plan],
        index: usize,
        (sheet, row, column): Place,
        formula: &Formula,
    ) -> Result<String, String> {
        let whole = |whole: &refs::Whole| {
            let mut whole = whole.clone();
            if let refs::Whole::Cells { sheet: named, .. } = &mut whole {
                named.get_or_insert_with(|| self.book.sheets[sheet].name.clone());
            }
            whole_columns(self.book, plans, index, &whole)
        };
        let context = refs::Context {
            table: "",
            row,
            column,
            at: &|_| None,
            named: &|_| None,
            whole: &whole,
            outside: &|outside| self.value(plans, index, sheet, outside),
        };
        let text = refs::to_columns(formula, &context)?;
        if text.len() > MAX_LENGTH {
            return Err("it is too long".to_string());
        }
        let text = &text[1..];
        // One value or one range needs no brackets
        let is_one = text.strip_prefix('$').is_some_and(refs::is_name)
            || text.starts_with("{{") && text.find("}}") == Some(text.len() - 2);
        Ok(match is_one {
            true => text.to_string(),
            false => format!("({text})"),
        })
    }

    /// The named value for something in the file.
    fn named(&self, origin: Origin, value: &Value, is_date: bool) -> Result<String, String> {
        if let Some(name) = self.made.borrow().get(&origin) {
            return Ok(format!("${name}"));
        }
        let (text, sql_type) = match value {
            Value::Empty => return Err("which is empty".to_string()),
            Value::Error(e) => return Err(format!("which has the error {e}")),
            Value::Text(t) if t.is_empty() => return Err("which is empty".to_string()),
            Value::Text(t) => (t.replace('\0', ""), "text"),
            Value::Bool(b) => (b.to_string(), "boolean"),
            Value::Number(n) if is_date && *n >= FIRST_DATE => {
                let (kind, sql_type) = match n.fract() == 0.0 {
                    true => (Kind::Date, "date"),
                    false => (Kind::Timestamp, "timestamp"),
                };
                (date_text(*n, sql_type, kind)?, sql_type)
            }
            Value::Number(n) => (digits_15(*n).to_string(), "numeric"),
        };
        let name = free_name(&self.wanted_name(&origin))?;
        names::set(&name, &text, Some(sql_type))?;
        self.made.borrow_mut().insert(origin, name.clone());
        Ok(format!("${name}"))
    }

    /// What to call a value: the name in the file, else the text next to it.
    fn wanted_name(&self, origin: &Origin) -> String {
        let (sheet, row, column) = match origin {
            Origin::Name(name) => return name.clone(),
            Origin::Cell(place) => *place,
        };
        if let Some(label) = self.labels.get(&(sheet, row, column)) {
            return label.to_string();
        }
        let text = |row: Option<usize>, column: Option<usize>| {
            let cell = self.cells.get(&(sheet, row?, column?))?;
            match &cell.value {
                Value::Text(t) if t.chars().any(char::is_alphabetic) => Some(t.clone()),
                _ => None,
            }
        };
        text(Some(row), column.checked_sub(1))
            .or_else(|| text(row.checked_sub(1), Some(column)))
            .unwrap_or_else(|| {
                let sheet = &self.book.sheets[sheet].name;
                format!("{sheet}_{}", cell_name(row, column))
            })
    }

    /// Remove the named values that no formula uses after all. Returns the
    /// others, for the report.
    pub fn finish(&self, formulas: &[&str]) -> Result<Vec<serde_json::Value>, String> {
        let mut used: HashSet<String> = HashSet::new();
        for formula in formulas {
            used.extend(crate::formulas::parse_formula(formula)?.names);
        }
        let mut kept = Vec::new();
        let mut made = self.made.borrow_mut();
        for name in made.values().filter(|n| !used.contains(*n)) {
            Spi::run_with_args(
                "DELETE FROM pgsheet._names WHERE name = $1",
                &[name.as_str().into()],
            )
            .map_err(|e| e.to_string())?;
        }
        made.retain(|_, name| used.contains(name));
        for (origin, name) in made.iter() {
            let from = match origin {
                Origin::Cell((sheet, row, column)) => format!(
                    "cell {} on worksheet '{}'",
                    cell_name(*row, *column),
                    self.book.sheets[*sheet].name
                ),
                Origin::Name(name) => format!("name '{name}'"),
            };
            let value = names::find(name)?.map(|n| n.value);
            kept.push(json!({ "name": name, "from": from, "value": value }));
        }
        kept.sort_by_key(|k| k["name"].to_string());
        Ok(kept)
    }

    /// Cells of a worksheet that became named values.
    pub fn kept(&self, sheet: usize) -> usize {
        let made = self.made.borrow();
        let mine = |o: &&Origin| matches!(o, Origin::Cell((s, _, _)) if *s == sheet);
        made.keys().filter(mine).count()
    }
}

fn quoted(text: &str) -> String {
    format!("\"{}\"", text.replace('"', "\"\""))
}

/// A name like `wanted` that is valid and not in use: files do not share
/// values by accident.
fn free_name(wanted: &str) -> Result<String, String> {
    let mut base = simple_name(wanted);
    if !refs::is_name(&base) {
        base.push('_');
    }
    let mut name = base.clone();
    let mut number = 2;
    while names::find(&name)?.is_some() {
        name = format!("{base}_{number}");
        number += 1;
    }
    Ok(name)
}
