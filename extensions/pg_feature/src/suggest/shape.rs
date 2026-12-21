//! Shapes of string values and the patterns inferred from them
//!
//! A value becomes runs of one character class (upper, lower, digit, space,
//! each punctuation character on its own). Values with the same sequence of
//! classes share a shape; run lengths within a shape merge into ranges, which
//! gives a regular expression per shape (FlashProfile-style).

use std::collections::HashMap;

/// A character class
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Class {
    Upper,
    Lower,
    Digit,
    Space,
    /// Any other character, on its own
    Punct(char),
}

impl Class {
    fn of(c: char) -> Class {
        if c.is_uppercase() {
            Class::Upper
        } else if c.is_lowercase() {
            Class::Lower
        } else if c.is_ascii_digit() {
            Class::Digit
        } else if c == ' ' {
            Class::Space
        } else {
            Class::Punct(c)
        }
    }

    fn symbol(self) -> char {
        match self {
            Class::Upper => 'A',
            Class::Lower => 'a',
            Class::Digit => '9',
            Class::Space => ' ',
            Class::Punct(c) => c,
        }
    }

    fn regex(self) -> String {
        match self {
            Class::Upper => "[A-Z]".into(),
            Class::Lower => "[a-z]".into(),
            Class::Digit => "[0-9]".into(),
            Class::Space => " ".into(),
            Class::Punct(c) => regex_escape(c),
        }
    }
}

fn regex_escape(c: char) -> String {
    if "\\^$.|?*+()[]{}/-".contains(c) {
        format!("\\{}", c)
    } else {
        c.to_string()
    }
}

/// Runs of one class: (class, run length)
pub fn tokenize(value: &str) -> Vec<(Class, usize)> {
    let mut runs: Vec<(Class, usize)> = Vec::new();
    for c in value.chars() {
        let class = Class::of(c);
        match runs.last_mut() {
            // punctuation never merges: each character is its own token
            Some((last, n)) if *last == class && !matches!(class, Class::Punct(_)) => *n += 1,
            _ => runs.push((class, 1)),
        }
    }
    runs
}

/// The shape of a value: one symbol per run (`SM-G9650 Build/R16NW` → `A-A9 Aa/A9A`)
pub fn shape(value: &str) -> String {
    tokenize(value).iter().map(|(c, _)| c.symbol()).collect()
}

/// A pattern covering the values of one shape
#[derive(Debug, Clone, PartialEq)]
pub struct Pattern {
    pub shape: String,
    /// Anchored regular expression with run lengths as ranges
    pub regex: String,
    /// Share of the values this pattern covers
    pub share: f64,
    pub example: String,
}

/// Patterns of `values` (distinct values), most frequent shape first, until
/// they cover `coverage` of the values
pub fn infer_patterns(values: &[&str], coverage: f64) -> Vec<Pattern> {
    if values.is_empty() {
        return Vec::new();
    }
    // per shape: count, per-token (min, max) run length, an example
    struct Acc<'a> {
        tokens: Vec<Class>,
        ranges: Vec<(usize, usize)>,
        count: usize,
        example: &'a str,
    }
    let mut shapes: HashMap<Vec<Class>, Acc> = HashMap::new();
    for v in values {
        let runs = tokenize(v);
        let classes: Vec<Class> = runs.iter().map(|r| r.0).collect();
        let acc = shapes.entry(classes.clone()).or_insert_with(|| Acc {
            tokens: classes,
            ranges: runs.iter().map(|r| (r.1, r.1)).collect(),
            count: 0,
            example: v,
        });
        acc.count += 1;
        for (range, (_, n)) in acc.ranges.iter_mut().zip(&runs) {
            range.0 = range.0.min(*n);
            range.1 = range.1.max(*n);
        }
    }
    let mut accs: Vec<Acc> = shapes.into_values().collect();
    // most frequent first; ties by example, so the order is deterministic
    accs.sort_by(|a, b| b.count.cmp(&a.count).then(a.example.cmp(b.example)));

    let total = values.len() as f64;
    let mut covered = 0usize;
    let mut out = Vec::new();
    for acc in accs {
        if covered as f64 >= coverage * total {
            break;
        }
        covered += acc.count;
        let mut regex = String::from("^");
        for (class, (lo, hi)) in acc.tokens.iter().zip(&acc.ranges) {
            regex.push_str(&class.regex());
            match (lo, hi) {
                (1, 1) => {}
                (lo, hi) if lo == hi => regex.push_str(&format!("{{{}}}", lo)),
                (lo, hi) => regex.push_str(&format!("{{{},{}}}", lo, hi)),
            }
        }
        regex.push('$');
        out.push(Pattern {
            shape: acc.tokens.iter().map(|c| c.symbol()).collect(),
            regex,
            share: acc.count as f64 / total,
            example: acc.example.to_string(),
        });
    }
    out
}

/// Number of distinct shapes among `values`
pub fn distinct_shapes(values: &[&str]) -> usize {
    let mut seen = std::collections::HashSet::new();
    for v in values {
        seen.insert(shape(v));
    }
    seen.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shape_of_device_string() {
        assert_eq!(shape("SM-G9650 Build/R16NW"), "A-A9 Aa/A9A");
        assert_eq!(shape("gmail.com"), "a.a");
        assert_eq!(shape("chrome 63.0"), "a 9.9");
        assert_eq!(shape(""), "");
    }

    #[test]
    fn punctuation_is_one_token_per_character() {
        let t = tokenize("a--b");
        assert_eq!(t.len(), 4);
        assert_eq!(t[1], (Class::Punct('-'), 1));
        assert_eq!(t[2], (Class::Punct('-'), 1));
    }

    #[test]
    fn patterns_merge_run_lengths_into_ranges() {
        let p = infer_patterns(&["SM-G9650", "SM-J700", "LG-K10"], 0.95);
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].regex, "^[A-Z]{2}\\-[A-Z][0-9]{2,4}$");
        assert_eq!(p[0].share, 1.0);
    }

    #[test]
    fn patterns_stop_at_coverage() {
        let mut values = vec!["a1"; 0];
        let owned: Vec<String> = (0..19).map(|i| format!("ab{}", i)).collect();
        values.extend(owned.iter().map(|s| s.as_str()));
        values.push("X-Y");
        // 19 of 20 (95%) share one shape: the outlier is not needed
        let p = infer_patterns(&values, 0.95);
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].shape, "a9");
        assert!((p[0].share - 0.95).abs() < 1e-9);
        // full coverage needs the outlier too
        assert_eq!(infer_patterns(&values, 1.0).len(), 2);
    }

    #[test]
    fn regex_escapes_punctuation() {
        let p = infer_patterns(&["a.b", "c.d"], 1.0);
        assert_eq!(p[0].regex, "^[a-z]\\.[a-z]$");
        let p = infer_patterns(&["x/y"], 1.0);
        assert_eq!(p[0].regex, "^[a-z]\\/[a-z]$");
    }

    #[test]
    fn distinct_shapes_counts() {
        assert_eq!(distinct_shapes(&["ab", "cd", "a1", "A"]), 3);
    }
}
