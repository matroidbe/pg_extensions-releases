//! Detectors over the distinct values of one string column
//!
//! Each proposal is a derived column: a name and an immutable SQL expression
//! over the column, with the evidence behind it. Shares are over distinct
//! values (each counts once).

use super::shape::{distinct_shapes, infer_patterns};
use crate::schema::quote_identifier;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

/// Fewer distinct values than this: a category already, nothing to split
pub const MIN_DISTINCT: usize = 20;
const SEPARATORS: [char; 11] = [' ', '/', '-', '_', ':', '|', '.', ',', ';', '@', '#'];
const SPLIT_SHARE: f64 = 0.9;
/// Values with the separator that have the most common number of parts
/// (`gmail.com` and `yahoo.co.uk` differ)
const SPLIT_CONSISTENCY: f64 = 0.8;
const SPLIT_MAX_PARTS: usize = 6;
/// A useful part has at most this share of the column's distinct count
const PART_MAX_RATIO: f64 = 0.8;
const VERSION_SHARE: f64 = 0.5;
const PREFIX_LETTER_SHARE: f64 = 0.8;
const PREFIX_MAX_RATIO: f64 = 0.3;
const PREFIX_PARTIAL_SHARE: f64 = 0.3;
const PATTERN_SHARE: f64 = 0.9;
/// Free text: more words on average than this
const FREE_TEXT_WORDS: f64 = 5.0;

/// A proposed derived column
#[derive(Debug, Clone, PartialEq)]
pub struct StringProposal {
    pub kind: &'static str,
    pub column: String,
    /// The derived column's name
    pub name: String,
    pub expression: String,
    pub score: f64,
    pub evidence: Value,
}

/// SQL string literal
pub fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Whether the values look like free text (no structure to split)
pub fn is_free_text(values: &[&str]) -> bool {
    if values.is_empty() {
        return false;
    }
    let words: usize = values.iter().map(|v| v.split_whitespace().count()).sum();
    let avg_words = words as f64 / values.len() as f64;
    let shape_ratio = distinct_shapes(values) as f64 / values.len() as f64;
    avg_words > FREE_TEXT_WORDS || (avg_words > 2.0 && shape_ratio > 0.5)
}

fn distinct_count<'a>(it: impl Iterator<Item = &'a str>) -> usize {
    it.collect::<HashSet<_>>().len()
}

fn examples(values: &[&str]) -> Vec<String> {
    values.iter().take(3).map(|s| s.to_string()).collect()
}

/// Splits on a separator present, with the same number of parts, in most values
fn split_proposals(column: &str, values: &[&str]) -> Vec<StringProposal> {
    let total = values.len();
    let col = quote_identifier(column);
    let mut found = Vec::new();
    for sep in SEPARATORS {
        let with: Vec<&str> = values.iter().copied().filter(|v| v.contains(sep)).collect();
        let share = with.len() as f64 / total as f64;
        if share < SPLIT_SHARE {
            continue;
        }
        let mut counts: HashMap<usize, usize> = HashMap::new();
        for v in &with {
            *counts.entry(v.split(sep).count()).or_default() += 1;
        }
        let (&n_parts, &n_modal) = counts
            .iter()
            .max_by(|a, b| a.1.cmp(b.1).then(b.0.cmp(a.0)))
            .expect("values contain the separator");
        let consistency = n_modal as f64 / with.len() as f64;
        if consistency < SPLIT_CONSISTENCY || !(2..=SPLIT_MAX_PARTS).contains(&n_parts) {
            continue;
        }
        let modal: Vec<&str> = with
            .iter()
            .copied()
            .filter(|v| v.split(sep).count() == n_parts)
            .collect();
        let mut parts_evidence = Vec::new();
        let mut useful = Vec::new();
        for k in 0..n_parts {
            let part: Vec<&str> = modal.iter().map(|v| v.split(sep).nth(k).unwrap()).collect();
            let d = distinct_count(part.iter().copied());
            let keep = d >= 2 && (d as f64) <= PART_MAX_RATIO * total as f64;
            parts_evidence.push(json!({
                "part": k + 1, "distinct": d, "examples": examples(&part), "proposed": keep,
            }));
            if keep {
                useful.push(k + 1);
            }
        }
        if useful.is_empty() {
            continue;
        }
        let score = share * consistency;
        let evidence = json!({
            "separator": sep.to_string(), "share_with_separator": share,
            "parts": n_parts, "share_same_parts": consistency,
            "distinct_values": total, "part_profiles": parts_evidence,
        });
        for k in useful {
            found.push(StringProposal {
                kind: "split",
                column: column.to_string(),
                name: format!("{}_part{}", column, k),
                expression: format!(
                    "NULLIF(split_part({}, {}, {}), '')",
                    col,
                    lit(&sep.to_string()),
                    k
                ),
                score,
                evidence: evidence.clone(),
            });
        }
    }
    found
}

/// The first dotted version number in a value (`chrome 63.0` → `63.0`)
fn find_version(v: &str) -> Option<(usize, &str)> {
    let b = v.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i].is_ascii_digit() && (i == 0 || !b[i - 1].is_ascii_digit()) {
            let start = i;
            let mut j = i;
            let mut groups = 0;
            loop {
                let s = j;
                while j < b.len() && b[j].is_ascii_digit() {
                    j += 1;
                }
                if j == s {
                    break;
                }
                groups += 1;
                if j + 1 < b.len() && b[j] == b'.' && b[j + 1].is_ascii_digit() {
                    j += 1;
                } else {
                    break;
                }
            }
            if groups >= 2 {
                return Some((start, &v[start..j]));
            }
            i = j.max(i + 1);
        } else {
            i += 1;
        }
    }
    None
}

fn version_proposals(column: &str, values: &[&str]) -> Vec<StringProposal> {
    let total = values.len();
    let with: Vec<(&str, &str)> = values
        .iter()
        .filter_map(|v| find_version(v).map(|(at, ver)| (v[..at].trim(), ver)))
        .collect();
    let share = with.len() as f64 / total as f64;
    if share < VERSION_SHARE {
        return Vec::new();
    }
    let names = distinct_count(with.iter().map(|w| w.0));
    if names < 1 || names as f64 > 0.5 * total as f64 {
        return Vec::new();
    }
    let col = quote_identifier(column);
    let evidence = json!({
        "share_with_version": share, "distinct_values": total, "distinct_names": names,
        "examples": with.iter().take(3).map(|w| json!({"name": w.0, "version": w.1})).collect::<Vec<_>>(),
    });
    vec![
        StringProposal {
            kind: "version",
            column: column.into(),
            name: format!("{}_name", column),
            expression: format!(
                "NULLIF(btrim(regexp_replace({}, '[0-9]+(\\.[0-9]+)+.*$', '')), '')",
                col
            ),
            score: share,
            evidence: evidence.clone(),
        },
        StringProposal {
            kind: "version",
            column: column.into(),
            name: format!("{}_version", column),
            expression: format!("substring({} from '[0-9]+(?:\\.[0-9]+)+')", col),
            score: share,
            evidence,
        },
    ]
}

fn letter_prefix(v: &str) -> &str {
    let end = v
        .char_indices()
        .find(|(_, c)| !c.is_ascii_alphabetic())
        .map_or(v.len(), |(i, _)| i);
    &v[..end]
}

fn prefix_proposals(column: &str, values: &[&str]) -> Vec<StringProposal> {
    let total = values.len();
    let prefixed: Vec<(&str, &str)> = values
        .iter()
        .map(|v| (letter_prefix(v), *v))
        .filter(|(p, _)| !p.is_empty())
        .collect();
    let share = prefixed.len() as f64 / total as f64;
    if share < PREFIX_LETTER_SHARE {
        return Vec::new();
    }
    let n_prefixes = distinct_count(prefixed.iter().map(|p| p.0));
    let partial = prefixed.iter().filter(|(p, v)| p.len() < v.len()).count() as f64 / total as f64;
    if n_prefixes < 2
        || n_prefixes as f64 > PREFIX_MAX_RATIO * total as f64
        || partial < PREFIX_PARTIAL_SHARE
    {
        return Vec::new();
    }
    let mut freq: HashMap<&str, usize> = HashMap::new();
    for (p, _) in &prefixed {
        *freq.entry(p).or_default() += 1;
    }
    let mut top: Vec<(&str, usize)> = freq.into_iter().collect();
    top.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
    top.truncate(5);
    vec![StringProposal {
        kind: "prefix",
        column: column.into(),
        name: format!("{}_prefix", column),
        expression: format!("substring({} from '^[A-Za-z]+')", quote_identifier(column)),
        score: share * (1.0 - n_prefixes as f64 / total as f64),
        evidence: json!({
            "share_with_letter_prefix": share, "share_prefix_not_whole": partial,
            "distinct_values": total, "distinct_prefixes": n_prefixes,
            "top_prefixes": top.iter().map(|t| json!({"prefix": t.0, "values": t.1})).collect::<Vec<_>>(),
        }),
    }]
}

fn is_email(v: &str) -> bool {
    let mut it = v.split('@');
    match (it.next(), it.next(), it.next()) {
        (Some(local), Some(domain), None) => {
            !local.is_empty() && domain.contains('.') && !v.contains(char::is_whitespace)
        }
        _ => false,
    }
}

fn is_url(v: &str) -> bool {
    match v.find("://") {
        Some(i) if i > 0 => {
            let scheme = &v[..i];
            scheme.starts_with(|c: char| c.is_ascii_alphabetic())
                && scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "+.-".contains(c))
                && v.len() > i + 3
        }
        _ => false,
    }
}

fn pattern_proposals(column: &str, values: &[&str]) -> Vec<StringProposal> {
    let total = values.len() as f64;
    let col = quote_identifier(column);
    let mut out = Vec::new();
    let emails = values.iter().filter(|v| is_email(v)).count() as f64 / total;
    if emails >= PATTERN_SHARE {
        out.push(StringProposal {
            kind: "email",
            column: column.into(),
            name: format!("{}_domain", column),
            expression: format!("NULLIF(split_part({}, '@', 2), '')", col),
            score: emails,
            evidence: json!({"share_email": emails, "examples": examples(values)}),
        });
    }
    let urls = values.iter().filter(|v| is_url(v)).count() as f64 / total;
    if urls >= PATTERN_SHARE {
        out.push(StringProposal {
            kind: "url",
            column: column.into(),
            name: format!("{}_host", column),
            expression: format!(
                "substring({} from '^[A-Za-z][A-Za-z0-9+.-]*://([^/:?#]+)')",
                col
            ),
            score: urls,
            evidence: json!({"share_url": urls, "examples": examples(values)}),
        });
    }
    out
}

/// All proposals for one column, from its distinct values
pub fn profile_column(column: &str, values: &[&str]) -> Vec<StringProposal> {
    if values.len() < MIN_DISTINCT || is_free_text(values) {
        return Vec::new();
    }
    let patterns = infer_patterns(values, 0.95);
    let shapes = json!(patterns
        .iter()
        .take(3)
        .map(|p| json!({"regex": p.regex, "share": p.share, "example": p.example}))
        .collect::<Vec<_>>());
    let mut all = pattern_proposals(column, values);
    all.extend(split_proposals(column, values));
    all.extend(version_proposals(column, values));
    all.extend(prefix_proposals(column, values));
    // the same expression once; every proposal carries the column's patterns
    let mut seen = HashSet::new();
    all.retain(|p| seen.insert(p.expression.clone()));
    for p in &mut all {
        if let Value::Object(m) = &mut p.evidence {
            m.insert("patterns".into(), shapes.clone());
        }
    }
    all
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kinds(p: &[StringProposal]) -> Vec<(&str, &str)> {
        p.iter().map(|p| (p.kind, p.name.as_str())).collect()
    }

    fn emails_domains() -> Vec<String> {
        let providers = [
            "gmail", "yahoo", "hotmail", "aol", "outlook", "icloud", "live",
        ];
        let tlds = ["com", "net", "fr", "de", "es", "co.uk"];
        let mut v = Vec::new();
        for p in providers {
            for t in tlds {
                v.push(format!("{}.{}", p, t));
            }
        }
        v
    }

    #[test]
    fn email_domains_split_on_dot_and_prefix() {
        let owned = emails_domains();
        let values: Vec<&str> = owned.iter().map(|s| s.as_str()).collect();
        let p = profile_column("p_emaildomain", &values);
        let k = kinds(&p);
        assert!(k.contains(&("split", "p_emaildomain_part1")), "{:?}", k);
        assert!(k.contains(&("prefix", "p_emaildomain_prefix")), "{:?}", k);
        let part1 = p.iter().find(|p| p.name == "p_emaildomain_part1").unwrap();
        assert_eq!(
            part1.expression,
            "NULLIF(split_part(p_emaildomain, '.', 1), '')"
        );
    }

    #[test]
    fn browser_versions_give_name_and_version() {
        let mut owned = Vec::new();
        for b in ["chrome", "mobile safari", "firefox", "edge", "ie"] {
            for v in ["11.0", "62.0", "63.0", "65.0.1", "70.0"] {
                owned.push(format!("{} {}", b, v));
            }
        }
        owned.push("safari generic".into());
        let values: Vec<&str> = owned.iter().map(|s| s.as_str()).collect();
        let p = profile_column("browser", &values);
        let k = kinds(&p);
        assert!(k.contains(&("version", "browser_name")), "{:?}", k);
        assert!(k.contains(&("version", "browser_version")), "{:?}", k);
    }

    #[test]
    fn device_strings_give_brand_prefix() {
        let mut owned: Vec<String> = Vec::new();
        for i in 0..40 {
            let m = format!("G{}{}", 500 + i * 7, ["F", "M", "U"][i % 3]);
            owned.push(format!("SM-{} Build/NRD90M", m));
        }
        for m in ["K10", "K20", "M700", "X230"] {
            owned.push(format!("LG-{} Build/MXB48T", m));
        }
        for m in ["G5", "G6", "E4", "Z2"] {
            owned.push(format!("Moto {} Build/NPP25", m));
        }
        for m in [
            "Windows",
            "MacOS",
            "iOS Device",
            "Trident/7.0",
            "rv:11.0",
            "rv:57.0",
        ] {
            owned.push(m.to_string());
        }
        let values: Vec<&str> = owned.iter().map(|s| s.as_str()).collect();
        let p = profile_column("deviceinfo", &values);
        let k = kinds(&p);
        assert!(k.contains(&("prefix", "deviceinfo_prefix")), "{:?}", k);
    }

    #[test]
    fn emails_and_urls() {
        let e: Vec<String> = (0..30)
            .map(|i| format!("user{}@host{}.com", i, i % 4))
            .collect();
        let values: Vec<&str> = e.iter().map(|s| s.as_str()).collect();
        let p = profile_column("email", &values);
        assert!(
            kinds(&p).contains(&("email", "email_domain")),
            "{:?}",
            kinds(&p)
        );

        let u: Vec<String> = (0..30)
            .map(|i| format!("https://site{}.example.org/path/{}", i % 5, i))
            .collect();
        let values: Vec<&str> = u.iter().map(|s| s.as_str()).collect();
        let p = profile_column("link", &values);
        assert!(kinds(&p).contains(&("url", "link_host")), "{:?}", kinds(&p));
    }

    #[test]
    fn paths_split_on_slash() {
        let mut owned = Vec::new();
        for a in ["home", "var", "opt"] {
            for b in ["lib", "log", "data", "cache"] {
                for c in 0..3 {
                    owned.push(format!("{}/{}/f{}", a, b, c));
                }
            }
        }
        let values: Vec<&str> = owned.iter().map(|s| s.as_str()).collect();
        let p = profile_column("path", &values);
        let k = kinds(&p);
        assert!(k.contains(&("split", "path_part1")), "{:?}", k);
        assert!(k.contains(&("split", "path_part2")), "{:?}", k);
    }

    #[test]
    fn free_text_is_not_split() {
        let sentences = [
            "the delivery was late and the box was damaged badly",
            "great product works exactly as described in the listing",
            "i would not buy this again because it broke fast",
            "customer service answered quickly and solved my problem today",
            "arrived early, well packed, and the quality is excellent",
        ];
        let mut owned = Vec::new();
        for (i, s) in sentences.iter().enumerate() {
            for j in 0..6 {
                owned.push(format!("{} {} {}", s, i, j));
            }
        }
        let values: Vec<&str> = owned.iter().map(|s| s.as_str()).collect();
        assert!(is_free_text(&values));
        assert!(profile_column("review", &values).is_empty());
    }

    #[test]
    fn short_free_text_is_not_split_either() {
        let words = [
            "good", "bad", "fast", "slow", "nice", "late", "broken", "fine",
        ];
        let mut owned = Vec::new();
        for (i, a) in words.iter().enumerate() {
            for b in words.iter().skip(i + 1) {
                owned.push(format!("{} and {} item", a, b));
                owned.push(format!("very {} {}", a, b));
            }
        }
        let values: Vec<&str> = owned.iter().map(|s| s.as_str()).collect();
        let p = profile_column("comment", &values);
        assert!(p.iter().all(|p| p.kind != "split"), "{:?}", kinds(&p));
    }

    #[test]
    fn categories_and_unique_ids_get_nothing() {
        let few = ["a-1", "b-2", "c-3"];
        assert!(profile_column("cat", &few).is_empty());
        // ids: every part as distinct as the column, so no part is useful
        let ids: Vec<String> = (0..50).map(|i| format!("{:08x}", i * 7919)).collect();
        let values: Vec<&str> = ids.iter().map(|s| s.as_str()).collect();
        assert!(profile_column("id", &values)
            .iter()
            .all(|p| p.kind != "split"));
    }

    #[test]
    fn find_version_needs_two_groups() {
        assert_eq!(find_version("chrome 63.0"), Some((7, "63.0")));
        assert_eq!(find_version("iOS 11.2.1"), Some((4, "11.2.1")));
        assert_eq!(find_version("Windows 10"), None);
        assert_eq!(find_version("rv:11.0"), Some((3, "11.0")));
    }

    #[test]
    fn literal_quotes() {
        assert_eq!(lit("it's"), "'it''s'");
    }
}
