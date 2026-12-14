//! Spatial relationships: each row of a table related to the rows of another
//! table within a radius (meters) of it, through PostGIS geo columns.
//!
//! pg_feature does not depend on PostGIS: geo columns only exist where it is
//! installed, and only geo columns produce geographic features.

use crate::schema::{get_table_columns, parse_table_ref, verify_table_exists, PgType, TableRef};
use crate::PgFeatureError;
use pgrx::prelude::*;

/// `table.column` related to the rows of `other.other_column` within `radius` meters
#[derive(Debug, Clone, PartialEq)]
pub struct SpatialRelationship {
    pub id: i64,
    pub table: TableRef,
    pub column: String,
    pub other: TableRef,
    pub other_column: String,
    pub radius: f64,
    pub name: Option<String>,
}

/// Whether a column type is a PostGIS geo type
pub fn is_geo(t: PgType) -> bool {
    matches!(t, PgType::Geometry | PgType::Geography)
}

/// A geo value as `geography`, so distances are meters on the spheroid
pub fn geog(expr: &str, geography: bool) -> String {
    if geography {
        expr.to_string()
    } else {
        format!("ST_Transform({}, 4326)::geography", expr)
    }
}

/// The radius in feature names: whole kilometers as `{n}km`, else meters as
/// `{n}m` with the decimal point as `_`
pub fn radius_suffix(radius: f64) -> String {
    if radius >= 1000.0 && radius % 1000.0 == 0.0 {
        format!("{}km", radius / 1000.0)
    } else {
        format!("{}m", radius).replace('.', "_")
    }
}

fn geo_column(table: &TableRef, column: &str) -> Result<(), PgFeatureError> {
    let columns = get_table_columns(table)?;
    let c = columns.iter().find(|c| c.name == column).ok_or_else(|| {
        PgFeatureError::ColumnNotFound(table.qualified_name(), column.to_string())
    })?;
    if !is_geo(c.pg_type) {
        return Err(PgFeatureError::InvalidParameter(format!(
            "{}.{} is not a geometry or geography column",
            table.qualified_name(),
            column
        )));
    }
    Ok(())
}

/// Register a spatial relationship; the same one registered again is renamed
pub(crate) fn add_spatial_relationship_impl(
    table_name: &str,
    column_name: &str,
    other_table: &str,
    other_column: &str,
    radius: f64,
    relationship_name: Option<&str>,
) -> Result<i64, PgFeatureError> {
    let table = parse_table_ref(table_name)?;
    let other = parse_table_ref(other_table)?;
    for t in [&table, &other] {
        if !verify_table_exists(t)? {
            return Err(PgFeatureError::TableNotFound(t.qualified_name()));
        }
    }
    geo_column(&table, column_name)?;
    geo_column(&other, other_column)?;
    if !radius.is_finite() || radius < 0.0 {
        return Err(PgFeatureError::InvalidParameter(format!(
            "radius must be a finite number of meters >= 0, got {}",
            radius
        )));
    }
    let id = Spi::get_one_with_args::<i64>(
        "INSERT INTO pgft.spatial_relationships
            (table_schema, table_name, column_name, other_schema, other_table, other_column,
             radius, relationship_name)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         ON CONFLICT (table_schema, table_name, column_name, other_schema, other_table,
                      other_column, radius)
         DO UPDATE SET relationship_name = EXCLUDED.relationship_name, created_at = NOW()
         RETURNING id::bigint",
        &[
            table.schema.as_str().into(),
            table.name.as_str().into(),
            column_name.into(),
            other.schema.as_str().into(),
            other.name.as_str().into(),
            other_column.into(),
            radius.into(),
            relationship_name.into(),
        ],
    )?
    .ok_or_else(|| PgFeatureError::SqlError("insert returned no id".to_string()))?;
    Ok(id)
}

/// All spatial relationships, by id
pub(crate) fn get_all_spatial_relationships() -> Result<Vec<SpatialRelationship>, PgFeatureError> {
    Ok(Spi::connect(|client| {
        let rows = client.select(
            "SELECT id::bigint, table_schema, table_name, column_name, other_schema,
                    other_table, other_column, radius, relationship_name
             FROM pgft.spatial_relationships ORDER BY id",
            None,
            &[],
        )?;
        let mut out = Vec::new();
        for row in rows {
            let s = |i: usize| -> Result<String, pgrx::spi::Error> {
                Ok(row.get::<String>(i)?.unwrap_or_default())
            };
            out.push(SpatialRelationship {
                id: row.get(1)?.unwrap_or(0),
                table: TableRef::new(&s(2)?, &s(3)?),
                column: s(4)?,
                other: TableRef::new(&s(5)?, &s(6)?),
                other_column: s(7)?,
                radius: row.get(8)?.unwrap_or(0.0),
                name: row.get(9)?,
            });
        }
        Ok::<_, pgrx::spi::Error>(out)
    })?)
}

pub(crate) fn remove_spatial_relationship_impl(id: i64) -> Result<bool, PgFeatureError> {
    Ok(Spi::get_one_with_args::<bool>(
        "WITH d AS (DELETE FROM pgft.spatial_relationships WHERE id = $1 RETURNING 1)
         SELECT count(*) > 0 FROM d",
        &[id.into()],
    )?
    .unwrap_or(false))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_radius_suffix() {
        assert_eq!(radius_suffix(1000.0), "1km");
        assert_eq!(radius_suffix(25000.0), "25km");
        assert_eq!(radius_suffix(500.0), "500m");
        assert_eq!(radius_suffix(2500.0), "2500m");
        assert_eq!(radius_suffix(12.5), "12_5m");
        assert_eq!(radius_suffix(0.0), "0m");
    }

    #[test]
    fn test_geog() {
        assert_eq!(geog("t.loc", true), "t.loc");
        assert_eq!(geog("t.loc", false), "ST_Transform(t.loc, 4326)::geography");
    }

    #[test]
    fn test_is_geo() {
        assert!(is_geo(PgType::Geometry) && is_geo(PgType::Geography));
        assert!(!is_geo(PgType::Other) && !is_geo(PgType::Text));
    }
}
