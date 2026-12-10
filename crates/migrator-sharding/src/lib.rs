//! Dialect-aware Smart Sharding Engine supporting Hash-Modulo, Numeric Range,
//! Calendar Time Intervals (Month/Day/Hour), and Custom WHERE lists with single-clause auto-split.

use chrono::{Datelike, Duration, NaiveDate, NaiveDateTime};
use migrator_model::{MigratorError, MigratorResult};
use migrator_spi::SqlDialect;

pub struct ShardingEngine;

impl ShardingEngine {
    pub fn generate_hash_mod_shards(
        dialect: &dyn SqlDialect,
        column_name: &str,
        num_shards: u32,
        include_nulls: bool,
        base_filter: &str,
    ) -> MigratorResult<Vec<String>> {
        let bf = base_filter.trim();
        if num_shards <= 1 {
            return Ok(vec![if bf.is_empty() {
                "1=1".to_string()
            } else {
                bf.to_string()
            }]);
        }

        let clean_col = column_name.trim().trim_matches('"').trim_matches('`');
        if clean_col.is_empty() {
            return Err(MigratorError::Validation(
                "分布键/分片字段名不能为空！".into(),
            ));
        }
        let col_quoted = dialect.quote_ident(clean_col);
        let prefix = if !bf.is_empty() && bf != "1=1" {
            format!("({bf}) AND ")
        } else {
            String::new()
        };

        let mut clauses = Vec::with_capacity(num_shards as usize + usize::from(include_nulls));
        for rem in 0..num_shards {
            let pred = dialect.hash_mod_predicate(&col_quoted, num_shards, rem);
            clauses.push(format!("{prefix}{pred}"));
        }
        if include_nulls {
            clauses.push(format!("{prefix}{col_quoted} IS NULL"));
        }
        Ok(clauses)
    }

    pub fn generate_time_shards(
        dialect: &dyn SqlDialect,
        column_name: &str,
        start_time_str: &str,
        end_time_str: &str,
        granularity: &str,
    ) -> MigratorResult<Vec<String>> {
        let clean_col = column_name.trim().trim_matches('"').trim_matches('`');
        if clean_col.is_empty() {
            return Err(MigratorError::Validation("时间分片字段名不能为空！".into()));
        }
        let col_quoted = dialect.quote_ident(clean_col);
        let start_dt = Self::parse_datetime(start_time_str)?;
        let end_dt = Self::parse_datetime(end_time_str)?;
        if end_dt <= start_dt {
            return Err(MigratorError::Validation(format!(
                "结束时间 ({end_time_str}) 必须大于开始时间 ({start_time_str})"
            )));
        }

        let gran = granularity.trim().to_uppercase();
        let mut clauses = Vec::new();
        let mut curr = start_dt;

        while curr < end_dt {
            let mut nxt = if gran == "MONTH" || gran == "按月" {
                let (y, m) = if curr.month() == 12 {
                    (curr.year() + 1, 1)
                } else {
                    (curr.year(), curr.month() + 1)
                };
                NaiveDate::from_ymd_opt(y, m, 1)
                    .and_then(|d| d.and_hms_opt(0, 0, 0))
                    .ok_or_else(|| MigratorError::Validation("时间步进溢出".into()))?
            } else if gran == "HOUR" || gran == "按小时" {
                curr + Duration::hours(1)
            } else {
                curr + Duration::days(1)
            };

            if nxt > end_dt {
                nxt = end_dt;
            }
            clauses.push(dialect.time_range_predicate(&col_quoted, &curr, &nxt));
            curr = nxt;
        }
        Ok(clauses)
    }

    pub fn parse_datetime(raw: &str) -> MigratorResult<NaiveDateTime> {
        let val = raw.trim();
        for fmt in [
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%d %H:%M",
            "%Y/%m/%d %H:%M:%S",
            "%Y/%m/%d %H:%M",
        ] {
            if let Ok(dt) = NaiveDateTime::parse_from_str(val, fmt) {
                return Ok(dt);
            }
        }
        for fmt in ["%Y-%m-%d", "%Y/%m/%d"] {
            if let Ok(d) = NaiveDate::parse_from_str(val, fmt) {
                if let Some(dt) = d.and_hms_opt(0, 0, 0) {
                    return Ok(dt);
                }
            }
        }
        Err(MigratorError::Validation(format!(
            "无法解析时间格式: '{val}'，请使用 YYYY-MM-DD 或 YYYY-MM-DD HH:MM:SS"
        )))
    }

    pub fn generate_numeric_shards_from_bounds(
        dialect: &dyn SqlDialect,
        column_name: &str,
        min_val: i128,
        max_val: i128,
        num_shards: u32,
        include_nulls: bool,
    ) -> MigratorResult<Vec<String>> {
        if num_shards == 0 {
            return Err(MigratorError::Validation("分片数量必须大于 0".into()));
        }
        if max_val < min_val {
            return Ok(vec!["1=1".to_string()]);
        }

        let clean_col = column_name.trim().trim_matches('"').trim_matches('`');
        let col_quoted = dialect.quote_ident(clean_col);
        let total_span = (max_val - min_val).saturating_add(1);
        let n = i128::from(num_shards);
        let step = ((total_span.saturating_add(n - 1)) / n).max(1);

        let mut clauses = Vec::new();
        let mut curr = min_val;
        let upper_limit = max_val.saturating_add(1);

        while curr < upper_limit {
            let nxt = upper_limit.min(curr.saturating_add(step));
            clauses.push(dialect.numeric_range_predicate(&col_quoted, curr, nxt));
            curr = nxt;
        }
        if include_nulls {
            clauses.push(format!("{col_quoted} IS NULL"));
        }
        Ok(clauses)
    }

    pub fn parse_custom_where_list(
        dialect: &dyn SqlDialect,
        raw_text: &str,
        auto_dist_col: &str,
        auto_dist_shards: u32,
    ) -> MigratorResult<Vec<String>> {
        let mut cleaned: Vec<String> = raw_text
            .lines()
            .map(|l| l.trim().trim_end_matches(';').trim())
            .filter(|l| !l.is_empty())
            .map(|line| {
                if line.len() >= 6 && line[..6].eq_ignore_ascii_case("WHERE ") {
                    line[6..].trim().to_string()
                } else {
                    line.to_string()
                }
            })
            .collect();

        if cleaned.is_empty() {
            cleaned.push("1=1".to_string());
        }

        if cleaned.len() == 1 && !auto_dist_col.trim().is_empty() && auto_dist_shards > 1 {
            return Self::generate_hash_mod_shards(
                dialect,
                auto_dist_col.trim(),
                auto_dist_shards,
                true,
                &cleaned[0],
            );
        }
        Ok(cleaned)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use migrator_model::DbKind;
    use migrator_type_system::GenericSqlDialect;
    use proptest::prelude::*;

    #[test]
    fn test_hash_mod_mysql_and_pg() {
        let pg = GenericSqlDialect::new(DbKind::Pg);
        let c = ShardingEngine::generate_hash_mod_shards(&pg, "user_id", 4, true, "status = 'OK'")
            .unwrap();
        assert_eq!(c.len(), 5);
        assert!(c[0].starts_with(
            "(status = 'OK') AND MOD(ABS(hashtext(\"user_id\"::text)::bigint), 4) = 0"
        ));
        assert_eq!(c[4], "(status = 'OK') AND \"user_id\" IS NULL");

        let my = GenericSqlDialect::new(DbKind::Mysql);
        let m = ShardingEngine::generate_hash_mod_shards(&my, "user_id", 4, false, "1=1").unwrap();
        assert_eq!(m.len(), 4);
        assert_eq!(m[3], "MOD(CRC32(CAST(`user_id` AS CHAR)), 4) = 3");
    }

    #[test]
    fn test_time_shards_monthly_calendar_boundaries() {
        let pg = GenericSqlDialect::new(DbKind::Pg);
        let c = ShardingEngine::generate_time_shards(
            &pg,
            "created_at",
            "2025-01-15 00:00:00",
            "2025-03-10 12:00:00",
            "按月",
        )
        .unwrap();
        assert_eq!(c.len(), 3);
        assert_eq!(
            c[0],
            "\"created_at\" >= '2025-01-15 00:00:00' AND \"created_at\" < '2025-02-01 00:00:00'"
        );
        assert_eq!(
            c[1],
            "\"created_at\" >= '2025-02-01 00:00:00' AND \"created_at\" < '2025-03-01 00:00:00'"
        );
        assert_eq!(
            c[2],
            "\"created_at\" >= '2025-03-01 00:00:00' AND \"created_at\" < '2025-03-10 12:00:00'"
        );
    }

    #[test]
    fn test_custom_where_auto_split_and_strip() {
        let pg = GenericSqlDialect::new(DbKind::Pg);
        let c =
            ShardingEngine::parse_custom_where_list(&pg, "WHERE dt = '2026-01-01';", "acct_id", 3)
                .unwrap();
        assert_eq!(c.len(), 4); // 3 buckets + NULL
        assert!(c[0].starts_with("(dt = '2026-01-01') AND "));
    }

    proptest! {
        #[test]
        fn prop_numeric_shards_cover_exact_interval_without_gaps(
            min_v in -10_000i128..10_000i128,
            span in 0i128..50_000i128,
            num_shards in 1u32..64u32
        ) {
            let max_v = min_v + span;
            let pg = GenericSqlDialect::new(DbKind::Pg);
            let clauses = ShardingEngine::generate_numeric_shards_from_bounds(
                &pg, "id", min_v, max_v, num_shards, false
            ).unwrap();
            prop_assert!(!clauses.is_empty());
            prop_assert!(clauses.len() <= num_shards as usize);

            // Parse intervals back and verify continuity [min_v, max_v + 1)
            let mut expected_start = min_v;
            for cl in &clauses {
                let parts: Vec<&str> = cl.split(" AND ").collect();
                let lo: i128 = parts[0].split(">= ").nth(1).unwrap().parse().unwrap();
                let hi: i128 = parts[1].split("< ").nth(1).unwrap().parse().unwrap();
                prop_assert_eq!(lo, expected_start);
                prop_assert!(hi > lo);
                expected_start = hi;
            }
            prop_assert_eq!(expected_start, max_v + 1);
        }
    }
}
