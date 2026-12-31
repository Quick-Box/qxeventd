use std::collections::{BTreeMap, BTreeSet};

use async_sqlite::rusqlite::{Connection, OptionalExtension, params};
use qxsql::{RecChng, RecOp, sql::record_from_slice};
use serde::Serialize;

/// Codes with a special role in the stage, the same as QuickEvent's `StationCodes`.
/// They are saved in the `config` table as one JSON value, empty ones are omitted.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StationCodes {
    /// Codes of the radio stations.
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub start: BTreeSet<i64>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub finish: BTreeSet<i64>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub check: BTreeSet<i64>,
    /// Course codes.
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub radio: BTreeSet<i64>,
    /// Controls which do not work, they need not be punched.
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub out_of_order: BTreeSet<i64>,
    /// Course code by the station code punched instead of it.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub alt: BTreeMap<i64, i64>,
}

impl StationCodes {
    pub(crate) fn config_key(stage: i64) -> String {
        format!("stage.{stage}.stationCodes")
    }

    /// Invalid values are ignored, like in QuickEvent.
    pub(crate) fn parse(json: &str) -> Self {
        use serde_json::Value;
        fn code(value: &Value) -> Option<i64> {
            value.as_i64().or_else(|| value.as_str()?.trim().parse().ok()).filter(|code| *code > 0)
        }
        let json = serde_json::from_str::<Value>(json).unwrap_or_default();
        let codes = |key: &str| json[key].as_array().into_iter().flatten().filter_map(code).collect();
        Self {
            start: codes("start"),
            finish: codes("finish"),
            check: codes("check"),
            radio: codes("radio"),
            out_of_order: codes("outOfOrder"),
            alt: json["alt"].as_object().into_iter().flatten()
                .filter_map(|(station_code, course_code)| Some((station_code.parse().ok().filter(|code| *code > 0)?, code(course_code)?)))
                .collect(),
        }
    }

    /// Station codes accepted instead of the course code.
    pub(crate) fn alt_codes(&self, course_code: i64) -> Vec<i64> {
        self.alt.iter().filter(|(_, code)| **code == course_code).map(|(station_code, _)| *station_code).collect()
    }

    pub(crate) fn load(conn: &Connection, stage: i64) -> anyhow::Result<Self> {
        let json: Option<Option<String>> = conn
            .query_row("SELECT CAST(cvalue AS TEXT) FROM config WHERE id = ?1", [Self::config_key(stage)], |row| row.get(0))
            .optional()?;
        Ok(json.flatten().map(|json| Self::parse(&json)).unwrap_or_default())
    }

    /// Returns the change to be signaled.
    pub(crate) fn save(&self, conn: &Connection, stage: i64) -> anyhow::Result<RecChng> {
        const CTYPE: &str = "QVariantMap";
        let key = Self::config_key(stage);
        let json = serde_json::to_string(self)?;
        let (op, record) = if conn.execute("UPDATE config SET cvalue = ?2, ctype = ?3 WHERE id = ?1", params![key, json, CTYPE])? > 0 {
            (RecOp::Update, record_from_slice(&[("cvalue", json.into()), ("ctype", CTYPE.into())]))
        } else {
            conn.execute("INSERT INTO config (id, cvalue, ctype) VALUES (?1, ?2, ?3)", params![key, json, CTYPE])?;
            (RecOp::Insert, record_from_slice(&[("id", key.as_str().into()), ("cvalue", json.into()), ("ctype", CTYPE.into())]))
        };
        Ok(RecChng { table: "config".to_string(), id: key.into(), record: Some(record), op, issuer: None })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_round_trip() {
        const JSON: &str = r#"{"start":[29],"finish":[2,3],"check":[5],"radio":[31],"outOfOrder":[40],"alt":{"131":31,"132":31}}"#;
        let codes = StationCodes::parse(JSON);
        assert_eq!(codes.alt_codes(31), [131, 132]);
        assert!(codes.alt_codes(131).is_empty());
        assert_eq!(serde_json::to_string(&codes).unwrap(), JSON);
        assert_eq!(serde_json::to_string(&StationCodes::default()).unwrap(), "{}");
    }

    #[test]
    fn invalid_values_are_ignored() {
        for json in ["", "null", "[]", "{", r#"{"radio":31,"alt":[31]}"#, r#"{"radio":[0,-1,"x"],"alt":{"x":31,"131":0}}"#] {
            assert_eq!(StationCodes::parse(json), StationCodes::default(), "{json}");
        }
        assert_eq!(StationCodes::parse(r#"{"radio":["31"]}"#).radio, [31].into());
    }
}
