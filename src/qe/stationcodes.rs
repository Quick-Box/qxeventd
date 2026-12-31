use std::collections::{BTreeMap, BTreeSet};

use async_sqlite::rusqlite::{Connection, OptionalExtension, params};
use qxsql::{RecChng, RecOp, sql::record_from_slice};
use serde::{Deserialize, Serialize};

use crate::rpctype::RpcTypeStr;

/// Codes with a special role in the stage, the same as QuickEvent's `StationCodes`.
/// They are saved in the `config` table as one JSON value, empty ones are omitted.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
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
    #[serde(skip_serializing_if = "BTreeMap::is_empty", with = "string_keys")]
    pub alt: BTreeMap<i64, i64>,
}

impl RpcTypeStr for StationCodes {
    const RPC_TYPE_STR: &'static str = "{[i]|n:start,[i]|n:finish,[i]|n:check,[i]|n:radio,[i]|n:outOfOrder,{i}|n:alt}";
}

/// SHV Map has string keys only, like JSON object.
mod string_keys {
    use std::collections::BTreeMap;

    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(map: &BTreeMap<i64, i64>, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(map.iter().map(|(key, value)| (key.to_string(), value)))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<BTreeMap<i64, i64>, D::Error> {
        BTreeMap::<String, i64>::deserialize(deserializer)?.into_iter()
            .map(|(key, value)| Ok((key.parse().map_err(|_| D::Error::custom(format!("Invalid station code '{key}'")))?, value)))
            .collect()
    }
}

/// What a punch of a radio station means.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum PunchKind {
    Start,
    Finish,
    Check,
    /// Course code of the control.
    Control(i64),
}

impl StationCodes {
    /// The start, finish and check stations are configured by their codes, an alternative code is replaced by the course one.
    pub(crate) fn punch_kind(&self, station_code: i64) -> PunchKind {
        if self.start.contains(&station_code) {
            PunchKind::Start
        } else if self.finish.contains(&station_code) {
            PunchKind::Finish
        } else if self.check.contains(&station_code) {
            PunchKind::Check
        } else {
            PunchKind::Control(self.alt.get(&station_code).copied().unwrap_or(station_code))
        }
    }

    /// Checks the codes set by a client.
    pub(crate) fn validate(&self) -> Result<(), String> {
        let codes = [&self.start, &self.finish, &self.check, &self.radio, &self.out_of_order].into_iter().flatten()
            .chain(self.alt.iter().flat_map(|(station_code, course_code)| [station_code, course_code]));
        if let Some(code) = codes.into_iter().find(|code| **code <= 0) {
            return Err(format!("Invalid station code {code}"));
        }
        match self.alt.iter().find(|(station_code, course_code)| station_code == course_code) {
            Some((code, _)) => Err(format!("Code {code} is an alternative of itself")),
            None => Ok(()),
        }
    }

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
    fn punch_kinds() {
        let codes = StationCodes::parse(r#"{"start":[29],"finish":[2],"check":[5],"alt":{"131":31,"2":32}}"#);
        assert_eq!([29, 2, 5, 131, 31].map(|code| codes.punch_kind(code)),
            [PunchKind::Start, PunchKind::Finish, PunchKind::Check, PunchKind::Control(31), PunchKind::Control(31)]);
    }

    #[test]
    fn validation() {
        for (json, is_valid) in [
            (r#"{"radio":[31],"alt":{"131":31}}"#, true), ("{}", true),
            (r#"{"radio":[0]}"#, false), (r#"{"alt":{"-1":31}}"#, false), (r#"{"alt":{"31":31}}"#, false),
        ] {
            assert_eq!(serde_json::from_str::<StationCodes>(json).unwrap().validate().is_ok(), is_valid, "{json}");
        }
        for json in [r#"{"radios":[31]}"#, r#"{"alt":{"x":31}}"#, r#"{"radio":["x"]}"#] {
            assert!(serde_json::from_str::<StationCodes>(json).is_err(), "{json}");
        }
    }

    #[test]
    fn invalid_values_are_ignored() {
        for json in ["", "null", "[]", "{", r#"{"radio":31,"alt":[31]}"#, r#"{"radio":[0,-1,"x"],"alt":{"x":31,"131":0}}"#] {
            assert_eq!(StationCodes::parse(json), StationCodes::default(), "{json}");
        }
        assert_eq!(StationCodes::parse(r#"{"radio":["31"]}"#).radio, [31].into());
    }
}
