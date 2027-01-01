use chrono::{DateTime, FixedOffset};
use qxsql::{QxSqlApi, QxSqlApiRecChng, sql::{DbValue, record_from_slice}};
use shvclient::{ClientCommandSender, clientnode::{META_METHOD_DIR, META_METHOD_LS, Method, RequestHandlerResult, err_unresolved_request}};
use shvproto::{RpcValue, Value};
use shvrpc::{RpcMessage, metamethod::{AccessLevel, Flags, MetaMethod}};

use super::{EventConfig, StationCodes, KEY_COUNTRY, KEY_CURRENT_STAGE, KEY_DATE, KEY_DIRECTOR, KEY_MAIN_REFEREE, KEY_NAME, KEY_PLACE, KEY_STAGE_COUNT, KEY_TIME, normalize_date, normalize_time, stage_start_date_time_key};
use crate::eventctlnode::sanitize_user_id;
use crate::eventsqlapi::LocalEventSqlApi;
use crate::remotedbsqlapi::RemoteEventSqlApi;
use crate::rpctype::RpcTypeStr;
use crate::rpcvalueext::RpcValueExt;
use crate::{anyhow_to_rpc_error, split_first_fragment, str_to_rpc_error};
use crate::state::{EventDbMode, EventId, EventRecordChange, SharedAppState, State};

pub(crate) const METH_GET: &str = "get";
pub(crate) const METH_SET: &str = "set";
const SIG_CHNG: &str = "chng";

const EVENT_FIELDS: &[&str] = &["name", "place", "country", "stageCount", "currentStage", "date", "time", "director", "mainReferee", "stages"];
const STAGE_FIELDS: &[&str] = &["startDateTime", "stationCodes"];

const DIR_NODE_METHODS: &[MetaMethod] = &[META_METHOD_DIR, META_METHOD_LS];
pub(crate) const ROOT_NODE_METHODS: &[MetaMethod] = &[
    META_METHOD_DIR,
    META_METHOD_LS,
    MetaMethod::new_static(METH_GET, Flags::IsGetter, AccessLevel::Read, "", EventConfig::RPC_TYPE_STR, &[(SIG_CHNG, Some(EventConfig::RPC_TYPE_STR))], ""),
];

macro_rules! value_node_methods {
    ($type:expr) => {
        &[
            META_METHOD_DIR,
            META_METHOD_LS,
            MetaMethod::new_static(
                METH_GET, Flags::IsGetter, AccessLevel::Read, "", $type, &[(SIG_CHNG, Some($type))], "",
            ),
            MetaMethod::new_static(
                METH_SET, Flags::IsSetter.union(Flags::UserIDRequired), AccessLevel::Write, $type, "", &[], "",
            ),
        ]
    };
}
pub(crate) const STRING_NODE_METHODS: &[MetaMethod] = value_node_methods!("s");
const INT_NODE_METHODS: &[MetaMethod] = value_node_methods!("i");
const DATETIME_NODE_METHODS: &[MetaMethod] = value_node_methods!("t");
const STATION_CODES_NODE_METHODS: &[MetaMethod] = value_node_methods!(StationCodes::RPC_TYPE_STR);

#[derive(Debug, Clone, Copy)]
enum ValueType {
    String,
    Int,
    DateTime,
    StationCodes,
}

/// Node of the [`EventConfig`] tree.
#[derive(Debug, Clone, Copy)]
enum ConfigNode {
    Root,
    Name,
    Place,
    Country,
    StageCount,
    CurrentStage,
    Date,
    Time,
    Director,
    MainReferee,
    Stages,
    Stage,
    StageStartDateTime(usize),
    StageStationCodes(usize),
}

impl ConfigNode {
    /// `None` if the path does not exist, stages are numbered from 1 to `stage_count`.
    fn from_path(path: &str, config: &EventConfig) -> Option<Self> {
        let (field, rest) = split_first_fragment(path, '/');
        let node = match field {
            "" => Self::Root,
            "name" => Self::Name,
            "place" => Self::Place,
            "country" => Self::Country,
            "stageCount" => Self::StageCount,
            "currentStage" => Self::CurrentStage,
            "date" => Self::Date,
            "time" => Self::Time,
            "director" => Self::Director,
            "mainReferee" => Self::MainReferee,
            "stages" => {
                let (stage, rest) = split_first_fragment(rest, '/');
                if stage.is_empty() {
                    Self::Stages
                } else {
                    let stage = stage.parse::<usize>().ok().filter(|&stage| config.stage(stage).is_some())?;
                    return match rest {
                        "" => Some(Self::Stage),
                        "startDateTime" => Some(Self::StageStartDateTime(stage)),
                        "stationCodes" => Some(Self::StageStationCodes(stage)),
                        _ => None,
                    };
                }
            }
            _ => return None,
        };
        rest.is_empty().then_some(node)
    }

    /// The value node of the `config` table key with its path, `None` if the key is not in the tree.
    fn from_config_key(key: &str, config: &EventConfig) -> Option<(Self, String)> {
        let path = if key == KEY_CURRENT_STAGE {
            "currentStage".to_string()
        } else if let Some(field) = key.strip_prefix("event.") {
            field.to_string()
        } else {
            format!("stages/{}", key.strip_prefix("stage.")?.replace('.', "/"))
        };
        let node = Self::from_path(&path, config)?;
        node.value_type().map(|_| (node, path))
    }

    /// Type of the value in the `config` table of QuickEvent.
    fn quickevent_type(self) -> &'static str {
        match self {
            Self::StageCount | Self::CurrentStage => "int",
            Self::Date => "QDate",
            Self::Time => "QTime",
            Self::StageStartDateTime(_) => "QDateTime",
            Self::StageStationCodes(_) => "QVariantMap",
            _ => "QString",
        }
    }

    fn value_type(self) -> Option<ValueType> {
        match self {
            Self::Root | Self::Stages | Self::Stage => None,
            Self::Name | Self::Place | Self::Country | Self::Date | Self::Time | Self::Director | Self::MainReferee => Some(ValueType::String),
            Self::StageCount | Self::CurrentStage => Some(ValueType::Int),
            Self::StageStartDateTime(_) => Some(ValueType::DateTime),
            Self::StageStationCodes(_) => Some(ValueType::StationCodes),
        }
    }

    fn methods(self) -> &'static [MetaMethod] {
        if matches!(self, Self::Root) {
            ROOT_NODE_METHODS
        } else {
            match self.value_type() {
                None => DIR_NODE_METHODS,
                Some(ValueType::String) => STRING_NODE_METHODS,
                Some(ValueType::Int) => INT_NODE_METHODS,
                Some(ValueType::DateTime) => DATETIME_NODE_METHODS,
                Some(ValueType::StationCodes) => STATION_CODES_NODE_METHODS,
            }
        }
    }

    fn children(self, config: &EventConfig) -> Vec<String> {
        match self {
            Self::Root => EVENT_FIELDS.iter().map(|f| f.to_string()).collect(),
            Self::Stages => (1..=config.stages.len()).map(|stage| stage.to_string()).collect(),
            Self::Stage => STAGE_FIELDS.iter().map(|f| f.to_string()).collect(),
            _ => vec![],
        }
    }

    fn get(self, config: &EventConfig) -> RpcValue {
        let datetime = |dt: &DateTime<FixedOffset>| RpcValue::from(shvproto::DateTime::from_datetime(dt));
        match self {
            Self::Root => config.to_rpcvalue(),
            Self::Stages | Self::Stage => RpcValue::null(),
            Self::Name => config.name.as_str().into(),
            Self::Place => config.place.as_str().into(),
            Self::Country => config.country.as_str().into(),
            Self::StageCount => (config.stage_count as i64).into(),
            Self::CurrentStage => (config.current_stage as i64).into(),
            Self::Date => config.date.as_str().into(),
            Self::Time => config.time.as_str().into(),
            Self::Director => config.director.as_str().into(),
            Self::MainReferee => config.main_referee.as_str().into(),
            Self::StageStartDateTime(stage) => config.stage(stage).map_or_else(RpcValue::null, |s| datetime(&s.start_date_time)),
            Self::StageStationCodes(stage) => config.stage(stage).map_or_else(RpcValue::null, |s| s.station_codes.to_rpcvalue()),
        }
    }

    /// Change of the event record keeping a copy of the node value, `None` if the value is in the config only
    /// or it is not set. Only the place can be cleared, like in the import of the event DB.
    fn event_record_change(self, config: &EventConfig) -> Option<EventRecordChange> {
        let mut change = EventRecordChange::default();
        match self {
            Self::Name if !config.name.is_empty() => change.name = Some(config.name.clone()),
            Self::Place => change.place = Some(config.place.clone()),
            Self::StageCount => change.stage_count = Some(config.stage_count as i64),
            Self::Date if !config.date.is_empty() => change.date = Some(config.date.clone()),
            Self::Time if !config.time.is_empty() => change.time = Some(config.time.clone()),
            _ => return None,
        }
        Some(change)
    }

    /// Config table `(key, value)` to be written for `value`, it must be of the node value type.
    fn config_value(self, value: &RpcValue) -> Result<(String, String), String> {
        let string = || match &value.value {
            Value::String(s) => Ok(s.to_string()),
            _ => Err(format!("String expected, got: {}", value.type_name())),
        };
        let int = || match &value.value {
            Value::Int(i) if *i >= 0 => Ok(i.to_string()),
            Value::UInt(i) => Ok(i.to_string()),
            _ => Err(format!("Non-negative Int expected, got: {}", value.to_cpon())),
        };
        let datetime = || match &value.value {
            Value::DateTime(dt) => Ok(dt.to_chrono_datetime()),
            _ => Err(format!("DateTime expected, got: {}", value.type_name())),
        };
        let one = |key: &str, value: String| (key.to_string(), value);
        Ok(match self {
            Self::Root | Self::Stages | Self::Stage => return Err("Node has no value".to_string()),
            Self::Name => one(KEY_NAME, string()?),
            Self::Place => one(KEY_PLACE, string()?),
            Self::Country => one(KEY_COUNTRY, string()?),
            Self::StageCount => {
                let count = int()?;
                if count == "0" {
                    return Err("Stage count must be at least 1".to_string());
                }
                one(KEY_STAGE_COUNT, count)
            }
            Self::CurrentStage => one(KEY_CURRENT_STAGE, int()?),
            Self::Date => one(KEY_DATE, normalize_date(&string()?).ok_or("Date YYYY-MM-DD expected")?),
            Self::Time => one(KEY_TIME, normalize_time(&string()?).ok_or("Time HH:MM[:SS] expected")?),
            Self::Director => one(KEY_DIRECTOR, string()?),
            Self::MainReferee => one(KEY_MAIN_REFEREE, string()?),
            Self::StageStartDateTime(stage) => one(&stage_start_date_time_key(stage), datetime()?.to_rfc3339()),
            Self::StageStationCodes(stage) => {
                let codes = shvproto::from_rpcvalue::<StationCodes>(value).map_err(|err| format!("Station codes expected: {err}"))?;
                codes.validate()?;
                one(&StationCodes::config_key(stage as i64), serde_json::to_string(&codes).map_err(|err| err.to_string())?)
            }
        })
    }
}

/// Inserts or updates the event `config` table value of `key` and emits `recchng`.
/// Returns `false` without writing if the stored value is the same already.
async fn set_config_value(sql_api: &LocalEventSqlApi, key: &str, value: &str, issuer: Option<String>) -> anyhow::Result<bool> {
    let result = sql_api.query("SELECT CAST(cvalue AS TEXT) AS cvalue FROM config WHERE id = :id", Some(&record_from_slice(&[("id", key.into())]))).await?;
    match result.rows.first() {
        None => {
            let record = record_from_slice(&[("id", key.into()), ("cvalue", value.into())]);
            sql_api.create_record_with_recchng("config", &record, issuer).await?;
        }
        Some(row) if row.first().and_then(DbValue::as_str) == Some(value) => return Ok(false),
        Some(_) => {
            let record = record_from_slice(&[("cvalue", value.into())]);
            sql_api.update_record_with_recchng("config", key.into(), &record, issuer).await?;
        }
    }
    Ok(true)
}

/// Sets the current stage in the event DB in Master or Replica DB mode, returns `false` if it is set already.
/// QuickEvent is not asked to change its stage in the latter one, it is the caller telling the replica its stage.
pub(crate) async fn set_current_stage(app_state: &SharedAppState, event_id: EventId, stage: &RpcValue, issuer: Option<String>, client_cmd_tx: &ClientCommandSender) -> anyhow::Result<bool> {
    let db_mode = app_state.event_db_mode(event_id).await?;
    if !matches!(db_mode, EventDbMode::Master | EventDbMode::Replica) {
        anyhow::bail!("Current stage can be set only in Master or Replica DB mode, current mode: {db_mode:?}");
    }
    let (key, value) = ConfigNode::CurrentStage.config_value(stage).map_err(anyhow::Error::msg)?;
    let sql_api = LocalEventSqlApi::new(event_id, app_state.clone(), client_cmd_tx.clone());
    let (stage_count, _) = EventConfig::load_stages(&sql_api).await?;
    if !value.parse().is_ok_and(|stage: usize| (1..=stage_count).contains(&stage)) {
        anyhow::bail!("Stage {value} does not exist, stage count: {stage_count}");
    }
    let is_changed = set_config_value(&sql_api, &key, &value, issuer).await?;
    if is_changed {
        config_value_changed(app_state, event_id, &key, client_cmd_tx).await?;
    }
    Ok(is_changed)
}

/// Inserts or updates the `config` table value of `key` in QuickEvent, which has the master DB in Replica DB mode.
/// The replica is updated by the `recchng` QuickEvent emits then, see [`config_value_changed`].
async fn set_remote_config_value(sql_api: &RemoteEventSqlApi, key: &str, value: &str, quickevent_type: &str, issuer: Option<String>) -> anyhow::Result<()> {
    let record = record_from_slice(&[("cvalue", value.into())]);
    if !sql_api.update_record("config", key.into(), &record, issuer.clone()).await? {
        let record = record_from_slice(&[("id", key.into()), ("cvalue", value.into()), ("ctype", quickevent_type.into())]);
        sql_api.create_record("config", &record, issuer).await?;
    }
    Ok(())
}

/// Emits `chng` signals of the value changed in the local `config` table and updates the event record, if it has the value too.
pub(crate) async fn config_value_changed(app_state: &SharedAppState, event_id: EventId, key: &str, client_cmd_tx: &ClientCommandSender) -> anyhow::Result<()> {
    let sql_api = LocalEventSqlApi::new(event_id, app_state.clone(), client_cmd_tx.clone());
    // the whole config, other values can depend on the changed one, stages on stageCount for example
    let config = EventConfig::load(&sql_api).await?;
    let Some((node, path)) = ConfigNode::from_config_key(key, &config) else {
        return Ok(());
    };
    let config_path = format!("eventctl/{event_id}/config");
    client_cmd_tx.send_message(RpcMessage::new_signal(format!("{config_path}/{path}"), SIG_CHNG).with_param(node.get(&config)))?;
    client_cmd_tx.send_message(RpcMessage::new_signal(&config_path, SIG_CHNG).with_param(config.to_rpcvalue()))?;
    if let Some(change) = node.event_record_change(&config) {
        State::update_event_record_from_config(app_state, event_id, change, client_cmd_tx).await
            .map_err(|err| anyhow::anyhow!("Event config set, but the event record update failed: {err}"))?;
    }
    Ok(())
}

/// [`EventConfig`] exposed as a node tree, `stages/<n>` is the stage `n` config.
/// Values can be set in [`EventDbMode::Master`] and [`EventDbMode::Replica`] DB mode, in QuickEvent in the latter one,
/// except the current stage, QuickEvent assigns the cards being read to it.
/// The event record is updated with those it has too.
pub(crate) async fn resolve_event_config_request(rq: RpcMessage, event_id: EventId, path: String, app_state: SharedAppState, client_cmd_tx: ClientCommandSender) -> RequestHandlerResult {
    let sql_api = LocalEventSqlApi::new(event_id, app_state.clone(), client_cmd_tx.clone());
    let config = match EventConfig::load(&sql_api).await {
        Ok(config) => config,
        Err(err) => {
            log::warn!("Cannot load event {event_id} config: {err}");
            return err_unresolved_request();
        }
    };
    let Some(node) = ConfigNode::from_path(&path, &config) else {
        return err_unresolved_request();
    };
    let methods = node.methods();

    match Method::from_request(&rq) {
        Method::Dir(dir) => dir.resolve(methods),
        Method::Ls(ls) => ls.resolve(methods, async move || Ok(node.children(&config))),
        Method::Other(m) => {
            let method = m.method();
            if node.value_type().is_none()
                && !(matches!(node, ConfigNode::Root) && method == METH_GET)
            {
                return err_unresolved_request();
            }
            match method {
                METH_GET => m.resolve(methods, async move || Ok(node.get(&config))),
                METH_SET => {
                    let issuer = sanitize_user_id(&rq).map(str::to_owned);
                    m.resolve(methods, async move || {
                        let db_mode = app_state.event_db_mode(event_id).await.map_err(anyhow_to_rpc_error)?;
                        if !matches!(db_mode, EventDbMode::Master | EventDbMode::Replica) {
                            return Err(str_to_rpc_error(&format!("Event config can be set only in Master or Replica DB mode, current mode: {db_mode:?}")));
                        }
                        let (key, value) = node.config_value(rq.param().unwrap_or_default())
                            .map_err(|err| str_to_rpc_error(&err))?;
                        if db_mode == EventDbMode::Replica {
                            if matches!(node, ConfigNode::CurrentStage) {
                                return Err(str_to_rpc_error("Current stage can be set only in QuickEvent in Replica DB mode"));
                            }
                            let remote_api = RemoteEventSqlApi::new(event_id, client_cmd_tx);
                            set_remote_config_value(&remote_api, &key, &value, node.quickevent_type(), issuer).await.map_err(anyhow_to_rpc_error)?;
                            return Ok(RpcValue::null());
                        }
                        if set_config_value(&sql_api, &key, &value, issuer).await.map_err(anyhow_to_rpc_error)? {
                            config_value_changed(&app_state, event_id, &key, &client_cmd_tx).await.map_err(anyhow_to_rpc_error)?;
                        }
                        Ok(RpcValue::null())
                    })
                }
                _ => err_unresolved_request(),
            }
        }
    }
}
