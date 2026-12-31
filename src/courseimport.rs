//! Import of courses from the IOF XML 3.0 `CourseData` or the courses TXT exported by OCAD.
//!
//! Data are stored the same way as QuickEvent does it, see `ClassesPlugin::createCourses()` there.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use anyhow::{Context, anyhow, bail};
use async_sqlite::rusqlite::{Connection, OptionalExtension, params};
use qxsql::{DbValue, RecChng, RecOp, sql::record_from_slice};
use roxmltree::Node;
use serde::{Deserialize, Serialize};

use crate::orisimport::{child, child_text, children, non_empty, parse_iof_xml};
use crate::qe::{Discipline, KEY_DISCIPLINE_ID, StationCodes};
use crate::rpctype::RpcTypeStr;

/// QuickEvent's `CodeDef`: S1 is 11, F1 is 901.
const START_PUNCH_CODE: i64 = 10;
const FINISH_PUNCH_CODE: i64 = 900;
const PUNCH_CODE_MIN: i64 = 30;

/// Param of `importCoursesOcadIofXml3`
#[derive(Debug, Clone, Serialize, Deserialize, RpcTypeStr)]
pub(crate) struct ImportCoursesParams {
    pub stage_id: i64,
    /// IOF XML 3.0 `CourseData`
    pub iof_xml: String,
}

/// Param of `importCoursesOcadTxt`
#[derive(Debug, Clone, Serialize, Deserialize, RpcTypeStr)]
pub(crate) struct ImportCoursesTxtParams {
    pub stage_id: i64,
    /// See [`ocad_txt_to_iof_xml`]
    pub txt: String,
}

/// Result of `importCoursesOcadIofXml3` and `importCoursesOcadTxt`, the names tell what the organizer has to fix by hand.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize, RpcTypeStr)]
pub(crate) struct ImportCoursesResult {
    pub course_count: i64,
    /// Classes in the file which are not in the stage
    pub unknown_classes: Vec<String>,
    /// Classes of the stage which have no course now
    pub classes_without_course: Vec<String>,
    /// Classes with forked courses, a class can have only one course, so these have none.
    pub forked_classes: Vec<String>,
    /// Courses with controls in any order, which are checked in the order they have in the file.
    pub random_order_courses: Vec<String>,
    /// Number of the course assignments to single persons, which are not imported.
    pub ignored_person_assignments: i64,
    /// Courses assigned to single runs which are not in the file, the runs have the class course now.
    pub missing_run_courses: Vec<String>,
}

#[derive(Debug, Default, PartialEq)]
pub(crate) struct CourseData {
    controls: BTreeMap<i64, Control>,
    /// Sorted by name
    courses: BTreeMap<String, Course>,
    person_assignment_count: usize,
}

#[derive(Debug, Default, Clone, PartialEq)]
struct Control {
    /// Codes punched instead of the control code
    alt_codes: BTreeSet<i64>,
    position: Position,
}

#[derive(Debug, Default, Clone, Copy, PartialEq)]
struct Position {
    longitude: Option<f64>,
    latitude: Option<f64>,
}

#[derive(Debug, Default, PartialEq)]
struct Course {
    length: i64,
    climb: i64,
    codes: Vec<i64>,
    has_random_order: bool,
    /// As they are in the file, they can be combined, see [`split_class_name`].
    classes: Vec<String>,
}

impl CourseData {
    pub fn parse(xml: &str, stage_id: i64) -> anyhow::Result<Self> {
        let doc = parse_iof_xml(xml.trim_start_matches('\u{feff}'), "CourseData")?;
        let races = children(doc.root_element(), "RaceCourseData").collect::<Vec<_>>();
        let race = match races.as_slice() {
            [] => bail!("There are no courses in the file"),
            [race] => *race,
            races => *races.iter()
                .find(|race| race.attribute("raceNumber").and_then(|number| number.trim().parse().ok()) == Some(stage_id))
                .with_context(|| format!("The file has more races, but none for stage {stage_id}"))?,
        };

        if children(race, "TeamCourseAssignment").next().is_some()
            || children(race, "ClassCourseAssignment").any(|assignment| child(assignment, "AllowedOnLeg").is_some()) {
            bail!("Import of relay courses is not supported");
        }

        let mut data = Self::default();
        // type and position by ID, only a control which is not punched can be without the ID
        let mut defined = HashMap::new();
        for control in children(race, "Control") {
            let Some(id) = child_text(control, "Id") else { continue };
            let position = child(control, "Position");
            let coordinate = |name: &str| position.and_then(|position| position.attribute(name)?.trim().parse::<f64>().ok());
            defined.insert(id, (control.attribute("type"), Position { longitude: coordinate("lng"), latitude: coordinate("lat") }));
        }
        let mut used_ids = HashSet::new();
        for node in children(race, "Course") {
            let name = normalize_name(child_text(node, "Name").context("Course has no name")?);
            let mut codes = vec![];
            for course_control in children(node, "CourseControl") {
                // more controls are alternatives, one of them has to be punched
                let mut alternatives = vec![];
                for id in children(course_control, "Control").filter_map(|control| non_empty(control.text())) {
                    let (defined_type, position) = match defined.get(id) {
                        Some(control) => *control,
                        // the codes are defined by the courses if the file has no list of controls
                        None if defined.is_empty() => Default::default(),
                        None => bail!("Course {name} has control {id}, which is not defined in the file"),
                    };
                    used_ids.insert(id);
                    let control_type = course_control.attribute("type").or(defined_type);
                    if matches!(control_type, Some("CrossingPoint" | "EndOfMarkedRoute")) {
                        continue;
                    }
                    alternatives.push((parse_code(id, control_type).with_context(|| format!("Course {name}"))?, position));
                }
                let Some(&(code, position)) = alternatives.first() else { continue };
                let alt_codes = alternatives.iter().map(|(alt_code, _)| *alt_code).filter(|alt_code| *alt_code != code).collect::<BTreeSet<_>>();
                // the alternative codes belong to the control, not to the course
                let control = Control { alt_codes, position };
                if data.controls.get(&code).is_some_and(|other| other.alt_codes != control.alt_codes) {
                    bail!("Control {code} has different alternative codes in the courses");
                }
                data.controls.insert(code, control);
                codes.push(code);
            }
            let has_random_order = children(node, "CourseControl").any(|control| matches!(control.attribute("randomOrder"), Some("true" | "1")));
            let course = Course { length: meters(node, "Length"), climb: meters(node, "Climb"), codes, has_random_order, classes: vec![] };
            if data.courses.insert(name.clone(), course).is_some() {
                bail!("There are more courses named {name}");
            }
        }
        let mut course_code_by_alt = HashMap::new();
        for (code, control) in &data.controls {
            for alt_code in &control.alt_codes {
                if let Some(other) = course_code_by_alt.insert(*alt_code, *code) {
                    bail!("Code {alt_code} is an alternative of more controls, {other} and {code}");
                }
            }
        }
        if data.courses.is_empty() {
            bail!("There are no courses in the file");
        }
        for (id, (control_type, position)) in defined {
            if !used_ids.contains(id) && !matches!(control_type, Some("CrossingPoint" | "EndOfMarkedRoute")) {
                data.controls.entry(parse_code(id, control_type)?).or_insert(Control { position, ..Default::default() });
            }
        }

        let mut families = HashMap::<&str, Vec<String>>::new();
        for node in children(race, "Course") {
            if let (Some(family), Some(name)) = (child_text(node, "CourseFamily"), child_text(node, "Name")) {
                families.entry(family).or_default().push(normalize_name(name));
            }
        }
        for assignment in children(race, "ClassCourseAssignment") {
            let class = child_text(assignment, "ClassName").context("Class course assignment has no class name")?;
            // the course is given by its name, or it is any of the family
            let names = match (child_text(assignment, "CourseName"), child_text(assignment, "CourseFamily")) {
                (Some(name), _) => vec![normalize_name(name)],
                (None, Some(family)) => families.get(family)
                    .with_context(|| format!("Class {class} has course family {family}, which is not in the file"))?.clone(),
                (None, None) => continue,
            };
            for name in names {
                data.courses.get_mut(&name)
                    .ok_or_else(|| anyhow!("Class {class} has course {name}, which is not in the file"))?
                    .classes.push(class.to_string());
            }
        }
        data.person_assignment_count = children(race, "PersonCourseAssignment").count();
        // a course without classes is named by them, unless it can be assigned to persons
        if data.person_assignment_count == 0 {
            for (name, course) in &mut data.courses {
                if course.classes.is_empty() {
                    course.classes.push(name.clone());
                }
            }
        }
        Ok(data)
    }

    /// Replaces the courses of the stage, `conn` should be in a transaction.
    /// The classes are created if the event has none, otherwise only the classes known are assigned.
    pub fn write_to_event_db(&self, conn: &Connection, stage_id: i64) -> anyhow::Result<(ImportCoursesResult, Vec<RecChng>)> {
        let config_int = |key: &str| -> anyhow::Result<Option<i64>> {
            let value: Option<Option<String>> = conn.query_row("SELECT CAST(cvalue AS TEXT) FROM config WHERE id = ?1", [key], |row| row.get(0)).optional()?;
            Ok(value.flatten().and_then(|value| value.trim().parse().ok()))
        };
        let discipline = config_int(KEY_DISCIPLINE_ID)?.and_then(Discipline::from_id);
        // relay courses are assigned to legs
        if discipline.is_some_and(Discipline::is_relays) {
            bail!("Import of relay courses is not supported");
        }
        let stage_count = config_int("event.stageCount")?.unwrap_or(1).max(1);
        if !(1..=stage_count).contains(&stage_id) {
            bail!("The event has no stage {stage_id}");
        }

        let mut changes = vec![];
        self.create_classes_if_none(conn, stage_count, &mut changes)?;

        // classdefs ID by class name
        let classdefs = conn.prepare("SELECT classes.name, classdefs.id FROM classes INNER JOIN classdefs ON classdefs.classId = classes.id WHERE classdefs.stageId = ?1 AND classes.name IS NOT NULL")?
            .query_map([stage_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<BTreeMap<String, i64>, _>>()?;
        let run_courses = conn.prepare("SELECT runs.id, courses.name FROM runs INNER JOIN courses ON courses.id = runs.courseId WHERE runs.stageId = ?1")?
            .query_map([stage_id], |row| Ok((row.get(0)?, row.get::<_, Option<String>>(1)?.unwrap_or_default())))?
            .collect::<Result<Vec<(i64, String)>, _>>()?;
        delete_stage_courses(conn, stage_id, &mut changes)?;
        self.write_alt_codes(conn, stage_id, &mut changes)?;

        let mut code_ids = HashMap::new();
        let mut insert_code = conn.prepare("INSERT INTO codes (code, longitude, latitude, note) VALUES (?1, ?2, ?3, ?4)")?;
        for (code, Control { position, .. }) in &self.controls {
            let id = insert_code.insert(params![code, position.longitude, position.latitude, format!("E{stage_id}")])?;
            code_ids.insert(*code, id);
        }

        let mut result = ImportCoursesResult { course_count: self.courses.len() as i64, ignored_person_assignments: self.person_assignment_count as i64, ..Default::default() };
        // the order does not matter in a free order event
        if discipline != Some(Discipline::FreeOrder) {
            result.random_order_courses = self.courses.iter().filter(|(_, course)| course.has_random_order).map(|(name, _)| name.clone()).collect();
        }
        let mut unknown_classes = BTreeSet::new();
        let mut course_ids = HashMap::new();
        let mut class_courses = BTreeMap::<String, BTreeSet<i64>>::new();
        let mut insert_course = conn.prepare("INSERT INTO courses (name, length, climb, note) VALUES (?1, ?2, ?3, ?4)")?;
        let mut insert_course_code = conn.prepare("INSERT INTO coursecodes (courseId, position, codeId) VALUES (?1, ?2, ?3)")?;
        for (name, course) in &self.courses {
            let classes = course.classes.iter()
                .flat_map(|class| split_class_name(class, |name| classdefs.contains_key(name)))
                .collect::<Vec<_>>();
            let note = format!("{}{}", note_prefix(stage_id), classes.join(","));
            let course_id = insert_course.insert(params![name, course.length, course.climb, note])?;
            course_ids.insert(name.as_str(), course_id);
            changes.push(rec_chng("courses", course_id, RecOp::Insert, &[("name", name.as_str().into())]));
            // the start has position 0, so the first control has 1
            let mut position = 0;
            for code in &course.codes {
                if *code >= PUNCH_CODE_MIN {
                    position += 1;
                }
                insert_course_code.execute(params![course_id, position, code_ids[code]])?;
            }
            for class in classes {
                if classdefs.contains_key(&class) {
                    class_courses.entry(class).or_default().insert(course_id);
                } else {
                    unknown_classes.insert(class);
                }
            }
        }
        result.unknown_classes = unknown_classes.into_iter().collect();
        for (class, classdef_id) in &classdefs {
            let courses = class_courses.remove(class).unwrap_or_default();
            // a wrong fork would make the runners mispunched
            let course_id = if courses.len() == 1 { courses.first().copied() } else { None };
            conn.execute("UPDATE classdefs SET courseId = ?1 WHERE id = ?2", params![course_id, classdef_id])?;
            changes.push(rec_chng("classdefs", *classdef_id, RecOp::Update, &[("courseid", course_id.map_or(DbValue::Null, DbValue::from))]));
            if courses.len() > 1 {
                result.forked_classes.push(class.clone());
            } else if course_id.is_none() {
                result.classes_without_course.push(class.clone());
            }
        }

        let mut missing = BTreeSet::new();
        for (run_id, name) in run_courses {
            match course_ids.get(name.as_str()) {
                Some(course_id) => {
                    conn.execute("UPDATE runs SET courseId = ?1 WHERE id = ?2", params![course_id, run_id])?;
                }
                None => {
                    missing.insert(name);
                }
            }
        }
        result.missing_run_courses = missing.into_iter().collect();
        Ok((result, changes))
    }

    /// Adds the alternative codes to the stage config, those set there for other controls are kept.
    /// The start and finish ones are not punched by their code, they have none.
    fn write_alt_codes(&self, conn: &Connection, stage_id: i64, changes: &mut Vec<RecChng>) -> anyhow::Result<()> {
        let original = StationCodes::load(conn, stage_id)?;
        let mut station_codes = original.clone();
        for (code, control) in &self.controls {
            if !control.alt_codes.is_empty() && (PUNCH_CODE_MIN..FINISH_PUNCH_CODE).contains(code) {
                station_codes.alt.retain(|_, course_code| course_code != code);
                station_codes.alt.extend(control.alt_codes.iter().map(|alt_code| (*alt_code, *code)));
            }
        }
        if station_codes != original {
            changes.push(station_codes.save(conn, stage_id)?);
        }
        Ok(())
    }

    fn create_classes_if_none(&self, conn: &Connection, stage_count: i64, changes: &mut Vec<RecChng>) -> anyhow::Result<()> {
        if conn.query_row("SELECT EXISTS (SELECT 1 FROM classes)", [], |row| row.get(0))? {
            return Ok(());
        }
        let names = self.courses.values()
            .flat_map(|course| &course.classes)
            .flat_map(|class| split_class_name(class, |name| !name.contains(['+', ',', ';'])))
            .collect::<BTreeSet<_>>();
        let mut insert_class = conn.prepare("INSERT INTO classes (name) VALUES (?1)")?;
        let mut insert_classdef = conn.prepare("INSERT INTO classdefs (classId, stageId) VALUES (?1, ?2)")?;
        for name in names {
            let class_id = insert_class.insert([&name])?;
            changes.push(rec_chng("classes", class_id, RecOp::Insert, &[("name", name.into())]));
            for stage_id in 1..=stage_count {
                insert_classdef.execute([class_id, stage_id])?;
            }
        }
        Ok(())
    }
}

/// Note of the imported courses starts with it, QuickEvent does the same.
fn note_prefix(stage_id: i64) -> String {
    format!("E{stage_id} ")
}

/// Deletes the courses of the stage with their codes, except those used in another stage.
fn delete_stage_courses(conn: &Connection, stage_id: i64, changes: &mut Vec<RecChng>) -> anyhow::Result<()> {
    // the imported courses, which are not assigned to any class, are found by the note
    let course_ids = conn.prepare(
        "SELECT id FROM courses
         WHERE id IN (SELECT courseId FROM classdefs WHERE stageId = ?1)
            OR id IN (SELECT courseId FROM runs WHERE stageId = ?1)
            OR substr(note, 1, length(?2)) = ?2")?
        .query_map(params![stage_id, note_prefix(stage_id)], |row| row.get(0))?
        .collect::<Result<Vec<i64>, _>>()?;
    conn.execute("UPDATE classdefs SET courseId = NULL WHERE stageId = ?1", [stage_id])?;
    conn.execute("UPDATE runs SET courseId = NULL WHERE stageId = ?1 AND courseId IS NOT NULL", [stage_id])?;

    let mut code_ids = HashSet::new();
    for course_id in course_ids {
        let codes = conn.prepare_cached("SELECT codeId FROM coursecodes WHERE courseId = ?1 AND codeId IS NOT NULL")?
            .query_map([course_id], |row| row.get(0))?
            .collect::<Result<Vec<i64>, _>>()?;
        code_ids.extend(codes);
        let is_used: bool = conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM classdefs WHERE courseId = ?1) OR EXISTS (SELECT 1 FROM runs WHERE courseId = ?1)",
            [course_id], |row| row.get(0))?;
        if !is_used {
            conn.execute("DELETE FROM coursecodes WHERE courseId = ?1", [course_id])?;
            conn.execute("DELETE FROM courses WHERE id = ?1", [course_id])?;
            changes.push(RecChng { table: "courses".to_string(), id: course_id.into(), record: None, op: RecOp::Delete, issuer: None });
        }
    }
    // the imported codes, which are not in any course, are found by the note
    const UNUSED: &str = "NOT EXISTS (SELECT 1 FROM coursecodes WHERE coursecodes.codeId = codes.id)";
    for code_id in code_ids {
        conn.execute(&format!("DELETE FROM codes WHERE id = ?1 AND {UNUSED}"), [code_id])?;
    }
    conn.execute(&format!("DELETE FROM codes WHERE note = ?1 AND {UNUSED}"), [format!("E{stage_id}")])?;
    Ok(())
}

fn rec_chng(table: &str, id: i64, op: RecOp, fields: &[(&str, DbValue)]) -> RecChng {
    RecChng { table: table.to_string(), id: id.into(), record: Some(record_from_slice(fields)), op, issuer: None }
}

/// Classes of a combined name like `H10, D10`, a name accepted by `is_class` is not split.
fn split_class_name(name: &str, is_class: impl Fn(&str) -> bool) -> Vec<String> {
    if is_class(name) {
        return vec![name.to_string()];
    }
    normalize_name(name).split('+').filter(|name| !name.is_empty()).map(str::to_string).collect()
}

/// Course name without spaces and Czech diacritics, with classes separated by `+`, the same as QuickEvent makes it.
fn normalize_name(name: &str) -> String {
    const ACCENTED: &str = "áäčďéěëíïĺľňóöřšťúůüýžÁÄČĎÉĚËÍÏĹĽŇÓÖŘŠŤÚŮÜÝŽ";
    const PLAIN: &str = "aacdeeeiillnoorstuuuyzAACDEEEIILLNOORSTUUUYZ";
    name.chars()
        .filter(|c| !c.is_whitespace())
        .map(|c| match c {
            ';' | ',' | ':' | '-' => '+',
            c => ACCENTED.chars().zip(PLAIN.chars()).find(|(accented, _)| *accented == c).map_or(c, |(_, plain)| plain),
        })
        .collect()
}

/// Control code. A start or finish one is converted to the QuickEvent code, it is recognized by `control_type`
/// or by the ID like `S1`, `STA1`, `F1` or `FIN1`, the type does not have to be set.
fn parse_code(id: &str, control_type: Option<&str>) -> anyhow::Result<i64> {
    let invalid = || anyhow!("Invalid control code '{id}'");
    let base = match (control_type, id.chars().next()) {
        (Some("Start"), _) => START_PUNCH_CODE,
        (Some("Finish"), _) => FINISH_PUNCH_CODE,
        (_, Some('S')) => START_PUNCH_CODE,
        (_, Some('F')) => FINISH_PUNCH_CODE,
        _ => return id.parse().ok().filter(|code| (1..FINISH_PUNCH_CODE).contains(code)).ok_or_else(invalid),
    };
    let number = id.trim_start_matches(char::is_alphabetic);
    let number = if number.is_empty() { 0 } else { number.parse::<i64>().map_err(|_| invalid())? };
    // more starts would get to the control codes
    if number < 0 || (base == START_PUNCH_CODE && base + number >= PUNCH_CODE_MIN) {
        return Err(invalid());
    }
    Ok(base + number)
}

/// The standard allows decimals. 0 if it is not set.
fn meters(node: Node, name: &str) -> i64 {
    child_text(node, name).and_then(|text| text.parse::<f64>().ok()).map_or(0, |meters| meters.round() as i64)
}

/// Converts the courses TXT exported by OCAD to the IOF XML 3.0 `CourseData`.
///
/// There is a course on each line, `classes<TAB>length in km<TAB>climb<TAB>control count<TAB>S1-31-32-F1`,
/// the first line can be a title. Classes are separated like `D10, H10`.
pub(crate) fn ocad_txt_to_iof_xml(txt: &str) -> anyhow::Result<String> {
    let mut courses = String::new();
    let mut assignments = String::new();
    let lines = txt.trim_start_matches('\u{feff}').lines().enumerate().filter(|(_, line)| !line.trim().is_empty());
    for (index, (line_index, line)) in lines.enumerate() {
        if index == 0 && !line.trim().contains('\t') {
            continue;
        }
        let line_number = line_index + 1;
        let columns = line.split('\t').map(str::trim).collect::<Vec<_>>();
        let [name, length, climb, _control_count, codes, rest @ ..] = columns.as_slice() else {
            bail!("Line {line_number}: 5 columns separated by tabs expected, got {}", columns.len());
        };
        if name.is_empty() || codes.is_empty() || rest.iter().any(|column| !column.is_empty()) {
            bail!("Line {line_number}: class, length, climb, control count and controls expected");
        }
        let number = |text: &str, what: &str| -> anyhow::Result<f64> {
            if text.is_empty() {
                return Ok(0.);
            }
            text.replace(',', ".").parse::<f64>().ok().filter(|number| number.is_finite() && *number >= 0.)
                .with_context(|| format!("Line {line_number}: invalid {what} '{text}'"))
        };
        let length = (number(length, "length")? * 1000.).round();
        let climb = number(climb, "climb")?;
        let controls = codes.split('-')
            .map(|code| format!("<CourseControl><Control>{}</Control></CourseControl>", escape_xml(code.trim())))
            .collect::<String>();
        if codes.split('-').any(|code| code.trim().is_empty()) {
            bail!("Line {line_number}: invalid controls '{codes}'");
        }
        let name_xml = escape_xml(name);
        courses += &format!("<Course><Name>{name_xml}</Name><Length>{length}</Length><Climb>{climb}</Climb>{controls}</Course>");
        // assigned explicitly, the classes deduced from the course name would lose diacritics
        for class in name.split([',', ';', '+']).map(str::trim).filter(|class| !class.is_empty()) {
            assignments += &format!("<ClassCourseAssignment><ClassName>{}</ClassName><CourseName>{name_xml}</CourseName></ClassCourseAssignment>", escape_xml(class));
        }
    }
    Ok(format!(r#"<CourseData xmlns="http://www.orienteering.org/datastandard/3.0" iofVersion="3.0"><RaceCourseData>{courses}{assignments}</RaceCourseData></CourseData>"#))
}

fn escape_xml(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eventdb::create_event_db_in_memory;

    fn xml(content: &str) -> String {
        format!("\u{feff}<?xml version=\"1.0\" encoding=\"UTF-8\" ?>\n<CourseData xmlns=\"http://www.orienteering.org/datastandard/3.0\" iofVersion=\"3.0\">{content}</CourseData>")
    }

    fn course(name: &str, codes: &[&str]) -> String {
        let controls = codes.iter().map(|code| format!("<CourseControl><Control>{code}</Control></CourseControl>")).collect::<String>();
        format!("<Course><Name>{name}</Name><Length>1730.4</Length><Climb>70</Climb>{controls}</Course>")
    }

    fn sample(assignment: &str) -> String {
        let controls = ["S1", "31", "32", "33", "F1"].map(|code| format!(r#"<Control><Id>{code}</Id><Position lng="15.5" lat="49.5"/></Control>"#)).concat();
        xml(&format!("<RaceCourseData>{controls}{}{}{assignment}</RaceCourseData>",
            course("H10, D10", &["S1", "31", "32", "F1"]), course("Žáci", &["S1", "32", "31", "F1"])))
    }

    fn event_db(sql: &str) -> Connection {
        let conn = create_event_db_in_memory().unwrap();
        conn.execute_batch("PRAGMA foreign_keys = ON; INSERT INTO config (id, cvalue) VALUES ('event.stageCount', '2');").unwrap();
        conn.execute_batch(sql).unwrap();
        conn
    }

    const CLASSES: &str = "
        INSERT INTO classes (id, name) VALUES (1, 'H10'), (2, 'D10'), (3, 'H-21');
        INSERT INTO classdefs (id, classId, stageId) VALUES (1, 1, 1), (2, 2, 1), (3, 3, 1), (4, 1, 2), (5, 2, 2), (6, 3, 2);";

    fn import(conn: &Connection, xml: &str, stage_id: i64) -> anyhow::Result<(ImportCoursesResult, Vec<RecChng>)> {
        CourseData::parse(xml, stage_id)?.write_to_event_db(conn, stage_id)
    }

    /// Class, stage and its course.
    fn class_courses(conn: &Connection) -> Vec<(String, i64, Option<String>)> {
        conn.prepare("SELECT classes.name, stageId, courses.name FROM classdefs INNER JOIN classes ON classes.id = classId LEFT JOIN courses ON courses.id = courseId ORDER BY classdefs.id").unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap()
            .collect::<Result<_, _>>().unwrap()
    }

    fn count(conn: &Connection, table: &str) -> i64 {
        conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| row.get(0)).unwrap()
    }

    #[test]
    fn codes() {
        for (text, code) in [("31", 31), ("S1", 11), ("STA2", 12), ("S", 10), ("F1", 901), ("FIN1", 901)] {
            assert_eq!(parse_code(text, None).unwrap(), code, "{text}");
        }
        for text in ["", "0", "-5", "X1", "S1a", "S20", "F-1", "900"] {
            assert!(parse_code(text, Some("Control")).is_err(), "{text}");
        }
    }

    #[test]
    fn names() {
        assert_eq!(normalize_name("Žáci - H10F, D10F;HDR"), "Zaci+H10F+D10F+HDR");
        assert_eq!(split_class_name("H-21", |name| name == "H-21"), ["H-21"]);
        assert_eq!(split_class_name("H10, D10", |_| false), ["H10", "D10"]);
    }

    #[test]
    fn imports_courses() {
        let conn = event_db(CLASSES);
        let (result, changes) = import(&conn, &sample("<ClassCourseAssignment><ClassName>H-21</ClassName><CourseName>Žáci</CourseName></ClassCourseAssignment>"), 1).unwrap();
        assert_eq!(result, ImportCoursesResult { course_count: 2, ..Default::default() });
        assert_eq!(changes.iter().map(|change| change.table.as_str()).collect::<Vec<_>>(), ["courses", "courses", "classdefs", "classdefs", "classdefs"]);
        let of = |class: &str, stage, course: Option<&str>| (class.to_string(), stage, course.map(str::to_string));
        assert_eq!(class_courses(&conn), [
            of("H10", 1, Some("H10+D10")), of("D10", 1, Some("H10+D10")), of("H-21", 1, Some("Zaci")),
            of("H10", 2, None), of("D10", 2, None), of("H-21", 2, None),
        ]);
        let codes = conn.prepare("SELECT position, code, longitude, length, climb FROM coursecodes INNER JOIN codes ON codes.id = codeId INNER JOIN courses ON courses.id = courseId WHERE name = 'H10+D10' ORDER BY position").unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?))).unwrap()
            .collect::<Result<Vec<(i64, i64, f64, i64, i64)>, _>>().unwrap();
        assert_eq!(codes, [(0, 11, 15.5, 1730, 70), (1, 31, 15.5, 1730, 70), (2, 32, 15.5, 1730, 70), (3, 901, 15.5, 1730, 70)]);
    }

    #[test]
    fn replaces_courses_of_the_stage_only() {
        let conn = event_db(CLASSES);
        import(&conn, &sample(""), 1).unwrap();
        import(&conn, &sample(""), 2).unwrap();
        const STATION_CODES: &str = r#"{"radio":[31],"alt":{"131":31}}"#;
        conn.execute("INSERT INTO config (id, cvalue) VALUES ('stage.1.stationCodes', ?1)", [STATION_CODES]).unwrap();
        conn.execute_batch("
            INSERT INTO courses (name, note) VALUES ('mine', 'by hand');
            INSERT INTO competitors (id, classId) VALUES (1, 1);
            INSERT INTO runs (id, competitorId, stageId, courseId) SELECT 1, 1, 1, id FROM courses WHERE name = 'Zaci' AND note LIKE 'E1 %';
            INSERT INTO runs (id, competitorId, stageId, courseId) SELECT 2, 1, 2, id FROM courses WHERE name = 'Zaci' AND note LIKE 'E2 %';
        ").unwrap();
        let (result, _) = import(&conn, &sample(""), 1).unwrap();
        assert_eq!(result, ImportCoursesResult { course_count: 2, unknown_classes: vec!["Zaci".into()], classes_without_course: vec!["H-21".into()], ..Default::default() });
        assert_eq!((count(&conn, "courses"), count(&conn, "coursecodes"), count(&conn, "codes")), (5, 16, 10));
        assert_eq!(station_codes(&conn, 1).as_deref(), Some(STATION_CODES));
        assert_eq!(count(&conn, "runs INNER JOIN courses ON courses.id = courseId WHERE courses.name = 'Zaci'"), 2);

        let other = xml(&format!("<RaceCourseData>{}</RaceCourseData>", course("H10", &["S1", "40", "F1"])));
        let (result, _) = import(&conn, &other, 1).unwrap();
        assert_eq!(result.missing_run_courses, ["Zaci"]);
        assert_eq!(result.classes_without_course, ["D10", "H-21"]);
        assert_eq!((count(&conn, "courses"), count(&conn, "codes")), (4, 8));
    }

    #[test]
    fn keeps_course_shared_with_another_stage() {
        let conn = event_db(CLASSES);
        conn.execute_batch("INSERT INTO courses (id, name) VALUES (7, 'A'); UPDATE classdefs SET courseId = 7 WHERE id IN (1, 4)").unwrap();
        import(&conn, &sample(""), 1).unwrap();
        assert_eq!(class_courses(&conn)[3].2.as_deref(), Some("A"));
    }

    #[test]
    fn creates_classes_if_there_are_none() {
        let conn = event_db("");
        let (result, _) = import(&conn, &sample("<ClassCourseAssignment><ClassName>H-21</ClassName><CourseName>Žáci</CourseName></ClassCourseAssignment>"), 1).unwrap();
        assert_eq!(result, ImportCoursesResult { course_count: 2, ..Default::default() });
        assert_eq!(class_courses(&conn).iter().map(|(name, stage, _)| (name.as_str(), *stage)).collect::<Vec<_>>(),
            [("D10", 1), ("D10", 2), ("H-21", 1), ("H-21", 2), ("H10", 1), ("H10", 2)]);
    }

    fn race(content: &str) -> String {
        xml(&format!("<RaceCourseData>{content}</RaceCourseData>"))
    }

    fn assignment(class: &str, course: &str) -> String {
        format!("<ClassCourseAssignment><ClassName>{class}</ClassName>{course}</ClassCourseAssignment>")
    }

    fn station_codes(conn: &Connection, stage_id: i64) -> Option<String> {
        conn.query_row("SELECT cvalue FROM config WHERE id = ?1", [StationCodes::config_key(stage_id)], |row| row.get(0)).optional().unwrap()
    }

    /// `position-code` of all the courses
    fn course_codes(conn: &Connection) -> Vec<String> {
        conn.prepare("SELECT position || '-' || code FROM coursecodes INNER JOIN codes ON codes.id = codeId ORDER BY courseId, position").unwrap()
            .query_map([], |row| row.get(0)).unwrap().collect::<Result<_, _>>().unwrap()
    }

    #[test]
    fn control_types() {
        let conn = event_db("");
        // the course control type overrides that of the control, which is Control by default
        import(&conn, &race(r#"<Control><Id>Z1</Id></Control><Control type="Finish"><Id>C1</Id></Control><Control><Id>31</Id></Control>
            <Control type="CrossingPoint"><Id>X</Id></Control><Control type="CrossingPoint"/><Control><Id>50</Id></Control>
            <Course><Name>A</Name><CourseControl type="Start"><Control>Z1</Control></CourseControl><CourseControl><Control>X</Control></CourseControl>
            <CourseControl type="Control"><Control>31</Control></CourseControl><CourseControl type="EndOfMarkedRoute"><Control>50</Control></CourseControl>
            <CourseControl><Control>C1</Control></CourseControl></Course>"#), 1).unwrap();
        assert_eq!(course_codes(&conn), ["0-11", "1-31", "2-901"]);
    }

    #[test]
    fn alternative_controls() {
        let course = |name: &str, controls: &str| format!("<Course><Name>{name}</Name><CourseControl>{controls}</CourseControl></Course>");
        const TWO: &str = "<Control>31</Control><Control>32</Control>";
        const THREE: &str = "<Control>31</Control><Control>32</Control><Control>33</Control>";
        let conn = event_db("");
        let (_, changes) = import(&conn, &race(&course("A", THREE)), 1).unwrap();
        assert_eq!(course_codes(&conn), ["1-31"]);
        assert_eq!(station_codes(&conn, 1).as_deref(), Some(r#"{"alt":{"32":31,"33":31}}"#));
        assert_eq!(station_codes(&conn, 2), None);
        assert_eq!(changes.iter().filter(|change| change.table == "config").count(), 1);
        // the codes in the file replace those of the control, the other ones are kept
        conn.execute(r#"UPDATE config SET cvalue = '{"radio":[31],"alt":{"33":31,"140":40}}' WHERE id = 'stage.1.stationCodes'"#, []).unwrap();
        import(&conn, &race(&course("A", TWO)), 1).unwrap();
        assert_eq!(station_codes(&conn, 1).as_deref(), Some(r#"{"radio":[31],"alt":{"32":31,"140":40}}"#));
        // nothing is changed by a file without them
        let (_, changes) = import(&conn, &race(&course("A", "<Control>31</Control>")), 1).unwrap();
        assert!(changes.iter().all(|change| change.table != "config"));
        // it would be accepted in B too
        assert!(CourseData::parse(&race(&(course("A", TWO) + &course("B", "<Control>31</Control>"))), 1).is_err());
        // 32 would be ambiguous
        assert!(CourseData::parse(&race(&(course("A", TWO) + &course("B", "<Control>40</Control><Control>32</Control>"))), 1).is_err());
    }

    #[test]
    fn forked_courses() {
        let fork = |name: &str, family: &str| course(name, &["31"]).replace("<Length>", &format!("<CourseFamily>{family}</CourseFamily><Length>"));
        let courses = fork("A", "long") + &fork("B", "long") + &fork("C", "short");
        let conn = event_db(CLASSES);
        let (result, _) = import(&conn, &race(&format!("{courses}{}{}{}",
            assignment("H10", "<CourseFamily>long</CourseFamily>"), assignment("D10", "<CourseFamily>short</CourseFamily>"),
            assignment("H-21", "<CourseName>A</CourseName>"))), 1).unwrap();
        assert_eq!(result, ImportCoursesResult { course_count: 3, forked_classes: vec!["H10".into()], ..Default::default() });
        let courses_of = |conn: &Connection| class_courses(conn).into_iter().take(3).map(|(_, _, course)| course).collect::<Vec<_>>();
        assert_eq!(courses_of(&conn), [None, Some("C".to_string()), Some("A".to_string())]);

        // the names are not taken for classes
        let (result, _) = import(&conn, &race(&format!("{courses}<PersonCourseAssignment><CourseName>A</CourseName></PersonCourseAssignment>")), 1).unwrap();
        assert_eq!((result.ignored_person_assignments, result.unknown_classes.len(), result.classes_without_course.len()), (1, 0, 3));
    }

    #[test]
    fn random_order() {
        let xml = race(&course("H10", &["31", "32"]).replace("<CourseControl>", r#"<CourseControl randomOrder="true">"#));
        assert_eq!(import(&event_db(CLASSES), &xml, 1).unwrap().0.random_order_courses, ["H10"]);
        let free_order = event_db(&format!("{CLASSES} INSERT INTO config (id, cvalue) VALUES ('event.disciplineId', '7')"));
        assert!(import(&free_order, &xml, 1).unwrap().0.random_order_courses.is_empty());
    }

    #[test]
    fn invalid_files() {
        let error = |xml: &str| format!("{:#}", CourseData::parse(xml, 1).unwrap_err());
        assert!(error(&race(&(course("A", &["31"]) + &assignment("H21", "<AllowedOnLeg>1</AllowedOnLeg><CourseName>A</CourseName>")))).contains("relay"));
        assert!(error("<EntryList/>").contains("CourseData expected"));
        assert!(error(&xml("")).contains("no courses"));
        assert!(error(&race("")).contains("no courses"));
        assert!(error(&race(&course("A", &["x"]))).contains("Course A: Invalid control code 'x'"));
        assert!(error(&race(&format!("<Control><Id>31</Id></Control>{}", course("A", &["32"])))).contains("control 32"));
        assert!(error(&race(&course("A", &["31"]).repeat(2))).contains("more courses named A"));
        assert!(error(&sample("<ClassCourseAssignment><ClassName>H21</ClassName><CourseName>X</CourseName></ClassCourseAssignment>")).contains("course X"));

        let races = xml(&[1, 2].map(|n| format!("<RaceCourseData raceNumber=\"{n}\">{}</RaceCourseData>", course(&format!("R{n}"), &["31"]))).concat());
        assert!(CourseData::parse(&races, 2).unwrap().courses.contains_key("R2"));
        assert!(CourseData::parse(&races, 3).is_err());

        let relays = event_db("INSERT INTO config (id, cvalue) VALUES ('event.disciplineId', '5')");
        assert!(import(&relays, &sample(""), 1).is_err());
        assert!(import(&event_db(""), &sample(""), 3).is_err());
    }

    #[test]
    fn imports_ocad_txt() {
        const TXT: &str = "\u{feff}H.S.H 2026 E3\r\nD10, H10\t2,4\t25\t2\tS1-168-100-F1\r\nH-21\t8,3\t180\t3\tS1-114-111-100-F1\r\nŽáci&P\t3\t\t1\tS1-169-F1\r\n\r\n";
        let conn = event_db(&format!("{CLASSES} INSERT INTO classes (id, name) VALUES (4, 'Žáci&P'); INSERT INTO classdefs (id, classId, stageId) VALUES (7, 4, 1);"));
        let (result, _) = import(&conn, &ocad_txt_to_iof_xml(TXT).unwrap(), 1).unwrap();
        assert_eq!(result, ImportCoursesResult { course_count: 3, ..Default::default() });
        assert_eq!(course_codes(&conn), ["0-11", "1-168", "2-100", "3-901", "0-11", "1-114", "2-111", "3-100", "4-901", "0-11", "1-169", "2-901"]);
        let courses = conn.prepare("SELECT name, length, climb FROM courses ORDER BY name").unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap()
            .collect::<Result<Vec<(String, i64, i64)>, _>>().unwrap();
        assert_eq!(courses, [("D10+H10".into(), 2400, 25), ("H+21".into(), 8300, 180), ("Zaci&P".into(), 3000, 0)]);
    }

    #[test]
    fn invalid_ocad_txt() {
        let error = |txt: &str| format!("{:#}", ocad_txt_to_iof_xml(txt).and_then(|xml| CourseData::parse(&xml, 1)).unwrap_err());
        assert!(error("").contains("no courses"));
        assert!(error("Title only").contains("no courses"));
        assert!(error("Title\nD10 2,4 25 1 S1-31-F1").contains("Line 2: 5 columns"));
        assert!(error("D10\tx\t25\t1\tS1-31-F1").contains("Line 1: invalid length 'x'"));
        assert!(error("D10\t2,4\t25\t1\tS1--F1").contains("invalid controls"));
        assert!(error("D10\t2,4\t25\t1\tS1-X1-F1").contains("Course D10: Invalid control code 'X1'"));
    }
}
