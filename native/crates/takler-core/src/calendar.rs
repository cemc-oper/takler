//! Wall-clock input is supplied by the service using each flow's calendar.
use crate::{Engine, Error, Kind, Value, invalid};
use chrono::{Datelike, Days, NaiveDate};
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeSpec {
    pub time: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepeatSpec {
    pub type_id: String,
    pub name: String,
    pub start_date: String,
    pub end_date: String,
    #[serde(default = "one")]
    pub step: u64,
}
fn one() -> u64 {
    1
}

pub(super) fn minutes(path: &str, times: &[TimeSpec]) -> Result<Vec<u16>, Error> {
    let mut out = vec![];
    let bad = || invalid(path, "invalid_time");
    for item in times {
        let (hh, mm) = item.time.split_once(':').ok_or_else(bad)?;
        let parse = |s: &str| {
            s.parse::<u16>()
                .ok()
                .filter(|_| s.len() == 2 && s.bytes().all(|b| b.is_ascii_digit()))
                .ok_or_else(bad)
        };
        let (h, m) = (parse(hh)?, parse(mm)?);
        if h >= 24 || m >= 60 || out.contains(&(60 * h + m)) {
            return Err(bad());
        }
        out.push(h * 60 + m);
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Repeat {
    pub name: String,
    start: NaiveDate,
    end: NaiveDate,
    current: NaiveDate,
    step: Days,
    pub value: Value,
}

pub(super) fn repeat(path: &str, spec: Option<&RepeatSpec>) -> Result<Option<Repeat>, Error> {
    let Some(spec) = spec else { return Ok(None) };
    let bad = || invalid(path, "invalid_repeat");
    let date = |s: &str| {
        NaiveDate::parse_from_str(s, "%Y%m%d")
            .ok()
            .filter(|d| d.year() > 0 && s.len() == 8 && s.bytes().all(|b| b.is_ascii_digit()))
            .ok_or_else(bad)
    };
    let start = date(&spec.start_date)?;
    let end = date(&spec.end_date)?;
    if start > end || spec.name.is_empty() || spec.type_id != "takler.repeat.date" || spec.step == 0
    {
        return Err(bad());
    }
    let mut r = Repeat {
        name: spec.name.clone(),
        start,
        end,
        current: start,
        step: Days::new(spec.step),
        value: Value::Null,
    };
    r.reset();
    Ok(Some(r))
}
impl Repeat {
    pub fn number(&self) -> i64 {
        i64::from(self.current.year()) * 10000
            + i64::from(self.current.month() * 100 + self.current.day())
    }
    pub fn at_start(&self) -> bool {
        self.current == self.start
    }
    pub fn reset(&mut self) {
        self.current = self.start;
        self.value = Value::Integer(self.number());
    }
    pub fn advance(&mut self) -> bool {
        if let Some(day) = self
            .current
            .checked_add_days(self.step)
            .filter(|d| *d <= self.end)
        {
            self.current = day;
            self.value = Value::Integer(self.number());
            true
        } else {
            false
        }
    }
}

impl Engine {
    /// Latch only a minute actually observed on the calendar, including suspended nodes.
    pub fn update_calendar(&mut self, flow: &str, hour: u16, minute: u16) -> Result<(), Error> {
        let root = self.id(flow)?;
        if self.nodes[root].kind() != Kind::Flow || hour >= 24 || minute >= 60 {
            return Err(Error::State("invalid flow time"));
        }
        if self.started(root) && self.service.running() {
            let current = hour * 60 + minute;
            if self.flow_state(root).observed_minute != Some(current) {
                self.flow_state_mut(root).observed_minute = Some(current);
                self.mark(root, crate::Fields::RUNTIME);
            }
            let end = self.nodes[root].end;
            for node in &mut self.nodes[root..end] {
                for (free, expected) in node.runtime.time_free.iter_mut().zip(&node.minutes) {
                    if !*free && *expected == current {
                        *free = true;
                        self.journal.mark(&node.path, crate::Fields::RUNTIME);
                    }
                }
            }
        }
        Ok(())
    }
}
