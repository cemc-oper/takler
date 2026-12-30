//! Wall-clock input is supplied by the service using each flow's calendar.
use crate::{Engine, Error, Kind, Value, invalid};
use chrono::{Datelike, Days, NaiveDate, NaiveDateTime, Timelike};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TimeSpec {
    pub time: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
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
    step: u64,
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
        step: spec.step,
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
    pub(super) fn change(&mut self, number: i64) -> Result<(), Error> {
        let bad = || Error::State("invalid repeat position");
        let day =
            NaiveDate::parse_from_str(&format!("{number:08}"), "%Y%m%d").map_err(|_| bad())?;
        if !(self.start..=self.end).contains(&day)
            || !((day - self.start).num_days() as u64).is_multiple_of(self.step)
        {
            return Err(bad());
        }
        self.current = day;
        self.value = Value::Integer(self.number());
        Ok(())
    }

    pub fn advance(&mut self) -> bool {
        if let Some(day) = self
            .current
            .checked_add_days(Days::new(self.step))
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

fn datetime(value: &str) -> Result<NaiveDateTime, Error> {
    value
        .parse::<NaiveDateTime>()
        .ok()
        .filter(|t| {
            (1..=9999).contains(&t.year())
                && t.nanosecond() < 1_000_000_000
                && t.nanosecond().is_multiple_of(1000)
        })
        .ok_or(Error::State("invalid local calendar time"))
}
fn iso(d: NaiveDateTime) -> String {
    if d.nanosecond() == 0 {
        d.format("%Y-%m-%dT%H:%M:%S").to_string()
    } else {
        d.format("%Y-%m-%dT%H:%M:%S%.6f").to_string()
    }
}
fn minute(t: NaiveDateTime) -> u16 {
    (t.hour() * 60 + t.minute()) as u16
}

impl Engine {
    pub fn set_repeat(&mut self, key: crate::NodeKey, number: i64) -> Result<(), Error> {
        self.require_control()?;
        let id = self.slot(key)?;
        let repeat = self.nodes[id]
            .runtime
            .repeat
            .as_mut()
            .ok_or(Error::State("missing repeat"))?;
        if repeat.number() != number {
            repeat.change(number)?;
            self.changed(id, crate::Fields::RUNTIME | crate::Fields::PARAMETERS);
        }
        Ok(())
    }

    /// The host provides both samples, just as Calendar.begin records the
    /// supplied flow time and a separate wall-clock origin.
    pub fn begin_at(
        &mut self,
        flow: Option<&str>,
        force: bool,
        initial: &str,
        real: &str,
    ) -> Result<(), Error> {
        let t = datetime(initial)?;
        let r = datetime(real)?;
        self.begin_selected(flow, force)?;
        let mut id = flow.map(|path| self.id(path)).transpose()?.unwrap_or(0);
        while id < self.nodes.len() {
            let state = self.flow_state_mut(id);
            state.calendar = crate::CalendarState {
                initial_time: Some(iso(t)),
                flow_time: Some(iso(t)),
                duration: Some(0.),
                increment: Some(0.),
                initial_real_time: Some(iso(r)),
                last_real_time: Some(iso(r)),
            };
            state.observed_minute = Some(minute(t));
            if flow.is_some() {
                break;
            }
            id = self.nodes[id].end;
        }
        Ok(())
    }

    pub fn clock(&self, flow: &str) -> Result<&crate::CalendarState, Error> {
        self.node(flow)?
            .runtime
            .flow_state
            .as_deref()
            .map(|s| &s.calendar)
            .ok_or(Error::State("expected flow"))
    }

    /// Advance by the observed wall-clock delta. Missing minutes are not
    /// replayed. An operator pause suppresses ticks, a suspended node can latch.
    pub fn tick(&mut self, flow: &str, now: &str) -> Result<(), Error> {
        self.require_control()?;
        let id = self.id(flow)?;
        let c = self.clock(flow)?;
        if !self.started(id) || !self.service.running() {
            return Ok(());
        }
        let read = |s: &Option<String>| {
            datetime(s.as_deref().ok_or(Error::State("missing calendar time"))?)
        };
        let real = datetime(now)?;
        let delta = real - read(&c.last_real_time)?;
        let elapsed = real - read(&c.initial_real_time)?;
        let time = read(&c.flow_time)?
            .checked_add_signed(delta)
            .filter(|t| (1..=9999).contains(&t.year()))
            .ok_or(Error::State("calendar overflow"))?;
        let new = crate::CalendarState {
            flow_time: Some(iso(time)),
            last_real_time: Some(iso(real)),
            duration: Some(elapsed.as_seconds_f64()),
            increment: Some(delta.as_seconds_f64()),
            ..c.clone()
        };
        if c != &new {
            self.flow_state_mut(id).calendar = new;
            self.mark(id, crate::Fields::RUNTIME);
        }
        for (key, value) in [
            ("DATE", time.format("%Y-%m-%d").to_string()),
            ("TIME", time.format("%H:%M").to_string()),
        ] {
            let value = Value::Text(value);
            if self.nodes[id].runtime.generated.get(key) != Some(&value) {
                self.nodes[id].runtime.generated.insert(key, value);
                // DATE and TIME are projected from the fixed calendar. A
                // clock tick does not invalidate a summary subscription.
                self.mark(id, crate::Fields::RUNTIME);
            }
        }
        self.update_calendar(flow, time.hour() as u16, time.minute() as u16)
    }

    /// Strictly future wall-clock boundary for any built-in rule on this Flow.
    /// Include latched times because a reset can clear them between two ticks.
    pub fn next_boundary(&self, key: crate::NodeKey) -> Result<Option<String>, Error> {
        let id = self.slot(key)?;
        if self.nodes[id].kind() != Kind::Flow {
            return Err(Error::State("expected flow"));
        }
        let Some(minutes) = self.flow_minutes.get(&id) else {
            return Ok(None);
        };
        let calendar = &self.flow_state(id).calendar;
        let (Some(flow), Some(real)) = (&calendar.flow_time, &calendar.last_real_time) else {
            return Ok(None);
        };
        let flow = datetime(flow)?;
        let real = datetime(real)?;
        let current = minute(flow);
        let next = minutes
            .range(current + 1..)
            .next()
            .or_else(|| minutes.first())
            .unwrap();
        let date = if *next > current {
            flow.date()
        } else {
            let Some(tomorrow) = flow.date().succ_opt().filter(|d| d.year() <= 9999) else {
                return Ok(None);
            };
            tomorrow
        };
        let due = date
            .and_hms_opt(u32::from(next / 60), u32::from(next % 60), 0)
            .unwrap();
        Ok(real
            .checked_add_signed(due - flow)
            .filter(|t| t.year() <= 9999)
            .map(iso))
    }

    /// Earliest eligible wall-clock minute if observed, with latched nodes
    /// eligible immediately. This does not advance the calendar or set a latch.
    pub fn next_time(&self, key: crate::NodeKey) -> Result<Option<String>, Error> {
        let id = self.slot(key)?;
        let n = &self.nodes[id];
        let Some(now) = self.flow_state(id).calendar.flow_time.as_deref() else {
            return Ok(None);
        };
        let now = datetime(now)?;
        if n.minutes.is_empty()
            || n.runtime.time_free.contains(&true)
            || n.minutes.contains(&minute(now))
        {
            return Ok(Some(iso(now)));
        }
        let mut next = None;
        for &m in &n.minutes {
            let mut date = now.date();
            if m < minute(now) {
                date = date
                    .succ_opt()
                    .filter(|d| d.year() <= 9999)
                    .ok_or(Error::State("calendar overflow"))?;
            }
            let t = date
                .and_hms_opt(u32::from(m / 60), u32::from(m % 60), 0)
                .unwrap();
            if next.is_none_or(|old| t < old) {
                next = Some(t);
            }
        }
        Ok(next.map(iso))
    }

    /// Latch only a minute actually observed on the calendar, including suspended nodes.
    pub fn update_calendar(&mut self, flow: &str, hour: u16, minute: u16) -> Result<(), Error> {
        self.require_control()?;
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
            let first = self.timed.partition_point(|&id| id < root);
            let last = self.timed.partition_point(|&id| id < end);
            for &id in &self.timed[first..last] {
                let node = &mut self.nodes[id];
                for (free, expected) in node.runtime.time_free.iter_mut().zip(&node.minutes) {
                    if !*free && *expected == current {
                        *free = true;
                        self.journal.scheduling.state = true;
                        self.journal.mark(&node.path, crate::Fields::RUNTIME);
                    }
                }
            }
        }
        Ok(())
    }
}
