//! Client-side Filter, Event, Current Values, and Timeline engine.
//!
//! Implements the exact shared OpenWatch conformance specification (`spec/signals/*.json`)
//! across all 8 canonical filter parameters (`debounce`, `hysteresis`, `throttle`, `timeout`,
//! `window`, `deadband`, `integer`, `min_conf`) and all Span-03 question kinds.

use std::collections::{BTreeMap, VecDeque};

use serde::{Deserialize, Serialize};

use crate::error::{OpenWatchError, Result};
use crate::protocol::{Answer, FrameResult, Kind, Point, Question, Rect, Value};

const EPSILON: f64 = 1e-6;

/// Per-question client-side filter configuration.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FilterOptions {
    #[serde(default)]
    pub debounce: Option<DebounceSpec>,
    #[serde(default)]
    pub hysteresis: Option<(f64, f64)>,
    #[serde(default)]
    pub throttle: Option<f64>,
    #[serde(default)]
    pub timeout: Option<f64>,
    #[serde(default)]
    pub window: Option<f64>,
    #[serde(default)]
    pub deadband: Option<f64>,
    #[serde(default)]
    pub integer: Option<bool>,
    #[serde(default, alias = "minConf")]
    pub min_conf: Option<f64>,
}

impl FilterOptions {
    /// Parse filter options from a JSON object (used by config loaders and `spec/signals/*.json`),
    /// validating shapes and types strictly.
    pub fn from_json(opts: Option<&serde_json::Value>) -> Result<Self> {
        let Some(val) = opts.filter(|v| !v.is_null()) else {
            return Ok(Self::default());
        };
        if !val.is_object() {
            return Err(OpenWatchError::InvalidConfig(
                "filter options must be a JSON object".into(),
            ));
        }
        // Explicit null is only meaningful for hysteresis. Missing keys inherit defaults.
        for field in [
            "debounce", "throttle", "timeout", "window", "deadband", "integer", "min_conf",
            "minConf",
        ] {
            if val.get(field).is_some_and(serde_json::Value::is_null) {
                return Err(OpenWatchError::InvalidConfig(format!(
                    "{field} cannot be null"
                )));
            }
        }
        Self::deserialize(val).map_err(|err| OpenWatchError::InvalidConfig(err.to_string()))
    }
}

/// Scalar or asymmetric `(on, off)` debounce duration in video seconds.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum DebounceSpec {
    Scalar(f64),
    Pair(f64, f64),
}

impl DebounceSpec {
    pub fn as_pair(self) -> (f64, f64) {
        match self {
            Self::Scalar(v) => (v, v),
            Self::Pair(on, off) => (on, off),
        }
    }
}

/// Spatial location attached to a legacy/spec observation (`where`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WhereLoc {
    #[serde(default)]
    pub point: Option<[f64; 2]>,
    #[serde(default, rename = "box", alias = "box_coords")]
    pub box_coords: Option<[f64; 4]>,
}

/// Normalized observation input matching `spec/signals/*.json`.
#[derive(Debug, Clone, Default)]
pub struct SpecObservation {
    pub t: f64,
    pub source: String,
    pub value: Option<serde_json::Value>,
    pub conf: Option<f64>,
    pub probs: BTreeMap<String, f64>,
    pub fired: Option<bool>,
    pub onset: Option<f64>,
    pub where_loc: Option<WhereLoc>,
}

/// Typed semantic event emitted by [`FilterEngine`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamEvent {
    StateStarted {
        id: String,
        name: String,
        #[serde(default)]
        source: String,
        t: f64,
        confirmed_t: f64,
        value: serde_json::Value,
        previous: serde_json::Value,
        conf: f64,
    },
    StateEnded {
        id: String,
        name: String,
        #[serde(default)]
        source: String,
        t: f64,
        start_t: f64,
        duration: f64,
        value: serde_json::Value,
        peak_conf: f64,
        reason: String,
    },
    EventFired {
        name: String,
        #[serde(default)]
        source: String,
        t: f64,
        conf: f64,
        #[serde(
            default,
            rename = "where",
            alias = "where_loc",
            skip_serializing_if = "Option::is_none"
        )]
        where_loc: Option<WhereLoc>,
    },
    CountChanged {
        name: String,
        #[serde(default)]
        source: String,
        t: f64,
        value: f64,
        previous: Option<f64>,
    },
}

/// Round half to even (Python `round()` semantics pinned by `spec/signals/`).
pub fn round_half_to_even(x: f64) -> f64 {
    x.round_ties_even() + 0.0
}

#[derive(Debug, Clone, PartialEq)]
enum StateValue {
    YesNo(bool),
    Choice(String),
}

impl From<StateValue> for serde_json::Value {
    fn from(value: StateValue) -> Self {
        match value {
            StateValue::YesNo(b) => Self::Bool(b),
            StateValue::Choice(s) => Self::String(s),
        }
    }
}

#[derive(Debug, Clone)]
pub struct StateMachine {
    name: String,
    is_yes_no: bool,
    debounce_on: f64,
    debounce_off: f64,
    hysteresis: Option<(f64, f64)>,
    timeout: f64,
    min_conf: Option<f64>,
    current: Option<StateValue>,
    state_id: Option<String>,
    start_t: f64,
    peak_conf: f64,
    candidate: Option<StateValue>,
    candidate_since: f64,
    candidate_conf: f64,
    last_t: Option<f64>,
    last_source: String,
    count: u64,
}

impl StateMachine {
    pub fn new(name: String, is_yes_no: bool, opts: &FilterOptions) -> Result<Self> {
        let (debounce_on, debounce_off) = opts
            .debounce
            .map(DebounceSpec::as_pair)
            .unwrap_or((0.6, 1.0));
        if debounce_on < 0.0 || debounce_off < 0.0 {
            return Err(OpenWatchError::InvalidConfig(
                "debounce times must be >= 0".to_string(),
            ));
        }
        if let Some((upper, lower)) = opts.hysteresis {
            if !is_yes_no {
                return Err(OpenWatchError::InvalidConfig(
                    "hysteresis applies to yes_no watches only".to_string(),
                ));
            }
            if !(0.0 <= lower && lower <= upper && upper <= 1.0) {
                return Err(OpenWatchError::InvalidConfig(
                    "hysteresis needs (upper, lower) with 0 <= lower <= upper <= 1".to_string(),
                ));
            }
        }
        Ok(Self {
            name,
            is_yes_no,
            debounce_on,
            debounce_off,
            hysteresis: opts.hysteresis,
            timeout: opts.timeout.unwrap_or(3.0),
            min_conf: opts.min_conf,
            current: None,
            state_id: None,
            start_t: 0.0,
            peak_conf: 0.0,
            candidate: None,
            candidate_since: 0.0,
            candidate_conf: 0.0,
            last_t: None,
            last_source: String::new(),
            count: 0,
        })
    }

    fn tracked(&self, val: &Option<StateValue>) -> bool {
        match val {
            None => false,
            Some(v) => {
                if self.is_yes_no {
                    *v == StateValue::YesNo(true)
                } else {
                    true
                }
            }
        }
    }

    pub fn active(&self) -> bool {
        self.tracked(&self.current)
    }

    pub fn since(&self) -> Option<f64> {
        if self.active() {
            Some(self.start_t)
        } else {
            None
        }
    }

    pub fn current_value(&self) -> serde_json::Value {
        self.current.clone().map(Into::into).unwrap_or_default()
    }

    fn delay_for(&self, val: &Option<StateValue>) -> f64 {
        if self.tracked(val) {
            self.debounce_on
        } else if self.active() {
            self.debounce_off
        } else {
            0.0
        }
    }

    fn classify(
        &self,
        input: StateValue,
        conf: f64,
        probability: Option<f64>,
    ) -> Option<StateValue> {
        if self.min_conf.is_some_and(|min| conf < min) {
            return None;
        }
        let (StateValue::YesNo(raw), Some((upper, lower))) = (&input, self.hysteresis) else {
            return Some(input);
        };
        let p = probability.unwrap_or(if *raw { conf } else { 1.0 - conf });
        Some(StateValue::YesNo(
            if self.current == Some(StateValue::YesNo(true)) {
                p > lower
            } else {
                p >= upper
            },
        ))
    }

    fn end_state(&mut self, t: f64, reason: &str, source: &str) -> Vec<StreamEvent> {
        if !self.active() {
            return Vec::new();
        }
        let Some(id) = self.state_id.take() else {
            return Vec::new();
        };
        let value = self.current.clone().map(Into::into).unwrap_or_default();
        vec![StreamEvent::StateEnded {
            id,
            name: self.name.clone(),
            source: source.to_string(),
            t,
            start_t: self.start_t,
            duration: (t - self.start_t).max(0.0),
            value,
            peak_conf: self.peak_conf,
            reason: reason.to_string(),
        }]
    }

    pub fn update_obs(&mut self, obs: &SpecObservation) -> Vec<StreamEvent> {
        let value = if self.is_yes_no {
            let raw = match &obs.value {
                Some(serde_json::Value::Bool(b)) => *b,
                Some(serde_json::Value::Number(n)) => n.as_f64().unwrap_or_default() != 0.0,
                Some(serde_json::Value::String(s)) => !s.is_empty(),
                Some(serde_json::Value::Null) | None => false,
                _ => true,
            };
            Some(StateValue::YesNo(raw))
        } else {
            obs.value
                .as_ref()
                .and_then(|v| v.as_str())
                .map(|s| StateValue::Choice(s.to_owned()))
        };
        self.update(
            obs.t,
            &obs.source,
            value,
            obs.conf.unwrap_or_default(),
            obs.probs.get("yes").copied(),
        )
    }

    fn update(
        &mut self,
        t: f64,
        source: &str,
        input: Option<StateValue>,
        conf: f64,
        probability: Option<f64>,
    ) -> Vec<StreamEvent> {
        let mut events = Vec::new();
        if let Some(last_t) = self.last_t {
            if t - last_t > self.timeout {
                events.extend(self.end_state(last_t, "stale", source));
                self.current = None;
                self.candidate = None;
            }
        }
        self.last_t = Some(t);
        self.last_source.clear();
        self.last_source.push_str(source);

        let value = input.and_then(|v| self.classify(v, conf, probability));
        if value.is_none() {
            return events;
        }

        if value == self.current {
            self.candidate = None;
            if self.active() && conf > self.peak_conf {
                self.peak_conf = conf;
            }
            return events;
        }
        if value != self.candidate {
            self.candidate = value.clone();
            self.candidate_since = t;
            self.candidate_conf = conf;
        } else if conf > self.candidate_conf {
            self.candidate_conf = conf;
        }
        if t - self.candidate_since < self.delay_for(&value) - EPSILON {
            return events;
        }

        let begin = self.candidate_since;
        events.extend(self.end_state(begin, "changed", source));
        let previous = self.current.clone().map(Into::into).unwrap_or_default();
        self.current = value.clone();
        self.candidate = None;

        if self.tracked(&value) {
            self.count += 1;
            let id = format!("{}-{}", self.name, self.count);
            self.state_id = Some(id.clone());
            self.start_t = begin;
            self.peak_conf = self.candidate_conf;
            events.push(StreamEvent::StateStarted {
                id,
                name: self.name.clone(),
                source: source.to_owned(),
                t: begin,
                confirmed_t: t,
                value: value.map(Into::into).unwrap_or_default(),
                previous,
                conf: self.candidate_conf,
            });
        }
        events
    }

    pub fn finish(&mut self, reason: &str) -> Vec<StreamEvent> {
        let end_t = self.last_t.unwrap_or(self.start_t);
        let source = self.last_source.clone();
        self.end_state(end_t, reason, &source)
    }
}

#[derive(Debug, Clone)]
pub struct EventMachine {
    name: String,
    throttle: f64,
    min_conf: Option<f64>,
    pub last_fired: Option<f64>,
    pub count: u64,
    last_delivered: Option<f64>,
}

impl EventMachine {
    pub fn new(name: String, opts: &FilterOptions) -> Result<Self> {
        let throttle = opts.throttle.unwrap_or(0.0);
        if throttle < 0.0 {
            return Err(OpenWatchError::InvalidConfig(
                "throttle must be >= 0".to_string(),
            ));
        }
        Ok(Self {
            name,
            throttle,
            min_conf: opts.min_conf,
            last_fired: None,
            count: 0,
            last_delivered: None,
        })
    }

    pub fn update_obs(&mut self, obs: &SpecObservation, apply_throttle: bool) -> Vec<StreamEvent> {
        self.update_moment(
            obs.onset.unwrap_or(obs.t),
            &obs.source,
            obs.fired.unwrap_or(false),
            obs.conf.unwrap_or_default(),
            obs.where_loc.as_ref(),
            apply_throttle,
        )
    }
    fn update_moment(
        &mut self,
        onset: f64,
        source: &str,
        fired: bool,
        conf: f64,
        location: Option<&WhereLoc>,
        apply_throttle: bool,
    ) -> Vec<StreamEvent> {
        if !fired {
            return Vec::new();
        }

        if let Some(min_c) = self.min_conf {
            if conf < min_c {
                return Vec::new();
            }
        }

        self.last_fired = Some(onset);
        self.count += 1;
        if apply_throttle && !self.admit(onset) {
            return Vec::new();
        }
        vec![StreamEvent::EventFired {
            name: self.name.clone(),
            source: source.to_owned(),
            t: onset,
            conf,
            where_loc: location.cloned(),
        }]
    }

    pub fn admit(&mut self, t: f64) -> bool {
        if self.throttle <= 0.0 {
            return true;
        }
        if let Some(last) = self.last_delivered {
            if t - last < self.throttle {
                return false;
            }
        }
        self.last_delivered = Some(t);
        true
    }
}

#[derive(Debug, Clone)]
pub struct CountMachine {
    name: String,
    window: f64,
    deadband: f64,
    integer: bool,
    min_conf: Option<f64>,
    samples: VecDeque<(f64, f64)>,
    pub level: Option<f64>,
}

impl CountMachine {
    pub fn new(name: String, opts: &FilterOptions) -> Result<Self> {
        let window = opts.window.unwrap_or(1.0);
        let deadband = opts.deadband.unwrap_or(0.6);
        if window < 0.0 || deadband < 0.0 {
            return Err(OpenWatchError::InvalidConfig(
                "window and deadband must be >= 0".to_string(),
            ));
        }
        Ok(Self {
            name,
            window,
            deadband,
            integer: opts.integer.unwrap_or(true),
            min_conf: opts.min_conf,
            samples: VecDeque::new(),
            level: None,
        })
    }

    pub fn update_obs(&mut self, obs: &SpecObservation) -> Vec<StreamEvent> {
        let conf = obs.conf.unwrap_or(0.0);
        let val = match obs.value {
            Some(serde_json::Value::Number(ref n)) => match n.as_f64() {
                Some(v) => v,
                None => return Vec::new(),
            },
            Some(serde_json::Value::Bool(b)) => {
                if b {
                    1.0
                } else {
                    0.0
                }
            }
            Some(serde_json::Value::String(ref s)) => match s.parse::<f64>() {
                Ok(v) => v,
                Err(_) => return Vec::new(),
            },
            _ => return Vec::new(),
        };

        self.update_count(obs.t, &obs.source, val, conf)
    }
    fn update_count(&mut self, t: f64, source: &str, val: f64, conf: f64) -> Vec<StreamEvent> {
        if !val.is_finite() {
            return Vec::new();
        }
        if let Some(min_c) = self.min_conf {
            if conf < min_c {
                return Vec::new();
            }
        }
        self.samples.push_back((t, val));
        while let Some(&(st, _)) = self.samples.front() {
            if t - st > self.window {
                self.samples.pop_front();
            } else {
                break;
            }
        }
        let mut vals: Vec<f64> = self.samples.iter().map(|&(_, v)| v).collect();
        vals.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let mid = vals.len() / 2;
        let smoothed = if vals.len() % 2 == 1 {
            vals[mid]
        } else {
            (vals[mid - 1] + vals[mid]) / 2.0
        };

        if let Some(prev) = self.level {
            if (smoothed - prev).abs() < self.deadband {
                return Vec::new();
            }
        }
        let level = if self.integer {
            round_half_to_even(smoothed)
        } else {
            smoothed
        };
        if self.level == Some(level) {
            return Vec::new();
        }
        let previous = self.level;
        self.level = Some(level);
        vec![StreamEvent::CountChanged {
            name: self.name.clone(),
            source: source.to_owned(),
            t,
            value: level,
            previous,
        }]
    }
}

#[derive(Debug, Clone)]
pub struct LocationMachine {
    is_points: bool,
    min_conf: Option<f64>,
    points: Vec<Point>,
    boxes: Vec<Rect>,
    pub last_box: Option<[f64; 4]>,
    pub last_point: Option<[f64; 2]>,
}

impl LocationMachine {
    pub fn new(is_points: bool, opts: &FilterOptions) -> Self {
        Self {
            is_points,
            min_conf: opts.min_conf,
            points: Vec::new(),
            boxes: Vec::new(),
            last_box: None,
            last_point: None,
        }
    }

    pub fn update_obs(&mut self, obs: &SpecObservation) {
        let conf = obs.conf.unwrap_or(0.0);
        if let Some(min_c) = self.min_conf {
            if conf < min_c {
                return;
            }
        }
        if let Some(ref w) = obs.where_loc {
            self.last_box = w.box_coords;
            self.last_point = w.point;
        } else {
            self.last_box = None;
            self.last_point = None;
        }
    }

    fn update_v2(&mut self, value: &Value, conf: f64) {
        if let Some(min_c) = self.min_conf {
            if conf < min_c {
                return;
            }
        }
        match value {
            Value::Points(pts) => {
                self.points = pts.clone();
                self.last_point = pts.first().map(|p| [f64::from(p.x), f64::from(p.y)]);
            }
            Value::Boxes(bxs) => {
                self.boxes = bxs.clone();
                self.last_box = bxs.first().map(|b| {
                    [
                        f64::from(b.x0),
                        f64::from(b.y0),
                        f64::from(b.x1),
                        f64::from(b.y1),
                    ]
                });
            }
            _ => {}
        }
    }

    fn current_value(&self) -> serde_json::Value {
        if self.is_points {
            serde_json::to_value(&self.points).unwrap_or(serde_json::Value::Null)
        } else {
            serde_json::to_value(&self.boxes).unwrap_or(serde_json::Value::Null)
        }
    }
}

#[derive(Debug, Clone)]
enum Machine {
    State(StateMachine),
    Event(EventMachine),
    Count(CountMachine),
    Location(LocationMachine),
}

const MAX_TIMELINE_EVENTS: usize = 10_000;

/// Complete client-side perception state engine (Filters + Events + Values + Timeline).
#[derive(Debug, Clone)]
pub struct FilterEngine {
    order: Vec<String>,
    machines: BTreeMap<String, Machine>,
    events: Vec<StreamEvent>,
}

impl FilterEngine {
    fn record_events(&mut self, emitted: &[StreamEvent]) {
        self.events.extend(emitted.iter().cloned());
        if self.events.len() > MAX_TIMELINE_EVENTS {
            let excess = self.events.len() - MAX_TIMELINE_EVENTS;
            self.events.drain(0..excess);
        }
    }
    pub fn new(questions: &[Question], filters: &BTreeMap<String, FilterOptions>) -> Result<Self> {
        let mut known = std::collections::HashSet::new();
        for q in questions {
            known.insert(q.id.as_str());
        }
        for key in filters.keys() {
            if !known.contains(key.as_str()) {
                return Err(OpenWatchError::InvalidConfig(format!(
                    "filter references unknown question id '{key}'"
                )));
            }
        }

        let mut order = Vec::with_capacity(questions.len());
        let mut machines = BTreeMap::new();
        for q in questions {
            let opts = filters.get(&q.id).cloned().unwrap_or_default();
            let m = match q.kind {
                Kind::YesNo => Machine::State(StateMachine::new(q.id.clone(), true, &opts)?),
                Kind::Choice(_) => Machine::State(StateMachine::new(q.id.clone(), false, &opts)?),
                Kind::Moment => Machine::Event(EventMachine::new(q.id.clone(), &opts)?),
                Kind::Count => Machine::Count(CountMachine::new(q.id.clone(), &opts)?),
                Kind::Points { .. } => Machine::Location(LocationMachine::new(true, &opts)),
                Kind::Boxes { .. } => Machine::Location(LocationMachine::new(false, &opts)),
            };
            order.push(q.id.clone());
            machines.insert(q.id.clone(), m);
        }

        Ok(Self {
            order,
            machines,
            events: Vec::new(),
        })
    }

    /// Build a [`Question`] from a watch descriptor (`type`, `name`, `text`, optional `options`)
    /// and construct a single-watch [`FilterEngine`] while validating that `signal` (`"state"`,
    /// `"event"`, `"count"`, `"location"`) matches the watch kind.
    pub fn for_signal(
        signal: &str,
        watch_type: &str,
        name: impl Into<String>,
        text: impl Into<String>,
        choice_options: Option<Vec<String>>,
        opts: FilterOptions,
    ) -> Result<Self> {
        let kind = match watch_type {
            "yes_no" => Kind::YesNo,
            "choice" => Kind::Choice(
                choice_options.unwrap_or_else(|| vec!["a".to_string(), "b".to_string()]),
            ),
            "moment" => Kind::Moment,
            "number" | "count" => Kind::Count,
            "point" | "points" => Kind::Points { heatmap: false },
            "box" | "boxes" => Kind::Boxes { heatmap: false },
            other => {
                return Err(OpenWatchError::InvalidConfig(format!(
                    "unknown watch type '{other}'"
                )));
            }
        };
        let compatible = match signal {
            "state" => matches!(kind, Kind::YesNo | Kind::Choice(_)),
            "event" => matches!(kind, Kind::Moment),
            "count" => matches!(kind, Kind::Count),
            "location" => matches!(kind, Kind::Points { .. } | Kind::Boxes { .. }),
            other => {
                return Err(OpenWatchError::InvalidConfig(format!(
                    "unknown signal kind '{other}'"
                )));
            }
        };
        if !compatible {
            return Err(OpenWatchError::InvalidConfig(format!(
                "signal '{signal}' is incompatible with watch type '{watch_type}'"
            )));
        }
        let id = name.into();
        let q = Question {
            id: id.clone(),
            text: text.into(),
            kind,
        };
        let mut filters = BTreeMap::new();
        filters.insert(id, opts);
        Self::new(&[q], &filters)
    }

    /// Process a normalized [`SpecObservation`] through the [`FilterEngine`] for `question_id`.
    pub fn process_observation(
        &mut self,
        question_id: &str,
        obs: &SpecObservation,
        apply_throttle: bool,
    ) -> Vec<StreamEvent> {
        let Some(machine) = self.machines.get_mut(question_id) else {
            return Vec::new();
        };
        let emitted = match machine {
            Machine::State(sm) => sm.update_obs(obs),
            Machine::Event(em) => em.update_obs(obs, apply_throttle),
            Machine::Count(cm) => cm.update_obs(obs),
            Machine::Location(lm) => {
                lm.update_obs(obs);
                Vec::new()
            }
        };
        self.record_events(&emitted);
        emitted
    }

    /// Apply the throttle admission gate for an event watch.
    pub fn admit_event(&mut self, question_id: &str, t: f64) -> bool {
        match self.machines.get_mut(question_id) {
            Some(Machine::Event(em)) => em.admit(t),
            _ => true,
        }
    }

    /// Inspect final watch state matching `spec/signals/*.json`'s `expected.final` schema.
    pub fn watch_final_state(&self, question_id: &str) -> serde_json::Value {
        match self.machines.get(question_id) {
            Some(Machine::State(sm)) => serde_json::json!({
                "value": sm.current_value(),
                "active": sm.active(),
                "since": sm.since(),
            }),
            Some(Machine::Event(em)) => serde_json::json!({
                "count": em.count,
                "last_fired": em.last_fired,
            }),
            Some(Machine::Count(cm)) => serde_json::json!({
                "value": cm.level,
            }),
            Some(Machine::Location(lm)) => serde_json::json!({
                "box": lm.last_box,
                "point": lm.last_point,
            }),
            None => serde_json::Value::Null,
        }
    }

    /// Process one [`FrameResult`] and return any newly emitted semantic events.
    pub fn process_frame(&mut self, frame: &FrameResult) -> Vec<StreamEvent> {
        let mut emitted = Vec::new();
        for ans in &frame.answers {
            emitted.extend(self.process_answer(frame.t, ans));
        }
        self.record_events(&emitted);
        emitted
    }

    /// Process a single [`Answer`] at video timestamp `t`.
    pub fn process_answer(&mut self, t: f64, ans: &Answer) -> Vec<StreamEvent> {
        let Some(machine) = self.machines.get_mut(&ans.question) else {
            return Vec::new();
        };
        let conf = f64::from(ans.confidence);
        match (machine, &ans.value) {
            (Machine::State(sm), Value::YesNo(b)) if sm.is_yes_no => {
                sm.update(t, "span-03", Some(StateValue::YesNo(*b)), conf, None)
            }
            (Machine::State(sm), Value::Choice(s)) if !sm.is_yes_no => sm.update(
                t,
                "span-03",
                Some(StateValue::Choice(s.clone())),
                conf,
                None,
            ),
            (Machine::Event(em), Value::Moment(fired)) => {
                em.update_moment(t, "span-03", *fired, conf, None, true)
            }
            (Machine::Count(cm), Value::Count(v)) => cm.update_count(t, "span-03", *v, conf),
            (Machine::Location(lm), val) => {
                lm.update_v2(val, conf);
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    /// Close all active states when a stream finishes.
    pub fn finish(&mut self, reason: &str) -> Vec<StreamEvent> {
        let mut emitted = Vec::new();
        for name in &self.order {
            if let Some(Machine::State(sm)) = self.machines.get_mut(name) {
                emitted.extend(sm.finish(reason));
            }
        }
        self.record_events(&emitted);
        emitted
    }

    /// Current filtered value per question (`stream.values`).
    pub fn values(&self) -> BTreeMap<String, serde_json::Value> {
        let mut out = BTreeMap::new();
        for name in &self.order {
            if let Some(m) = self.machines.get(name) {
                let val = match m {
                    Machine::State(sm) => sm.current_value(),
                    Machine::Event(em) => em
                        .last_fired
                        .map(serde_json::Value::from)
                        .unwrap_or(serde_json::Value::Null),
                    Machine::Count(cm) => cm
                        .level
                        .map(serde_json::Value::from)
                        .unwrap_or(serde_json::Value::Null),
                    Machine::Location(lm) => lm.current_value(),
                };
                out.insert(name.clone(), val);
            }
        }
        out
    }

    /// All emitted events recorded in timeline order.
    pub fn events(&self) -> &[StreamEvent] {
        &self.events
    }

    /// Render a clean human- and LLM-readable timeline summary (`stream.timeline.to_text()`).
    pub fn timeline_text(&self) -> String {
        let mut lines = Vec::with_capacity(self.events.len());
        for ev in &self.events {
            match ev {
                StreamEvent::StateStarted {
                    name,
                    t,
                    value,
                    conf,
                    ..
                } => {
                    lines.push(format!("{t:6.1}s  START  {name}={value} (conf={conf:.2})"));
                }
                StreamEvent::StateEnded {
                    name,
                    t,
                    duration,
                    reason,
                    ..
                } => {
                    lines.push(format!(
                        "{t:6.1}s  END    {name} ({duration:.1}s, {reason})"
                    ));
                }
                StreamEvent::EventFired { name, t, conf, .. } => {
                    lines.push(format!("{t:6.1}s  FIRED  {name} (conf={conf:.2})"));
                }
                StreamEvent::CountChanged {
                    name,
                    t,
                    value,
                    previous,
                    ..
                } => {
                    let prev = previous
                        .map(|p| format!("{p}"))
                        .unwrap_or_else(|| "none".to_string());
                    lines.push(format!("{t:6.1}s  COUNT  {name}: {prev} -> {value}"));
                }
            }
        }
        lines.join("\n")
    }
}
