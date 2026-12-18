package openwatch

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

const (
	filterEpsilon     = 1e-6
	maxTimelineEvents = 10000
)

// DebounceSpec specifies a scalar or asymmetric (on, off) debounce duration in video seconds.
type DebounceSpec struct {
	On  float64
	Off float64
}

// DebounceScalar constructs a symmetric DebounceSpec where on == off == seconds.
func DebounceScalar(seconds float64) *DebounceSpec {
	return &DebounceSpec{On: seconds, Off: seconds}
}

// DebouncePair constructs an asymmetric (on, off) DebounceSpec.
func DebouncePair(on, off float64) *DebounceSpec {
	return &DebounceSpec{On: on, Off: off}
}

// MarshalJSON encodes DebounceSpec as [on, off] (or scalar when equal).
func (d DebounceSpec) MarshalJSON() ([]byte, error) {
	if d.On == d.Off {
		return json.Marshal(d.On)
	}
	return json.Marshal([2]float64{d.On, d.Off})
}

// UnmarshalJSON accepts either a single JSON number or a 2-element [on, off] array.
func (d *DebounceSpec) UnmarshalJSON(data []byte) error {
	var scalar float64
	if err := json.Unmarshal(data, &scalar); err == nil {
		d.On = scalar
		d.Off = scalar
		return nil
	}
	var arr []float64
	if err := json.Unmarshal(data, &arr); err == nil {
		if len(arr) != 2 {
			return fmt.Errorf("%w: debounce takes 1 or 2 values, got %d", ErrInvalidConfig, len(arr))
		}
		d.On = arr[0]
		d.Off = arr[1]
		return nil
	}
	return fmt.Errorf("%w: invalid debounce specification", ErrInvalidConfig)
}

// Hysteresis specifies (upper, lower) probability thresholds for yes_no state machines.
type Hysteresis struct {
	Upper float64
	Lower float64
}

// NewHysteresis constructs a Hysteresis pair.
func NewHysteresis(upper, lower float64) *Hysteresis {
	return &Hysteresis{Upper: upper, Lower: lower}
}

// MarshalJSON encodes Hysteresis as [upper, lower].
func (h Hysteresis) MarshalJSON() ([]byte, error) {
	return json.Marshal([2]float64{h.Upper, h.Lower})
}

// UnmarshalJSON accepts a 2-element [upper, lower] JSON array.
func (h *Hysteresis) UnmarshalJSON(data []byte) error {
	var arr []float64
	if err := json.Unmarshal(data, &arr); err != nil {
		return fmt.Errorf("%w: hysteresis needs two values", ErrInvalidConfig)
	}
	if len(arr) != 2 {
		return fmt.Errorf("%w: hysteresis needs two values, got %d", ErrInvalidConfig, len(arr))
	}
	h.Upper = arr[0]
	h.Lower = arr[1]
	return nil
}

// FilterOptions configures the 8 canonical client-side filter parameters for a question.
type FilterOptions struct {
	Debounce   *DebounceSpec `json:"debounce,omitempty"`
	Hysteresis *Hysteresis   `json:"hysteresis,omitempty"`
	Throttle   *float64      `json:"throttle,omitempty"`
	Timeout    *float64      `json:"timeout,omitempty"`
	Window     *float64      `json:"window,omitempty"`
	Deadband   *float64      `json:"deadband,omitempty"`
	Integer    *bool         `json:"integer,omitempty"`
	MinConf    *float64      `json:"min_conf,omitempty"`
}

// WhereLoc holds optional spatial coordinates attached to an observation or event.
type WhereLoc struct {
	Point *[2]float64 `json:"point"`
	Box   *[4]float64 `json:"box"`
}

// SpecObservation is a normalized observation input matching spec/signals/*.json.
type SpecObservation struct {
	T      float64
	Source string
	Value  any
	Conf   *float64
	Probs  map[string]float64
	Fired  *bool
	Onset  *float64
	Where  *WhereLoc
}

// EventType identifies the kind of semantic StreamEvent emitted by FilterEngine.
type EventType string

const (
	EventStateStarted EventType = "state_started"
	EventStateEnded   EventType = "state_ended"
	EventFired        EventType = "event_fired"
	EventCountChanged EventType = "count_changed"
)

// StreamEvent is a typed semantic event emitted by FilterEngine and its state machines.
type StreamEvent struct {
	Type       EventType
	ID         string
	Name       string
	Source     string
	T          float64
	ConfirmedT *float64
	StartT     *float64
	Duration   *float64
	Value      any
	Previous   any
	Conf       *float64
	PeakConf   *float64
	Reason     string
	Where      *WhereLoc
}

// MarshalJSON emits the exact canonical JSON shape for each StreamEvent variant.
func (e StreamEvent) MarshalJSON() ([]byte, error) {
	switch e.Type {
	case EventStateStarted:
		return json.Marshal(struct {
			Type       EventType `json:"type"`
			T          float64   `json:"t"`
			Name       string    `json:"name"`
			Source     string    `json:"source"`
			ID         string    `json:"id"`
			Value      any       `json:"value"`
			Previous   any       `json:"previous"`
			ConfirmedT float64   `json:"confirmed_t"`
			Conf       float64   `json:"conf"`
		}{
			Type:       e.Type,
			T:          e.T,
			Name:       e.Name,
			Source:     e.Source,
			ID:         e.ID,
			Value:      e.Value,
			Previous:   e.Previous,
			ConfirmedT: derefFloat(e.ConfirmedT),
			Conf:       derefFloat(e.Conf),
		})
	case EventStateEnded:
		return json.Marshal(struct {
			Type     EventType `json:"type"`
			T        float64   `json:"t"`
			Name     string    `json:"name"`
			Source   string    `json:"source"`
			ID       string    `json:"id"`
			Value    any       `json:"value"`
			StartT   float64   `json:"start_t"`
			PeakConf float64   `json:"peak_conf"`
			Reason   string    `json:"reason"`
			Duration float64   `json:"duration"`
		}{
			Type:     e.Type,
			T:        e.T,
			Name:     e.Name,
			Source:   e.Source,
			ID:       e.ID,
			Value:    e.Value,
			StartT:   derefFloat(e.StartT),
			PeakConf: derefFloat(e.PeakConf),
			Reason:   e.Reason,
			Duration: derefFloat(e.Duration),
		})
	case EventFired:
		return json.Marshal(struct {
			Type   EventType `json:"type"`
			T      float64   `json:"t"`
			Name   string    `json:"name"`
			Source string    `json:"source"`
			Conf   float64   `json:"conf"`
			Where  *WhereLoc `json:"where"`
		}{
			Type:   e.Type,
			T:      e.T,
			Name:   e.Name,
			Source: e.Source,
			Conf:   derefFloat(e.Conf),
			Where:  e.Where,
		})
	case EventCountChanged:
		return json.Marshal(struct {
			Type     EventType `json:"type"`
			T        float64   `json:"t"`
			Name     string    `json:"name"`
			Source   string    `json:"source"`
			Value    any       `json:"value"`
			Previous any       `json:"previous"`
		}{
			Type:     e.Type,
			T:        e.T,
			Name:     e.Name,
			Source:   e.Source,
			Value:    e.Value,
			Previous: e.Previous,
		})
	default:
		return nil, fmt.Errorf("unknown event type %q", e.Type)
	}
}

func derefFloat(p *float64) float64 {
	if p == nil {
		return 0
	}
	return *p
}

func floatPtr(v float64) *float64 {
	return &v
}

// RoundHalfToEven rounds x to the nearest integer with ties to even
// (matching Python's round() semantics pinned by spec/signals/).
func RoundHalfToEven(x float64) float64 {
	if r := math.RoundToEven(x); r != 0 {
		return r
	}
	return 0
}

// EventMachine filters moment observations with throttle and min_conf.
type EventMachine struct {
	name          string
	throttle      float64
	minConf       *float64
	LastFired     *float64
	Count         uint64
	lastDelivered *float64
}

// NewEventMachine creates and validates an EventMachine for a moment question.
func NewEventMachine(name string, opts FilterOptions) (*EventMachine, error) {
	throttle := 0.0
	if opts.Throttle != nil {
		throttle = *opts.Throttle
	}
	if throttle < 0 {
		return nil, fmt.Errorf("%w: throttle must be >= 0", ErrInvalidConfig)
	}
	var minConf *float64
	if opts.MinConf != nil {
		v := *opts.MinConf
		minConf = &v
	}
	return &EventMachine{
		name:     name,
		throttle: throttle,
		minConf:  minConf,
	}, nil
}

// UpdateObs processes one moment observation. When applyThrottle is true, Admit is
// consulted before emitting the EventFired event.
func (em *EventMachine) UpdateObs(obs SpecObservation, applyThrottle bool) []StreamEvent {
	if obs.Fired == nil || !*obs.Fired {
		return nil
	}
	conf := derefFloat(obs.Conf)
	if em.minConf != nil && conf < *em.minConf {
		return nil
	}
	onset := obs.T
	if obs.Onset != nil {
		onset = *obs.Onset
	}
	em.LastFired = floatPtr(onset)
	em.Count++
	if applyThrottle && !em.Admit(onset) {
		return nil
	}
	var whereCopy *WhereLoc
	if obs.Where != nil {
		w := *obs.Where
		whereCopy = &w
	}
	return []StreamEvent{
		{
			Type:   EventFired,
			Name:   em.name,
			Source: obs.Source,
			T:      onset,
			Conf:   floatPtr(conf),
			Where:  whereCopy,
		},
	}
}

// Admit checks and updates the throttle gate for timestamp t.
func (em *EventMachine) Admit(t float64) bool {
	if em.throttle <= 0 {
		return true
	}
	if em.lastDelivered != nil && t-*em.lastDelivered < em.throttle {
		return false
	}
	em.lastDelivered = floatPtr(t)
	return true
}

type countSample struct {
	t float64
	v float64
}

// CountMachine filters count observations using a rolling median window, deadband,
// round-half-to-even integer quantization, and min_conf.
type CountMachine struct {
	name     string
	window   float64
	deadband float64
	integer  bool
	minConf  *float64
	samples  []countSample
	Level    *float64
}

// NewCountMachine creates and validates a CountMachine for a count question.
func NewCountMachine(name string, opts FilterOptions) (*CountMachine, error) {
	window := 1.0
	if opts.Window != nil {
		window = *opts.Window
	}
	deadband := 0.6
	if opts.Deadband != nil {
		deadband = *opts.Deadband
	}
	if window < 0 || deadband < 0 {
		return nil, fmt.Errorf("%w: window and deadband must be >= 0", ErrInvalidConfig)
	}
	integer := true
	if opts.Integer != nil {
		integer = *opts.Integer
	}
	var minConf *float64
	if opts.MinConf != nil {
		v := *opts.MinConf
		minConf = &v
	}
	return &CountMachine{
		name:     name,
		window:   window,
		deadband: deadband,
		integer:  integer,
		minConf:  minConf,
	}, nil
}

func coerceNumeric(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, false
		}
		return x, true
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case uint64:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	case bool:
		if x {
			return 1.0, true
		}
		return 0.0, true
	case string:
		if x == "" {
			return 0, false
		}
		f, err := strconv.ParseFloat(x, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

// UpdateObs processes one numeric observation and emits CountChanged if the smoothed
// level moved past the deadband.
func (cm *CountMachine) UpdateObs(obs SpecObservation) []StreamEvent {
	conf := derefFloat(obs.Conf)
	if cm.minConf != nil && conf < *cm.minConf {
		return nil
	}
	val, ok := coerceNumeric(obs.Value)
	if !ok {
		return nil
	}

	cm.samples = append(cm.samples, countSample{t: obs.T, v: val})
	drop := 0
	for drop < len(cm.samples) && obs.T-cm.samples[drop].t > cm.window {
		drop++
	}
	if drop > 0 {
		remaining := make([]countSample, len(cm.samples)-drop)
		copy(remaining, cm.samples[drop:])
		cm.samples = remaining
	}

	vals := make([]float64, len(cm.samples))
	for i, s := range cm.samples {
		vals[i] = s.v
	}
	sort.Float64s(vals)
	mid := len(vals) / 2
	var smoothed float64
	if len(vals)%2 == 1 {
		smoothed = vals[mid]
	} else {
		smoothed = (vals[mid-1] + vals[mid]) / 2.0
	}

	if cm.Level != nil && math.Abs(smoothed-*cm.Level) < cm.deadband {
		return nil
	}
	level := smoothed
	if cm.integer {
		level = RoundHalfToEven(smoothed)
	}
	if cm.Level != nil && *cm.Level == level {
		return nil
	}
	var prev any
	if cm.Level != nil {
		prev = *cm.Level
	}
	cm.Level = floatPtr(level)
	return []StreamEvent{
		{
			Type:     EventCountChanged,
			Name:     cm.name,
			Source:   obs.Source,
			T:        obs.T,
			Value:    level,
			Previous: prev,
		},
	}
}

// LocationMachine tracks the latest confident point(s) or box(es).
type LocationMachine struct {
	isPoints  bool
	minConf   *float64
	points    []Point
	boxes     []Rect
	LastBox   *[4]float64
	LastPoint *[2]float64
}

// NewLocationMachine creates a LocationMachine for a points or boxes question.
func NewLocationMachine(isPoints bool, opts FilterOptions) *LocationMachine {
	var minConf *float64
	if opts.MinConf != nil {
		v := *opts.MinConf
		minConf = &v
	}
	return &LocationMachine{
		isPoints: isPoints,
		minConf:  minConf,
		points:   []Point{},
		boxes:    []Rect{},
	}
}

// UpdateObs updates location state from a normalized spec observation.
func (lm *LocationMachine) UpdateObs(obs SpecObservation) {
	conf := derefFloat(obs.Conf)
	if lm.minConf != nil && conf < *lm.minConf {
		return
	}
	if obs.Where != nil {
		if obs.Where.Box != nil {
			b := *obs.Where.Box
			lm.LastBox = &b
		} else {
			lm.LastBox = nil
		}
		if obs.Where.Point != nil {
			p := *obs.Where.Point
			lm.LastPoint = &p
		} else {
			lm.LastPoint = nil
		}
	} else {
		lm.LastBox = nil
		lm.LastPoint = nil
	}
}

func (lm *LocationMachine) updateV2(value Value, conf float64) {
	if lm.minConf != nil && conf < *lm.minConf {
		return
	}
	switch value.Type {
	case KindTypePoints:
		pts := make([]Point, len(value.Points))
		copy(pts, value.Points)
		lm.points = pts
		if len(pts) > 0 {
			p := [2]float64{float64(pts[0].X), float64(pts[0].Y)}
			lm.LastPoint = &p
		} else {
			lm.LastPoint = nil
		}
	case KindTypeBoxes:
		bxs := make([]Rect, len(value.Boxes))
		copy(bxs, value.Boxes)
		lm.boxes = bxs
		if len(bxs) > 0 {
			b := [4]float64{float64(bxs[0].X0), float64(bxs[0].Y0), float64(bxs[0].X1), float64(bxs[0].Y1)}
			lm.LastBox = &b
		} else {
			lm.LastBox = nil
		}
	}
}

func (lm *LocationMachine) currentValue() any {
	if lm.isPoints {
		out := make([]Point, len(lm.points))
		copy(out, lm.points)
		return out
	}
	out := make([]Rect, len(lm.boxes))
	copy(out, lm.boxes)
	return out
}

// QuestionFromWatch maps a canonical watch specification (type, id, text, options)
// into a Span-03 v2 Question.
func QuestionFromWatch(watchType, id, text string, options []string) (Question, error) {
	if strings.TrimSpace(id) == "" {
		id = "w"
	}
	if strings.TrimSpace(text) == "" {
		text = id
	}
	switch watchType {
	case "yes_no":
		return Question{ID: id, Text: text, Kind: KindYesNo()}, nil
	case "choice":
		opts := options
		if len(opts) < MinChoiceOptions {
			opts = []string{"a", "b"}
		}
		return Question{ID: id, Text: text, Kind: KindChoice(opts...)}, nil
	case "moment":
		return Question{ID: id, Text: text, Kind: KindMoment()}, nil
	case "count", "number":
		return Question{ID: id, Text: text, Kind: KindCount()}, nil
	case "point", "points":
		return Question{ID: id, Text: text, Kind: KindPoints(false)}, nil
	case "box", "boxes":
		return Question{ID: id, Text: text, Kind: KindBoxes(false)}, nil
	default:
		return Question{}, fmt.Errorf("%w: unsupported watch type %q", ErrInvalidConfig, watchType)
	}
}

// ValidateSignalForKind verifies that a requested semantic signal ("state", "event",
// "count", "location") is compatible with the question's Kind.
func ValidateSignalForKind(signal string, kind Kind) error {
	switch signal {
	case "state":
		if kind.Type != KindTypeYesNo && kind.Type != KindTypeChoice {
			return fmt.Errorf("%w: a state signal needs a yes_no or choice watch, got %q", ErrInvalidConfig, kind.Type)
		}
	case "event":
		if kind.Type != KindTypeMoment {
			return fmt.Errorf("%w: an event signal needs a moment watch, got %q", ErrInvalidConfig, kind.Type)
		}
	case "count":
		if kind.Type != KindTypeCount {
			return fmt.Errorf("%w: a count signal needs a count watch, got %q", ErrInvalidConfig, kind.Type)
		}
	case "location":
		if kind.Type != KindTypePoints && kind.Type != KindTypeBoxes {
			return fmt.Errorf("%w: a location signal needs a points or boxes watch, got %q", ErrInvalidConfig, kind.Type)
		}
	default:
		return fmt.Errorf("%w: unknown signal kind %q", ErrInvalidConfig, signal)
	}
	return nil
}

// NewFilterEngineForSignal validates that signal matches q.Kind and constructs a FilterEngine
// configured for q with opts.
func NewFilterEngineForSignal(q Question, signal string, opts FilterOptions) (*FilterEngine, error) {
	if err := ValidateSignalForKind(signal, q.Kind); err != nil {
		return nil, err
	}
	return NewFilterEngine([]Question{q}, map[string]FilterOptions{q.ID: opts})
}

type filterMachine interface {
	answer(float64, Value, float64) []StreamEvent
	observe(SpecObservation, bool) []StreamEvent
	currentValue() any
	snapshot() map[string]any
}

func (sm *StateMachine) answer(t float64, v Value, conf float64) []StreamEvent {
	obs := SpecObservation{T: t, Source: "span-03", Conf: &conf, Value: v.Choice}
	if sm.isYesNo {
		obs.Value = v.Bool
	}
	return sm.UpdateObs(obs)
}
func (sm *StateMachine) observe(obs SpecObservation, _ bool) []StreamEvent { return sm.UpdateObs(obs) }
func (sm *StateMachine) currentValue() any                                 { return sm.CurrentValue() }
func (sm *StateMachine) snapshot() map[string]any {
	return map[string]any{"value": sm.CurrentValue(), "active": sm.Active(), "since": sm.Since()}
}

func (em *EventMachine) answer(t float64, v Value, conf float64) []StreamEvent {
	return em.UpdateObs(SpecObservation{T: t, Source: "span-03", Conf: &conf, Fired: &v.Bool}, true)
}
func (em *EventMachine) observe(obs SpecObservation, gate bool) []StreamEvent {
	return em.UpdateObs(obs, gate)
}
func (em *EventMachine) currentValue() any {
	if em.LastFired == nil {
		return nil
	}
	return *em.LastFired
}
func (em *EventMachine) snapshot() map[string]any {
	return map[string]any{"count": em.Count, "last_fired": em.LastFired}
}

func (cm *CountMachine) answer(t float64, v Value, conf float64) []StreamEvent {
	return cm.UpdateObs(SpecObservation{T: t, Source: "span-03", Conf: &conf, Value: v.Count})
}
func (cm *CountMachine) observe(obs SpecObservation, _ bool) []StreamEvent { return cm.UpdateObs(obs) }
func (cm *CountMachine) currentValue() any {
	if cm.Level == nil {
		return nil
	}
	return *cm.Level
}
func (cm *CountMachine) snapshot() map[string]any { return map[string]any{"value": cm.Level} }

func (lm *LocationMachine) answer(_ float64, v Value, conf float64) []StreamEvent {
	lm.updateV2(v, conf)
	return nil
}
func (lm *LocationMachine) observe(obs SpecObservation, _ bool) []StreamEvent {
	lm.UpdateObs(obs)
	return nil
}
func (lm *LocationMachine) snapshot() map[string]any {
	return map[string]any{"box": lm.LastBox, "point": lm.LastPoint}
}

type registeredFilter struct {
	kind KindType
	filterMachine
}

// FilterEngine is the complete client-side perception state engine
// (8 canonical filters, semantic events, current values, and timeline).
type FilterEngine struct {
	order    []string
	machines map[string]registeredFilter
	events   []StreamEvent
}

// NewFilterEngine constructs a FilterEngine for the declared stream questions and per-question filters.
func NewFilterEngine(questions []Question, filters map[string]FilterOptions) (*FilterEngine, error) {
	known := make(map[string]struct{}, len(questions))
	for _, q := range questions {
		known[q.ID] = struct{}{}
	}
	for key := range filters {
		if _, ok := known[key]; !ok {
			return nil, fmt.Errorf("%w: filter references unknown question id %q", ErrInvalidConfig, key)
		}
	}

	order := make([]string, 0, len(questions))
	machines := make(map[string]registeredFilter, len(questions))
	for _, q := range questions {
		opts := filters[q.ID]
		slot := registeredFilter{kind: q.Kind.Type}
		switch q.Kind.Type {
		case KindTypeYesNo:
			sm, err := NewStateMachine(q.ID, true, opts)
			if err != nil {
				return nil, err
			}
			slot.filterMachine = sm
		case KindTypeChoice:
			sm, err := NewStateMachine(q.ID, false, opts)
			if err != nil {
				return nil, err
			}
			slot.filterMachine = sm
		case KindTypeMoment:
			em, err := NewEventMachine(q.ID, opts)
			if err != nil {
				return nil, err
			}
			slot.filterMachine = em
		case KindTypeCount:
			cm, err := NewCountMachine(q.ID, opts)
			if err != nil {
				return nil, err
			}
			slot.filterMachine = cm
		case KindTypePoints:
			slot.filterMachine = NewLocationMachine(true, opts)
		case KindTypeBoxes:
			slot.filterMachine = NewLocationMachine(false, opts)
		default:
			return nil, fmt.Errorf("%w: unsupported question kind %q", ErrInvalidConfig, q.Kind.Type)
		}
		order = append(order, q.ID)
		machines[q.ID] = slot
	}

	return &FilterEngine{
		order:    order,
		machines: machines,
	}, nil
}

func (fe *FilterEngine) recordEvents(emitted []StreamEvent) {
	if len(emitted) == 0 {
		return
	}
	fe.events = append(fe.events, emitted...)
	if len(fe.events) > maxTimelineEvents {
		excess := len(fe.events) - maxTimelineEvents
		trimmed := make([]StreamEvent, maxTimelineEvents)
		copy(trimmed, fe.events[excess:])
		fe.events = trimmed
	}
}

// ProcessFrame feeds all answers in a FrameResult through the engine and returns
// any newly emitted semantic events.
func (fe *FilterEngine) ProcessFrame(frame *FrameResult) []StreamEvent {
	var emitted []StreamEvent
	for _, ans := range frame.Answers {
		emitted = append(emitted, fe.ProcessAnswer(frame.T, ans)...)
	}
	fe.recordEvents(emitted)
	return emitted
}

// ProcessAnswer feeds a single Answer at video timestamp t through its question's machine.
func (fe *FilterEngine) ProcessAnswer(t float64, ans Answer) []StreamEvent {
	slot, ok := fe.machines[ans.Question]
	if !ok || slot.kind != ans.Value.Type {
		return nil
	}
	return slot.answer(t, ans.Value, float64(ans.Confidence))
}

// ValidateAnswerKind checks that an Answer's Value.Type matches the declared Question Kind
// if the question is registered in this FilterEngine.
func (fe *FilterEngine) ValidateAnswerKind(ans Answer) error {
	slot, ok := fe.machines[ans.Question]
	if !ok {
		return nil
	}
	if ans.Value.Type != slot.kind {
		return fmt.Errorf("%w: answer for %q has value type %q, expected %q",
			ErrProtocol, ans.Question, ans.Value.Type, slot.kind)
	}
	return nil
}

// ProcessObservation feeds a normalized SpecObservation for questionID through its
// configured filter machine and records any emitted events.
func (fe *FilterEngine) ProcessObservation(questionID string, obs SpecObservation, applyThrottle bool) []StreamEvent {
	slot, ok := fe.machines[questionID]
	if !ok {
		return nil
	}
	emitted := slot.observe(obs, applyThrottle)
	fe.recordEvents(emitted)
	return emitted
}

// AdmitEvent consults the throttle gate for a moment question's EventMachine.
func (fe *FilterEngine) AdmitEvent(questionID string, t float64) bool {
	gate, ok := fe.machines[questionID].filterMachine.(interface{ Admit(float64) bool })
	return !ok || gate.Admit(t)
}

// FinalState returns the canonical final-state snapshot map for questionID matching
// the schema verified by spec/signals/*.json.
func (fe *FilterEngine) FinalState(questionID string) (map[string]any, error) {
	slot, ok := fe.machines[questionID]
	if !ok {
		return nil, fmt.Errorf("%w: unknown question id %q", ErrInvalidConfig, questionID)
	}
	return slot.snapshot(), nil
}

// Finish closes all active state machines when a stream finishes.
func (fe *FilterEngine) Finish(reason string) []StreamEvent {
	var emitted []StreamEvent
	for _, name := range fe.order {
		if slot, ok := fe.machines[name].filterMachine.(interface{ Finish(string) []StreamEvent }); ok {
			emitted = append(emitted, slot.Finish(reason)...)
		}
	}
	fe.recordEvents(emitted)
	return emitted
}

// Values returns a snapshot of the current filtered value for each declared question.
func (fe *FilterEngine) Values() map[string]any {
	out := make(map[string]any, len(fe.order))
	for _, name := range fe.order {
		out[name] = fe.machines[name].currentValue()
	}
	return out
}

// Events returns a copy of all emitted events recorded in timeline order (bounded at 10,000).
func (fe *FilterEngine) Events() []StreamEvent {
	out := make([]StreamEvent, len(fe.events))
	copy(out, fe.events)
	return out
}

// TimelineText renders a human- and LLM-readable timeline summary of recorded events.
func (fe *FilterEngine) TimelineText() string {
	lines := make([]string, 0, len(fe.events))
	for _, ev := range fe.events {
		switch ev.Type {
		case EventStateStarted:
			valBytes, _ := json.Marshal(ev.Value)
			lines = append(lines, fmt.Sprintf("%6.1fs  START  %s=%s (conf=%.2f)",
				ev.T, ev.Name, string(valBytes), derefFloat(ev.Conf)))
		case EventStateEnded:
			lines = append(lines, fmt.Sprintf("%6.1fs  END    %s (%.1fs, %s)",
				ev.T, ev.Name, derefFloat(ev.Duration), ev.Reason))
		case EventFired:
			lines = append(lines, fmt.Sprintf("%6.1fs  FIRED  %s (conf=%.2f)",
				ev.T, ev.Name, derefFloat(ev.Conf)))
		case EventCountChanged:
			prev := "none"
			if ev.Previous != nil {
				prev = fmt.Sprintf("%v", ev.Previous)
			}
			lines = append(lines, fmt.Sprintf("%6.1fs  COUNT  %s: %s -> %v",
				ev.T, ev.Name, prev, ev.Value))
		}
	}
	return strings.Join(lines, "\n")
}
