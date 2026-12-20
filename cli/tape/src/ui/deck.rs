//! A transfer drawn live: its work cut into cells that rise as bytes leave

use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use ratatui::buffer::Buffer;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::text::{Line, Span};
use ratatui::widgets::Widget;

use tape_core::thresholds::NetworkParams;
use tape_core::types::{SpoolIndex, StorageUnits};
use tape_crypto::address::Address;
use tape_sdk::progress::{Step, UnitKind};

use crate::span::format_span;
use crate::ui::format::{format_count, format_rate, format_size, shorten};
use crate::ui::theme::{reel, Theme, BODY_INDENT, DONE, FACT_GAP, LEAD_INDENT, LEVELS, TROUBLE};

/// Columns of the widest bar
const BAR_WIDTH: u16 = 40;

/// Columns kept beside the bar for the percent, the rate and the time left
const STATS_WIDTH: u16 = 33;

/// A terminal narrower than this gets the deck on one line
const NARROW: u16 = 60;

const FULL_HEIGHT: u16 = 3;
const BRIEF_HEIGHT: u16 = 1;
const ROW: Constraint = Constraint::Length(1);

/// Columns of the mark that opens the title line, and the blank after it
const LEAD_WIDTH: usize = 2;

/// Characters of the title a one-line deck keeps
const BRIEF_TITLE: usize = 24;

/// A drawn level closes most of its gap to the true one in this long
const EASE: Duration = Duration::from_millis(120);

/// A cell that started over draws as trouble for this long
const FLASH: Duration = Duration::from_millis(600);

/// The closing sweep crosses the bar in this long
const SWEEP: Duration = Duration::from_millis(300);

/// The rate is measured over this much of the recent past
const RATE_SPAN: Duration = Duration::from_secs(3);

/// The time left shows once bytes have moved for this long
const ESTIMATE_AFTER: Duration = Duration::from_secs(3);

/// A transfer that has moved nothing for this long shows no rate
const QUIET_AFTER: Duration = Duration::from_secs(1);

/// A time left under this is not worth showing
const SHORTEST_ESTIMATE: Duration = Duration::from_secs(1);

/// Samples the rate always keeps, the two ends of its span
const RATE_ENDS: usize = 2;

const FULL: f64 = 1.0;
const PERCENT: f64 = 100.0;

/// A column the closing sweep has passed
const SWEPT: Mark = Mark { level: FULL, look: Look::Held };

/// A column nothing has touched
const IDLE: Mark = Mark { level: 0.0, look: Look::Idle };

/// The part of its write a unit is in, or the one part a read has
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    Encode,
    Register,
    Store,
    Read,
}

impl Phase {
    fn as_str(self) -> &'static str {
        match self {
            Self::Encode => "encode",
            Self::Register => "register",
            Self::Store => "store",
            Self::Read => "read",
        }
    }
}

/// How a cell stands with the network
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum State {
    #[default]
    Idle,
    Moving,
    Held,
    Failed,
}

/// How a column is drawn
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Look {
    Idle,
    Moving,
    Held,
    Trouble,
}

#[derive(Clone, Copy, Debug)]
struct Mark {
    level: f64,
    look: Look,
}

/// One slice, or one unit drawn whole
#[derive(Clone, Copy, Debug, Default)]
struct Cell {
    /// Share of the cell's bytes that have left
    level: f64,
    /// The level on screen, easing up to `level`
    shown: f64,
    state: State,
    /// When the cell last started over
    retried: Option<Duration>,
}

impl Cell {
    // a drawn level rises toward the true one and never passes it
    fn ease(&mut self, elapsed: Duration) {
        if self.level <= self.shown {
            self.shown = self.level;
            return;
        }
        let closed = FULL - (-elapsed.as_secs_f64() / EASE.as_secs_f64()).exp();
        self.shown += (self.level - self.shown) * closed;
    }

    fn mark(&self, now: Duration) -> Mark {
        let is_flashing = self.retried.is_some_and(|at| now.saturating_sub(at) < FLASH);
        let look = match self.state {
            State::Idle => Look::Idle,
            State::Moving if is_flashing => Look::Trouble,
            State::Moving => Look::Moving,
            State::Held => Look::Held,
            State::Failed => Look::Trouble,
        };
        let level = if self.state == State::Held { FULL } else { self.shown };
        Mark { level, look }
    }
}

/// What has come back of a unit being read: each slice's bytes, and how many slices came whole
///
/// A read needs any k of a track's slices and can't say ahead which will come,
/// so its cells stand for what is needed and fill first to last.
#[derive(Default)]
struct Arrivals {
    received: HashMap<SpoolIndex, u64>,
    /// Bytes of one slice, once a slice has said
    slice_size: u64,
    fetched: usize,
}

impl Arrivals {
    /// Bytes arrived so far, counting no slice past its own size
    fn total(&self) -> u64 {
        let mut total = 0;
        for bytes in self.received.values() {
            total += (*bytes).min(self.slice_size);
        }
        total
    }
}

struct Unit {
    size: StorageUnits,
    phase: Option<Phase>,
    slices: Vec<Cell>,
    /// The unit drawn as one cell
    whole: Cell,
    /// Set while the unit is read back
    arrivals: Option<Arrivals>,
    /// True when the tape already held the unit, so none of it moved
    is_skipped: bool,
}

impl Unit {
    fn new(size: StorageUnits) -> Self {
        Self {
            size,
            phase: None,
            slices: Vec::new(),
            whole: Cell::default(),
            arrivals: None,
            is_skipped: false,
        }
    }

    /// Ease every cell toward where the unit stands. A unit being read has `needed` cells.
    fn settle(&mut self, elapsed: Duration, needed: usize) {
        self.fill(needed);
        for slice in &mut self.slices {
            slice.ease(elapsed);
        }
        if self.whole.state != State::Held && !self.slices.is_empty() {
            self.fold();
        }
        self.whole.ease(elapsed);
    }

    /// Lay what has arrived of a read across the unit's cells, first cell first
    fn fill(&mut self, needed: usize) {
        let Some(arrivals) = &self.arrivals else {
            return;
        };
        if self.slices.len() != needed {
            self.slices = vec![Cell::default(); needed];
        }
        let size = arrivals.slice_size as f64;
        let mut left = arrivals.total() as f64;
        for (position, cell) in self.slices.iter_mut().enumerate() {
            cell.level = match size > 0.0 {
                true => (left / size).clamp(0.0, FULL),
                false => 0.0,
            };
            left -= size;
            cell.state = if position < arrivals.fetched {
                State::Held
            } else if cell.level > 0.0 {
                State::Moving
            } else {
                State::Idle
            };
        }
    }

    /// Sum the slices up into the unit's own cell
    fn fold(&mut self) {
        let mut level = 0.0;
        let mut is_failed = false;
        let mut is_touched = false;
        let mut retried = None;
        for slice in &self.slices {
            level += slice.level;
            is_failed |= slice.state == State::Failed;
            is_touched |= slice.state != State::Idle;
            retried = retried.max(slice.retried);
        }

        self.whole.level = level / self.slices.len() as f64;
        self.whole.retried = retried;
        self.whole.state = if is_failed {
            State::Failed
        } else if is_touched {
            State::Moving
        } else {
            State::Idle
        };
    }

    /// How many of the unit's `count` slices their nodes hold
    fn stored_slices(&self, count: usize) -> usize {
        if self.whole.state == State::Held {
            return count;
        }
        let mut stored = 0;
        for slice in &self.slices {
            stored += usize::from(slice.state == State::Held);
        }
        stored
    }

    /// True once enough slices are held to complete the unit
    fn is_stored(&self) -> bool {
        self.whole.state == State::Held
    }

    /// Add `count` of the unit's slice cells, from `first` on, to a column's tally
    fn tally(&self, tally: &mut Tally, first: usize, count: usize, now: Duration) {
        // a unit with no slice cells has not started, or is done with them
        if self.slices.is_empty() {
            tally.add(self.under_way(self.whole.mark(now)), count);
            return;
        }
        let covered = self
            .slices
            .iter()
            .skip(first)
            .take(count);
        for slice in covered {
            tally.add(self.under_way(slice.mark(now)), 1);
        }
    }

    /// A cell's mark, with an idle cell drawn as moving from the floor once the unit's register has gone out
    fn under_way(&self, mark: Mark) -> Mark {
        match mark.look == Look::Idle && self.is_registered() {
            true => Mark { level: 0.0, look: Look::Moving },
            false => mark,
        }
    }

    /// True once the unit's register has gone out
    fn is_registered(&self) -> bool {
        match self.phase {
            Some(Phase::Register | Phase::Store) => true,
            Some(Phase::Encode | Phase::Read) | None => false,
        }
    }
}

/// What the cells of one bar column add up to
#[derive(Default)]
struct Tally {
    level: f64,
    cells: usize,
    held: usize,
    is_troubled: bool,
    is_touched: bool,
}

impl Tally {
    fn add(&mut self, mark: Mark, cells: usize) {
        self.level += mark.level * cells as f64;
        self.cells += cells;
        if mark.look == Look::Held {
            self.held += cells;
        }
        self.is_troubled |= mark.look == Look::Trouble;
        self.is_touched |= mark.look != Look::Idle;
    }

    /// One cell's own mark, or the mean of several: solid only when every one is held
    fn mark(&self) -> Mark {
        if self.cells == 0 {
            return IDLE;
        }
        let look = if self.is_troubled {
            Look::Trouble
        } else if self.held == self.cells {
            Look::Held
        } else if self.is_touched {
            Look::Moving
        } else {
            Look::Idle
        };
        Mark { level: self.level / self.cells as f64, look }
    }
}

enum Outcome {
    Running,
    Done { since: Duration },
    Failed,
}

struct Sample {
    at: Duration,
    /// Payload bytes the transfer had moved
    moved: f64,
}

/// The two parts of a status line: what stands out, and the rest
struct Status {
    head: String,
    rest: String,
}

/// How many of a transfer's units are through each part of a write
#[derive(Default)]
struct Counts {
    registered: usize,
    stored: usize,
    /// Units the tape already held
    skipped: usize,
    /// True while a unit's register is out and its slices have yet to start
    is_registering: bool,
    /// True while a unit's slices are uploading
    is_storing: bool,
}

/// A transfer's progress, and the three lines that draw it
pub struct Deck {
    title: String,
    params: NetworkParams,
    theme: Theme,

    kind: UnitKind,
    units: Vec<Unit>,
    /// The unit each registered track is
    tracks: HashMap<Address, usize>,
    /// True when the transfer reads units back, which need fewer slices than a write sends
    is_reading: bool,
    outcome: Outcome,

    now: Duration,
    moving_since: Option<Duration>,
    /// When the transfer last moved a byte
    gained_at: Option<Duration>,
    samples: VecDeque<Sample>,
}

impl Deck {
    /// Columns of the widest deck
    pub const WIDTH: u16 = BODY_INDENT + BAR_WIDTH + STATS_WIDTH;

    /// A deck for a transfer that has reported nothing yet
    pub fn new(title: String, params: NetworkParams, theme: Theme) -> Self {
        Self {
            title,
            params,
            theme,
            kind: UnitKind::Track,
            units: Vec::new(),
            tracks: HashMap::new(),
            is_reading: false,
            outcome: Outcome::Running,
            now: Duration::ZERO,
            moving_since: None,
            gained_at: None,
            samples: VecDeque::new(),
        }
    }

    /// Rows the deck takes at a width
    pub fn height(width: u16) -> u16 {
        if width < NARROW { BRIEF_HEIGHT } else { FULL_HEIGHT }
    }

    /// Take in one step of the transfer
    pub fn apply(&mut self, step: &Step) {
        match step {
            Step::Planned { kind, sizes } => self.plan(*kind, sizes),
            Step::Skipped { unit } => self.skip(*unit),
            Step::Encoding { unit } => self.enter(*unit, Phase::Encode),
            Step::Registering { unit } => self.enter(*unit, Phase::Register),
            Step::Storing { unit, track } => self.bind(*unit, *track),
            Step::Fetching { unit, track } => self.open(*unit, *track),
            Step::Moved { track, slice, moved, size } => self.advance(*track, *slice, *moved, *size),
            Step::Stored { track, slice } => self.hold(*track, *slice),
            Step::Fetched { track, slice } => self.land(*track, *slice),
            Step::Retried { track, slice } => self.restart(*track, *slice),
            Step::Failed { track, slice } => self.drop_slice(*track, *slice),
            Step::Done { track } => self.complete(*track),
        }
    }

    /// Move the deck's clock to `now`, measured from the transfer's start
    pub fn tick(&mut self, now: Duration) {
        let elapsed = now.saturating_sub(self.now);
        self.now = now;
        let needed = self.params.k();
        for unit in &mut self.units {
            unit.settle(elapsed, needed);
        }
        self.sample();
    }

    /// Begin the closing sweep of a transfer that succeeded
    pub fn finish(&mut self) {
        self.outcome = Outcome::Done { since: self.now };
    }

    /// Mark the transfer failed, keeping every cell as it stands
    pub fn fail(&mut self) {
        self.outcome = Outcome::Failed;
    }

    /// True once the deck has nothing left to animate
    pub fn is_settled(&self) -> bool {
        match self.outcome {
            Outcome::Running => false,
            Outcome::Done { since } => self.now.saturating_sub(since) >= SWEEP,
            Outcome::Failed => true,
        }
    }

    fn plan(&mut self, kind: UnitKind, sizes: &[StorageUnits]) {
        self.kind = kind;
        self.units.clear();
        self.tracks.clear();
        self.is_reading = false;
        for size in sizes {
            self.units.push(Unit::new(*size));
        }
    }

    fn enter(&mut self, unit: usize, phase: Phase) {
        if let Some(unit) = self.units.get_mut(unit) {
            unit.phase = Some(phase);
        }
    }

    /// Draw a unit the tape already holds as held, with none of its bytes counted as moved
    fn skip(&mut self, unit: usize) {
        if let Some(unit) = self.units.get_mut(unit) {
            unit.whole.level = FULL;
            unit.whole.state = State::Held;
            unit.is_skipped = true;
        }
    }

    fn bind(&mut self, unit: usize, track: Address) {
        self.tracks.insert(track, unit);
        self.enter(unit, Phase::Store);
    }

    /// Start reading a unit back from its track
    fn open(&mut self, unit: usize, track: Address) {
        self.tracks.insert(track, unit);
        self.is_reading = true;
        if let Some(unit) = self.units.get_mut(unit) {
            unit.phase = Some(Phase::Read);
            unit.arrivals = Some(Arrivals::default());
        }
    }

    fn advance(&mut self, track: Address, slice: SpoolIndex, moved: StorageUnits, size: StorageUnits) {
        if let Some(arrivals) = self.arrivals_mut(track) {
            arrivals.slice_size = size.to_bytes();
            arrivals.received.insert(slice, moved.to_bytes());
            return;
        }
        let Some(cell) = self.slice_mut(track, slice) else {
            return;
        };
        if cell.state != State::Held {
            cell.level = share(moved, size);
            cell.state = State::Moving;
        }
    }

    /// A slice of a unit being read has come whole
    fn land(&mut self, track: Address, slice: SpoolIndex) {
        if let Some(arrivals) = self.arrivals_mut(track) {
            arrivals.received.insert(slice, arrivals.slice_size);
            arrivals.fetched += 1;
        }
    }

    /// What has arrived of the unit a track is, while that unit is being read
    fn arrivals_mut(&mut self, track: Address) -> Option<&mut Arrivals> {
        let unit = self.units.get_mut(*self.tracks.get(&track)?)?;
        unit.arrivals.as_mut()
    }

    fn hold(&mut self, track: Address, slice: SpoolIndex) {
        if let Some(cell) = self.slice_mut(track, slice) {
            cell.level = FULL;
            cell.state = State::Held;
        }
    }

    fn restart(&mut self, track: Address, slice: SpoolIndex) {
        let now = self.now;
        if let Some(cell) = self.slice_mut(track, slice) {
            cell.level = 0.0;
            cell.state = State::Moving;
            cell.retried = Some(now);
        }
    }

    fn drop_slice(&mut self, track: Address, slice: SpoolIndex) {
        if let Some(cell) = self.slice_mut(track, slice) {
            cell.state = State::Failed;
        }
    }

    fn complete(&mut self, track: Address) {
        let Some(unit) = self.tracks.get(&track).and_then(|unit| self.units.get_mut(*unit)) else {
            return;
        };
        unit.whole.level = FULL;
        unit.whole.state = State::Held;
        // a finished unit is held whole, so a long stream keeps slice cells for the chunks in flight alone
        unit.slices = Vec::new();
        unit.arrivals = None;
    }

    /// The cell of one slice of a registered track. A track the transfer never
    /// planned, such as a stream's manifest, has none.
    fn slice_mut(&mut self, track: Address, slice: SpoolIndex) -> Option<&mut Cell> {
        let count = self.params.n();
        let unit = self.units.get_mut(*self.tracks.get(&track)?)?;
        // a finished unit has dropped its slices, and what its stragglers do next draws nothing
        if unit.whole.state == State::Held {
            return None;
        }
        if unit.slices.is_empty() {
            unit.slices = vec![Cell::default(); count];
        }
        unit.slices.get_mut(slice.as_usize())
    }

    /// A transfer of one track, whose status tells of its slices
    fn lone(&self) -> Option<&Unit> {
        if self.kind != UnitKind::Track || self.units.len() != 1 {
            return None;
        }
        self.units.first()
    }

    /// One column of the bar: the slice it covers, or what the several it covers add up to.
    /// The cells are every slice of every unit, first to last.
    fn column(&self, column: usize, columns: usize) -> Mark {
        let slices = self.unit_cells();
        let cells = self.units.len() * slices;
        let mut position = column * cells / columns;
        let end = ((column + 1) * cells / columns).max(position + 1).min(cells);

        let mut tally = Tally::default();
        while position < end {
            let Some(unit) = self.units.get(position / slices) else {
                break;
            };
            let next = ((position / slices + 1) * slices).min(end);
            unit.tally(&mut tally, position % slices, next - position, self.now);
            position = next;
        }
        tally.mark()
    }

    fn total(&self) -> u64 {
        let mut total = 0;
        for unit in &self.units {
            total += unit.size.to_bytes();
        }
        total
    }

    /// Payload bytes the transfer has moved so far
    fn moved(&self) -> f64 {
        let mut moved = 0.0;
        for unit in &self.units {
            if !unit.is_skipped {
                moved += unit.size.to_bytes() as f64 * unit.whole.level;
            }
        }
        moved
    }

    /// Payload bytes of the units the tape already held
    fn skipped(&self) -> f64 {
        let mut skipped = 0.0;
        for unit in &self.units {
            if unit.is_skipped {
                skipped += unit.size.to_bytes() as f64;
            }
        }
        skipped
    }

    fn sample(&mut self) {
        let moved = self.moved();
        if moved <= 0.0 {
            return;
        }
        self.moving_since.get_or_insert(self.now);
        let has_gained = self.samples.back().is_none_or(|last| moved > last.moved);
        if has_gained {
            self.gained_at = Some(self.now);
        }
        self.samples.push_back(Sample { at: self.now, moved });

        while self.samples.len() > RATE_ENDS {
            let is_spanned = self
                .samples
                .get(1)
                .is_some_and(|next| self.now.saturating_sub(next.at) >= RATE_SPAN);
            if !is_spanned {
                break;
            }
            self.samples.pop_front();
        }
    }

    /// Payload bytes a second over the recent past, while any are moving
    fn rate(&self) -> Option<StorageUnits> {
        // a transfer waiting on the chain has no rate, only the one it had a moment ago
        if self.now.saturating_sub(self.gained_at?) >= QUIET_AFTER {
            return None;
        }
        let first = self.samples.front()?;
        let last = self.samples.back()?;
        let span = last.at.saturating_sub(first.at).as_secs_f64();
        let gained = last.moved - first.moved;
        if span <= 0.0 || gained <= 0.0 {
            return None;
        }
        Some(StorageUnits::from_bytes((gained / span) as u64))
    }

    /// The time the rest of the payload takes at the current rate
    fn left(&self) -> Option<Duration> {
        let since = self.moving_since?;
        if self.now.saturating_sub(since) < ESTIMATE_AFTER {
            return None;
        }
        let rate = self.rate()?.to_bytes() as f64;
        let rest = self.total() as f64 - self.skipped() - self.moved();
        if rate <= 0.0 || rest <= 0.0 {
            return None;
        }
        let left = Duration::try_from_secs_f64(rest / rate).ok()?;
        (left >= SHORTEST_ESTIMATE).then_some(left)
    }

    fn percent(&self) -> u64 {
        let total = self.total();
        if total == 0 {
            return 0;
        }
        let settled = self.moved() + self.skipped();
        (settled / total as f64 * PERCENT).floor() as u64
    }

    /// Columns the closing sweep has passed
    fn swept(&self, columns: usize) -> usize {
        match self.outcome {
            Outcome::Running | Outcome::Failed => 0,
            Outcome::Done { since } => {
                let share = self.now.saturating_sub(since).as_secs_f64() / SWEEP.as_secs_f64();
                (share.min(FULL) * columns as f64).ceil() as usize
            }
        }
    }

    // a failed deck stops its reel and leaves the failed mark to the error under it
    fn lead(&self) -> Span<'static> {
        match self.outcome {
            Outcome::Running => Span::styled(reel(self.now).to_string(), self.theme.moving),
            Outcome::Done { .. } => Span::styled(DONE.to_string(), self.theme.done),
            Outcome::Failed => Span::styled(reel(self.now).to_string(), self.theme.dim),
        }
    }

    /// The title and size, laid out as the receipt's headline will be
    fn title(&self, width: u16) -> Line<'static> {
        let size = match self.units.is_empty() {
            true => String::new(),
            false => format!("{FACT_GAP}{}", format_size(StorageUnits::from_bytes(self.total()))),
        };
        let fixed = usize::from(LEAD_INDENT) + LEAD_WIDTH + size.chars().count();
        let title = shorten(&self.title, usize::from(width).saturating_sub(fixed));

        Line::from(vec![
            Span::raw(" ".repeat(usize::from(LEAD_INDENT))),
            self.lead(),
            Span::styled(format!(" {title}"), self.theme.strong),
            Span::raw(size),
        ])
    }

    fn bar(&self, width: u16) -> Line<'static> {
        let room = width.saturating_sub(BODY_INDENT + STATS_WIDTH);
        let columns = usize::from(room.min(BAR_WIDTH));
        let swept = self.swept(columns);

        let mut spans = vec![Span::raw(" ".repeat(usize::from(BODY_INDENT)))];
        for column in 0..columns {
            let mark = match column < swept {
                true => SWEPT,
                false => self.column(column, columns),
            };
            spans.push(self.glyph(mark));
        }
        spans.extend(self.stats());
        Line::from(spans)
    }

    fn glyph(&self, mark: Mark) -> Span<'static> {
        let (symbol, style) = match mark.look {
            Look::Idle => (LEVELS[0], self.theme.dim),
            Look::Moving => (rising(mark.level), self.theme.moving),
            Look::Held => (LEVELS[LEVELS.len() - 1], self.theme.done),
            Look::Trouble => (TROUBLE, self.theme.trouble),
        };
        Span::styled(symbol.to_string(), style)
    }

    fn stats(&self) -> Vec<Span<'static>> {
        let mut spans = vec![Span::raw(format!("  {:>3}%", self.percent()))];
        // a transfer that has ended has no rate, only where it got to
        if !matches!(self.outcome, Outcome::Running) {
            return spans;
        }
        if let Some(rate) = self.rate() {
            spans.push(Span::raw(format!("  {}", format_rate(rate))));
        }
        if let Some(left) = self.left() {
            spans.push(Span::styled(format!("  eta {}", format_span(left)), self.theme.dim));
        }
        spans
    }

    fn status(&self) -> Line<'static> {
        let status = match self.lone() {
            Some(unit) => self.slice_status(unit),
            None => self.unit_status(),
        };
        Line::from(vec![
            Span::raw(" ".repeat(usize::from(BODY_INDENT))),
            Span::raw(status.head),
            Span::styled(status.rest, self.theme.dim),
        ])
    }

    fn slice_status(&self, unit: &Unit) -> Status {
        let count = self.unit_cells();
        let stored = unit.stored_slices(count);
        let quorum = self.params.thresholds.certify;
        let Some(phase) = unit.phase else {
            return Status { head: String::new(), rest: String::new() };
        };

        let rest = match phase {
            Phase::Encode | Phase::Register => String::new(),
            Phase::Store => format!(" · {stored} of {count} slices · {quorum} for quorum"),
            Phase::Read => format!(" · {stored} of {count} slices"),
        };
        Status { head: phase.as_str().to_string(), rest }
    }

    /// The cells of one unit: every slice a write sends, or the slices a read needs
    fn unit_cells(&self) -> usize {
        match self.is_reading {
            true => self.params.k(),
            false => self.params.n(),
        }
    }

    fn unit_status(&self) -> Status {
        if self.units.is_empty() {
            return Status { head: String::new(), rest: String::new() };
        }
        let counts = self.counts();
        let count = format_count(self.units.len());
        if self.is_reading {
            let noun = match self.kind {
                UnitKind::Track => "tracks",
                UnitKind::Chunk => "chunks",
            };
            return Status {
                head: format!("{} of {count}", format_count(counts.stored)),
                rest: format!(" {noun} read"),
            };
        }
        match self.kind {
            UnitKind::Track => batch_status(&counts, &count),
            UnitKind::Chunk => stream_status(&counts, &count),
        }
    }

    fn counts(&self) -> Counts {
        let mut counts = Counts::default();
        for unit in &self.units {
            let is_done = unit.is_stored();
            counts.registered += usize::from(is_done || unit.is_registered());
            counts.stored += usize::from(is_done);
            counts.skipped += usize::from(unit.is_skipped);
            counts.is_registering |= !is_done && unit.phase == Some(Phase::Register);
            counts.is_storing |= !is_done && unit.phase == Some(Phase::Store);
        }
        counts
    }

    /// The whole deck on one line, for a narrow terminal
    fn brief(&self) -> Line<'static> {
        let mut spans = vec![
            Span::raw(" ".repeat(usize::from(LEAD_INDENT))),
            self.lead(),
            Span::styled(format!(" {}", shorten(&self.title, BRIEF_TITLE)), self.theme.strong),
        ];
        spans.extend(self.stats());
        Line::from(spans)
    }
}

impl Widget for &Deck {
    fn render(self, area: Rect, buffer: &mut Buffer) {
        if area.width < NARROW || area.height < FULL_HEIGHT {
            self.brief().render(area, buffer);
            return;
        }
        let rows = [ROW; FULL_HEIGHT as usize];
        let [title, bar, status] = Layout::vertical(rows).areas(area);
        self.title(area.width).render(title, buffer);
        self.bar(area.width).render(bar, buffer);
        self.status().render(status, buffer);
    }
}

/// A stream writes many chunks at once, so its status counts the chunks through each part
fn stream_status(counts: &Counts, count: &str) -> Status {
    let mut rest = " chunks stored".to_string();
    // a resumed stream finds chunks on the tape and reuses them
    if counts.skipped > 0 {
        rest.push_str(&format!(" · {} reused", format_count(counts.skipped)));
    }
    Status { head: format!("{} of {count}", format_count(counts.stored)), rest }
}

/// A batch takes its tracks through one part at a time, so its status leads with that part
fn batch_status(counts: &Counts, count: &str) -> Status {
    let part = if counts.is_storing {
        Some((Phase::Store, counts.stored))
    } else if counts.is_registering {
        Some((Phase::Register, counts.registered))
    } else {
        None
    };

    let mut status = match part {
        Some((phase, through)) => Status {
            head: phase.as_str().to_string(),
            rest: format!(" · {} of {count} tracks", format_count(through)),
        },
        // between batches nothing is under way
        None => Status {
            head: format!("{} of {count}", format_count(counts.stored)),
            rest: " tracks".to_string(),
        },
    };
    // a sync finds files on the tape as they are and leaves them
    if counts.skipped > 0 {
        status.rest.push_str(&format!(" · {} unchanged", format_count(counts.skipped)));
    }
    status
}

fn share(moved: StorageUnits, size: StorageUnits) -> f64 {
    if size.to_bytes() == 0 {
        return 0.0;
    }
    (moved.to_bytes() as f64 / size.to_bytes() as f64).min(FULL)
}

/// The glyph of a level still rising, which stops one short of full
fn rising(level: f64) -> char {
    let top = LEVELS.len() - 2;
    let step = (level.clamp(0.0, FULL) * top as f64).round() as usize;
    LEVELS[step.min(top)]
}

#[cfg(test)]
mod tests {
    use ratatui::style::{Color, Modifier};

    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::thresholds::TrustModel;

    use crate::ui::theme::Depth;

    use super::*;

    /// Long enough for every drawn level to reach its true one
    const SETTLED: Duration = Duration::from_secs(10);

    const SLICE: StorageUnits = StorageUnits(1_000);

    /// Oxide in the 256-color table
    const ACCENT: Color = Color::Indexed(208);

    fn tapenet() -> NetworkParams {
        NetworkParams::try_new(TAPENET_PROFILE, TrustModel::Permissionless).expect("tapenet params")
    }

    fn deck(title: &str, theme: Theme) -> Deck {
        Deck::new(title.to_string(), tapenet(), theme)
    }

    /// The track of a lone unit
    const TRACK: Address = Address::new([7; 32]);

    /// The track of a stream's chunk
    fn track_of(unit: usize) -> Address {
        Address::new([unit as u8; 32])
    }

    fn moved(slice: u64, bytes: u64) -> Step {
        Step::Moved { track: TRACK, slice: SpoolIndex(slice), moved: StorageUnits(bytes), size: SLICE }
    }

    /// A stream of sixteen full chunks, each registered
    fn chunked(theme: Theme) -> Deck {
        let mut deck = deck("archive.tar", theme);
        deck.apply(&Step::Planned { kind: UnitKind::Chunk, sizes: vec![StorageUnits::mb(64); 16] });
        for unit in 0..16 {
            deck.apply(&Step::Storing { unit, track: track_of(unit) });
        }
        deck
    }

    fn render(deck: &Deck, width: u16) -> Buffer {
        let area = Rect::new(0, 0, width, Deck::height(width));
        let mut buffer = Buffer::empty(area);
        deck.render(area, &mut buffer);
        buffer
    }

    fn rows(deck: &Deck, width: u16) -> Vec<String> {
        let buffer = render(deck, width);
        let mut rows = Vec::new();
        for row in 0..buffer.area.height {
            let mut text = String::new();
            for column in 0..buffer.area.width {
                text.push_str(buffer[(column, row)].symbol());
            }
            rows.push(text.trim_end().to_string());
        }
        rows
    }

    /// One track with its first nine slices stored and the rest partway
    fn storing(theme: Theme) -> Deck {
        let mut deck = deck("photo.jpg", theme);
        deck.apply(&Step::Planned {
            kind: UnitKind::Track,
            sizes: vec![StorageUnits::from_bytes(3_355_443)],
        });
        deck.apply(&Step::Storing { unit: 0, track: TRACK });
        for slice in 0..9 {
            deck.apply(&Step::Stored { track: TRACK, slice: SpoolIndex(slice) });
        }
        for slice in 9..20 {
            deck.apply(&moved(slice, 500));
        }
        deck.tick(SETTLED);
        deck
    }

    // one track draws a cell per slice, two columns each at full width
    #[test]
    fn track() {
        let deck = storing(Theme::bare());

        assert_eq!(
            rows(&deck, Deck::WIDTH),
            [
                "  ◒ photo.jpg   3.20 MiB",
                "    ██████████████████▄▄▄▄▄▄▄▄▄▄▄▄▄▄▄▄▄▄▄▄▄▄   72%",
                "    store · 9 of 20 slices · 14 for quorum",
            ]
        );
    }

    // a stored slice draws in the terminal's ink and a moving one in the accent
    #[test]
    fn cell_colors() {
        let deck = storing(Theme::new(Depth::Indexed));

        let buffer = render(&deck, Deck::WIDTH);

        assert_eq!(buffer[(BODY_INDENT, 1)].fg, Color::Reset);
        assert_eq!(buffer[(BODY_INDENT + 18, 1)].fg, ACCENT);
    }

    // a track whose register has gone out draws its floor in the accent, and one still waiting does not
    #[test]
    fn registered_floor() {
        let mut deck = deck("dist", Theme::new(Depth::Indexed));
        deck.apply(&Step::Planned { kind: UnitKind::Track, sizes: vec![StorageUnits::mb(1); 2] });
        deck.apply(&Step::Registering { unit: 0 });

        let buffer = render(&deck, Deck::WIDTH);

        assert_eq!(buffer[(BODY_INDENT, 1)].fg, ACCENT);
        assert_ne!(buffer[(BODY_INDENT + 20, 1)].fg, ACCENT);
    }

    /// A stream of two chunks: the first with half its slices stored, the second just begun
    fn halves(theme: Theme) -> Deck {
        let mut deck = deck("clip.mov", theme);
        deck.apply(&Step::Planned { kind: UnitKind::Chunk, sizes: vec![StorageUnits::mb(50); 2] });
        for unit in 0..2 {
            deck.apply(&Step::Storing { unit, track: track_of(unit) });
        }
        for slice in 0..10 {
            deck.apply(&Step::Stored { track: track_of(0), slice: SpoolIndex(slice) });
        }
        for slice in 10..20 {
            let (track, slice) = (track_of(0), SpoolIndex(slice));
            deck.apply(&Step::Moved { track, slice, moved: StorageUnits(500), size: SLICE });
        }
        for slice in 0..5 {
            let (track, slice) = (track_of(1), SpoolIndex(slice));
            deck.apply(&Step::Moved { track, slice, moved: StorageUnits(500), size: SLICE });
        }
        deck.tick(SETTLED);
        deck
    }

    // two chunks draw forty cells, a column to each slice, solid where a node holds it
    #[test]
    fn two_chunks() {
        let deck = halves(Theme::bare());

        assert_eq!(
            rows(&deck, Deck::WIDTH),
            [
                "  ◒ clip.mov   100 MiB",
                "    ██████████▄▄▄▄▄▄▄▄▄▄▄▄▄▄▄▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁   43%",
                "    0 of 2 chunks stored",
            ]
        );
    }

    // a finished chunk counts as stored while its sibling keeps its own cells
    #[test]
    fn stored_chunk() {
        let mut deck = halves(Theme::bare());

        deck.apply(&Step::Done { track: track_of(0) });

        let rows = rows(&deck, Deck::WIDTH);
        assert_eq!(rows[2], "    1 of 2 chunks stored");
    }

    // a long stream draws several slices to a column, solid where every one is held
    #[test]
    fn stream() {
        let mut deck = chunked(Theme::bare());
        for unit in 0..7 {
            deck.apply(&Step::Done { track: track_of(unit) });
        }
        for unit in 7..11 {
            for slice in 0..20 {
                let (track, slice) = (track_of(unit), SpoolIndex(slice));
                deck.apply(&Step::Moved { track, slice, moved: StorageUnits(500), size: SLICE });
            }
        }
        deck.tick(SETTLED);

        assert_eq!(
            rows(&deck, Deck::WIDTH),
            [
                "  ◒ archive.tar   1.00 GiB",
                "    █████████████████▆▄▄▄▄▄▄▄▄▄▃▁▁▁▁▁▁▁▁▁▁▁▁   56%",
                "    7 of 16 chunks stored",
            ]
        );
    }

    // a slice that starts over draws as trouble for a moment
    #[test]
    fn retried_slice() {
        let mut deck = storing(Theme::new(Depth::Indexed));

        deck.apply(&Step::Retried { track: TRACK, slice: SpoolIndex(12) });
        deck.tick(SETTLED + FLASH / 2);

        let buffer = render(&deck, Deck::WIDTH);
        let cell = &buffer[(BODY_INDENT + 24, 1)];
        assert_eq!(cell.symbol(), "▒");
        assert_eq!(cell.fg, ACCENT);
    }

    // the flash ends and the slice rises again from the floor
    #[test]
    fn flash_ends() {
        let mut deck = storing(Theme::new(Depth::Indexed));
        deck.apply(&Step::Retried { track: TRACK, slice: SpoolIndex(12) });

        deck.tick(SETTLED + FLASH);

        let buffer = render(&deck, Deck::WIDTH);
        let cell = &buffer[(BODY_INDENT + 24, 1)];
        assert_eq!(cell.symbol(), "▁");
        assert_eq!(cell.fg, ACCENT);
    }

    // a failed deck keeps its cells, dims its reel and draws failed slices as trouble
    #[test]
    fn failure() {
        let mut deck = storing(Theme::new(Depth::Indexed));
        deck.apply(&Step::Failed { track: TRACK, slice: SpoolIndex(19) });
        deck.tick(SETTLED);

        deck.fail();

        let buffer = render(&deck, Deck::WIDTH);
        assert!(deck.is_settled());
        assert_eq!(buffer[(LEAD_INDENT, 0)].symbol(), "◒");
        assert!(buffer[(LEAD_INDENT, 0)].modifier.contains(Modifier::DIM));
        assert_eq!(buffer[(BODY_INDENT + 38, 1)].symbol(), "▒");
        assert_eq!(buffer[(BODY_INDENT + 38, 1)].fg, ACCENT);
    }

    // the closing sweep turns the whole bar solid, then the deck is settled
    #[test]
    fn sweep() {
        let mut deck = storing(Theme::bare());
        deck.apply(&Step::Done { track: TRACK });
        deck.finish();
        assert!(!deck.is_settled());

        deck.tick(SETTLED + SWEEP);

        assert!(deck.is_settled());
        assert_eq!(rows(&deck, Deck::WIDTH)[1], format!("    {}  100%", "█".repeat(40)));
    }

    // a narrow terminal gets one line
    #[test]
    fn narrow() {
        let deck = storing(Theme::bare());

        assert_eq!(rows(&deck, 50), ["  ◒ photo.jpg   72%"]);
    }

    // the rate covers the recent past and the time left shows after a few seconds
    #[test]
    fn rate() {
        let mut deck = chunked(Theme::bare());
        for second in 0..4_usize {
            deck.apply(&Step::Done { track: track_of(second) });
            deck.tick(Duration::from_secs(second as u64));
        }

        assert_eq!(rows(&deck, Deck::WIDTH)[1].trim_start_matches(['█', '▁', ' ']), "25%  64.0 MiB/s  eta 12s");
    }

    // once nothing has moved for a moment the rate goes, so a wait on the chain shows none
    #[test]
    fn quiet_rate() {
        let mut deck = chunked(Theme::bare());
        for second in 0..4_usize {
            deck.apply(&Step::Done { track: track_of(second) });
            deck.tick(Duration::from_secs(second as u64));
        }

        deck.tick(Duration::from_secs(3) + QUIET_AFTER);

        assert_eq!(rows(&deck, Deck::WIDTH)[1].trim_start_matches(['█', '▁', ' ']), "25%");
    }

    // a unit the tape already held draws solid and counts toward the percent
    #[test]
    fn skipped_units() {
        let mut deck = deck("dist", Theme::bare());
        deck.apply(&Step::Planned { kind: UnitKind::Track, sizes: vec![StorageUnits::mb(1); 8] });
        for unit in 0..6 {
            deck.apply(&Step::Skipped { unit });
        }
        deck.apply(&Step::Storing { unit: 6, track: track_of(6) });
        deck.apply(&Step::Done { track: track_of(6) });
        deck.tick(SETTLED);

        assert_eq!(
            rows(&deck, Deck::WIDTH),
            [
                "  ◒ dist   8.00 MiB",
                "    ███████████████████████████████████▁▁▁▁▁   87%",
                "    7 of 8 tracks · 6 unchanged",
            ]
        );
    }

    // a batch's status leads with the part its tracks are in, and counts the tracks through it
    #[test]
    fn batch_parts() {
        let mut deck = deck("dist", Theme::bare());
        deck.apply(&Step::Planned { kind: UnitKind::Track, sizes: vec![StorageUnits::mb(1); 4] });
        deck.apply(&Step::Skipped { unit: 0 });

        deck.apply(&Step::Registering { unit: 1 });
        deck.apply(&Step::Registering { unit: 2 });
        assert_eq!(rows(&deck, Deck::WIDTH)[2], "    register · 3 of 4 tracks · 1 unchanged");

        deck.apply(&Step::Storing { unit: 1, track: track_of(1) });
        deck.apply(&Step::Storing { unit: 2, track: track_of(2) });
        deck.apply(&Step::Done { track: track_of(1) });
        assert_eq!(rows(&deck, Deck::WIDTH)[2], "    store · 2 of 4 tracks · 1 unchanged");

        deck.apply(&Step::Done { track: track_of(2) });
        assert_eq!(rows(&deck, Deck::WIDTH)[2], "    3 of 4 tracks · 1 unchanged");
    }

    // skipped units add nothing to the rate, and take their bytes off the time left
    #[test]
    fn skipped_rate() {
        let mut deck = chunked(Theme::bare());
        for unit in 8..16 {
            deck.apply(&Step::Skipped { unit });
        }
        for second in 0..4_usize {
            deck.apply(&Step::Done { track: track_of(second) });
            deck.tick(Duration::from_secs(second as u64));
        }

        assert_eq!(rows(&deck, Deck::WIDTH)[1].trim_start_matches(['█', '▁', ' ']), "75%  64.0 MiB/s  eta 4s");
        assert_eq!(rows(&deck, Deck::WIDTH)[2], "    12 of 16 chunks stored · 8 reused");
    }

    // a read draws the slices it needs, filled first to last by what has arrived
    #[test]
    fn reading() {
        let mut deck = deck("back.bin", Theme::bare());
        deck.apply(&Step::Planned { kind: UnitKind::Track, sizes: vec![StorageUnits(7_000)] });
        deck.apply(&Step::Fetching { unit: 0, track: TRACK });
        for slice in [3, 9] {
            deck.apply(&moved(slice, 1_000));
            deck.apply(&Step::Fetched { track: TRACK, slice: SpoolIndex(slice) });
        }
        deck.apply(&moved(15, 500));
        deck.tick(SETTLED);

        assert_eq!(
            rows(&deck, Deck::WIDTH),
            [
                "  ◒ back.bin   6.84 KiB",
                "    ████████████▄▄▄▄▄▄▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁   35%",
                "    read · 2 of 7 slices",
            ]
        );
    }

    // a slice that arrives past the ones a read needs adds nothing to its bar
    #[test]
    fn spare_slice() {
        let mut deck = deck("back.bin", Theme::bare());
        deck.apply(&Step::Planned { kind: UnitKind::Track, sizes: vec![StorageUnits(7_000)] });
        deck.apply(&Step::Fetching { unit: 0, track: TRACK });

        for slice in 0..8 {
            deck.apply(&moved(slice, 1_000));
        }
        deck.tick(SETTLED);

        assert_eq!(deck.percent(), 100);
    }

    // a stream read counts the chunks read back
    #[test]
    fn stream_read() {
        let mut deck = deck("archive.tar", Theme::bare());
        deck.apply(&Step::Planned { kind: UnitKind::Chunk, sizes: vec![StorageUnits::mb(64); 16] });
        for unit in 0..3 {
            deck.apply(&Step::Fetching { unit, track: track_of(unit) });
        }
        deck.apply(&Step::Done { track: track_of(0) });
        deck.tick(SETTLED);

        assert_eq!(rows(&deck, Deck::WIDTH)[2], "    1 of 16 chunks read");
    }

    // a track the transfer never planned, such as a stream's manifest, draws nothing
    #[test]
    fn unplanned_track() {
        let mut deck = chunked(Theme::bare());
        let manifest = Address::new([200; 32]);

        deck.apply(&Step::Moved { track: manifest, slice: SpoolIndex(0), moved: SLICE, size: SLICE });
        deck.apply(&Step::Done { track: manifest });
        deck.tick(SETTLED);

        assert_eq!(rows(&deck, Deck::WIDTH)[2], "    0 of 16 chunks stored");
        assert_eq!(deck.percent(), 0);
    }

    // a finished chunk drops its slice cells, and its stragglers bring none back
    #[test]
    fn finished_chunk() {
        let mut deck = chunked(Theme::bare());
        let track = track_of(3);
        deck.apply(&Step::Moved { track, slice: SpoolIndex(0), moved: SLICE, size: SLICE });

        deck.apply(&Step::Done { track });
        deck.apply(&Step::Stored { track, slice: SpoolIndex(1) });

        assert!(deck.units[3].slices.is_empty());
        assert_eq!(deck.units[3].whole.state, State::Held);
    }

    // a unit shows the phase its last step put it in
    #[test]
    fn phases() {
        let mut deck = deck("photo.jpg", Theme::bare());
        deck.apply(&Step::Planned { kind: UnitKind::Track, sizes: vec![StorageUnits::mb(3)] });

        deck.apply(&Step::Encoding { unit: 0 });
        assert_eq!(rows(&deck, Deck::WIDTH)[2], "    encode");
        deck.apply(&Step::Registering { unit: 0 });
        assert_eq!(rows(&deck, Deck::WIDTH)[2], "    register");
        deck.apply(&Step::Storing { unit: 0, track: TRACK });
        assert_eq!(rows(&deck, Deck::WIDTH)[2], "    store · 0 of 20 slices · 14 for quorum");
    }

    // a deck with nothing reported draws an idle bar and no size
    #[test]
    fn empty() {
        let deck = deck("photo.jpg", Theme::bare());
        let bar = format!("    {}    0%", "▁".repeat(40));

        assert_eq!(rows(&deck, Deck::WIDTH), ["  ◐ photo.jpg", bar.as_str(), ""]);
    }
}
