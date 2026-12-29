//! Which request comes after one that a camera refuses.
//!
//! A camera has limits that no attribute states, so the server finds them out by
//! asking. It gives up quality in a fixed order, best request first.

use std::cmp::Reverse;

use super::policy::{halve, PixelBudget, VideoPlan};
use super::types::{Resolution, VideoRange};

/// How often a camera is asked for one stream. Nothing else is asked of it
/// meanwhile, so this has to end.
pub const MAX_ASKS: u32 = 32;
/// How often a frame rate is halved.
const FRAME_RATE_STEPS: usize = 2;

/// How a camera refuses a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// DynamicConstraintError: it never serves this.
    Unservable,
    /// ResourceExhausted: it would, if it had room.
    Capacity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Move {
    /// Ask the camera, then call `refused` if it does.
    Ask(VideoRange),
    /// Free a stream, then call `room_made`, or `no_room` if none could be freed.
    MakeRoom,
    GiveUp,
}

/// What the first request had and the budget did not allow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Narrowed {
    pub max_frame_rate: Option<u32>,
    pub max_resolution: Option<Resolution>,
}

/// In the order in which they are given up. A stream keeps its size longest.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Dimension {
    BitRate,
    /// The only one whose lowest value no attribute states, so a step can make a
    /// request unservable.
    FrameRate,
    Resolution,
}

/// How often each part of the best request has been lowered.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Steps {
    bit_rate: usize,
    frame_rate: usize,
    resolution: usize,
    /// The rate to halve, if it is not the one of the best request.
    start_frame_rate: Option<u32>,
}

impl Steps {
    fn of(&mut self, dimension: Dimension) -> &mut usize {
        match dimension {
            Dimension::BitRate => &mut self.bit_rate,
            Dimension::FrameRate => &mut self.frame_rate,
            Dimension::Resolution => &mut self.resolution,
        }
    }
}

/// The requests that a plan can be lowered to.
struct Ladder<'a> {
    plan: &'a VideoPlan,
    sizes: Vec<Resolution>,
}

/// The steps to ask for in place of others that cost too much.
struct Fitted {
    steps: Steps,
    fits: bool,
    /// The steps before the budget lowered the frame rate, if it did.
    before_slowing: Option<Steps>,
}

impl<'a> Ladder<'a> {
    fn new(plan: &'a VideoPlan) -> Self {
        let (largest, floor) = (plan.best.max_resolution, plan.best.min_resolution);
        let half = halve(largest, floor);
        let quarter = halve(half, floor);
        // A tested camera refused every size but those that it states.
        let stated = plan.frame_sizes.iter().copied().filter(|size| {
            size.fits_in(largest)
                && floor.fits_in(*size)
                && size.pixels() < largest.pixels()
                && size.pixels() > quarter.pixels()
        });
        let mut sizes = Vec::new();
        for size in [largest, half, quarter].into_iter().chain(stated) {
            if !sizes.contains(&size) {
                sizes.push(size);
            }
        }
        sizes.sort_by_key(|size| Reverse(size.pixels()));
        Self { plan, sizes }
    }

    fn range(&self, steps: Steps) -> VideoRange {
        let Self { plan, sizes } = self;
        let max_resolution = sizes[steps.resolution];
        let floor = plan.frame_rate_floor;
        let mut frame_rate = steps.start_frame_rate.unwrap_or(plan.best.max_frame_rate);
        for _ in 0..steps.frame_rate {
            frame_rate = floor.max(frame_rate / 2);
        }
        let frame_rate = floor.max(frame_rate.min(plan.frame_rate_at(max_resolution)));
        let min_bit_rate = plan.bit_rate_floor_at(max_resolution);
        let mut max_bit_rate = plan.best.max_bit_rate;
        for _ in 0..steps.bit_rate {
            max_bit_rate = min_bit_rate.max(max_bit_rate / 2);
        }
        VideoRange {
            max_resolution,
            min_frame_rate: frame_rate,
            max_frame_rate: frame_rate,
            min_bit_rate,
            max_bit_rate,
            ..plan.best
        }
    }

    /// The halvings down to the least bit rate of a size.
    fn bit_rate_steps(&self, resolution: usize) -> usize {
        let floor = self.plan.bit_rate_floor_at(self.sizes[resolution]);
        let mut rate = self.plan.best.max_bit_rate;
        let mut steps = 0;
        while rate > floor {
            rate = floor.max(rate / 2);
            steps += 1;
        }
        steps
    }

    /// The first steps from `wanted` on that the budget carries: a smaller size at
    /// the same frame rate, and only then a lower rate. If none are, the smallest
    /// size, on which the camera decides.
    fn fit(&self, wanted: Steps, frame_rate_steps: usize, budget: PixelBudget) -> Fitted {
        let fits = |steps: &Steps| budget.carries(&self.range(*steps));
        let last = self.sizes.len() - 1;
        let smallest = Steps {
            resolution: last,
            ..wanted
        };
        let mut smaller = (wanted.resolution..=last).map(|resolution| Steps {
            resolution,
            ..wanted
        });
        let mut slower = (wanted.frame_rate + 1..=frame_rate_steps).map(|frame_rate| Steps {
            frame_rate,
            ..smallest
        });
        let (steps, fits, before_slowing) = if let Some(steps) = smaller.find(fits) {
            (steps, true, None)
        } else if let Some(steps) = slower.find(fits) {
            (steps, true, Some(smallest))
        } else {
            (smallest, false, None)
        };
        Fitted {
            steps,
            fits,
            before_slowing,
        }
    }
}

/// The first request that the budget carries, if it carries any.
pub fn first_range(plan: &VideoPlan, budget: PixelBudget) -> Option<VideoRange> {
    let ladder = Ladder::new(plan);
    let fitted = ladder.fit(Steps::default(), FRAME_RATE_STEPS, budget);
    fitted.fits.then(|| ladder.range(fitted.steps))
}

/// The requests for one stream, one after another. All of them are inside the plan.
///
/// - The budget only predicts. It replaces a request with a smaller one, and only
///   the camera refuses.
/// - An unservable request gives up bit rate, then frame rate, then size. A new
///   size starts at the highest frame rate that it can have.
/// - A request for which there is no room gives up size, as that takes less of the
///   encoder. Then a stream has to be freed, and only without one does the frame
///   rate go down.
/// - Once there is room, the search goes back to the best request that the camera
///   could serve.
/// - The last request, if the camera could serve none, is the certification one.
pub struct VideoSearch<'a> {
    ladder: Ladder<'a>,
    budget: PixelBudget,
    next: Move,
    asks_left: u32,
    asked: VideoRange,
    /// The steps of the last request, and those that the budget made it from.
    asked_steps: Steps,
    wanted: Steps,
    before_slowing: Option<Steps>,
    /// The steps before the last one, if that one lowered the frame rate.
    slowed_from: Option<Steps>,
    frame_rate_steps: usize,
    refused: Vec<(VideoRange, Refusal)>,
    /// The first steps since there was room that the camera could serve: as they
    /// were wanted, and as they were asked for.
    best_servable: Option<Steps>,
    first_servable: Option<Steps>,
    capacity_seen: bool,
    budget_moved: bool,
    certification_asked: bool,
}

impl<'a> VideoSearch<'a> {
    /// `max_asks` is `MAX_ASKS`, or 1 where only a stream that the camera already
    /// has could be the answer.
    pub fn new(plan: &'a VideoPlan, budget: PixelBudget, max_asks: u32) -> Self {
        let mut search = Self {
            ladder: Ladder::new(plan),
            budget,
            next: Move::GiveUp,
            asks_left: max_asks,
            asked: plan.best,
            asked_steps: Steps::default(),
            wanted: Steps::default(),
            before_slowing: None,
            slowed_from: None,
            frame_rate_steps: FRAME_RATE_STEPS,
            refused: Vec::new(),
            best_servable: None,
            first_servable: None,
            capacity_seen: false,
            budget_moved: false,
            certification_asked: false,
        };
        let first = search.propose(Steps::default(), None);
        search.settle(Move::Ask(first));
        search
    }

    pub fn next(&self) -> Move {
        self.next
    }

    /// Without any, room would be made for nothing.
    pub fn asks_left(&self) -> u32 {
        self.asks_left
    }

    /// Why there is no stream.
    pub fn outcome(&self) -> Refusal {
        match self.capacity_seen {
            true => Refusal::Capacity,
            false => Refusal::Unservable,
        }
    }

    /// What the budget cost a request that the camera accepted.
    pub fn narrowed(&self, accepted: &VideoRange) -> Option<Narrowed> {
        let best = &self.ladder.plan.best;
        let slower = accepted.max_frame_rate < best.max_frame_rate;
        let smaller = !best.max_resolution.fits_in(accepted.max_resolution);
        (self.budget_moved && (slower || smaller)).then(|| Narrowed {
            max_frame_rate: slower.then_some(best.max_frame_rate),
            max_resolution: smaller.then_some(best.max_resolution),
        })
    }

    pub fn refused(&mut self, refusal: Refusal) {
        let next = self.after_answer(refusal);
        self.settle(next);
    }

    /// `budget` is the one without the stream that was freed.
    pub fn room_made(&mut self, budget: PixelBudget) {
        self.budget = budget;
        self.refused
            .retain(|(_, refusal)| *refusal == Refusal::Unservable);
        let next = self.after_room();
        self.settle(next);
    }

    pub fn no_room(&mut self) {
        let next = match self.certification_asked {
            true => Move::GiveUp,
            false => self.step(&[Dimension::FrameRate], Refusal::Capacity),
        };
        self.settle(next);
    }

    /// Every move goes through here, for the limit and for the last request.
    fn settle(&mut self, next: Move) {
        let last = match next {
            Move::Ask(_) => self.asks_left == 1,
            Move::MakeRoom => false,
            Move::GiveUp => true,
        };
        let certification = self.ladder.plan.certification.filter(|range| {
            last && !self.certification_asked && !self.capacity_seen && !self.has_refused(range)
        });
        self.certification_asked |= certification.is_some();
        self.next = match certification.map_or(next, Move::Ask) {
            Move::Ask(_) if self.asks_left == 0 => Move::GiveUp,
            Move::Ask(range) => {
                self.asks_left -= 1;
                self.asked = range;
                Move::Ask(range)
            }
            other => other,
        };
    }

    fn after_answer(&mut self, refusal: Refusal) -> Move {
        if refusal == Refusal::Capacity {
            self.capacity_seen = true;
            self.first_servable.get_or_insert(self.asked_steps);
        }
        self.refused.push((self.asked, refusal));
        if self.certification_asked {
            return match refusal {
                Refusal::Capacity => Move::MakeRoom,
                Refusal::Unservable => Move::GiveUp,
            };
        }
        if refusal == Refusal::Unservable {
            if let Some(steps) = self.before_slowing {
                return self.ask_as_is(steps);
            }
            // The camera could serve the rate before, so that is its lowest one.
            if let Some(from) = self.slowed_from {
                if self.last_refusal(from) == Some(Refusal::Capacity) {
                    self.frame_rate_steps = from.frame_rate;
                    self.asked_steps = from;
                    self.wanted = from;
                    return self.after(Refusal::Capacity);
                }
            }
        }
        self.after(refusal)
    }

    fn after_room(&mut self) -> Move {
        if self.certification_asked {
            return Move::Ask(self.asked);
        }
        let best = self.best_servable.take().unwrap_or(self.wanted);
        let first_servable = self.first_servable.take();
        let range = self.propose(best, None);
        if !self.has_refused(&range) {
            return Move::Ask(range);
        }
        match (self.after(Refusal::Unservable), first_servable) {
            // A stream was freed for this, so there is one more request.
            (Move::GiveUp, Some(steps)) => self.ask_as_is(steps),
            (next, _) => next,
        }
    }

    fn after(&mut self, refusal: Refusal) -> Move {
        if refusal == Refusal::Unservable {
            let all = [
                Dimension::BitRate,
                Dimension::FrameRate,
                Dimension::Resolution,
            ];
            return self.step(&all, refusal);
        }
        self.best_servable.get_or_insert(self.wanted);
        match self.step(&[Dimension::Resolution], refusal) {
            Move::GiveUp => Move::MakeRoom,
            next => next,
        }
    }

    /// Lower the first dimension that gives a request not refused yet. After a lack
    /// of room, that starts from what was asked for, as it has to cost less.
    fn step(&mut self, dimensions: &[Dimension], refusal: Refusal) -> Move {
        let mut position = match refusal {
            Refusal::Unservable => self.wanted,
            Refusal::Capacity => self.asked_steps,
        };
        for &dimension in dimensions {
            let limit = match dimension {
                Dimension::BitRate => {
                    let resolution = self.fit(position).steps.resolution;
                    self.ladder.bit_rate_steps(resolution)
                }
                Dimension::FrameRate => self.frame_rate_steps,
                Dimension::Resolution => self.ladder.sizes.len() - 1,
            };
            for count in *position.of(dimension) + 1..=limit {
                let mut next = position;
                *next.of(dimension) = count;
                if dimension == Dimension::Resolution && refusal == Refusal::Unservable {
                    let size = self.ladder.sizes[count];
                    next.frame_rate = 0;
                    next.start_frame_rate = Some(self.ladder.plan.frame_rate_at(size));
                }
                if !self.has_refused(&self.ladder.range(self.fit(next).steps)) {
                    let slowed = dimension == Dimension::FrameRate;
                    return Move::Ask(self.propose(next, slowed.then_some(position)));
                }
                position = next;
            }
        }
        self.asked_steps = position;
        Move::GiveUp
    }

    /// The request for `wanted`, or the one that the budget has in its place.
    fn propose(&mut self, wanted: Steps, slowed_from: Option<Steps>) -> VideoRange {
        let fitted = self.fit(wanted);
        self.budget_moved |= fitted.steps != wanted;
        self.wanted = wanted;
        self.asked_steps = fitted.steps;
        self.slowed_from = slowed_from;
        self.before_slowing = fitted.before_slowing;
        self.ladder.range(fitted.steps)
    }

    /// Whatever the budget says.
    fn ask_as_is(&mut self, steps: Steps) -> Move {
        self.wanted = steps;
        self.asked_steps = steps;
        self.slowed_from = None;
        self.before_slowing = None;
        Move::Ask(self.ladder.range(steps))
    }

    fn fit(&self, steps: Steps) -> Fitted {
        self.ladder.fit(steps, self.frame_rate_steps, self.budget)
    }

    fn has_refused(&self, range: &VideoRange) -> bool {
        self.refused.iter().any(|(refused, _)| refused == range)
    }

    fn last_refusal(&self, steps: Steps) -> Option<Refusal> {
        let range = self.ladder.range(steps);
        let mut latest = self.refused.iter().rev();
        latest
            .find(|(refused, _)| *refused == range)
            .map(|(_, refusal)| *refusal)
    }
}

#[cfg(test)]
mod tests {
    use super::super::policy::{VideoBounds, VideoCapabilities, VideoHints};
    use super::super::sdp::DecodeLimits;
    use super::super::types::{Overlays, RateDistortionPoint, H264, H265};
    use super::*;

    const HD: Resolution = size(1280, 720);
    const FULL_HD: Resolution = size(1920, 1080);
    const QUAD_HD: Resolution = size(2560, 1440);

    const fn size(width: u32, height: u32) -> Resolution {
        Resolution { width, height }
    }

    fn unlimited(block: u32) -> DecodeLimits {
        DecodeLimits {
            block,
            frame_size: None,
            pixel_rate: None,
            frame_rate: None,
            bit_rate: None,
        }
    }

    fn plan() -> VideoPlan {
        VideoPlan {
            best: VideoRange {
                codec: H265,
                min_resolution: size(640, 360),
                max_resolution: QUAD_HD,
                min_frame_rate: 30,
                max_frame_rate: 30,
                min_bit_rate: 800_000,
                max_bit_rate: 8_000_000,
                key_frame_interval: 4000,
                overlays: Overlays::default(),
            },
            frame_rate_floor: 1,
            frame_rate_ceiling: 30,
            allowed_frame_rate: 30,
            limits: unlimited(8),
            bit_rate_points: Vec::new(),
            frame_sizes: Vec::new(),
            certification: None,
            before_offer: None,
        }
    }

    fn certified() -> VideoPlan {
        let mut plan = plan();
        plan.best.min_frame_rate = 60;
        plan.best.max_frame_rate = 60;
        plan.frame_rate_ceiling = 60;
        plan.certification = Some(VideoRange {
            min_frame_rate: 30,
            max_bit_rate: 800_000,
            ..plan.best
        });
        plan
    }

    fn budget(max: Option<u32>) -> PixelBudget {
        PixelBudget::new(max, [], [])
    }

    fn text(range: &VideoRange) -> String {
        let size = range.max_resolution;
        let rate = match range.min_frame_rate == range.max_frame_rate {
            true => range.max_frame_rate.to_string(),
            false => format!("{}-{}", range.min_frame_rate, range.max_frame_rate),
        };
        let bit_rate = range.max_bit_rate;
        format!("{}x{}@{rate} {bit_rate}", size.width, size.height)
    }

    /// Walks a search to its end. `camera` gets a request and how often there was
    /// room; `rooms` are the budgets after each stream that can be freed.
    fn walk<'a>(
        plan: &'a VideoPlan,
        first: Option<u32>,
        rooms: &[Option<u32>],
        camera: impl Fn(&VideoRange, usize) -> Option<Refusal>,
    ) -> (Vec<String>, VideoSearch<'a>) {
        let mut search = VideoSearch::new(plan, budget(first), MAX_ASKS);
        let mut asked = Vec::new();
        let mut freed = 0;
        loop {
            match search.next() {
                Move::Ask(range) => {
                    asked.push(text(&range));
                    match camera(&range, freed) {
                        Some(refusal) => search.refused(refusal),
                        None => {
                            asked.push("accepted".into());
                            return (asked, search);
                        }
                    }
                }
                Move::MakeRoom => {
                    asked.push("room".into());
                    match rooms.get(freed) {
                        Some(max) => search.room_made(budget(*max)),
                        None => search.no_room(),
                    }
                    freed += 1;
                }
                Move::GiveUp => return (asked, search),
            }
        }
    }

    fn unservable(_: &VideoRange, _: usize) -> Option<Refusal> {
        Some(Refusal::Unservable)
    }

    fn capacity(_: &VideoRange, _: usize) -> Option<Refusal> {
        Some(Refusal::Capacity)
    }

    #[test]
    fn an_unservable_request_gives_up_bit_rate_then_frame_rate_then_size() {
        let camera = VideoCapabilities {
            sensor: FULL_HD,
            max_frame_rate: 120,
            min_viewport: Some(size(640, 480)),
            points: vec![RateDistortionPoint {
                codec: H264,
                resolution: size(640, 480),
                min_bit_rate: 10_000,
            }],
            max_network_bandwidth: None,
        };
        let level_3_1 = DecodeLimits {
            frame_size: Some(3600 * 256),
            pixel_rate: Some(108_000 * 256),
            ..unlimited(16)
        };
        let hints = VideoHints {
            max_frame_rate: Some(120),
            ..VideoHints::default()
        };
        let bounds = VideoBounds::new(H264, level_3_1, hints);
        let plan = VideoPlan::new(&camera, &bounds, Overlays::default()).unwrap();
        let (asked, search) = walk(&plan, None, &[], unservable);
        assert_eq!(
            asked,
            [
                "1280x720@30 8000000",
                "1280x720@30 4000000",
                "1280x720@30 2000000",
                "1280x720@30 1000000",
                "1280x720@30 500000",
                "1280x720@30 250000",
                "1280x720@30 125000",
                "1280x720@30 62500",
                "1280x720@30 31250",
                "1280x720@30 15625",
                "1280x720@30 10000",
                "1280x720@15 10000",
                "1280x720@7 10000",
                // The offer decodes more of the smaller frames.
                "640x480@90 10000",
                "640x480@45 10000",
                "640x480@22 10000",
            ]
        );
        assert_eq!(search.outcome(), Refusal::Unservable);
    }

    #[test]
    fn the_longest_search_still_reaches_the_smallest_size() {
        let mut plan = plan();
        plan.best.min_bit_rate = 1;
        let (asked, search) = walk(&plan, None, &[], unservable);
        assert_eq!((asked.len(), search.asks_left()), (31, 1));
        assert_eq!(asked.last().unwrap(), "640x360@7 1");
    }

    #[test]
    fn a_search_stops_at_the_sizes_that_the_camera_states() {
        let sizes = |frame_sizes: &[Resolution], min_resolution| {
            let mut plan = plan();
            plan.frame_sizes = frame_sizes.to_vec();
            plan.best.min_resolution = min_resolution;
            Ladder::new(&plan).sizes
        };
        let (floor, low) = (size(640, 360), size(320, 180));
        let halves = [QUAD_HD, HD, floor];
        assert_eq!(sizes(&[FULL_HD], floor), [QUAD_HD, FULL_HD, HD, floor]);
        assert_eq!(sizes(&[HD, size(480, 270)], low), halves);
        assert_eq!(sizes(&[size(2600, 1000), size(1000, 1500)], floor), halves);
        let floor = size(960, 540);
        assert_eq!(sizes(&[size(1600, 500)], floor), [QUAD_HD, HD, floor]);
    }

    #[test]
    fn a_frame_rate_is_halved_before_the_offer_caps_it() {
        // 1250x678 has fewer pixels than 1264x672, and more in blocks of 16.
        let (wide, tall) = (size(1264, 672), size(1250, 678));
        let mut plan = plan();
        plan.frame_rate_ceiling = 60;
        plan.limits = DecodeLimits {
            pixel_rate: Some(1264 * 672 * 60),
            ..unlimited(16)
        };
        plan.frame_sizes = vec![wide, tall];
        let ladder = Ladder::new(&plan);
        assert_eq!(ladder.sizes[2..4], [wide, tall]);
        for (frame_rate, expected) in [(0, 58), (1, 30)] {
            let range = ladder.range(Steps {
                frame_rate,
                resolution: 3,
                start_frame_rate: Some(60),
                ..Steps::default()
            });
            assert_eq!(range.max_frame_rate, expected);
        }
    }

    #[test]
    fn a_smaller_size_keeps_the_halvings_and_has_its_own_least_bit_rate() {
        let mut plan = plan();
        plan.best.max_resolution = FULL_HD;
        plan.best.min_bit_rate = 3_000_000;
        plan.bit_rate_points = [(size(640, 360), 500_000), (FULL_HD, 3_000_000)]
            .map(|(resolution, min_bit_rate)| RateDistortionPoint {
                codec: H265,
                resolution,
                min_bit_rate,
            })
            .to_vec();
        let (asked, _) = walk(&plan, None, &[], unservable);
        assert_eq!(
            asked[..9],
            [
                "1920x1080@30 8000000",
                "1920x1080@30 4000000",
                "1920x1080@30 3000000",
                "1920x1080@15 3000000",
                "1920x1080@7 3000000",
                "960x540@30 2000000",
                "960x540@30 1000000",
                "960x540@30 500000",
                "960x540@15 500000",
            ]
        );
    }

    #[test]
    fn without_room_the_size_goes_down_and_then_the_frame_rate() {
        let plan = plan();
        let (asked, search) = walk(&plan, None, &[], capacity);
        assert_eq!(
            asked,
            [
                "2560x1440@30 8000000",
                "1280x720@30 8000000",
                "640x360@30 8000000",
                "room",
                "640x360@15 8000000",
                "room",
                "640x360@7 8000000",
                "room",
            ]
        );
        assert_eq!(search.outcome(), Refusal::Capacity);
    }

    #[test]
    fn with_room_the_search_goes_back_to_the_best_servable_request() {
        let plan = plan();
        let (asked, _) = walk(&plan, None, &[None], |range, freed| {
            if range.max_bit_rate > 2_000_000 {
                return Some(Refusal::Unservable);
            }
            (freed == 0).then_some(Refusal::Capacity)
        });
        assert_eq!(
            asked,
            [
                "2560x1440@30 8000000",
                "2560x1440@30 4000000",
                "2560x1440@30 2000000",
                "1280x720@30 2000000",
                "640x360@30 2000000",
                "room",
                "2560x1440@30 2000000",
                "accepted",
            ]
        );
    }

    #[test]
    fn a_request_that_the_camera_never_serves_is_not_repeated_with_room() {
        let plan = plan();
        // Another controller took more meanwhile, so the budget is smaller.
        let rooms = [Some(1280 * 720 * 30)];
        let (asked, _) = walk(&plan, None, &rooms, |range, freed| {
            if range.max_resolution == HD && range.max_bit_rate == 8_000_000 {
                return Some(Refusal::Unservable);
            }
            (freed == 0).then_some(Refusal::Capacity)
        });
        assert_eq!(
            asked,
            [
                "2560x1440@30 8000000",
                "1280x720@30 8000000",
                "1280x720@30 4000000",
                "640x360@30 4000000",
                "room",
                "1280x720@30 4000000",
                "accepted",
            ]
        );
    }

    #[test]
    fn a_lower_frame_rate_that_is_refused_shows_the_lowest_one() {
        let plan = plan();
        let (asked, _) = walk(&plan, None, &[], |range, _| {
            Some(match range.max_frame_rate < 30 {
                true => Refusal::Unservable,
                false => Refusal::Capacity,
            })
        });
        assert_eq!(
            asked[2..],
            ["640x360@30 8000000", "room", "640x360@15 8000000", "room"]
        );
    }

    #[test]
    fn the_budget_gives_up_size_and_then_frame_rate() {
        let plan = plan();
        let accept = |_: &VideoRange, _| None;
        let (asked, search) = walk(&plan, Some(1280 * 720 * 30), &[], accept);
        assert_eq!(asked[0], "1280x720@30 8000000");
        let Move::Ask(accepted) = search.next() else {
            panic!("nothing was asked");
        };
        let narrowed = Narrowed {
            max_frame_rate: None,
            max_resolution: Some(QUAD_HD),
        };
        assert_eq!(search.narrowed(&accepted), Some(narrowed));
        assert_eq!(search.narrowed(&plan.best), None);
        let (asked, _) = walk(&plan, Some(640 * 360 * 15), &[], accept);
        assert_eq!(asked[0], "640x360@15 8000000");
        // Nothing fits, and the camera is asked all the same.
        let (asked, _) = walk(&plan, Some(0), &[], accept);
        assert_eq!(asked, ["640x360@30 8000000", "accepted"]);
    }

    #[test]
    fn what_the_camera_made_smaller_is_not_laid_to_the_budget() {
        let mut plan = plan();
        plan.best.min_bit_rate = plan.best.max_bit_rate;
        plan.frame_rate_floor = 30;
        for refusal in [Refusal::Unservable, Refusal::Capacity] {
            let (asked, search) = walk(&plan, None, &[], |range, _| {
                (range.max_resolution == QUAD_HD).then_some(refusal)
            });
            assert_eq!(asked[1..], ["1280x720@30 8000000", "accepted"]);
            let accepted = VideoRange {
                max_resolution: HD,
                ..plan.best
            };
            assert_eq!(search.narrowed(&accepted), None);
        }
    }

    #[test]
    fn a_frame_rate_that_the_budget_lowered_is_restored_if_the_camera_refuses_it() {
        let mut plan = plan();
        plan.best.min_resolution = QUAD_HD;
        let camera = |range: &VideoRange, freed| match range.max_frame_rate < 30 {
            true => Some(Refusal::Unservable),
            false => (freed == 0).then_some(Refusal::Capacity),
        };
        let slow = 2560 * 1440 * 7;
        let expected = ["2560x1440@7 8000000", "2560x1440@30 8000000", "room"];
        let (asked, _) = walk(&plan, Some(slow), &[], camera);
        assert_eq!(asked, expected);
        // No step is left once there is room, so the servable one is asked again.
        plan.best.min_bit_rate = plan.best.max_bit_rate;
        let (asked, _) = walk(&plan, Some(slow), &[Some(slow)], camera);
        assert_eq!(asked[..3], expected);
        assert_eq!(asked[3..], ["2560x1440@30 8000000", "accepted"]);
    }

    #[test]
    fn the_certification_request_comes_last_if_nothing_was_servable() {
        let plan = certified();
        let last = "2560x1440@30-60 800000";
        let (asked, _) = walk(&plan, None, &[], unservable);
        assert_eq!(asked.iter().position(|asked| asked == last), Some(13));
        assert_eq!(asked.len(), 14);
        let (asked, _) = walk(&plan, None, &[], |range, _| {
            Some(match range.max_bit_rate == 8_000_000 {
                true => Refusal::Capacity,
                false => Refusal::Unservable,
            })
        });
        assert!(!asked.iter().any(|asked| asked == last));
        // It is asked again if only room was missing.
        let (asked, _) = walk(&plan, None, &[None], |range, freed| {
            match range.min_frame_rate == range.max_frame_rate {
                true => Some(Refusal::Unservable),
                false => (freed == 0).then_some(Refusal::Capacity),
            }
        });
        assert_eq!(asked[13..], [last, "room", last, "accepted"]);
    }

    #[test]
    fn the_certification_request_takes_the_last_ask() {
        let plan = certified();
        let mut search = VideoSearch::new(&plan, budget(None), 2);
        assert_eq!(search.next(), Move::Ask(plan.best));
        search.refused(Refusal::Unservable);
        assert_eq!(search.next(), Move::Ask(plan.certification.unwrap()));
        search.refused(Refusal::Unservable);
        assert_eq!(search.next(), Move::GiveUp);
    }

    #[test]
    fn the_first_request_is_the_best_that_the_budget_carries() {
        let plan = plan();
        let first = |max| first_range(&plan, budget(max));
        assert_eq!(first(None), Some(plan.best));
        let hd = first(Some(1280 * 720 * 30)).unwrap();
        assert_eq!(text(&hd), "1280x720@30 8000000");
        assert_eq!(first(Some(0)), None);
    }
}
