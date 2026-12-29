//! What an SDP offer lets a camera send, and the directions of its sections.

use std::collections::BTreeMap;

use super::types::{name_of, VIDEO_CODECS};

/// What the peer can decode of one codec. `None` is unbounded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodeLimits {
    /// In luma samples, of the picture in whole blocks.
    pub frame_size: Option<u64>,
    /// In luma samples per second.
    pub pixel_rate: Option<u64>,
    pub frame_rate: Option<u32>,
    /// In bits per second.
    pub bit_rate: Option<u64>,
    /// The side of a coded block in samples. 1 if the codec has none here.
    pub block: u32,
}

impl Default for DecodeLimits {
    fn default() -> Self {
        Self {
            frame_size: None,
            pixel_rate: None,
            frame_rate: None,
            bit_rate: None,
            block: 1,
        }
    }
}

impl DecodeLimits {
    fn unbounded(codec: &str) -> Self {
        let block = match codec {
            "H264" => 16,
            // The least that H.265 allows (§ 7.4.3.2.1).
            "H265" => 8,
            _ => 1,
        };
        Self {
            block,
            ..Self::default()
        }
    }

    fn tighter(self, other: Self) -> Self {
        Self {
            frame_size: smaller(self.frame_size, other.frame_size),
            pixel_rate: smaller(self.pixel_rate, other.pixel_rate),
            frame_rate: smaller(self.frame_rate, other.frame_rate),
            bit_rate: smaller(self.bit_rate, other.bit_rate),
            block: self.block,
        }
    }
}

fn smaller<T: Ord>(one: Option<T>, other: Option<T>) -> Option<T> {
    one.into_iter().chain(other).min()
}

/// Who sends in a section, as the side that wrote the SDP sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Direction {
    pub sends: bool,
    pub receives: bool,
}

impl Direction {
    const BOTH: Self = Self {
        sends: true,
        receives: true,
    };

    /// The line that states it.
    pub fn line(self) -> &'static str {
        match (self.sends, self.receives) {
            (true, true) => "a=sendrecv",
            (true, false) => "a=sendonly",
            (false, true) => "a=recvonly",
            (false, false) => "a=inactive",
        }
    }

    fn read(line: &str) -> Option<Self> {
        let all = [(true, true), (true, false), (false, true), (false, false)];
        all.map(|(sends, receives)| Self { sends, receives })
            .into_iter()
            .find(|direction| line.starts_with(direction.line()))
    }
}

/// Whether the peer takes a kind of media.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MediaDisposition {
    /// The offer has no section for it, so the answer cannot have one (RFC 3264 § 6).
    Absent,
    /// Every section has port 0.
    Refused,
    /// No section receives. The direction is that of the first one.
    NotReceiving(Direction),
    /// The names of the codecs in upper case. `None` if the offer names none, which
    /// rules none out.
    Receiving(Option<Vec<String>>),
}

impl MediaDisposition {
    pub fn receives(&self) -> bool {
        matches!(self, Self::Receiving(_))
    }

    pub fn codecs(&self) -> Option<&[String]> {
        match self {
            Self::Receiving(codecs) => codecs.as_deref(),
            _ => None,
        }
    }
}

/// Why the peer can decode none of the given codecs, with the names in its offer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NoVideoCodec {
    NotOffered(Vec<String>),
    /// It has one of them, with a limit that cannot be read.
    UnreadableLimit(Vec<String>),
}

/// What an offer says of the media that the peer takes and sends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Offer {
    pub video: MediaDisposition,
    pub audio: MediaDisposition,
    /// The audio sections that can send, by their place among all sections.
    pub sending_audio: Vec<usize>,
    /// By the name of the codec. `None` if a limit cannot be read.
    video_limits: BTreeMap<String, Option<DecodeLimits>>,
}

impl Offer {
    /// Text that is no SDP has no sections, so both kinds are absent.
    pub fn read(sdp: &str) -> Self {
        let sdp = Sdp::read(sdp);
        let mut video_limits = BTreeMap::new();
        for section in sdp.receiving("video") {
            let codecs = section.codecs();
            for (payload, parameters) in section.by_payload("a=fmtp:") {
                let Some((_, codec)) = codecs.iter().find(|(of, _)| *of == payload) else {
                    continue;
                };
                let limits = stated_limits(codec, parameters).ok();
                let known = video_limits.entry(codec.clone()).or_insert(limits);
                *known = known.zip(limits).map(|(one, other)| one.tighter(other));
            }
        }
        let audio = sdp.sections.iter().enumerate();
        let sending = audio.filter(|(_, section)| section.sends_audio());
        Self {
            video: sdp.disposition("video"),
            audio: sdp.disposition("audio"),
            sending_audio: sending.map(|(place, _)| place).collect(),
            video_limits,
        }
    }

    /// Those of the codecs that the peer can decode, in the same order.
    pub fn decodable_video(&self, codecs: &[u32]) -> Result<Vec<u32>, NoVideoCodec> {
        let Some(offered) = self.video.codecs() else {
            return Ok(codecs.to_vec());
        };
        let named = |codec: &u32| offered.contains(&name_of(VIDEO_CODECS, *codec));
        let (readable, unreadable): (Vec<u32>, Vec<u32>) = codecs
            .iter()
            .filter(|codec| named(codec))
            .partition(|codec| decode_limits(Some(self), **codec).is_some());
        if !readable.is_empty() {
            return Ok(readable);
        }
        if unreadable.is_empty() {
            return Err(NoVideoCodec::NotOffered(offered.to_vec()));
        }
        let is_unreadable = |name: &&String| self.video_limits.get(*name) == Some(&None);
        let names = offered.iter().filter(is_unreadable).cloned().collect();
        Err(NoVideoCodec::UnreadableLimit(names))
    }
}

/// What the peer can decode of a codec: anything, without an offer. `None` if the
/// offer states a limit that cannot be read, so that the codec must not be used.
pub fn decode_limits(offer: Option<&Offer>, codec: u32) -> Option<DecodeLimits> {
    let codec = name_of(VIDEO_CODECS, codec);
    let stated = offer.and_then(|offer| offer.video_limits.get(&codec));
    stated
        .copied()
        .unwrap_or_else(|| Some(DecodeLimits::unbounded(&codec)))
}

/// The offer with no audio section that sends. All else is as it was.
pub fn without_talkback(offer: &str) -> String {
    let mut sdp = Sdp::read(offer);
    for section in &mut sdp.sections {
        if section.sends_audio() {
            section.state(Direction {
                sends: false,
                ..section.direction
            });
        }
    }
    sdp.write()
}

/// The answer with each section narrowed to what the offer allows (RFC 3264 § 6.1).
/// Some cameras answer `sendrecv` to anything, and a browser refuses that.
pub fn answer_within_offered_directions(answer: &str, offer: &str) -> String {
    let mut answer = Sdp::read(answer);
    let offer = Sdp::read(offer);
    for (section, offered) in answer.sections.iter_mut().zip(&offer.sections) {
        let allowed = Direction {
            sends: section.direction.sends && offered.direction.receives,
            receives: section.direction.receives && offered.direction.sends,
        };
        if allowed != section.direction {
            section.state(allowed);
        }
    }
    answer.write()
}

/// A line and the line break after it.
type Line<'a> = (&'a str, &'a str);

/// An SDP in parts that make up the same text again.
struct Sdp<'a> {
    session: Section<'a>,
    sections: Vec<Section<'a>>,
}

/// An `m=` line and all lines up to the next, or the lines before the first.
struct Section<'a> {
    lines: Vec<Line<'a>>,
    direction: Direction,
}

impl<'a> Sdp<'a> {
    /// A section that states no direction has that of the session, or else sends
    /// and receives (RFC 4566 § 5 and § 6).
    fn read(text: &'a str) -> Self {
        let mut session = Section {
            lines: Vec::new(),
            direction: Direction::BOTH,
        };
        let mut sections: Vec<Section> = Vec::new();
        for line in lines(text) {
            if line.0.starts_with("m=") {
                sections.push(Section {
                    lines: Vec::new(),
                    direction: session.direction,
                });
            }
            let part = sections.last_mut().unwrap_or(&mut session);
            part.direction = Direction::read(line.0).unwrap_or(part.direction);
            part.lines.push(line);
        }
        Self { session, sections }
    }

    fn write(&self) -> String {
        let parts = std::iter::once(&self.session).chain(&self.sections);
        let lines = parts.flat_map(|part| &part.lines);
        lines.flat_map(|(text, ending)| [*text, *ending]).collect()
    }

    fn live<'s>(&'s self, kind: &'s str) -> impl Iterator<Item = &'s Section<'a>> {
        let live = move |section: &&Section| section.kind() == kind && !section.is_refused();
        self.sections.iter().filter(live)
    }

    fn receiving<'s>(&'s self, kind: &'s str) -> impl Iterator<Item = &'s Section<'a>> {
        self.live(kind).filter(|section| section.direction.receives)
    }

    fn disposition(&self, kind: &str) -> MediaDisposition {
        if self.receiving(kind).next().is_some() {
            let mut names: Vec<String> = Vec::new();
            for (_, codec) in self.receiving(kind).flat_map(Section::codecs) {
                if !names.contains(&codec) {
                    names.push(codec);
                }
            }
            return MediaDisposition::Receiving(Some(names).filter(|names| !names.is_empty()));
        }
        if let Some(section) = self.live(kind).next() {
            return MediaDisposition::NotReceiving(section.direction);
        }
        match self.sections.iter().any(|section| section.kind() == kind) {
            true => MediaDisposition::Refused,
            false => MediaDisposition::Absent,
        }
    }
}

impl<'a> Section<'a> {
    /// A word of the `m=` line, which has the kind, the port and more.
    fn word(&self, place: usize) -> &'a str {
        let media = self.lines.first().and_then(|(m, _)| m.strip_prefix("m="));
        let word = media.and_then(|media| media.split(' ').nth(place));
        word.unwrap_or_default()
    }

    fn kind(&self) -> &'a str {
        self.word(0)
    }

    /// Port 0 refuses a section, unless another carries it (RFC 8843 § 6).
    fn is_refused(&self) -> bool {
        let bundled = |(text, _): &Line| text.starts_with("a=bundle-only");
        self.word(1) == "0" && !self.lines.iter().any(bundled)
    }

    fn sends_audio(&self) -> bool {
        self.kind() == "audio" && !self.is_refused() && self.direction.sends
    }

    /// The payload types that an attribute is about, and what it says of each.
    fn by_payload(&self, attribute: &'a str) -> impl Iterator<Item = (&'a str, &'a str)> + '_ {
        let of = move |(text, _): &Line<'a>| text.strip_prefix(attribute)?.split_once(' ');
        self.lines.iter().filter_map(of)
    }

    /// The payload types that have a codec by name, which static ones may not.
    fn codecs(&self) -> Vec<(&'a str, String)> {
        let name = |encoding: &str| {
            let name = encoding.split('/').next().unwrap_or_default();
            name.trim().to_ascii_uppercase()
        };
        self.by_payload("a=rtpmap:")
            .map(|(payload, encoding)| (payload, name(encoding)))
            .collect()
    }

    /// State a direction, in a line of its own if none does.
    fn state(&mut self, direction: Direction) {
        let line = direction.line();
        let mut stated = false;
        for (text, _) in &mut self.lines {
            if Direction::read(text).is_some() {
                *text = line;
                stated = true;
            }
        }
        let last = self.lines.iter().rposition(|(text, _)| !text.is_empty());
        let (false, Some(last)) = (stated, last) else {
            return;
        };
        let ending = self.lines[last].1;
        if ending.is_empty() {
            // The text ends without a line break.
            let first = self.lines[0].1;
            self.lines[last].1 = if first.is_empty() { "\r\n" } else { first };
        }
        self.lines.insert(last + 1, (line, ending));
    }
}

fn lines(mut text: &str) -> Vec<Line<'_>> {
    let mut lines = Vec::new();
    while let Some(end) = text.find(['\r', '\n']) {
        let length = if text[end..].starts_with("\r\n") {
            2
        } else {
            1
        };
        lines.push((&text[..end], &text[end..end + length]));
        text = &text[end + length..];
    }
    lines.push((text, ""));
    lines
}

/// Luma samples in the unit of H.264's limits.
const MACROBLOCK: u64 = 16 * 16;

/// A value that is stated and cannot be read. To pass over it would leave the codec
/// without a limit that the peer has.
struct Unreadable;

/// The limits in one `a=fmtp`. A parameter goes before the level, which it can only
/// raise (RFC 6184 § 8.1, RFC 7798 § 7.1).
fn stated_limits(codec: &str, fmtp: &str) -> Result<DecodeLimits, Unreadable> {
    const H264_NAMES: [&str; 3] = ["max-fs", "max-mbps", "max-fr"];
    const H265_NAMES: [&str; 3] = ["max-lps", "max-lsr", "max-fps"];

    // `max-fps` is in frames per 100 seconds.
    let ([size, rate, frames], unit, seconds) = match codec {
        "H265" => (H265_NAMES, 1, 100),
        _ => (H264_NAMES, MACROBLOCK, 1),
    };
    // Without a level there is no limit. The RFC's default, level 1, is not meant by
    // those who leave it out: it is less than one frame per second at 1080p.
    let level = match codec {
        "H264" => parameter(fmtp, "profile-level-id").map(h264_level),
        "H265" => parameter(fmtp, "level-id").map(h265_level),
        _ => None,
    };
    let level = match level {
        None => DecodeLimits::default(),
        Some(level) => level.ok_or(Unreadable)?,
    };
    let number = |name| match parameter(fmtp, name) {
        None => Ok(None),
        Some(value) => whole_number(value).map(Some).ok_or(Unreadable),
    };
    let scaled = |name, unit| Ok(number(name)?.map(|value: u64| value.saturating_mul(unit)));
    let frame_rate = number(frames)?.map(|value| value / seconds);
    Ok(DecodeLimits {
        frame_size: scaled(size, unit)?.or(level.frame_size),
        pixel_rate: scaled(rate, unit)?.or(level.pixel_rate),
        frame_rate: frame_rate.map(|rate| u32::try_from(rate).unwrap_or(u32::MAX)),
        bit_rate: scaled("max-br", 1000)?.or(level.bit_rate),
        ..DecodeLimits::unbounded(codec)
    })
}

/// The value of a parameter, whose name may be in any case (RFC 6838 § 4.3).
fn parameter<'a>(fmtp: &'a str, name: &str) -> Option<&'a str> {
    fmtp.split(';').find_map(|parameter| {
        let (known, value) = parameter.split_once('=')?;
        let known = known.trim().eq_ignore_ascii_case(name);
        known.then(|| value.split_whitespace().next().unwrap_or_default())
    })
}

/// `parse` alone would take a sign. More than fits is as good as unbounded.
fn whole_number(value: &str) -> Option<u64> {
    let digits = !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit());
    digits.then(|| value.parse().unwrap_or(u64::MAX))
}

/// ITU-T H.264 Table A-1: `level_idc`, MaxMBPS, MaxFS, and MaxBR as for the Main
/// profile. High allows 1.25 times that.
const H264_LEVELS: [(u8, u64, u64, u64); 20] = [
    (H264_LEVEL_1B, 1_485, 99, 128),
    (10, 1_485, 99, 64),
    (H264_LEVEL_1_1, 3_000, 396, 192),
    (12, 6_000, 396, 384),
    (13, 11_880, 396, 768),
    (20, 11_880, 396, 2_000),
    (21, 19_800, 792, 4_000),
    (22, 20_250, 1_620, 4_000),
    (30, 40_500, 1_620, 10_000),
    (31, 108_000, 3_600, 14_000),
    (32, 216_000, 5_120, 20_000),
    (40, 245_760, 8_192, 20_000),
    (41, 245_760, 8_192, 50_000),
    (42, 522_240, 8_704, 50_000),
    (50, 589_824, 22_080, 135_000),
    (51, 983_040, 36_864, 240_000),
    (52, 2_073_600, 36_864, 240_000),
    (60, 4_177_920, 139_264, 240_000),
    (61, 8_355_840, 139_264, 480_000),
    (62, 16_711_680, 139_264, 800_000),
];
const H264_LEVEL_1B: u8 = 9;
const H264_LEVEL_1_1: u8 = 11;

/// The limits of a `profile-level-id`: `profile_idc`, `profile_iop` and `level_idc`.
fn h264_level(id: &str) -> Option<DecodeLimits> {
    const CONSTRAINT_SET3: u8 = 0x10;

    if id.len() != 6 || !id.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let [_, profile, constraints, level] = u32::from_str_radix(id, 16).ok()?.to_be_bytes();
    // RFC 6184 § 8.1: Baseline, Main and Extended have a flag for level 1b.
    let is_1b = level == H264_LEVEL_1_1
        && matches!(profile, 66 | 77 | 88)
        && constraints & CONSTRAINT_SET3 != 0;
    let level = if is_1b { H264_LEVEL_1B } else { level };
    let (_, rate, size, bit_rate) = H264_LEVELS.iter().find(|(idc, ..)| *idc == level)?;
    Some(DecodeLimits {
        frame_size: Some(size * MACROBLOCK),
        pixel_rate: Some(rate * MACROBLOCK),
        bit_rate: Some(bit_rate * 1000),
        ..DecodeLimits::default()
    })
}

/// ITU-T H.265 Tables A.8 and A.9: `general_level_idc`, MaxLumaPs and MaxLumaSr.
const H265_LEVELS: [(u64, u64, u64); 13] = [
    (30, 36_864, 552_960),
    (60, 122_880, 3_686_400),
    (63, 245_760, 7_372_800),
    (90, 552_960, 16_588_800),
    (93, 983_040, 33_177_600),
    (120, 2_228_224, 66_846_720),
    (123, 2_228_224, 133_693_440),
    (150, 8_912_896, 267_386_880),
    (153, 8_912_896, 534_773_760),
    (156, 8_912_896, 1_069_547_520),
    (180, 35_651_584, 1_069_547_520),
    (183, 35_651_584, 2_139_095_040),
    (186, 35_651_584, 4_278_190_080),
];

/// The limits of a `level-id`. Its bit rate depends on the tier, which offers often
/// leave out.
fn h265_level(id: &str) -> Option<DecodeLimits> {
    let level = whole_number(id)?;
    let (_, size, rate) = H265_LEVELS.iter().find(|(idc, ..)| *idc == level)?;
    Some(DecodeLimits {
        frame_size: Some(*size),
        pixel_rate: Some(*rate),
        ..DecodeLimits::default()
    })
}

#[cfg(test)]
mod tests {
    use super::super::types::{H264, H265};
    use super::*;

    const VIDEO: &str = "m=video 9 UDP/TLS/RTP/SAVPF 96";
    const AUDIO: &str = "m=audio 9 UDP/TLS/RTP/SAVPF 111";
    const OPUS: &str = "a=rtpmap:111 opus/48000/2";
    const AV1: u32 = 3;

    fn sdp(lines: &[&str]) -> String {
        let session = ["v=0", "o=- 1 1 IN IP4 127.0.0.1", "s=-", "t=0 0"];
        let lines = session.iter().chain(lines);
        lines.flat_map(|line| [*line, "\r\n"]).collect()
    }

    fn offer(lines: &[&str]) -> Offer {
        Offer::read(&sdp(lines))
    }

    /// An offer to receive one codec, with these parameters.
    fn offer_of(codec: &str, fmtp: &str) -> Offer {
        let map = format!("a=rtpmap:96 {codec}/90000");
        offer(&[VIDEO, "a=recvonly", &map, &format!("a=fmtp:96 {fmtp}")])
    }

    fn limits(codec: u32, fmtp: &str) -> Option<DecodeLimits> {
        decode_limits(Some(&offer_of(&name_of(VIDEO_CODECS, codec), fmtp)), codec)
    }

    fn receiving(codecs: &[&str]) -> MediaDisposition {
        let codecs = codecs.iter().map(|codec| codec.to_string()).collect();
        MediaDisposition::Receiving(Some(codecs))
    }

    fn not_receiving(sends: bool) -> MediaDisposition {
        MediaDisposition::NotReceiving(Direction {
            sends,
            receives: false,
        })
    }

    #[test]
    fn a_browser_offer_bounds_the_picture_at_720p() {
        let level_3_1 = DecodeLimits {
            frame_size: Some(1280 * 720),
            pixel_rate: Some(1280 * 720 * 30),
            frame_rate: None,
            bit_rate: Some(14_000_000),
            block: 16,
        };
        let browser = "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f";
        assert_eq!(limits(H264, browser), Some(level_3_1));
    }

    #[test]
    fn a_parameter_goes_before_the_level() {
        let stated = limits(
            H264,
            "profile-level-id=42e01f; MAX-FS=8160;Max-Fr=15;max-br=5000",
        );
        let stated = stated.unwrap();
        assert_eq!(stated.frame_size, Some(1920 * 1088));
        assert_eq!(stated.pixel_rate, Some(108_000 * 256));
        assert_eq!(stated.frame_rate, Some(15));
        assert_eq!(stated.bit_rate, Some(5_000_000));
    }

    #[test]
    fn h265_has_parameters_of_its_own() {
        let level_3_1 = DecodeLimits {
            frame_size: Some(983_040),
            pixel_rate: Some(33_177_600),
            block: 8,
            ..DecodeLimits::default()
        };
        let foreign = limits(H265, "level-id=93;max-fs=1000000;max-fr=60");
        assert_eq!(foreign, Some(level_3_1));
        let own = "level-id=93;max-lps=2228224;max-lsr=133693440;max-fps=2997";
        let stated = DecodeLimits {
            frame_size: Some(2_228_224),
            pixel_rate: Some(133_693_440),
            frame_rate: Some(29),
            ..level_3_1
        };
        assert_eq!(limits(H265, own), Some(stated));
    }

    #[test]
    fn level_1b_has_two_spellings() {
        let level = |id| h264_level(id).map(|level| (level.frame_size, level.bit_rate));
        let level_1b = Some((Some(99 * 256), Some(128_000)));
        let level_1_1 = Some((Some(396 * 256), Some(192_000)));
        assert_eq!(level("4d500b"), level_1b);
        assert_eq!(level("640009"), level_1b);
        assert_eq!(level("4d400b"), level_1_1);
        // High has no such flag.
        assert_eq!(level("64100b"), level_1_1);
    }

    #[test]
    fn a_codec_with_a_limit_that_cannot_be_read_is_not_used() {
        for (codec, fmtp) in [
            (H264, "profile-level-id=42e0ff"),
            (H264, "profile-level-id=42e0"),
            (H264, "profile-level-id=42e01f0"),
            (H264, "profile-level-id=+2e01f"),
            (H264, "profile-level-id="),
            (H264, "profile-level-id=42e01f;max-fs=8160px"),
            (H264, "max-fs=+8160"),
            (H264, "max-fs="),
            (H265, "level-id=99"),
            (H265, "level-id=93.0"),
            (H265, "level-id=93;max-br=1e6"),
        ] {
            assert_eq!(limits(codec, fmtp), None, "{fmtp}");
            let name = name_of(VIDEO_CODECS, codec);
            let decodable = offer_of(&name, fmtp).decodable_video(&[AV1, codec]);
            assert_eq!(decodable, Err(NoVideoCodec::UnreadableLimit(vec![name])));
        }
    }

    #[test]
    fn a_limit_that_is_not_stated_is_none() {
        assert_eq!(decode_limits(None, AV1), Some(DecodeLimits::default()));
        let unbounded = decode_limits(None, H264);
        assert_eq!(unbounded, Some(DecodeLimits::unbounded("H264")));
        assert_eq!(limits(H264, "packetization-mode=1"), unbounded);
        assert_eq!(decode_limits(Some(&offer_of("AV1", "")), H264), unbounded);
        // The payload type has no codec by name.
        let unnamed = offer(&[VIDEO, "a=rtpmap:96 H264/90000", "a=fmtp:98 max-fs=900"]);
        assert_eq!(decode_limits(Some(&unnamed), H264), unbounded);
        let huge = limits(H264, "max-fs=99999999999999999999");
        assert_eq!(huge.unwrap().frame_size, Some(u64::MAX));
    }

    #[test]
    fn the_tightest_of_a_codecs_limits_holds_and_no_other_codecs() {
        let many = |second| {
            offer(&[
                "m=video 9 UDP/TLS/RTP/SAVPF 96 97 98",
                "a=rtpmap:96 H264/90000",
                "a=fmtp:96 max-fs=8160;max-fr=30",
                "a=rtpmap:97 H264/90000",
                second,
                "a=rtpmap:98 H265/90000",
                "a=fmtp:98 max-lps=100",
            ])
        };
        let offered = many("a=fmtp:97 max-fs=3600");
        assert_eq!(offered.video, receiving(&["H264", "H265"]));
        let h264 = decode_limits(Some(&offered), H264).unwrap();
        assert_eq!(h264.frame_size, Some(3600 * 256));
        assert_eq!(h264.frame_rate, Some(30));
        let h265 = decode_limits(Some(&offered), H265).unwrap();
        assert_eq!(h265.frame_size, Some(100));

        let unreadable = many("a=fmtp:97 max-fs=x");
        assert_eq!(decode_limits(Some(&unreadable), H264), None);
        assert_eq!(unreadable.decodable_video(&[H264, H265]), Ok(vec![H265]));
    }

    #[test]
    fn the_offer_narrows_the_codecs_of_the_camera_in_their_order() {
        let both = offer(&[
            VIDEO,
            "a=rtpmap:96 H264/90000",
            "a=rtpmap:97 rtx/90000",
            "a=rtpmap:98 h265/90000",
        ]);
        let decodable = both.decodable_video(&[H265, AV1, H264]);
        assert_eq!(decodable, Ok(vec![H265, H264]));
        let names = ["H264", "RTX", "H265"].map(String::from).to_vec();
        let none = both.decodable_video(&[AV1]);
        assert_eq!(none, Err(NoVideoCodec::NotOffered(names)));

        let unnamed = offer(&["m=video 9 RTP/AVP 34", "a=recvonly"]);
        assert_eq!(unnamed.video, MediaDisposition::Receiving(None));
        assert_eq!(unnamed.decodable_video(&[H264]), Ok(vec![H264]));
    }

    #[test]
    fn a_kind_is_received_refused_or_absent() {
        let video = |lines: &[&str]| offer(lines).video;
        let map = "a=rtpmap:96 H264/90000";
        let refused = "m=video 0 UDP/TLS/RTP/SAVPF 96";
        assert_eq!(video(&[AUDIO]), MediaDisposition::Absent);
        assert_eq!(video(&[refused, map]), MediaDisposition::Refused);
        assert_eq!(video(&[VIDEO, map]), receiving(&["H264"]));
        assert_eq!(video(&[VIDEO, "a=recvonly", map]), receiving(&["H264"]));
        assert_eq!(video(&[VIDEO, "a=sendonly", map]), not_receiving(true));
        assert_eq!(video(&[VIDEO, "a=inactive", map]), not_receiving(false));
        assert_eq!(
            video(&[refused, "a=bundle-only", map]),
            receiving(&["H264"])
        );
        assert_eq!(
            video(&[refused, VIDEO, "a=sendonly"]),
            not_receiving(true),
            "a section that is in use says more"
        );
        assert_eq!(
            Offer::read("not an sdp"),
            Offer {
                video: MediaDisposition::Absent,
                audio: MediaDisposition::Absent,
                sending_audio: Vec::new(),
                video_limits: BTreeMap::new(),
            }
        );
    }

    #[test]
    fn only_a_section_that_receives_states_codecs_and_limits() {
        let offered = offer(&[
            "m=video 0 UDP/TLS/RTP/SAVPF 96",
            "a=rtpmap:96 AV1/90000",
            "a=fmtp:96 max-fs=900",
            VIDEO,
            "a=sendonly",
            "a=rtpmap:96 H265/90000",
            "a=fmtp:96 max-lps=900",
            VIDEO,
            "a=recvonly",
            "a=rtpmap:96 H264/90000",
        ]);
        assert_eq!(offered.video, receiving(&["H264"]));
        for codec in [AV1, H265] {
            assert_eq!(
                decode_limits(Some(&offered), codec),
                decode_limits(None, codec)
            );
        }
    }

    #[test]
    fn a_section_without_a_direction_has_that_of_the_session() {
        let offered = offer(&["a=inactive", VIDEO, AUDIO, "a=recvonly", OPUS]);
        assert_eq!(offered.video, not_receiving(false));
        assert_eq!(offered.audio, receiving(&["OPUS"]));
        assert!(offered.sending_audio.is_empty());
    }

    #[test]
    fn audio_that_sends_is_known_by_its_place() {
        let offered = offer(&[
            VIDEO,
            AUDIO,
            OPUS,
            "m=application 9 UDP/DTLS/SCTP webrtc-datachannel",
            AUDIO,
            "a=recvonly",
            AUDIO,
            "a=sendonly",
            "m=audio 0 UDP/TLS/RTP/SAVPF 111",
        ]);
        assert_eq!(offered.sending_audio, [1, 4]);
        assert_eq!(offer(&[AUDIO, "a=sendonly"]).audio, not_receiving(true));
    }

    #[test]
    fn without_talkback_no_audio_sends_and_all_else_stays() {
        let refused = "m=audio 0 UDP/TLS/RTP/SAVPF 111";
        let extension = "a=extmap:2/sendrecv urn:ietf:params:rtp-hdrext:csrc-audio-level";
        let before = [
            &[VIDEO, "a=sendrecv", AUDIO, extension, "a=sendrecv", OPUS][..],
            &[AUDIO, "a=sendonly", refused, "a=sendrecv"],
            &[refused, "a=bundle-only", "a=sendrecv"],
            &[AUDIO, "a=recvonly", "a=sendrecv"],
            &[AUDIO, "a=mid:0", AUDIO, "a=mid:1"],
        ];
        let after = [
            &[VIDEO, "a=sendrecv", AUDIO, extension, "a=recvonly", OPUS][..],
            &[AUDIO, "a=inactive", refused, "a=sendrecv"],
            &[refused, "a=bundle-only", "a=recvonly"],
            &[AUDIO, "a=recvonly", "a=recvonly"],
            &[
                AUDIO,
                "a=mid:0",
                "a=recvonly",
                AUDIO,
                "a=mid:1",
                "a=recvonly",
            ],
        ];
        assert_eq!(
            without_talkback(&sdp(&before.concat())),
            sdp(&after.concat())
        );

        let session = without_talkback(&sdp(&["a=sendonly", AUDIO, VIDEO]));
        assert_eq!(session, sdp(&["a=sendonly", AUDIO, "a=inactive", VIDEO]));
        assert_eq!(without_talkback("not an sdp"), "not an sdp");
    }

    #[test]
    fn a_new_line_takes_the_line_breaks_of_the_text() {
        for (before, after) in [
            ("v=0\r\nm=audio 9 X 0", "v=0\r\nm=audio 9 X 0\r\na=recvonly"),
            (
                "m=audio 9 X 0\na=mid:0",
                "m=audio 9 X 0\na=mid:0\na=recvonly",
            ),
            (
                "m=audio 9 X 0\r\ra=mid:0\r\r",
                "m=audio 9 X 0\r\ra=mid:0\ra=recvonly\r\r",
            ),
            ("m=audio 9 X 0\na=sendrecv\n", "m=audio 9 X 0\na=recvonly\n"),
        ] {
            assert_eq!(without_talkback(before), after);
        }
    }

    #[test]
    fn an_answer_is_narrowed_to_the_offer() {
        let answered = |answer: &[&str], offer: &[&str]| {
            answer_within_offered_directions(&sdp(answer), &sdp(offer))
        };
        let both = [VIDEO, "a=sendrecv", AUDIO, "a=sendrecv"];
        assert_eq!(
            answered(&both, &[VIDEO, "a=recvonly", AUDIO, "a=sendrecv"]),
            sdp(&[VIDEO, "a=sendonly", AUDIO, "a=sendrecv"])
        );
        assert_eq!(
            answered(&both, &[VIDEO, "a=inactive", AUDIO, "a=sendonly"]),
            sdp(&[VIDEO, "a=inactive", AUDIO, "a=recvonly"])
        );
        assert_eq!(
            answered(&["a=sendrecv", VIDEO, AUDIO], &["a=recvonly", VIDEO]),
            sdp(&["a=sendrecv", VIDEO, "a=sendonly", AUDIO]),
            "the offer has no second section to compare with"
        );
    }

    #[test]
    fn an_answer_that_the_offer_allows_is_kept() {
        for (answer, offer) in [
            (&[VIDEO][..], &[VIDEO][..]),
            (&[VIDEO, "a=sendonly"], &[VIDEO]),
            (&["a=sendonly", VIDEO], &[VIDEO, "a=recvonly"]),
        ] {
            let answer = sdp(answer);
            assert_eq!(
                answer_within_offered_directions(&answer, &sdp(offer)),
                answer
            );
        }
    }
}
