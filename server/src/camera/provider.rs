//! The commands of a camera's WebRTC Transport Provider cluster, checked before
//! the camera is asked.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::matter::tlv_json::TlvNode;
use crate::protocol::error::ApiError;
use crate::responder::webrtc::WEBRTC_REQUESTOR_ENDPOINT;

/// The commands that a client may send itself. `EndSession` is not one: a session
/// ends once, and the server's records of it with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderCommand {
    SolicitOffer = 0,
    ProvideOffer = 2,
    ProvideAnswer = 4,
    ProvideIceCandidates = 5,
}

impl ProviderCommand {
    pub const ALL: [Self; 4] = [
        Self::ProvideOffer,
        Self::SolicitOffer,
        Self::ProvideAnswer,
        Self::ProvideIceCandidates,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::SolicitOffer => "SolicitOffer",
            Self::ProvideOffer => "ProvideOffer",
            Self::ProvideAnswer => "ProvideAnswer",
            Self::ProvideIceCandidates => "ProvideIceCandidates",
        }
    }

    pub fn named(name: &str) -> Option<Self> {
        let mut all = Self::ALL.into_iter();
        all.find(|command| command.name().eq_ignore_ascii_case(name))
    }

    /// Whether it opens a session, or makes a new offer in one.
    pub fn is_offer(self) -> bool {
        matches!(self, Self::ProvideOffer | Self::SolicitOffer)
    }

    fn fields(self) -> &'static [Field] {
        use Kind::*;
        const fn field(name: &'static str, tag: u8, kind: Kind) -> Field {
            Field {
                name,
                tag,
                kind,
                mandatory: false,
                nullable: false,
            }
        }
        const fn needed(field: Field) -> Field {
            Field {
                mandatory: true,
                ..field
            }
        }
        const fn nullable(field: Field) -> Field {
            Field {
                nullable: true,
                ..field
            }
        }
        const SESSION: Field = field("webRtcSessionId", 0, Id);
        const SDP: Field = field("sdp", 1, Text(0, usize::MAX));
        const POLICY: Kind = Text(1, 16);
        match self {
            Self::ProvideOffer => {
                const {
                    &[
                        needed(nullable(SESSION)),
                        needed(SDP),
                        field("streamUsage", 2, Usage),
                        nullable(field("videoStreamId", 4, Id)),
                        nullable(field("audioStreamId", 5, Id)),
                        field("iceServers", 6, IceServers),
                        field("iceTransportPolicy", 7, POLICY),
                        field("metadataEnabled", 8, Flag),
                        field("videoStreams", 10, Ids),
                        field("audioStreams", 11, Ids),
                    ]
                }
            }
            Self::SolicitOffer => {
                const {
                    &[
                        needed(field("streamUsage", 0, Usage)),
                        nullable(field("videoStreamId", 2, Id)),
                        nullable(field("audioStreamId", 3, Id)),
                        field("iceServers", 4, IceServers),
                        field("iceTransportPolicy", 5, POLICY),
                        field("metadataEnabled", 6, Flag),
                        field("videoStreams", 8, Ids),
                        field("audioStreams", 9, Ids),
                    ]
                }
            }
            Self::ProvideAnswer => const { &[needed(SESSION), needed(SDP)] },
            Self::ProvideIceCandidates => {
                const {
                    &[
                        needed(SESSION),
                        needed(field("iceCandidates", 1, Candidates)),
                    ]
                }
            }
        }
    }

    /// The field with the server's own endpoint, which a client does not know.
    fn originating_endpoint(self) -> Option<u8> {
        match self {
            Self::ProvideOffer => Some(3),
            Self::SolicitOffer => Some(1),
            _ => None,
        }
    }
}

struct Field {
    name: &'static str,
    tag: u8,
    kind: Kind,
    mandatory: bool,
    nullable: bool,
}

#[derive(Clone, Copy)]
enum Kind {
    Id,
    Usage,
    Flag,
    /// With the least and the most characters.
    Text(usize, usize),
    Ids,
    IceServers,
    Candidates,
}

/// A command with its fields by name, so that the server can read them too.
#[derive(Clone, Debug)]
pub struct ProviderRequest {
    pub command: ProviderCommand,
    fields: BTreeMap<&'static str, (u8, TlvNode)>,
    /// Whether a URL needs TLS, for which the camera has to know the time.
    pub needs_clock: bool,
}

impl ProviderRequest {
    /// Read a client's payload. A key is matched with case and word separators
    /// ignored.
    pub fn parse(command: ProviderCommand, payload: &Value) -> Result<Self, ApiError> {
        let subject = command.name();
        let payload = payload.as_object().ok_or_else(|| {
            ApiError::invalid_args(format!("The {subject} payload must be an object"))
        })?;
        let mut request = Self {
            command,
            fields: BTreeMap::new(),
            needs_clock: false,
        };
        for (key, value) in payload {
            if same_key(key, "originatingEndpointId") {
                continue;
            }
            let field = command
                .fields()
                .iter()
                .find(|field| same_key(key, field.name))
                .ok_or_else(|| {
                    unknown_key(subject, key, command.fields().iter().map(|f| f.name))
                })?;
            if request.fields.contains_key(field.name) {
                return Err(ApiError::invalid_args(format!(
                    "{subject} has {} twice, last as {key}",
                    field.name
                )));
            }
            let node = match value {
                Value::Null if field.nullable => TlvNode::Null,
                Value::Null if !field.mandatory => continue,
                value => field.kind.read(key, value)?,
            };
            if let Kind::IceServers = field.kind {
                request.needs_clock = needs_clock(value);
            }
            request.fields.insert(field.name, (field.tag, node));
        }
        let missing = |field: &&Field| field.mandatory && !request.fields.contains_key(field.name);
        if let Some(field) = command.fields().iter().find(missing) {
            return Err(ApiError::invalid_args(format!(
                "{subject} needs {}",
                field.name
            )));
        }
        Ok(request)
    }

    fn get(&self, name: &str) -> Option<&TlvNode> {
        self.fields.get(name).map(|(_, node)| node)
    }

    /// The session this is about, if it is not a new one.
    pub fn session_id(&self) -> Option<u16> {
        match self.get("webRtcSessionId") {
            Some(TlvNode::U64(id)) => Some(*id as u16),
            _ => None,
        }
    }

    pub fn sdp(&self) -> Option<&str> {
        match self.get("sdp") {
            Some(TlvNode::Utf8(sdp)) => Some(sdp),
            _ => None,
        }
    }

    /// The candidates of `ProvideIceCandidates`, for a session.
    pub fn with_candidates(session_id: u16, candidates: Vec<TlvNode>) -> Self {
        let fields = [
            ("webRtcSessionId", (0, TlvNode::U64(session_id.into()))),
            ("iceCandidates", (1, TlvNode::Array(candidates))),
        ];
        Self {
            command: ProviderCommand::ProvideIceCandidates,
            fields: BTreeMap::from(fields),
            needs_clock: false,
        }
    }

    pub fn take_candidates(&mut self) -> Vec<TlvNode> {
        match self.fields.remove("iceCandidates") {
            Some((_, TlvNode::Array(candidates))) => candidates,
            _ => Vec::new(),
        }
    }

    /// Name the streams of an offer, in the form that the camera takes.
    pub fn set_streams(
        &mut self,
        video: Option<u16>,
        audio: Option<u16>,
        revision: Option<u64>,
    ) -> Result<(), ApiError> {
        for (name, id) in [("videoStreams", video), ("audioStreams", audio)] {
            let field = self
                .command
                .fields()
                .iter()
                .find(|field| field.name == name);
            if let (Some(field), Some(id)) = (field, id) {
                let streams = TlvNode::Array(vec![TlvNode::U64(id.into())]);
                self.fields.insert(field.name, (field.tag, streams));
            }
        }
        self.select_streams(revision)
    }

    /// Bring the streams into the form that the camera takes: lists since revision
    /// 2 of the cluster, and one id of each kind before. A camera drops the form it
    /// does not know, and picks streams on its own.
    pub fn select_streams(&mut self, revision: Option<u64>) -> Result<(), ApiError> {
        const FORMS: [(&str, &str); 2] = [
            ("videoStreams", "videoStreamId"),
            ("audioStreams", "audioStreamId"),
        ];
        let listed = FORMS.iter().any(|(list, _)| self.get(list).is_some());
        let single = FORMS.iter().any(|(_, id)| self.get(id).is_some());
        if listed && single {
            return Err(ApiError::invalid_args(
                "Name the streams of both kinds either in lists or by a single id each",
            ));
        }
        if revision.is_some_and(|revision| revision >= 2) {
            return Ok(());
        }
        for (list, id) in FORMS {
            let Some((_, TlvNode::Array(streams))) = self.fields.remove(list) else {
                continue;
            };
            let [stream] = streams.as_slice() else {
                return Err(ApiError::invalid_args(format!(
                    "This camera takes one stream of each kind, and {list} has {}",
                    streams.len()
                )));
            };
            let field = self.command.fields().iter().find(|field| field.name == id);
            if let Some(field) = field {
                self.fields.insert(id, (field.tag, stream.clone()));
            }
        }
        Ok(())
    }

    pub fn payload(&self) -> TlvNode {
        let own = self.command.originating_endpoint();
        let own = own.map(|tag| (tag, TlvNode::U64(WEBRTC_REQUESTOR_ENDPOINT.into())));
        let mut fields: Vec<_> = self.fields.values().cloned().chain(own).collect();
        fields.sort_by_key(|(tag, _)| *tag);
        TlvNode::Struct(fields)
    }
}

pub fn unknown_key(
    subject: &str,
    key: &str,
    accepted: impl Iterator<Item = &'static str>,
) -> ApiError {
    let accepted: Vec<&str> = accepted.collect();
    ApiError::invalid_args(format!(
        "{subject} has no '{key}'. It takes: {}",
        accepted.join(", ")
    ))
}

fn same_key(key: &str, name: &str) -> bool {
    let letters = |text: &str| {
        let letters = text.chars().filter(char::is_ascii_alphanumeric);
        letters.collect::<String>().to_ascii_lowercase()
    };
    letters(key) == letters(name)
}

impl Kind {
    fn read(self, name: &str, value: &Value) -> Result<TlvNode, ApiError> {
        match self {
            Self::Id => number(name, value, u16::MAX.into()).map(TlvNode::U64),
            Self::Usage => number(name, value, u8::MAX.into()).map(TlvNode::U64),
            Self::Flag => value
                .as_bool()
                .map(TlvNode::Bool)
                .ok_or_else(|| ApiError::invalid_args(format!("{name} must be a boolean"))),
            Self::Text(least, most) => text(name, value, least, most),
            Self::Ids => list(name, value, 1, 16, |name, id| Self::Id.read(name, id)),
            Self::IceServers => list(name, value, 0, 10, ice_server),
            Self::Candidates => list(name, value, 1, usize::MAX, candidate),
        }
    }
}

fn number(name: &str, value: &Value, most: u64) -> Result<u64, ApiError> {
    let number = value.as_u64().filter(|number| *number <= most);
    number.ok_or_else(|| {
        ApiError::invalid_args(format!("{name} must be an integer from 0 to {most}"))
    })
}

fn text(name: &str, value: &Value, least: usize, most: usize) -> Result<TlvNode, ApiError> {
    let fits = |text: &&str| (least..=most).contains(&text.chars().count());
    let text = value.as_str().filter(fits);
    text.map(|text| TlvNode::Utf8(text.into())).ok_or_else(|| {
        let length = match most {
            usize::MAX => String::new(),
            _ => format!(" of {least} to {most} characters"),
        };
        ApiError::invalid_args(format!("{name} must be a string{length}"))
    })
}

fn list(
    name: &str,
    value: &Value,
    least: usize,
    most: usize,
    entry: impl Fn(&str, &Value) -> Result<TlvNode, ApiError>,
) -> Result<TlvNode, ApiError> {
    let fits = |list: &&Vec<Value>| (least..=most).contains(&list.len());
    let list = value.as_array().filter(fits).ok_or_else(|| {
        let length = match most {
            usize::MAX => format!("at least {least}"),
            _ => format!("{least} to {most}"),
        };
        ApiError::invalid_args(format!("{name} must be a list of {length} entries"))
    })?;
    let entries = list.iter().enumerate();
    let entries = entries.map(|(place, value)| entry(&format!("{name}[{place}]"), value));
    entries.collect::<Result<_, _>>().map(TlvNode::Array)
}

/// `ICEServerStruct`: URLs 0, Username 1, Credential 2, CAID 3. A client may give
/// one URL without a list.
fn ice_server(name: &str, value: &Value) -> Result<TlvNode, ApiError> {
    const KEYS: [&str; 4] = ["urls", "username", "credential", "caid"];
    let server = value
        .as_object()
        .ok_or_else(|| ApiError::invalid_args(format!("{name} must be an object")))?;
    if let Some(key) = server.keys().find(|key| !KEYS.contains(&key.as_str())) {
        return Err(unknown_key(name, key, KEYS.into_iter()));
    }
    let urls = match server.get("urls") {
        Some(Value::String(url)) => Value::Array(vec![url.clone().into()]),
        Some(urls) => urls.clone(),
        None => Value::Null,
    };
    let url = |name: &str, url: &Value| text(name, url, 1, 2000);
    let mut fields = vec![(0, list(&format!("{name}.urls"), &urls, 1, 10, url)?)];
    for (tag, key, most) in [(1, "username", 508), (2, "credential", 512)] {
        if let Some(value) = server.get(key).filter(|value| !value.is_null()) {
            fields.push((tag, text(&format!("{name}.{key}"), value, 1, most)?));
        }
    }
    if let Some(caid) = server.get("caid").filter(|caid| !caid.is_null()) {
        let caid = number(&format!("{name}.caid"), caid, 65534)?;
        fields.push((3, TlvNode::U64(caid)));
    }
    Ok(TlvNode::Struct(fields))
}

/// `ICECandidateStruct`: Candidate 0, SDPMid 1, SDPMLineIndex 2. The last two are
/// always there and may be null.
fn candidate(name: &str, value: &Value) -> Result<TlvNode, ApiError> {
    const KEYS: [&str; 3] = ["candidate", "sdpMid", "sdpMLineIndex"];
    let entry = value
        .as_object()
        .ok_or_else(|| ApiError::invalid_args(format!("{name} must be an object")))?;
    if let Some(key) = entry
        .keys()
        .find(|key| !KEYS.iter().any(|known| same_key(key, known)))
    {
        return Err(unknown_key(name, key, KEYS.into_iter()));
    }
    let member = |key: &str| {
        let found = entry.iter().find(|(known, _)| same_key(known, key));
        let name = format!("{name}.{key}");
        match found {
            Some((_, value)) => Ok((name, value)),
            None => Err(ApiError::invalid_args(format!("{name} is missing"))),
        }
    };
    let (line, candidate) = member("candidate")?;
    let candidate = text(&line, candidate, 0, usize::MAX)?;
    let mid = match member("sdpMid")? {
        (_, Value::Null) => TlvNode::Null,
        (name, mid) => text(&name, mid, 0, usize::MAX)?,
    };
    let index = match member("sdpMLineIndex")? {
        (_, Value::Null) => TlvNode::Null,
        (name, index) => TlvNode::U64(number(&name, index, u16::MAX.into())?),
    };
    Ok(TlvNode::Struct(vec![(0, candidate), (1, mid), (2, index)]))
}

fn needs_clock(servers: &Value) -> bool {
    let secure = |url: &Value| {
        let url = url.as_str().unwrap_or_default().to_ascii_lowercase();
        url.starts_with("turns:") || url.starts_with("stuns:")
    };
    let mut servers = servers.as_array().into_iter().flatten();
    servers.any(|server| match &server["urls"] {
        Value::Array(urls) => urls.iter().any(secure),
        url => secure(url),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn offer(payload: Value) -> Result<ProviderRequest, ApiError> {
        ProviderRequest::parse(ProviderCommand::ProvideOffer, &payload)
    }

    fn fields(request: &ProviderRequest) -> Vec<(u8, TlvNode)> {
        match request.payload() {
            TlvNode::Struct(fields) => fields,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_field_is_found_in_any_spelling_and_once() {
        let request = offer(
            json!({ "webrtc_session_id": null, "sdp": "v=0", "StreamUsage": 3,
            "video_streams": [1], "originatingEndpointID": 9 }),
        )
        .unwrap();
        assert_eq!((request.session_id(), request.sdp()), (None, Some("v=0")));
        let tags: Vec<u8> = fields(&request).iter().map(|(tag, _)| *tag).collect();
        assert_eq!(tags, [0, 1, 2, 3, 10]);
        for refused in [
            json!({ "sdp": "v=0" }),
            json!({ "webRtcSessionId": null, "webRTCSessionID": null, "sdp": "v=0" }),
            json!({ "webRtcSessionId": null, "sdp": "v=0", "sessionDescription": "v=0" }),
            json!({ "webRtcSessionId": null, "sdp": null }),
            json!({ "webRtcSessionId": 65536, "sdp": "v=0" }),
            json!({ "webRtcSessionId": null, "sdp": "v=0", "videoStreams": [] }),
            json!("v=0"),
        ] {
            assert_eq!(offer(refused).unwrap_err().code.as_i64(), 8);
        }
    }

    #[test]
    fn ice_servers_take_the_shape_that_browsers_use() {
        let with = |server: Value| {
            offer(json!({ "webRtcSessionId": null, "sdp": "", "iceServers": [server] }))
        };
        let plain = with(json!({ "urls": "stun:stun.example.org" })).unwrap();
        assert!(!plain.needs_clock);
        let urls = TlvNode::Array(vec![TlvNode::Utf8("stun:stun.example.org".into())]);
        let server = TlvNode::Struct(vec![(0, urls)]);
        assert!(format!("{:?}", fields(&plain)).contains(&format!("{server:?}")));
        assert!(
            with(json!({ "urls": ["turns:relay"], "username": "u" }))
                .unwrap()
                .needs_clock
        );
        for refused in [
            json!({ "urls": [] }),
            json!({ "URLs": ["stun:x"] }),
            json!({ "urls": "stun:x", "username": "" }),
            json!({ "urls": "stun:x", "caid": 65535 }),
        ] {
            assert_eq!(with(refused).unwrap_err().code.as_i64(), 8);
        }
    }

    #[test]
    fn an_older_camera_is_sent_one_stream_by_its_id() {
        let request = |streams: Value| {
            offer(json!({ "webRtcSessionId": null, "sdp": "", "videoStreams": streams })).unwrap()
        };
        let mut one = request(json!([5]));
        one.select_streams(Some(1)).unwrap();
        let sent = format!("{:?}", fields(&one));
        assert!(sent.contains("(4, U64(5))"), "{sent}");
        let mut newer = request(json!([5, 6]));
        newer.select_streams(Some(2)).unwrap();
        assert!(newer.select_streams(None).is_err());
        let mut both = offer(
            json!({ "webRtcSessionId": null, "sdp": "", "videoStreams": [5],
            "audioStreamId": null }),
        )
        .unwrap();
        assert!(both.select_streams(Some(2)).is_err());
    }

    #[test]
    fn a_candidate_goes_back_as_it_came() {
        let provide = |candidate: Value| {
            let payload = json!({ "webRtcSessionId": 3, "ice_candidates": [candidate] });
            ProviderRequest::parse(ProviderCommand::ProvideIceCandidates, &payload)
        };
        let good = json!({ "candidate": "candidate:1", "sdpMid": null, "sdpMLineIndex": 0 });
        assert_eq!(provide(good).unwrap().session_id(), Some(3));
        assert!(provide(json!({ "candidate": "candidate:1", "sdpMid": null })).is_err());
        assert!(provide(json!({ "candidate": 1, "sdpMid": null, "sdpMLineIndex": 0 })).is_err());
    }
}
