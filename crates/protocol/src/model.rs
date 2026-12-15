//! Transport-independent native-IDL model codecs and wire values.

use serde::{de::DeserializeOwned, Deserialize, Serialize};

#[path = "model_scalars.rs"]
mod scalars;
pub use scalars::{
    present_optional, Bytes, CursorPage, CursorPageInfo, CursorQuery, Int64, Nullable, Number,
    Uint64,
};

/// Native package identity for compiled models, not authority evidence.
#[derive(Clone, Copy, Debug)]
pub struct ModelPackage {
    /// Native package identity.
    pub name: &'static str,
    /// Authored package version. The semantic digest excludes it, so it only
    /// labels the snapshot.
    pub version: &'static str,
    /// Semantic digest including pinned dependency identities.
    pub digest: &'static str,
}

/// Reject a generated binding to different compiled models at compile time.
///
/// Models are the same when package identity and semantic digest match. The
/// authored versions may differ: a later model crate release that carries an
/// unchanged snapshot provides the same models.
pub const fn assert_model_binding(expected: ModelPackage, actual: ModelPackage) {
    let expected = [expected.name, expected.digest];
    let actual = [actual.name, actual.digest];
    let mut part = 0;
    while part < expected.len() {
        let left = expected[part].as_bytes();
        let right = actual[part].as_bytes();
        assert!(
            left.len() == right.len(),
            "generated Trellis model binding mismatch"
        );
        let mut index = 0;
        while index < left.len() {
            assert!(
                left[index] == right[index],
                "generated Trellis model binding mismatch"
            );
            index += 1;
        }
        part += 1;
    }
}

/// Failure while converting a generated wire value.
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// The JSON representation did not match the generated Rust type.
    #[error("invalid generated wire value: {0}")]
    Json(#[from] serde_json::Error),
}

/// Bidirectional JSON codec shared by generated models across SDK releases.
pub trait Codec: Sized {
    /// Encode this value to its JSON wire representation.
    fn encode(&self) -> Result<serde_json::Value, CodecError>;
    /// Decode this value from its JSON wire representation.
    fn decode(value: serde_json::Value) -> Result<Self, CodecError>;
}

impl<T: Serialize + DeserializeOwned> Codec for T {
    fn encode(&self) -> Result<serde_json::Value, CodecError> {
        Ok(serde_json::to_value(self)?)
    }
    fn decode(value: serde_json::Value) -> Result<Self, CodecError> {
        Ok(serde_json::from_value(value)?)
    }
}

/// RFC 3339 timestamp normalized to canonical UTC.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Timestamp(String);

impl Timestamp {
    /// Parse an RFC 3339 timestamp with up to nanosecond precision and normalize it.
    pub fn parse(value: &str) -> Result<Self, TimestampError> {
        use time::format_description::well_known::Rfc3339;
        if !matches!(value.as_bytes().get(10), Some(b'T' | b't')) {
            return Err(TimestampError::Separator);
        }
        if value.get(17..19) == Some("60") {
            return Err(TimestampError::LeapSecond);
        }
        if value
            .get(19..)
            .and_then(|tail| tail.strip_prefix('.'))
            .is_some_and(|fraction| fraction.bytes().take_while(u8::is_ascii_digit).count() > 9)
        {
            return Err(TimestampError::Precision);
        }
        let parsed = time::OffsetDateTime::parse(value, &Rfc3339)?;
        Ok(Self(
            parsed.to_offset(time::UtcOffset::UTC).format(&Rfc3339)?,
        ))
    }
    /// The canonical timestamp for whole Unix seconds.
    pub fn from_unix_seconds(seconds: i64) -> Result<Self, TimestampError> {
        use time::format_description::well_known::Rfc3339;
        let value = time::OffsetDateTime::from_unix_timestamp(seconds)
            .map_err(|_| TimestampError::Range)?;
        Ok(Self(value.format(&Rfc3339)?))
    }
    /// Borrow the canonical wire string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for Timestamp {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}
impl std::str::FromStr for Timestamp {
    type Err = TimestampError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}
impl Serialize for Timestamp {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}
impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

/// Invalid canonical timestamp.
#[derive(Debug, thiserror::Error)]
pub enum TimestampError {
    /// The value is not RFC 3339.
    #[error("invalid RFC 3339 timestamp: {0}")]
    Parse(#[from] time::error::Parse),
    /// A parsed timestamp could not be rendered.
    #[error("could not format RFC 3339 timestamp: {0}")]
    Format(#[from] time::error::Format),
    /// Fractional seconds exceed nanosecond precision.
    #[error("timestamp exceeds nanosecond precision")]
    Precision,
    /// A non-RFC 3339 separator was used.
    #[error("timestamp requires an RFC 3339 date/time separator")]
    Separator,
    /// Leap seconds cannot be represented without loss.
    #[error("leap seconds are not supported in timestamps")]
    LeapSecond,
    /// The instant is outside the representable calendar range.
    #[error("timestamp is outside the supported range")]
    Range,
}

/// An IDL `ulid`: an ID Trellis makes, the one- or two-letter prefix that
/// names its kind, such as `U` for a user, then a canonical uppercase ULID.
///
/// Every character is an uppercase letter or a digit, so an ID is always one
/// NATS subject token. It reads and writes its text unchanged. A ULID without
/// a prefix is not one; an ID a service makes for its own records is a
/// [`BareUlid`].
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Ulid {
    /// The prefix's letters, padded with zeros, which no prefix holds.
    prefix: [u8; 2],
    value: ulid::Ulid,
}
impl Ulid {
    /// Parse a canonical ULID after a prefix of one or two uppercase
    /// letters. The prefix is not checked against the kinds; [`parse_id`]
    /// does that.
    pub fn parse(value: &str) -> Result<Self, UlidError> {
        let split = value.len().saturating_sub(ULID_LENGTH);
        let (prefix, rest) = value
            .split_at_checked(split)
            .ok_or(UlidError::NonCanonical)?;
        if prefix.is_empty() {
            return Err(UlidError::Bare);
        }
        if prefix.len() > 2 || !prefix.bytes().all(|byte| byte.is_ascii_uppercase()) {
            return Err(UlidError::Prefix);
        }
        let parsed = canonical_ulid(rest)?;
        let mut letters = [0; 2];
        letters[..prefix.len()].copy_from_slice(prefix.as_bytes());
        Ok(Self {
            prefix: letters,
            value: parsed,
        })
    }

    /// Generate a new ID of `kind`: its prefix, then a new ULID.
    pub fn generate_for(kind: IdKind) -> Self {
        let mut letters = [0; 2];
        letters[..kind.prefix().len()].copy_from_slice(kind.prefix().as_bytes());
        Self {
            prefix: letters,
            value: ulid::Ulid::generate(),
        }
    }

    /// The prefix naming the ID's kind.
    pub fn prefix(&self) -> &str {
        let length = self.prefix.iter().take_while(|byte| **byte != 0).count();
        std::str::from_utf8(&self.prefix[..length]).unwrap_or_default()
    }

    /// Whether this is an ID of one of `kinds`: one with the prefix of one
    /// of them.
    pub fn is_one_of(&self, kinds: &[IdKind]) -> bool {
        let prefix = self.prefix();
        kinds.iter().any(|kind| kind.prefix() == prefix)
    }
}
/// The length of a canonical ULID, and of a random token after its prefix.
const ULID_LENGTH: usize = 26;
/// Parse `text` as a canonical uppercase ULID and nothing else.
fn canonical_ulid(text: &str) -> Result<ulid::Ulid, UlidError> {
    let parsed = text.parse::<ulid::Ulid>().map_err(UlidError::Invalid)?;
    if parsed.to_string() != text {
        return Err(UlidError::NonCanonical);
    }
    Ok(parsed)
}
impl std::fmt::Display for Ulid {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.prefix())?;
        self.value.fmt(formatter)
    }
}
impl std::str::FromStr for Ulid {
    type Err = UlidError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}
impl Serialize for Ulid {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}
impl<'de> Deserialize<'de> for Ulid {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

/// An IDL `bare_ulid`: a canonical uppercase ULID with no prefix, for the IDs
/// a service makes for its own records. Trellis never makes one.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BareUlid(ulid::Ulid);
impl BareUlid {
    /// Parse a canonical uppercase ULID with nothing before it.
    pub fn parse(value: &str) -> Result<Self, UlidError> {
        canonical_ulid(value).map(Self)
    }

    /// Generate a new ULID from the current time and system randomness.
    pub fn generate() -> Self {
        Self(ulid::Ulid::generate())
    }
}
impl std::fmt::Display for BareUlid {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}
impl std::str::FromStr for BareUlid {
    type Err = UlidError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}
impl Serialize for BareUlid {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}
impl<'de> Deserialize<'de> for BareUlid {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

/// Invalid or non-canonical ID.
#[derive(Debug, thiserror::Error)]
pub enum UlidError {
    /// The value is not a ULID.
    #[error("invalid ULID: {0}")]
    Invalid(ulid::DecodeError),
    /// The value does not use uppercase canonical spelling.
    #[error("ULID must use uppercase canonical spelling")]
    NonCanonical,
    /// A ULID with no prefix where an ID of a kind belongs.
    #[error("an ID starts with the prefix naming its kind")]
    Bare,
    /// What comes before the ULID is not one or two uppercase letters.
    #[error("an ID's prefix is one or two uppercase letters")]
    Prefix,
    /// The prefix names another kind of ID.
    #[error("{0} is not {1}")]
    Kind(String, &'static str),
    /// A random token without its kind's prefix and 26 characters of
    /// uppercase Crockford base32 holding 128 bits.
    #[error("{0} is not {1}")]
    Token(String, &'static str),
}

/// A kind of ID Trellis makes, each with its own prefix.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum IdKind {
    /// A user (`U`).
    User,
    /// A service deployment (`S`).
    ServiceDeployment,
    /// A service instance (`SI`).
    ServiceInstance,
    /// A device deployment (`D`).
    DeviceDeployment,
    /// A device instance (`DI`).
    DeviceInstance,
    /// An app, an OAuth client (`A`).
    App,
    /// A role (`R`).
    Role,
    /// A sign-in or authorization session (`SE`).
    Session,
    /// A job (`J`).
    Job,
    /// An operation (`O`).
    Operation,
    /// The principal a service or device instance acts as (`P`).
    InstancePrincipal,
    /// An enrollment secret or device provisioning secret (`E`).
    EnrollmentSecret,
    /// A service claim (`C`).
    ServiceClaim,
    /// A service update waiting for a decision (`SU`).
    ServiceUpdate,
    /// A device activation review or API review (`RV`).
    Review,
    /// A capability granted directly (`G`).
    Grant,
    /// A role given to a user (`RA`).
    RoleAssignment,
    /// An OIDC provider (`OP`).
    OidcProvider,
    /// A mapping from an OIDC claim to roles (`OM`).
    OidcRoleMapping,
    /// A sign-in linked to a user (`L`).
    LinkedSignIn,
    /// A service export (`X`).
    Export,
    /// A request (`RQ`).
    Request,
    /// The reference of a failure, shown to users (`ER`).
    ErrorReference,
    /// An event (`EV`).
    Event,
    /// An entry in the security audit (`AU`).
    Audit,
    /// An idempotency key, which callers make (`IK`).
    IdempotencyKey,
    /// The allocation behind a resource (`AL`).
    Allocation,
    /// A Trellis installation (`IN`).
    Installation,
    /// A webhook delivery (`WD`).
    WebhookDelivery,
    /// One attempt to deliver a webhook request (`WA`).
    WebhookAttempt,
    /// A health heartbeat (`HB`).
    Heartbeat,
    /// An OAuth grant: the delegation an app holds (`OG`).
    OauthGrant,
    /// A Portal session (`PS`).
    PortalSession,
    /// An OAuth authorization in progress (`OT`).
    OauthTransaction,
    /// Enforcement work after a revocation or change (`WK`).
    EnforcementWork,
    /// A connection's attachment to the broker (`AT`).
    Attachment,
    /// A device connection while it activates (`CN`).
    Connection,
    /// The consent shown to a user once (`CP`).
    ConsentPresentation,
    /// A notice to an API's providers (`NT`).
    ProviderNotice,
    /// The holder of a claim or lease: a worker, an executor or one claim
    /// of queued work (`OW`).
    Owner,
    /// A job submission (`JS`).
    JobSubmission,
    /// A job waiting on another (`JW`).
    JobWait,
    /// A projection of the health history (`PJ`).
    Projection,
    /// A running process that has no instance ID of its own (`PI`).
    ProcessInstance,
    /// A password reset or sign-in link waiting to be completed (`AF`).
    AccountFlow,
    /// An outgoing delivery (`HD`).
    HookDelivery,
    /// An outgoing subscription (`HS`).
    HookSubscription,
    /// A public HTTP principal (`AN`).
    Anonymous,
    /// An HTTP mount (`HM`).
    HttpMount,
    /// An HTTP key record (`AK`).
    HttpKey,
    /// A service account (`SA`).
    ServiceAccount,
}
impl IdKind {
    /// The prefix this kind's IDs start with.
    pub const fn prefix(self) -> &'static str {
        match self {
            Self::User => "U",
            Self::ServiceDeployment => "S",
            Self::ServiceInstance => "SI",
            Self::DeviceDeployment => "D",
            Self::DeviceInstance => "DI",
            Self::App => "A",
            Self::Role => "R",
            Self::Session => "SE",
            Self::Job => "J",
            Self::Operation => "O",
            Self::InstancePrincipal => "P",
            Self::EnrollmentSecret => "E",
            Self::ServiceClaim => "C",
            Self::ServiceUpdate => "SU",
            Self::Review => "RV",
            Self::Grant => "G",
            Self::RoleAssignment => "RA",
            Self::OidcProvider => "OP",
            Self::OidcRoleMapping => "OM",
            Self::LinkedSignIn => "L",
            Self::Export => "X",
            Self::Request => "RQ",
            Self::ErrorReference => "ER",
            Self::Event => "EV",
            Self::Audit => "AU",
            Self::IdempotencyKey => "IK",
            Self::Allocation => "AL",
            Self::Installation => "IN",
            Self::WebhookDelivery => "WD",
            Self::WebhookAttempt => "WA",
            Self::Heartbeat => "HB",
            Self::OauthGrant => "OG",
            Self::PortalSession => "PS",
            Self::OauthTransaction => "OT",
            Self::EnforcementWork => "WK",
            Self::Attachment => "AT",
            Self::Connection => "CN",
            Self::ConsentPresentation => "CP",
            Self::ProviderNotice => "NT",
            Self::Owner => "OW",
            Self::JobSubmission => "JS",
            Self::JobWait => "JW",
            Self::Projection => "PJ",
            Self::ProcessInstance => "PI",
            Self::ServiceAccount => "SA",
            Self::HttpKey => "AK",
            Self::HttpMount => "HM",
            Self::Anonymous => "AN",
            Self::HookSubscription => "HS",
            Self::HookDelivery => "HD",
            Self::AccountFlow => "AF",
        }
    }

    /// The kind's name in words, for an error.
    pub const fn noun(self) -> &'static str {
        match self {
            Self::User => "a user ID",
            Self::ServiceDeployment => "a service deployment ID",
            Self::ServiceInstance => "a service instance ID",
            Self::DeviceDeployment => "a device deployment ID",
            Self::DeviceInstance => "a device instance ID",
            Self::App => "an app ID",
            Self::Role => "a role ID",
            Self::Session => "a session ID",
            Self::Job => "a job ID",
            Self::Operation => "an operation ID",
            Self::InstancePrincipal => "an instance principal ID",
            Self::EnrollmentSecret => "an enrollment secret ID",
            Self::ServiceClaim => "a service claim ID",
            Self::ServiceUpdate => "a service update ID",
            Self::Review => "a review ID",
            Self::Grant => "a grant ID",
            Self::RoleAssignment => "a role assignment ID",
            Self::OidcProvider => "an OIDC provider ID",
            Self::OidcRoleMapping => "an OIDC role mapping ID",
            Self::LinkedSignIn => "a linked sign-in ID",
            Self::Export => "an export ID",
            Self::Request => "a request ID",
            Self::ErrorReference => "an error reference",
            Self::Event => "an event ID",
            Self::Audit => "an audit entry ID",
            Self::IdempotencyKey => "an idempotency key",
            Self::Allocation => "an allocation ID",
            Self::Installation => "an installation ID",
            Self::WebhookDelivery => "a webhook delivery ID",
            Self::WebhookAttempt => "a webhook attempt ID",
            Self::Heartbeat => "a heartbeat ID",
            Self::OauthGrant => "an OAuth grant ID",
            Self::PortalSession => "a Portal session ID",
            Self::OauthTransaction => "an OAuth transaction ID",
            Self::EnforcementWork => "an enforcement work ID",
            Self::Attachment => "an attachment ID",
            Self::Connection => "a connection ID",
            Self::ConsentPresentation => "a consent presentation ID",
            Self::ProviderNotice => "a provider notice ID",
            Self::Owner => "an owner ID",
            Self::JobSubmission => "a job submission ID",
            Self::JobWait => "a job wait ID",
            Self::Projection => "a projection ID",
            Self::ProcessInstance => "a process instance ID",
            Self::ServiceAccount => "a service account ID",
            Self::HttpKey => "an HTTP key record ID",
            Self::HttpMount => "an HTTP mount ID",
            Self::Anonymous => "a public HTTP principal ID",
            Self::HookSubscription => "an outgoing subscription ID",
            Self::HookDelivery => "an outgoing delivery ID",
            Self::AccountFlow => "an account flow ID",
        }
    }

    /// A new ID of this kind, as text.
    pub fn generate(self) -> String {
        Ulid::generate_for(self).to_string()
    }
}

/// Parse `text`, an ID that came from outside, as an ID of one of `kinds`:
/// the prefix of one of them, then a canonical ULID. It is refused when it
/// is anything else, a bare ULID included, so what it returns is made only
/// of uppercase letters and digits.
pub fn parse_id(text: &str, kinds: &[IdKind]) -> Result<Ulid, UlidError> {
    let id = Ulid::parse(text)?;
    if !id.is_one_of(kinds) {
        return Err(UlidError::Kind(
            text.to_owned(),
            kinds.first().map_or("an ID", |kind| kind.noun()),
        ));
    }
    Ok(id)
}

/// A kind of random token Trellis makes: its prefix, then 128 random bits as
/// 26 characters of uppercase Crockford base32, the alphabet of a ULID.
///
/// A token is a capability: whoever knows it may use it. So it is not a
/// ULID, which carries only 80 random bits after a timestamp, and is not
/// made monotonically.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum TokenKind {
    /// The path segment of a webhook URL (`WH`).
    WebhookUrl,
    /// A transfer (`TR`).
    Transfer,
    /// A Live session (`LS`).
    LiveSession,
    /// The opening of a Live observation or session (`LO`).
    LiveOpen,
    /// A Live challenge (`LC`).
    LiveChallenge,
    /// A hook challenge (`HC`).
    HookChallenge,
    /// An HTTP bearer (`HK`).
    HttpBearer,
}
impl TokenKind {
    /// The prefix this kind's tokens start with.
    pub const fn prefix(self) -> &'static str {
        match self {
            Self::WebhookUrl => "WH",
            Self::Transfer => "TR",
            Self::LiveSession => "LS",
            Self::LiveOpen => "LO",
            Self::HttpBearer => "HK",
            Self::HookChallenge => "HC",
            Self::LiveChallenge => "LC",
        }
    }

    /// The kind's name in words, for an error.
    pub const fn noun(self) -> &'static str {
        match self {
            Self::WebhookUrl => "a webhook URL ID",
            Self::Transfer => "a transfer ID",
            Self::LiveSession => "a Live session ID",
            Self::LiveOpen => "a Live open ID",
            Self::HttpBearer => "an HTTP bearer token",
            Self::HookChallenge => "a hook challenge token",
            Self::LiveChallenge => "a Live challenge ID",
        }
    }

    /// A new token of this kind from the operating system's random number
    /// generator.
    ///
    /// # Errors
    ///
    /// Returns the generator's error when it fails.
    pub fn generate(self) -> Result<String, getrandom::Error> {
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes)?;
        // The 26-character Crockford base32 of the 128 bits.
        let random = ulid::Ulid::from_bytes(bytes);
        Ok(format!("{}{random}", self.prefix()))
    }
}

/// Check `text`, a token that came from outside, as a token of `kind`: its
/// prefix, then 26 characters of uppercase Crockford base32 holding 128 bits.
///
/// # Errors
///
/// Returns [`UlidError::Token`] for anything else.
pub fn parse_token(text: &str, kind: TokenKind) -> Result<&str, UlidError> {
    let refused = || UlidError::Token(text.to_owned(), kind.noun());
    let random = text.strip_prefix(kind.prefix()).ok_or_else(refused)?;
    // 26 characters hold 130 bits; the first holds only the top three, so it
    // is at most `7`.
    let crockford = |byte: u8| {
        matches!(
            byte,
            b'0'..=b'9' | b'A'..=b'H' | b'J' | b'K' | b'M' | b'N' | b'P'..=b'T' | b'V'..=b'Z'
        )
    };
    let bytes = random.as_bytes();
    if bytes.len() != ULID_LENGTH
        || !matches!(bytes[0], b'0'..=b'7')
        || !bytes.iter().copied().all(crockford)
    {
        return Err(refused());
    }
    Ok(text)
}

/// Standard serializable fields carried by declared errors.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializableErrorData {
    /// Error instance identifier.
    pub id: String,
    /// Contract error discriminator.
    #[serde(rename = "type")]
    pub error_type: String,
    /// Human-facing error message.
    pub message: String,
    /// Optional structured context.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<serde_json::Map<String, serde_json::Value>>,
    /// Optional distributed trace identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    /// Additive fields from newer runtimes or declared errors.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}
/// Contract implemented by generated typed errors.
pub trait TrellisError: std::error::Error + Serialize + DeserializeOwned {
    /// Stable contract error discriminator.
    const TYPE: &'static str;
}
/// Decode a typed error only when its discriminator matches.
pub fn decode_typed_error<E: TrellisError>(
    value: serde_json::Value,
) -> Result<Option<E>, serde_json::Error> {
    if value.get("type").and_then(serde_json::Value::as_str) != Some(E::TYPE) {
        return Ok(None);
    }
    serde_json::from_value(value).map(Some)
}

/// Serde adapter for canonical decimal-string signed integers.
pub mod serde_i64 {
    use serde::{de::Error as _, Deserialize as _, Deserializer, Serializer};
    /// Serialize as a decimal JSON string.
    pub fn serialize<S: Serializer>(value: &i64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&value.to_string())
    }
    /// Deserialize a canonical decimal JSON string.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i64, D::Error> {
        let value = String::deserialize(deserializer)?;
        let digits = value.strip_prefix('-').unwrap_or(&value);
        if digits.is_empty()
            || !digits.bytes().all(|byte| byte.is_ascii_digit())
            || (digits.len() > 1 && digits.starts_with('0'))
            || value == "-0"
        {
            return Err(D::Error::custom("expected canonical i64 decimal string"));
        }
        value.parse().map_err(D::Error::custom)
    }
}
/// Serde adapter for canonical decimal-string unsigned integers.
pub mod serde_u64 {
    use serde::{de::Error as _, Deserialize as _, Deserializer, Serializer};
    /// Serialize as a decimal JSON string.
    pub fn serialize<S: Serializer>(value: &u64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&value.to_string())
    }
    /// Deserialize a canonical decimal JSON string.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
        let value = String::deserialize(deserializer)?;
        if value.is_empty()
            || !value.bytes().all(|byte| byte.is_ascii_digit())
            || (value.len() > 1 && value.starts_with('0'))
        {
            return Err(D::Error::custom("expected canonical u64 decimal string"));
        }
        value.parse().map_err(D::Error::custom)
    }
}
/// Serde adapter rejecting non-finite JSON numbers.
pub mod serde_f64 {
    use serde::{de::Error as _, ser::Error as _, Deserialize as _, Deserializer, Serializer};
    /// Serialize a finite JSON number.
    pub fn serialize<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
        if !value.is_finite() {
            return Err(S::Error::custom("expected finite f64"));
        }
        serializer.serialize_f64(*value)
    }
    /// Deserialize a finite JSON number.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
        let value = f64::deserialize(deserializer)?;
        if !value.is_finite() {
            return Err(D::Error::custom("expected finite f64"));
        }
        Ok(value)
    }
}
/// Serde adapter for canonical padded standard-base64 bytes.
pub mod serde_base64 {
    use base64::Engine as _;
    use serde::{de::Error as _, Deserialize as _, Deserializer, Serializer};
    /// Serialize bytes as padded standard base64.
    pub fn serialize<S: Serializer>(value: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&base64::engine::general_purpose::STANDARD.encode(value))
    }
    /// Deserialize canonical padded standard base64.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        let value = String::deserialize(deserializer)?;
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(&value)
            .map_err(D::Error::custom)?;
        if base64::engine::general_purpose::STANDARD.encode(&decoded) != value {
            return Err(D::Error::custom(
                "expected canonical padded standard base64",
            ));
        }
        Ok(decoded)
    }
}

#[cfg(test)]
mod tests {
    use super::{parse_id, parse_token, BareUlid, IdKind, TokenKind, Ulid};

    /// An ID from outside parses as the kinds it may be only with one of
    /// their prefixes, and its text comes back unchanged. A bare ULID,
    /// anything that could change a NATS subject, a lowercase spelling, or
    /// another kind's prefix is refused.
    #[test]
    fn an_id_parses_only_with_its_kinds_prefix() {
        let bare = "01KQ8Z9Y2C3D4E5F6G7H8J9K0M";
        let deployments = [IdKind::ServiceDeployment, IdKind::DeviceDeployment];
        for text in [format!("S{bare}"), format!("D{bare}")] {
            let parsed = parse_id(&text, &deployments).unwrap();
            assert_eq!(parsed.to_string(), text);
            assert_eq!(
                serde_json::to_value(parsed).unwrap(),
                serde_json::Value::String(text)
            );
        }
        for text in [
            bare.to_owned(),
            format!("U{bare}"),
            format!("SI{bare}"),
            format!("s{bare}"),
            bare.to_ascii_lowercase(),
            format!("S{bare}.>"),
            format!("S*{bare}"),
            format!("S {bare}"),
            format!("SXY{bare}"),
            format!("S{}", &bare[1..]),
            String::new(),
        ] {
            assert!(parse_id(&text, &deployments).is_err(), "{text:?} parsed");
        }
        // The IDL `ulid` takes any kind's prefix but never a bare ULID; a
        // new ID carries its own prefix.
        assert!(Ulid::parse(bare).is_err());
        assert!(serde_json::from_value::<Ulid>(serde_json::json!(bare)).is_err());
        let made = IdKind::ServiceInstance.generate();
        assert!(made.starts_with("SI") && made.len() == 28, "{made}");
        assert_eq!(Ulid::parse(&made).unwrap().prefix(), "SI");
        assert!(parse_id(&made, &[IdKind::ServiceInstance]).is_ok());
        assert!(parse_id(&made, &[IdKind::ServiceDeployment]).is_err());
        // A service's own records take a bare ULID and nothing else.
        assert_eq!(BareUlid::parse(bare).unwrap().to_string(), bare);
        assert!(BareUlid::parse(&made).is_err());
        assert!(BareUlid::parse(&bare.to_ascii_lowercase()).is_err());
    }

    /// The kinds that used to be bare parse with their own prefix only: not
    /// bare, not lowercase, not another kind's prefix, not one character
    /// short or long.
    #[test]
    fn the_formerly_bare_kinds_parse_only_with_their_own_prefix() {
        let kinds = [
            (IdKind::Request, "RQ"),
            (IdKind::ErrorReference, "ER"),
            (IdKind::Event, "EV"),
            (IdKind::Audit, "AU"),
            (IdKind::IdempotencyKey, "IK"),
            (IdKind::Allocation, "AL"),
            (IdKind::Installation, "IN"),
            (IdKind::WebhookDelivery, "WD"),
            (IdKind::WebhookAttempt, "WA"),
            (IdKind::Heartbeat, "HB"),
            (IdKind::OauthGrant, "OG"),
            (IdKind::PortalSession, "PS"),
            (IdKind::OauthTransaction, "OT"),
        ];
        for (kind, prefix) in kinds {
            let made = kind.generate();
            assert_eq!(&made[..2], prefix);
            assert_eq!(parse_id(&made, &[kind]).unwrap().to_string(), made);
            let ulid = &made[2..];
            let other = if kind == IdKind::Request {
                IdKind::ErrorReference
            } else {
                IdKind::Request
            };
            for wrong in [
                ulid.to_owned(),
                made.to_ascii_lowercase(),
                format!("{}{ulid}", prefix.to_ascii_lowercase()),
                format!("{}{ulid}", other.prefix()),
                made[..made.len() - 1].to_owned(),
                format!("{made}0"),
            ] {
                assert!(parse_id(&wrong, &[kind]).is_err(), "{wrong:?} parsed");
            }
        }
    }

    /// A random token parses only as its own kind, with 26 Crockford
    /// characters holding 128 bits, and two tokens differ.
    #[test]
    fn a_random_token_parses_only_as_its_kind() {
        for kind in [TokenKind::WebhookUrl, TokenKind::Transfer] {
            let made = kind.generate().unwrap();
            assert_eq!(made.len(), 28, "{made}");
            assert!(made.starts_with(kind.prefix()));
            assert_eq!(parse_token(&made, kind).unwrap(), made);
            assert_ne!(kind.generate().unwrap(), made);
            let random = &made[2..];
            let other = if kind == TokenKind::Transfer {
                TokenKind::WebhookUrl
            } else {
                TokenKind::Transfer
            };
            for wrong in [
                random.to_owned(),
                made.to_ascii_lowercase(),
                format!("{}{random}", other.prefix()),
                format!("{}{random}", kind.prefix().to_ascii_lowercase()),
                made[..made.len() - 1].to_owned(),
                format!("{made}0"),
                // 130 bits, more than a token holds.
                format!("{}8{}", kind.prefix(), &random[1..]),
                // `U` is not Crockford.
                format!("{}0{}U", kind.prefix(), &random[1..25]),
                format!("{}{}.>", kind.prefix(), &random[..24]),
            ] {
                assert!(parse_token(&wrong, kind).is_err(), "{wrong:?} parsed");
            }
        }
    }
}
