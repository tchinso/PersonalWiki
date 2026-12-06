//! Typed PersonalWiki HTTP/AST client. Wiki requests always target a fixed loopback origin.

use std::{
    fmt,
    io::{self, BufReader, Read, Write},
    time::Duration,
};

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{DeserializeOwned, IgnoredAny, MapAccess, Visitor},
};
use serde_json::{Map, Value};
use ureq::{
    Agent, Body,
    http::Response,
    tls::{RootCerts, TlsConfig, TlsProvider},
};
use url::Url;

const PAGE_SIZE: u64 = 1_000;
const MAX_JSON_BYTES: u64 = 128 * 1024 * 1024;
const MAX_ERROR_BYTES: u64 = 64 * 1024;
const MAX_LOCAL_IMAGE_BYTES: u64 = 32 * 1024 * 1024;
const MAX_REMOTE_IMAGE_BYTES: u64 = 8 * 1024 * 1024;
const URI_ESCAPE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');
const QUERY_ESCAPE: &AsciiSet = &URI_ESCAPE
    .remove(b'!')
    .remove(b'$')
    .remove(b'&')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')')
    .remove(b'*')
    .remove(b'+')
    .remove(b',')
    .remove(b';')
    .remove(b'=')
    .remove(b':')
    .remove(b'@')
    .remove(b'/')
    .remove(b'?')
    .remove(b'%');

pub type Result<T> = std::result::Result<T, ApiError>;

#[derive(Debug)]
pub enum ApiError {
    InvalidPort,
    InvalidPath,
    InvalidExternalUrl,
    Protocol(&'static str),
    TooLarge { kind: &'static str, maximum: u64 },
    Http { status: u16, message: String },
    Transport(ureq::Error),
    Decode(serde_json::Error),
    Io(io::Error),
}

impl fmt::Display for ApiError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPort => formatter.write_str("포트는 1에서 65535 사이여야 합니다."),
            Self::InvalidPath => formatter.write_str("안전하지 않은 서버 경로입니다."),
            Self::InvalidExternalUrl => formatter.write_str("안전하지 않은 외부 주소입니다."),
            Self::Protocol(message) => formatter.write_str(message),
            Self::TooLarge { kind, maximum } => {
                write!(
                    formatter,
                    "{kind}이 {} MiB 제한을 초과했습니다.",
                    maximum / 1_048_576
                )
            }
            Self::Http { status, message } => write!(formatter, "{message} (HTTP {status})"),
            Self::Transport(error) => write!(formatter, "서버에 연결할 수 없습니다. {error}"),
            Self::Decode(error) => write!(formatter, "서버 응답을 읽을 수 없습니다. {error}"),
            Self::Io(error) => write!(formatter, "데이터를 읽거나 저장할 수 없습니다. {error}"),
        }
    }
}

impl std::error::Error for ApiError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(error) => Some(error),
            Self::Decode(error) => Some(error),
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<ureq::Error> for ApiError {
    fn from(error: ureq::Error) -> Self {
        Self::Transport(error)
    }
}

impl From<io::Error> for ApiError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Clone)]
pub struct ClientApi {
    origin: String,
    local: Agent,
    remote_images: Agent,
}

impl ClientApi {
    pub fn new(port: u16) -> Result<Self> {
        if port == 0 {
            return Err(ApiError::InvalidPort);
        }
        Ok(Self {
            origin: format!("http://127.0.0.1:{port}"),
            local: agent(12),
            remote_images: agent(10),
        })
    }

    pub fn check_server(&self) -> Result<()> {
        #[derive(Deserialize)]
        struct Bootstrap {
            api_version: u32,
            ast: AstCapability,
        }
        #[derive(Deserialize)]
        struct AstCapability {
            available: bool,
            format: String,
        }
        let bootstrap: Bootstrap = self.get_json("/api/client/bootstrap")?;
        if bootstrap.api_version == 1
            && bootstrap.ast.available
            && bootstrap.ast.format == "personalwiki-native-ast-v1"
        {
            Ok(())
        } else {
            Err(ApiError::Protocol(
                "지원하는 PersonalWiki 서버 API 버전이 아닙니다.",
            ))
        }
    }

    pub fn documents(&self) -> Result<Vec<DocumentSummary>> {
        let mut offset = 0;
        let mut documents = Vec::new();
        loop {
            let page: DocumentCollection = self.get_json(&format!(
                "/api/client/documents?limit={PAGE_SIZE}&offset={offset}"
            ))?;
            let next = page.next_offset;
            if next.is_some_and(|next| next <= offset || page.documents.is_empty()) {
                return Err(ApiError::Protocol(
                    "문서 목록 페이지 정보가 올바르지 않습니다.",
                ));
            }
            documents.extend(page.documents);
            match next {
                Some(next) => offset = next,
                None => return Ok(documents),
            }
        }
    }

    pub fn document(&self, slug: &str) -> Result<DocumentPayload> {
        self.get_json(&document_path(slug)?)
    }

    pub fn search(&self, query: &str) -> Result<Vec<DocumentSummary>> {
        let query = utf8_percent_encode(query, URI_ESCAPE);
        let response: DocumentCollection =
            self.get_json(&format!("/api/client/search?q={query}"))?;
        Ok(response.documents)
    }

    pub fn tag_documents(&self, tag: &str) -> Result<Vec<DocumentSummary>> {
        let tag = utf8_percent_encode(tag, URI_ESCAPE);
        let response: DocumentCollection = self.get_json(&format!("/api/client/tags/{tag}"))?;
        Ok(response.documents)
    }

    pub fn render(&self, content: &str) -> Result<Vec<AstNode>> {
        #[derive(Serialize)]
        struct Request<'a> {
            content: &'a str,
        }
        #[derive(Deserialize)]
        struct Render {
            #[serde(alias = "nodes", alias = "render_ast")]
            ast: Vec<AstNode>,
        }
        let response = self.post_json("/api/client/render", &Request { content })?;
        let payload: Render = success_json(response)?;
        Ok(payload.ast)
    }

    pub fn create(&self, document: &SaveDocumentRequest) -> Result<SaveDocumentResult> {
        let response = self.post_json("/api/client/documents", document)?;
        save_result(response)
    }

    pub fn update(&self, slug: &str, document: &SaveDocumentRequest) -> Result<SaveDocumentResult> {
        let response = self
            .local
            .put(self.address(&document_path(slug)?))
            .header("Accept", "application/json")
            .send_json(document)?;
        save_result(response)
    }

    pub fn delete(&self, slug: &str) -> Result<()> {
        let response = self
            .local
            .delete(self.address(&document_path(slug)?))
            .header("Accept", "application/json")
            .call()?;
        let _: IgnoredAny = success_json(response)?;
        Ok(())
    }

    pub fn tag_suggestions(
        &self,
        title: &str,
        content: &str,
        slug: Option<&str>,
        tags: &[String],
    ) -> Result<Vec<String>> {
        #[derive(Serialize)]
        struct Request<'a> {
            title: &'a str,
            content: &'a str,
            slug: Option<&'a str>,
            tags: &'a [String],
        }
        #[derive(Default, Deserialize)]
        #[serde(default)]
        struct Response {
            #[serde(deserialize_with = "optional_tag_list")]
            tags: Option<Vec<String>>,
            #[serde(deserialize_with = "optional_tag_list")]
            suggestions: Option<Vec<String>>,
            #[serde(deserialize_with = "optional_tag_list")]
            recommended_tags: Option<Vec<String>>,
        }
        let request = Request {
            title,
            content,
            slug,
            tags,
        };
        let response: Response =
            success_json(self.post_json("/api/client/tag-suggestions", &request)?)?;
        Ok(response
            .tags
            .or(response.suggestions)
            .or(response.recommended_tags)
            .unwrap_or_default())
    }

    pub fn image(&self, relative_path: &str) -> Result<Vec<u8>> {
        let address = self.address(&asset_path(relative_path, "img")?);
        let response = self.local.get(address).call()?;
        image_body(response, MAX_LOCAL_IMAGE_BYTES)
    }

    pub fn remote_image(&self, url: &str) -> Result<Vec<u8>> {
        let mut url = parse_external_url(url).ok_or(ApiError::InvalidExternalUrl)?;
        url.set_fragment(None);
        let response = self.remote_images.get(url.as_str()).call()?;
        image_body(response, MAX_REMOTE_IMAGE_BYTES)
    }

    /// Streams explicitly requested attachments. Use a temporary destination and
    /// install it only after this method returns successfully.
    pub fn download(&self, relative_path: &str, destination: &mut impl Write) -> Result<u64> {
        let address = self.address(&asset_path(relative_path, "file")?);
        let response = self
            .local
            .get(address)
            .config()
            .timeout_global(None)
            .timeout_recv_response(Some(Duration::from_secs(12)))
            .timeout_per_read(Some(Duration::from_secs(12)))
            .build()
            .call()?;
        if !response.status().is_success() {
            return Err(status_error(response));
        }
        Ok(io::copy(
            &mut response.into_body().into_reader(),
            destination,
        )?)
    }

    fn address(&self, path: &str) -> String {
        format!("{}{path}", self.origin)
    }

    fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let response = self
            .local
            .get(self.address(path))
            .header("Accept", "application/json")
            .call()?;
        success_json(response)
    }

    fn post_json(&self, path: &str, request: &impl Serialize) -> Result<Response<Body>> {
        Ok(self
            .local
            .post(self.address(path))
            .header("Accept", "application/json")
            .send_json(request)?)
    }
}

fn agent(timeout_seconds: u64) -> Agent {
    Agent::config_builder()
        .proxy(None)
        .max_redirects(0)
        .http_status_as_error(false)
        .tls_config(
            TlsConfig::builder()
                .provider(TlsProvider::NativeTls)
                .root_certs(RootCerts::PlatformVerifier)
                .build(),
        )
        .timeout_connect(Some(Duration::from_secs(timeout_seconds.min(4))))
        .timeout_global(Some(Duration::from_secs(timeout_seconds)))
        .build()
        .into()
}

fn success_json<T: DeserializeOwned>(response: Response<Body>) -> Result<T> {
    if !response.status().is_success() {
        return Err(status_error(response));
    }
    parse_json(response.into_body(), MAX_JSON_BYTES)
}

fn parse_json<T: DeserializeOwned>(body: Body, maximum: u64) -> Result<T> {
    if body.content_length().is_some_and(|size| size > maximum) {
        return Err(ApiError::TooLarge {
            kind: "서버 응답",
            maximum,
        });
    }
    let mut input = body.into_reader().take(maximum + 1);
    let parsed = serde_json::from_reader(BufReader::new(&mut input));
    if input.limit() == 0 {
        return Err(ApiError::TooLarge {
            kind: "서버 응답",
            maximum,
        });
    }
    parsed.map_err(ApiError::Decode)
}

fn status_error(response: Response<Body>) -> ApiError {
    let status = response.status().as_u16();
    let message = parse_json::<ErrorMessage>(response.into_body(), MAX_ERROR_BYTES)
        .ok()
        .and_then(ErrorMessage::message);
    http_error(status, message)
}

fn http_error(status: u16, message: Option<String>) -> ApiError {
    ApiError::Http {
        status,
        message: message.unwrap_or_else(|| "서버 요청이 실패했습니다.".into()),
    }
}

fn save_result(response: Response<Body>) -> Result<SaveDocumentResult> {
    let status = response.status();
    if status.is_success() {
        return parse_json(response.into_body(), MAX_JSON_BYTES);
    }
    let status = status.as_u16();
    // Confirmation payloads repeat the user's Markdown in `document`.
    if let Ok(result) = parse_json::<SaveDocumentResult>(response.into_body(), MAX_JSON_BYTES)
        && result
            .error
            .as_ref()
            .is_some_and(|error| !error.trim().is_empty())
    {
        return Ok(result);
    }
    Err(http_error(status, None))
}

fn image_body(response: Response<Body>, maximum: u64) -> Result<Vec<u8>> {
    if !response.status().is_success() {
        return Err(status_error(response));
    }
    let body = response.into_body();
    if body.content_length().is_some_and(|size| size > maximum) {
        return Err(ApiError::TooLarge {
            kind: "이미지 파일",
            maximum,
        });
    }
    let mut output = Vec::new();
    body.into_reader()
        .take(maximum + 1)
        .read_to_end(&mut output)?;
    if output.len() as u64 > maximum {
        return Err(ApiError::TooLarge {
            kind: "이미지 파일",
            maximum,
        });
    }
    Ok(output)
}

fn document_path(raw_slug: &str) -> Result<String> {
    Ok(format!(
        "/api/client/documents/{}",
        encode_segments(raw_slug, false)?
    ))
}

fn asset_path(relative_path: &str, category: &str) -> Result<String> {
    let relative_path = relative_path.trim();
    let relative_path = relative_path
        .split_once('#')
        .map_or(relative_path, |(part, _)| part);
    let (relative_path, query) = relative_path
        .split_once('?')
        .map_or((relative_path, None), |(path, query)| (path, Some(query)));
    let relative_path = relative_path.strip_prefix('/').unwrap_or(relative_path);
    let (prefix, path) = relative_path.split_once('/').ok_or(ApiError::InvalidPath)?;
    if !prefix.eq_ignore_ascii_case(category) {
        return Err(ApiError::InvalidPath);
    }
    let mut path = format!("/{category}/{}", encode_segments(path, true)?);
    if let Some(query) = query {
        if query.chars().any(char::is_control) {
            return Err(ApiError::InvalidPath);
        }
        use std::fmt::Write;
        write!(path, "?{}", utf8_percent_encode(query, QUERY_ESCAPE))
            .expect("writing to a String cannot fail");
    }
    Ok(path)
}

fn encode_segments(value: &str, encoded: bool) -> Result<String> {
    let mut output = String::with_capacity(value.len());
    for raw in value.split('/') {
        let decoded = if encoded {
            percent_decode_str(raw)
                .decode_utf8()
                .map_err(|_| ApiError::InvalidPath)?
        } else {
            raw.into()
        };
        if matches!(decoded.as_ref(), "" | "." | "..")
            || decoded.contains(['/', '\\'])
            || decoded.chars().any(char::is_control)
        {
            return Err(ApiError::InvalidPath);
        }
        if !output.is_empty() {
            output.push('/');
        }
        use std::fmt::Write;
        write!(output, "{}", utf8_percent_encode(&decoded, URI_ESCAPE))
            .expect("writing to a String cannot fail");
    }
    Ok(output)
}

fn parse_external_url(value: &str) -> Option<Url> {
    if value.chars().any(char::is_control) {
        return None;
    }
    let mut value = value.trim().to_owned();
    let mut canonical = None;
    // The legacy renderer accepted encoded whole URLs. Prefer a URL that is
    // already valid, preserving percent escapes inside its path and query.
    for _ in 0..=3 {
        if value.chars().any(char::is_control) {
            return None;
        }
        if canonical.is_none()
            && !value.contains('\\')
            && let Some((scheme, rest)) = value.split_once("://")
            && (scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
            && let Some(authority) = rest.split(['/', '?', '#']).next()
            && !authority.is_empty()
            && !authority.contains('@')
            && let Ok(url) = Url::parse(&value)
            && url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
        {
            canonical = Some(url);
        }
        let decoded = percent_decode_str(&value);
        if decoded.clone().any(|byte| byte.is_ascii_control()) {
            return None;
        }
        let Ok(decoded) = decoded.decode_utf8() else {
            // Standard URL paths may contain percent-encoded opaque bytes.
            return canonical;
        };
        if decoded == value {
            break;
        }
        value = decoded.into_owned();
    }
    canonical
}

pub fn external_url(value: &str) -> Option<String> {
    parse_external_url(value).map(Into::into)
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct DocumentSummary {
    #[serde(deserialize_with = "string_or_empty")]
    pub title: String,
    #[serde(deserialize_with = "string_or_empty")]
    pub slug: String,
    #[serde(deserialize_with = "tag_list")]
    pub tags: Vec<String>,
    #[serde(alias = "createdAt", deserialize_with = "optional_string")]
    pub created_at: Option<String>,
    #[serde(alias = "updatedAt", deserialize_with = "optional_string")]
    pub updated_at: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct WikiDocument {
    #[serde(deserialize_with = "string_or_empty")]
    pub title: String,
    #[serde(deserialize_with = "string_or_empty")]
    pub slug: String,
    #[serde(deserialize_with = "tag_list")]
    pub tags: Vec<String>,
    #[serde(deserialize_with = "string_or_empty")]
    pub content: String,
    #[serde(alias = "createdAt", deserialize_with = "optional_string")]
    pub created_at: Option<String>,
    #[serde(alias = "updatedAt", deserialize_with = "optional_string")]
    pub updated_at: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AstNode {
    #[serde(
        rename = "type",
        default = "default_node_kind",
        deserialize_with = "node_kind"
    )]
    pub kind: String,
    #[serde(
        default,
        alias = "raw",
        alias = "value",
        deserialize_with = "string_or_empty"
    )]
    pub text: String,
    #[serde(default, alias = "attributes", deserialize_with = "map_or_empty")]
    pub attrs: Map<String, Value>,
    #[serde(default, deserialize_with = "list_or_empty")]
    pub children: Vec<AstNode>,
}

impl AstNode {
    pub fn attr_str(&self, name: &str) -> Option<&str> {
        self.attrs.get(name)?.as_str()
    }

    pub fn attr_int(&self, name: &str) -> Option<i64> {
        self.attrs.get(name)?.as_i64()
    }

    pub fn attr_bool(&self, name: &str) -> Option<bool> {
        value_bool(self.attrs.get(name)?)
    }
}

fn default_node_kind() -> String {
    "text".into()
}

fn node_kind<'de, D: Deserializer<'de>>(input: D) -> std::result::Result<String, D::Error> {
    Ok(optional_string(input)?.unwrap_or_else(default_node_kind))
}

fn map_or_empty<'de, D: Deserializer<'de>>(
    input: D,
) -> std::result::Result<Map<String, Value>, D::Error> {
    Ok(Option::deserialize(input)?.unwrap_or_default())
}

fn list_or_empty<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    input: D,
) -> std::result::Result<Vec<T>, D::Error> {
    Ok(Option::deserialize(input)?.unwrap_or_default())
}

#[derive(Debug, Clone, Deserialize)]
#[serde(from = "DocumentPayloadWire")]
pub struct DocumentPayload {
    pub document: WikiDocument,
    pub ast: Vec<AstNode>,
    pub backlinks: Vec<DocumentSummary>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct DocumentPayloadWire {
    document: Option<WikiDocument>,
    #[serde(
        alias = "nodes",
        alias = "render_ast",
        deserialize_with = "list_or_empty"
    )]
    ast: Vec<AstNode>,
    #[serde(deserialize_with = "list_or_empty")]
    backlinks: Vec<DocumentSummary>,
    #[serde(deserialize_with = "string_or_empty")]
    title: String,
    #[serde(deserialize_with = "string_or_empty")]
    slug: String,
    #[serde(deserialize_with = "tag_list")]
    tags: Vec<String>,
    #[serde(deserialize_with = "string_or_empty")]
    content: String,
    #[serde(alias = "createdAt", deserialize_with = "optional_string")]
    created_at: Option<String>,
    #[serde(alias = "updatedAt", deserialize_with = "optional_string")]
    updated_at: Option<String>,
}

impl From<DocumentPayloadWire> for DocumentPayload {
    fn from(wire: DocumentPayloadWire) -> Self {
        Self {
            document: wire.document.unwrap_or(WikiDocument {
                title: wire.title,
                slug: wire.slug,
                tags: wire.tags,
                content: wire.content,
                created_at: wire.created_at,
                updated_at: wire.updated_at,
            }),
            ast: wire.ast,
            backlinks: wire.backlinks,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SaveDocumentRequest {
    pub title: String,
    pub content: String,
    pub tags: Vec<String>,
    pub save_as_is: bool,
    pub ignore_tag_warning: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spellcheck_action: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SpellSample {
    pub field: String,
    pub wrong: String,
    pub replace: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(from = "SaveDocumentWire")]
pub struct SaveDocumentResult {
    pub document: Option<WikiDocument>,
    pub error: Option<String>,
    pub error_code: Option<String>,
    pub warning: Option<String>,
    pub title_warning: Option<String>,
    pub suggested_tags: Vec<String>,
    pub spellcheck_samples: Vec<SpellSample>,
    pub needs_spellcheck_decision: bool,
    pub needs_tag_warning_decision: bool,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct SaveDocumentWire {
    document: Option<WikiDocument>,
    #[serde(flatten)]
    error: ErrorMessage,
    error_code: Option<String>,
    warning: Option<String>,
    tag_warning: Option<String>,
    spell_warning: Option<String>,
    title_warning: Option<String>,
    #[serde(deserialize_with = "optional_tag_list")]
    suggested_tags: Option<Vec<String>>,
    #[serde(deserialize_with = "optional_tag_list")]
    suggestions: Option<Vec<String>>,
    #[serde(deserialize_with = "optional_tag_list")]
    recommended_tags: Option<Vec<String>>,
    #[serde(deserialize_with = "list_or_empty")]
    spellcheck_samples: Vec<SpellSample>,
    #[serde(alias = "needsSpellcheckDecision", deserialize_with = "bool_or_false")]
    needs_spellcheck_decision: bool,
    #[serde(alias = "needsTagWarningDecision", deserialize_with = "bool_or_false")]
    needs_tag_warning_decision: bool,
}

impl From<SaveDocumentWire> for SaveDocumentResult {
    fn from(wire: SaveDocumentWire) -> Self {
        Self {
            document: wire.document,
            error: wire.error.message(),
            error_code: wire.error_code,
            warning: wire.warning.or(wire.tag_warning).or(wire.spell_warning),
            title_warning: wire.title_warning,
            suggested_tags: wire
                .suggested_tags
                .or(wire.suggestions)
                .or(wire.recommended_tags)
                .unwrap_or_default(),
            spellcheck_samples: wire.spellcheck_samples,
            needs_spellcheck_decision: wire.needs_spellcheck_decision,
            needs_tag_warning_decision: wire.needs_tag_warning_decision,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ErrorMessage {
    #[serde(deserialize_with = "optional_string")]
    error: Option<String>,
    #[serde(deserialize_with = "optional_string")]
    message: Option<String>,
    #[serde(deserialize_with = "optional_string")]
    detail: Option<String>,
}

impl ErrorMessage {
    fn message(self) -> Option<String> {
        [self.error, self.message, self.detail]
            .into_iter()
            .flatten()
            .find(|value| !value.trim().is_empty())
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Pagination {
    #[serde(alias = "nextOffset")]
    next_offset: Option<u64>,
}

struct DocumentCollection {
    documents: Vec<DocumentSummary>,
    next_offset: Option<u64>,
}

impl<'de> Deserialize<'de> for DocumentCollection {
    fn deserialize<D: Deserializer<'de>>(input: D) -> std::result::Result<Self, D::Error> {
        struct CollectionVisitor;
        impl<'de> Visitor<'de> for CollectionVisitor {
            type Value = DocumentCollection;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a PersonalWiki document collection")
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                mut input: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                #[derive(Deserialize)]
                #[serde(field_identifier, rename_all = "snake_case")]
                enum Field {
                    Documents,
                    Results,
                    Items,
                    Pagination,
                    #[serde(other)]
                    Other,
                }
                let mut best = None;
                let mut next_offset = None;
                while let Some(key) = input.next_key::<Field>()? {
                    let priority = match key {
                        Field::Documents => 0,
                        Field::Results => 1,
                        Field::Items => 2,
                        Field::Pagination => {
                            next_offset = input
                                .next_value::<Option<Pagination>>()?
                                .and_then(|value| value.next_offset);
                            continue;
                        }
                        Field::Other => {
                            input.next_value::<IgnoredAny>()?;
                            continue;
                        }
                    };
                    if best.as_ref().is_none_or(|(current, _)| priority < *current) {
                        if let Some(documents) =
                            input.next_value::<Option<Vec<DocumentSummary>>>()?
                        {
                            best = Some((priority, documents));
                        }
                    } else {
                        // Normal server responses include legacy aliases of
                        // this same large list. Avoid constructing extra copies.
                        input.next_value::<IgnoredAny>()?;
                    }
                }
                Ok(DocumentCollection {
                    documents: best.map_or_else(Vec::new, |(_, documents)| documents),
                    next_offset,
                })
            }
        }
        input.deserialize_map(CollectionVisitor)
    }
}

fn optional_string<'de, D: Deserializer<'de>>(
    input: D,
) -> std::result::Result<Option<String>, D::Error> {
    Ok(match Value::deserialize(input)? {
        Value::String(value) => Some(value),
        Value::Number(value) => Some(value.to_string()),
        Value::Bool(value) => Some(if value { "True" } else { "False" }.into()),
        _ => None,
    })
}

fn string_or_empty<'de, D: Deserializer<'de>>(input: D) -> std::result::Result<String, D::Error> {
    Ok(optional_string(input)?.unwrap_or_default())
}

fn optional_tag_list<'de, D: Deserializer<'de>>(
    input: D,
) -> std::result::Result<Option<Vec<String>>, D::Error> {
    Ok(match Value::deserialize(input)? {
        Value::String(value) => Some(
            value
                .split(',')
                .map(str::trim)
                .filter(|tag| !tag.is_empty())
                .map(str::to_owned)
                .collect(),
        ),
        Value::Array(value) => Some(
            value
                .into_iter()
                .filter_map(|tag| match tag {
                    Value::String(tag) if !tag.is_empty() => Some(tag),
                    _ => None,
                })
                .collect(),
        ),
        _ => None,
    })
}

fn tag_list<'de, D: Deserializer<'de>>(input: D) -> std::result::Result<Vec<String>, D::Error> {
    Ok(optional_tag_list(input)?.unwrap_or_default())
}

fn value_bool(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(value) => Some(*value),
        Value::String(value) if value.trim().eq_ignore_ascii_case("true") => Some(true),
        Value::String(value) if value.trim().eq_ignore_ascii_case("false") => Some(false),
        _ => None,
    }
}

fn bool_or_false<'de, D: Deserializer<'de>>(input: D) -> std::result::Result<bool, D::Error> {
    Ok(value_bool(&Value::deserialize(input)?).unwrap_or(false))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };
    use ureq::{
        SendBody,
        http::Request,
        middleware::{Middleware, MiddlewareNext},
    };

    #[test]
    fn server_routes_encode_unicode_and_reject_ambiguous_asset_paths() {
        assert_eq!(
            document_path("한 글/percent%23").unwrap(),
            "/api/client/documents/%ED%95%9C%20%EA%B8%80/percent%2523"
        );
        assert_eq!(
            asset_path("/img/202610/index%20%ED%95%9C%EA%B8%80.webp", "img").unwrap(),
            "/img/202610/index%20%ED%95%9C%EA%B8%80.webp"
        );
        assert_eq!(
            asset_path("/img/plain.png?v=1#part", "img").unwrap(),
            "/img/plain.png?v=1"
        );
        assert_eq!(
            asset_path("/img/a%3Fb%23c.png?note=한글%2F&x=1#part", "img").unwrap(),
            "/img/a%3Fb%23c.png?note=%ED%95%9C%EA%B8%80%2F&x=1"
        );
        assert!(asset_path("/img/plain.png?v=\n1", "img").is_err());
        for input in [
            "file",
            "img/nope",
            "/file/",
            "/file/sub//name",
            "/file/%2e%2e/name",
            "/file/folder%2fdoc",
            "/file/folder%5Cdoc",
            "/file/%00name",
            "//file/name",
            "http://127.0.0.1/file/name",
        ] {
            assert!(asset_path(input, "file").is_err(), "{input}");
        }
    }

    #[test]
    fn external_urls_keep_escapes_and_only_allow_http_without_credentials() {
        assert_eq!(
            external_url("https%3A%2F%2Fexample.com%2Fwiki"),
            Some("https://example.com/wiki".into())
        );
        assert_eq!(
            external_url("https://example.com/wiki?q=a%26b"),
            Some("https://example.com/wiki?q=a%26b".into())
        );
        assert_eq!(
            external_url("https://example.com/file%FF"),
            Some("https://example.com/file%FF".into())
        );
        for input in [
            "file:///C:/wiki",
            "//example.com/path",
            "https:example.com",
            "http://a:b@example.com",
            "https%3A%2F%2Fuser%40example.com",
            "http://example.com/%250a",
            "http://example.com/%ff%0a",
            "\nhttp://example.com",
            "http:///example.com",
            "https://example.com\\name",
        ] {
            assert!(external_url(input).is_none(), "{input:?}");
        }
    }

    #[test]
    fn tolerates_reference_response_envelopes_and_skips_mirror_collections() {
        let result: DocumentCollection = serde_json::from_str(
            r#"{"items":[{"title":"unselected"}],"api_version":1,"documents":[{"title":"한글","updatedAt":"2026","tags":"foo, , bar"}],"results":[{"title":"ignored"}],"pagination":{"nextOffset":10}}"#,
        ).unwrap();
        assert_eq!(result.documents.len(), 1);
        assert_eq!(result.documents[0].title, "한글");
        assert_eq!(result.documents[0].updated_at.as_deref(), Some("2026"));
        assert_eq!(result.documents[0].tags, ["foo", "bar"]);
        assert_eq!(result.next_offset, Some(10));

        let flat: DocumentPayload = serde_json::from_str(
            r#"{"title":"Legacy","slug":"legacy","nodes":[{"raw":"value","attributes":{"ok":"TRUE","width":100},"children":null}]}"#,
        ).unwrap();
        assert_eq!(flat.document.slug, "legacy");
        assert_eq!(flat.ast[0].kind, "text");
        assert_eq!(flat.ast[0].text, "value");
        assert_eq!(flat.ast[0].attr_bool("ok"), Some(true));
        assert_eq!(flat.ast[0].attr_int("width"), Some(100));
    }

    #[test]
    fn preserves_confirmations_with_multiple_legacy_warning_fields() {
        let result: SaveDocumentResult = serde_json::from_str(
            r#"{"error":"Confirm","message":"Wrong alias","warning":"Confirm","tag_warning":"Wrong alias","needsTagWarningDecision":"True","suggestions":["foo"],"spellcheck_samples":[{"field":"body","wrong":"한 동안","replace":"한동안"}]}"#,
        ).unwrap();
        assert!(result.needs_tag_warning_decision);
        assert_eq!(result.error.as_deref(), Some("Confirm"));
        assert_eq!(result.warning.as_deref(), Some("Confirm"));
        assert_eq!(result.suggested_tags, ["foo"]);
        assert_eq!(result.spellcheck_samples[0].replace, "한동안");
        let save = serde_json::to_value(SaveDocumentRequest::default()).unwrap();
        assert!(save.get("spellcheck_action").is_none());
    }

    #[test]
    fn bounded_images_reject_advertised_and_streamed_oversize() {
        let build = || Body::builder().data(vec![1, 2, 3, 4, 5]);
        let response = Response::builder().status(200).body(build()).unwrap();
        assert!(matches!(
            image_body(response, 4),
            Err(ApiError::TooLarge { .. })
        ));
        let response = Response::builder().status(200).body(build()).unwrap();
        assert_eq!(image_body(response, 5).unwrap(), [1, 2, 3, 4, 5]);
    }

    struct Exchange {
        request: &'static str,
        status: u16,
        body: &'static str,
        request_json: Option<Value>,
    }

    struct ScriptedServer(Arc<Mutex<VecDeque<Exchange>>>);

    impl Middleware for ScriptedServer {
        fn handle(
            &self,
            request: Request<SendBody>,
            _: MiddlewareNext,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            let exchange = self
                .0
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected request");
            let route = request.uri().path_and_query().unwrap();
            assert_eq!(format!("{} {route}", request.method()), exchange.request);
            assert_eq!(request.uri().scheme_str(), Some("http"));
            assert_eq!(request.uri().authority().unwrap().as_str(), "127.0.0.1:1");
            if let Some(expected) = exchange.request_json {
                assert_eq!(
                    serde_json::from_reader::<_, Value>(request.into_body().into_reader()).unwrap(),
                    expected
                );
            }
            Ok(Response::builder()
                .status(exchange.status)
                .body(Body::builder().data(exchange.body.as_bytes()))
                .unwrap())
        }
    }

    #[test]
    fn follows_paging_and_consumes_confirmations_without_following_redirects() {
        use serde_json::json;
        let script = Arc::new(Mutex::new(VecDeque::from([
            Exchange {
                request: "GET /api/client/bootstrap",
                status: 200,
                body: r#"{"api_version":1,"ast":{"available":true,"format":"personalwiki-native-ast-v1"}}"#,
                request_json: None,
            },
            Exchange {
                request: "GET /api/client/documents?limit=1000&offset=0",
                status: 200,
                body: r#"{"documents":[{"slug":"a"}],"pagination":{"next_offset":1000}}"#,
                request_json: None,
            },
            Exchange {
                request: "GET /api/client/documents?limit=1000&offset=1000",
                status: 200,
                body: r#"{"items":[{"slug":"b"}],"pagination":{"next_offset":null}}"#,
                request_json: None,
            },
            Exchange {
                request: "POST /api/client/documents",
                status: 409,
                body: r#"{"error":"confirm the tags","needs_tag_warning_decision":true}"#,
                request_json: Some(
                    json!({"title":"한글","content":"본문","tags":[],"save_as_is":false,"ignore_tag_warning":false}),
                ),
            },
            Exchange {
                request: "GET /api/client/search?q=a%20%26",
                status: 302,
                body: "{}",
                request_json: None,
            },
        ])));
        let mut api = ClientApi::new(1).unwrap();
        assert_eq!(api.local.config().max_redirects(), 0);
        assert!(api.local.config().proxy().is_none());
        api.local = Agent::config_builder()
            .middleware(ScriptedServer(Arc::clone(&script)))
            .build()
            .into();
        api.check_server().unwrap();
        let documents = api.documents().unwrap();
        assert_eq!(
            documents
                .iter()
                .map(|item| item.slug.as_str())
                .collect::<Vec<_>>(),
            ["a", "b"]
        );
        let result = api
            .create(&SaveDocumentRequest {
                title: "한글".into(),
                content: "본문".into(),
                ..Default::default()
            })
            .unwrap();
        assert!(result.needs_tag_warning_decision);
        assert!(matches!(
            api.search("a &"),
            Err(ApiError::Http { status: 302, .. })
        ));
        assert!(script.lock().unwrap().is_empty());
    }
}
