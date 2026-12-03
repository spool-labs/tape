//! Static site serving over name-addressed objects
//!
//! Serves a site with only a tape address and a path: the path is looked up
//! in the tape's object index and the backing track is served inline so the
//! browser renders it. Directory paths resolve the site's index page, misses
//! fall back to its 404 page, and a download query switches back to
//! attachment behavior. A site is reachable under the path prefix, a
//! configured custom hostname, or its own subdomain of the configured
//! suffix, where each site gets an isolated browser origin. The well-known
//! namespace is the gateway's own on every served host and never comes
//! from tape content.

use axum::Extension;
use axum::extract::{Path, Query, Request, State};
use axum::http::uri::PathAndQuery;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Redirect, Response};
use tape_rpc::Rpc;
use serde::Deserialize;
use tape_store_api::Store;
use tape_core::types::ContentType;
use tape_crypto::address::Address;
use tape_node::config::gateway::GatewaySiteConfig;
use tape_protocol::Api;
use tape_protocol::api::OBJECT_NAME_HEADER;

use super::policy::{TapeSitePolicy, tape_site_policy};
use crate::http::error::RouteError;
use crate::http::handlers::auth::{authorize_signed_queued_read, authorize_signed_read};
use crate::http::handlers::object::{
    CachePolicy, DEFAULT_SITE_MAX_AGE_SECS, ObjectResponseMetadata, cache_control_header,
    range_header, read_object_response,
};
use crate::http::handlers::object::response::object_response_ranged;
use crate::http::handlers::resolve::{Readable, resolve_readable_with_pending};
use crate::http::handlers::store_error;
use crate::http::handlers::track::{ensure_readable, parse_address, track_with_pending};
use crate::http::state::AppState;
use crate::meter::{MeterCaller, rate_limited_response};

pub const SITE_ROOT_PATH: &str = "/site/{tape}";
pub const SITE_INDEX_PATH: &str = "/site/{tape}/";
pub const SITE_PATH: &str = "/site/{tape}/{*path}";

const INDEX_OBJECT: &str = "index.html";
const NOT_FOUND_OBJECT: &str = "404.html";

#[derive(Deserialize)]
pub struct SiteQuery {
    download: Option<String>,
}

/// Redirect the bare site URL to its slash form so relative asset links in
/// the served page resolve under the site prefix.
pub async fn get_site_root(Path(tape): Path<String>) -> Result<Response, RouteError> {
    parse_address(&tape, "tape address")?;
    Ok(Redirect::permanent(&format!("/site/{tape}/")).into_response())
}

/// Serve the site's index page for the bare slash form, which the wildcard
/// route cannot match because its path segment would be empty.
pub async fn get_site_index<
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Extension(caller): Extension<MeterCaller>,
    Extension(policy): Extension<TapeSitePolicy>,
    Path(tape): Path<String>,
    Query(query): Query<SiteQuery>,
    headers: HeaderMap,
) -> Result<Response, RouteError> {
    let tape = parse_address(&tape, "tape address")?;
    serve_site(state, caller, &policy, tape, "", query.download.as_deref(), &headers).await
}

pub async fn get_site_object<
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Extension(caller): Extension<MeterCaller>,
    Extension(policy): Extension<TapeSitePolicy>,
    Path((tape, path)): Path<(String, String)>,
    Query(query): Query<SiteQuery>,
    headers: HeaderMap,
) -> Result<Response, RouteError> {
    let tape = parse_address(&tape, "tape address")?;
    serve_site(state, caller, &policy, tape, &path, query.download.as_deref(), &headers).await
}

/// Rewrite site-host requests into the site route before routing: when the
/// Host header maps to a tape, the whole request is that site's, from the
/// domain root, and it flows through the same routed pipeline as the path
/// form, readiness, metering, headers, and all.
pub async fn host_site_serving<
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    mut req: Request,
    next: Next,
) -> Response {
    let site = &state.context.config.gateway.site;
    if site.domains.is_empty() && site.subdomain_suffix.is_none() && state.site_hosts.is_none() {
        return next.run(req).await;
    }

    // The well-known namespace never rewrites into a site. A hosted site
    // answering ACME challenges or domain-verification probes on a served
    // hostname could prove control of a shared or operator-owned domain and
    // pull certificates for it the day TLS terminates at the gateway.
    if is_well_known(req.uri().path()) {
        return next.run(req).await;
    }

    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok());
    let mut tape = host.and_then(|host| host_tape(site, host));
    if tape.is_none() {
        if let (Some(host), Some(bindings)) = (host, &state.site_hosts) {
            tape = bindings.tape_for_host(strip_port(host)).await;
        }
    }
    let Some(tape) = tape else {
        // A host under the site suffix that names no tape is nobody's: it
        // must never fall through to the gateway's own routes.
        if host.is_some_and(|host| is_under_suffix(site, host)) {
            return RouteError::NotFound.into_response();
        }
        if site.subdomain_redirect {
            if let Some(location) = subdomain_location(site, req.headers(), req.uri()) {
                return Redirect::permanent(&location).into_response();
            }
        }
        return next.run(req).await;
    };

    match site_uri(tape, req.uri()) {
        Some(uri) => *req.uri_mut() = uri,
        None => return RouteError::BadRequest("unroutable site path".into()).into_response(),
    }
    next.run(req).await
}

/// Whether a path sits in the well-known namespace.
fn is_well_known(path: &str) -> bool {
    path == "/.well-known" || path.starts_with("/.well-known/")
}

/// The site-route form of a host-served request, query included.
fn site_uri(tape: Address, uri: &Uri) -> Option<Uri> {
    let path_and_query = uri.path_and_query().map_or("/", PathAndQuery::as_str);
    format!("/site/{tape}{path_and_query}").parse().ok()
}

/// Whether a host is the site suffix itself or a name under it. Such hosts
/// belong to sites alone, so one that maps to no tape is answered not found
/// rather than by whatever the gateway serves on its own name.
fn is_under_suffix(config: &GatewaySiteConfig, host: &str) -> bool {
    let Some(suffix) = config.subdomain_suffix.as_deref() else {
        return false;
    };
    let host = strip_port(host);
    if host.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return ends_with_suffix(&host.to_ascii_lowercase(), suffix);
    }
    ends_with_suffix(host, suffix)
}

fn ends_with_suffix(host: &str, suffix: &str) -> bool {
    host == suffix
        || host
            .strip_suffix(suffix)
            .is_some_and(|rest| rest.ends_with('.'))
}

/// Where a path-form site request goes once path serving is retired: the
/// same path and query on the site's own subdomain, over the scheme the
/// edge proxy reported, so tenant pages leave the gateway's origin.
fn subdomain_location(config: &GatewaySiteConfig, headers: &HeaderMap, uri: &Uri) -> Option<String> {
    let suffix = config.subdomain_suffix.as_deref()?;
    let tape = path_tape(uri.path())?;
    let rest = uri.path().strip_prefix("/site/")?;
    let path = match rest.split_once('/') {
        Some((_, tail)) => format!("/{tail}"),
        None => "/".to_string(),
    };
    let query = uri.query().map_or_else(String::new, |query| format!("?{query}"));
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|value| value.to_str().ok())
        .filter(|scheme| *scheme == "https")
        .unwrap_or("http");
    let label = tape.to_subdomain_label();
    Some(format!("{scheme}://{label}.{suffix}{path}{query}"))
}

async fn serve_site<
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
>(
    state: AppState<Db, Cluster, Blockchain>,
    caller: MeterCaller,
    policy: &TapeSitePolicy,
    tape: Address,
    path: &str,
    download: Option<&str>,
    headers: &HeaderMap,
) -> Result<Response, RouteError> {
    // An unlisted tape serves no site at all.
    if state.blacklists.is_unlisted(tape) {
        return Err(RouteError::Gone);
    }

    let name = resolve_site_name(path);
    let config = &state.context.config.gateway.site;
    let is_spa = policy.spa_fallback.unwrap_or(config.spa_fallback);
    let max_age_secs = policy.max_age_secs.unwrap_or(DEFAULT_SITE_MAX_AGE_SECS);

    let (readable, status, served_name): (Readable, StatusCode, &str) =
        match lookup(&state, tape, &name)? {
            Some(readable) => (readable, StatusCode::OK, name.as_str()),
            None => {
                // Static hosts redirect a directory path to its slash form.
                if let Some(redirect) = directory_redirect(&state, tape, path)? {
                    return Ok(redirect);
                }
                match lookup_miss(&state, tape, &name, is_spa)? {
                    Some((readable, status, served)) => (readable, status, served),
                    None => return Err(RouteError::NotFound),
                }
            }
        };

    // A denied track answers gone before a revalidation could vouch for it.
    let track = match &readable {
        Readable::Track(resolved) => {
            let track = track_with_pending(&state, resolved.track_address)?.ok_or(RouteError::NotFound)?;
            ensure_readable(&state, resolved.track_address, track.tape)?;
            Some(track)
        }
        Readable::Queued(object) => {
            let name = served_name.as_bytes();
            let flags = object.flags;
            authorize_signed_queued_read(&state, headers, tape, name, flags)?;
            None
        }
    };

    // A revalidation hit answers before any decode work happens; the etag is
    // formatted once for both the comparison and the 304 headers.
    if status == StatusCode::OK {
        let etag = readable.etag().to_string();
        if matches_etag(headers, &etag) {
            return not_modified(&etag, max_age_secs);
        }
    }

    // Fallback pages take their type from the object served, not the requested path.
    let metadata = site_metadata(readable.content_type(), served_name, download, max_age_secs);
    let resolved = match readable {
        Readable::Queued(object) => {
            let bytes = staged_bytes(&state, tape, served_name)?.ok_or(RouteError::NotFound)?;
            return object_response_ranged(
                bytes,
                &metadata,
                object.etag,
                range_header(headers),
                status,
            );
        }
        Readable::Track(resolved) => resolved,
    };

    let track = track.ok_or(RouteError::NotFound)?;
    if !track.is_certified() {
        return Err(RouteError::NotFound);
    }
    let served = Some(served_name.as_bytes());
    let auth = authorize_signed_read(&state, headers, resolved.track_address, &track, served)?;

    read_object_response(
        state,
        resolved.track_address,
        track,
        metadata,
        status,
        &caller,
        range_header(headers).map(str::to_string),
        auth,
        rate_limited_response,
    )
    .await
}

/// A redirect to the slash form when `path` names a directory with an index page.
fn directory_redirect<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape: Address,
    path: &str,
) -> Result<Option<Response>, RouteError> {
    let Some(name) = directory_index_name(path) else {
        return Ok(None);
    };
    if lookup(state, tape, &name)?.is_none() {
        return Ok(None);
    }
    let Some(location) = slash_location(path) else {
        return Ok(None);
    };
    Ok(Some(
        (StatusCode::MOVED_PERMANENTLY, [(header::LOCATION, location)]).into_response(),
    ))
}

/// The index page a slashless path would serve as a directory, if it is one.
fn directory_index_name(path: &str) -> Option<String> {
    if path.is_empty() || path.ends_with('/') {
        return None;
    }
    Some(format!("{path}/{INDEX_OBJECT}"))
}

/// The slash form as a relative location, valid under a path prefix and a site host alike.
fn slash_location(path: &str) -> Option<HeaderValue> {
    let segment = path.rsplit('/').next().unwrap_or(path);
    HeaderValue::try_from(format!("{segment}/")).ok()
}

/// The tape a Host header serves as a site: a configured custom domain, or a
/// subdomain label under the configured suffix. Config keys and the suffix
/// are canonicalized at load, so only an uppercase request host allocates.
pub fn host_tape(config: &GatewaySiteConfig, host: &str) -> Option<Address> {
    let host = strip_port(host);
    if host.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return lookup_host(config, &host.to_ascii_lowercase());
    }
    lookup_host(config, host)
}

/// A port suffix never survives into domain matching. IPv6 literal hosts
/// mangle here, but they can never match a configured domain anyway.
fn strip_port(host: &str) -> &str {
    host.rsplit_once(':').map_or(host, |(name, _)| name)
}

fn lookup_host(config: &GatewaySiteConfig, host: &str) -> Option<Address> {
    if let Some(tape) = config.domains.get(host) {
        return Some(*tape);
    }

    let suffix = config.subdomain_suffix.as_deref()?;
    let label = host.strip_suffix(suffix)?.strip_suffix('.')?;
    if label.contains('.') {
        return None;
    }
    Address::try_from_subdomain_label(label)
}

/// Map a request path to an object name: directory paths get the index page.
fn resolve_site_name(path: &str) -> String {
    if path.is_empty() || path.ends_with('/') {
        return format!("{path}{INDEX_OBJECT}");
    }
    path.to_string()
}

/// Resolve a site object name, the write queue first.
fn lookup<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape: Address,
    name: &str,
) -> Result<Option<Readable>, RouteError> {
    resolve_readable_with_pending(
        state.context.store.as_ref(),
        state.staging.as_ref(),
        state.context.pending.as_ref(),
        tape,
        name.as_bytes(),
    )
    .map_err(store_error)
}

/// The queued bytes behind a `Readable::Queued`.
fn staged_bytes<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape: Address,
    name: &str,
) -> Result<Option<Vec<u8>>, RouteError> {
    state.staging.bytes(tape, name.as_bytes()).map_err(store_error)
}

/// Resolve what a missing path serves: the index page when the single-page
/// fallback is on, else the site's 404 page with a 404 status.
fn lookup_miss<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape: Address,
    name: &str,
    is_spa: bool,
) -> Result<Option<(Readable, StatusCode, &'static str)>, RouteError> {
    // When the index itself was the miss, asking the store again cannot help.
    if is_spa && name != INDEX_OBJECT {
        if let Some(readable) = lookup(state, tape, INDEX_OBJECT)? {
            return Ok(Some((readable, StatusCode::OK, INDEX_OBJECT)));
        }
    }
    if let Some(readable) = lookup(state, tape, NOT_FOUND_OBJECT)? {
        return Ok(Some((readable, StatusCode::NOT_FOUND, NOT_FOUND_OBJECT)));
    }
    Ok(None)
}

/// Response metadata for a site object: rendered inline with revalidation
/// caching, or a named download when the query asks for one. An unknown
/// stored content type falls back to what the path extension implies.
fn site_metadata(
    recorded: ContentType,
    name: &str,
    download: Option<&str>,
    max_age_secs: u64,
) -> ObjectResponseMetadata {
    let content_type = match recorded {
        ContentType::Unknown => ContentType::from_extension(name_extension(name)),
        recorded => recorded,
    };

    let is_download = download == Some("1");
    ObjectResponseMetadata {
        content_type,
        filename: is_download.then(|| name_filename(name).as_bytes().to_vec()),
        cache: CachePolicy::Revalidate { max_age_secs },
    }
}

fn name_extension(name: &str) -> &str {
    let filename = name_filename(name);
    match filename.rsplit_once('.') {
        Some((_, extension)) => extension,
        None => "",
    }
}

fn name_filename(name: &str) -> &str {
    match name.rsplit_once('/') {
        Some((_, filename)) => filename,
        None => name,
    }
}

/// Whether the request's If-None-Match covers the current ETag
fn matches_etag(headers: &HeaderMap, current: &str) -> bool {
    let Some(candidates) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };

    for candidate in candidates.split(',') {
        let candidate = candidate
            .trim()
            .trim_start_matches("W/")
            .trim_matches('"');
        if candidate == current || candidate == "*" {
            return true;
        }
    }
    false
}

fn not_modified(etag: &str, max_age_secs: u64) -> Result<Response, RouteError> {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::ETAG,
        HeaderValue::from_str(&format!("\"{etag}\""))
            .map_err(|error| RouteError::Internal(format!("etag header: {error}")))?,
    );
    headers.insert(
        header::CACHE_CONTROL,
        cache_control_header(CachePolicy::Revalidate { max_age_secs }),
    );
    Ok((StatusCode::NOT_MODIFIED, headers).into_response())
}

/// Stamp the site headers on every site response: no MIME sniffing, the
/// content policy when one is configured, and the cross-origin allowance
/// when one applies. The tape's own policy is read here, once per request,
/// and handed to the handler through the request extensions. Path-based
/// hosting does not isolate tenants from each other; host-based serving
/// gives each site its own origin.
pub async fn site_response_headers<Db, Cluster, Blockchain>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    mut req: Request,
    next: Next,
) -> Response
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let site = &state.context.config.gateway.site;
    let policy = match path_tape(req.uri().path()) {
        Some(tape) => tape_site_policy(&state, tape),
        None => TapeSitePolicy::default(),
    };

    let cors_list = policy.cors_origins.as_deref().unwrap_or(&site.cors_origins);
    let cors = cors_origin(cors_list, req.headers());
    let vary_on_origin = varies_on_origin(cors_list);
    let content_policy = content_policy_header(
        policy.content_security_policy.as_deref(),
        site.content_security_policy.as_deref(),
    );

    let is_preflight = req.method() == Method::OPTIONS
        && req
            .headers()
            .contains_key(header::ACCESS_CONTROL_REQUEST_METHOD);

    req.extensions_mut().insert(policy);
    let mut response = if is_preflight {
        if cors.is_some() {
            StatusCode::NO_CONTENT.into_response()
        } else {
            StatusCode::METHOD_NOT_ALLOWED.into_response()
        }
    } else {
        next.run(req).await
    };

    let headers = response.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    if let Some(value) = content_policy {
        headers.insert(header::CONTENT_SECURITY_POLICY, value);
    }
    if let Some(origin) = cors {
        headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        if is_preflight {
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_METHODS,
                HeaderValue::from_static("GET, HEAD, OPTIONS"),
            );
            if let Ok(allow_headers) = HeaderValue::from_str(&format!(
                "authorization, {OBJECT_NAME_HEADER}, range, content-type"
            )) {
                headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, allow_headers);
            }
        }
    }
    // A selective allow list answers some origins and not others, so a shared
    // cache must key on Origin whether or not this request matched one.
    if vary_on_origin {
        headers.insert(header::VARY, HeaderValue::from_static("origin"));
    }
    // Text responses declare utf-8 so browsers do not guess the encoding;
    // with nosniff set, a wrong or missing charset is never recovered.
    if let Some(typed) = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(text_charset)
    {
        if let Ok(value) = HeaderValue::from_str(&typed) {
            headers.insert(header::CONTENT_TYPE, value);
        }
    }
    response
}

/// The tape a site-route path addresses, present on every site request
/// because host serving rewrites into the same route shape.
fn path_tape(path: &str) -> Option<Address> {
    let rest = path.strip_prefix("/site/")?;
    let label = rest.split('/').next()?;
    label.parse().ok()
}

/// The content policy a site response carries: the tape's own when it set
/// one, else the operator's, else none. Both are validated where they are
/// read, so a value that still cannot be a header is dropped, not repaired.
fn content_policy_header(tenant: Option<&str>, operator: Option<&str>) -> Option<HeaderValue> {
    let policy = tenant.or(operator)?;
    HeaderValue::from_str(policy).ok()
}

/// The Access-Control-Allow-Origin value a request earns from the
/// effective allow list.
fn cors_origin(allowed: &[String], headers: &HeaderMap) -> Option<HeaderValue> {
    if allowed.iter().any(|origin| origin == "*") {
        return Some(HeaderValue::from_static("*"));
    }

    let origin = headers.get(header::ORIGIN)?.to_str().ok()?;
    if allowed.iter().any(|entry| entry.eq_ignore_ascii_case(origin)) {
        return HeaderValue::from_str(origin).ok();
    }
    None
}

/// Whether the allow list makes a response depend on the request Origin. A
/// specific list answers some origins and not others, so shared caches must
/// key on Origin; a wildcard or empty list answers everyone alike.
fn varies_on_origin(allowed: &[String]) -> bool {
    !allowed.is_empty() && !allowed.iter().any(|origin| origin == "*")
}

/// The content type with utf-8 appended, when it is a text-family type that
/// carries no charset yet. Returns None to leave the header untouched.
fn text_charset(content_type: &str) -> Option<String> {
    if content_type.to_ascii_lowercase().contains("charset") {
        return None;
    }
    let media = content_type.split(';').next().unwrap_or("").trim();
    let textual = media.starts_with("text/")
        || media.eq_ignore_ascii_case("image/svg+xml")
        || media.eq_ignore_ascii_case("application/xml");
    textual.then(|| format!("{content_type}; charset=utf-8"))
}


#[cfg(test)]
mod tests {
    use tape_crypto::Hash;

    use super::*;

    // empty and directory paths resolve the index page, files pass through
    #[test]
    fn name_resolution() {
        assert_eq!(resolve_site_name(""), "index.html");
        assert_eq!(resolve_site_name("docs/"), "docs/index.html");
        assert_eq!(resolve_site_name("docs/guide.html"), "docs/guide.html");
    }

    // a slashless path asks after its directory index, a slashed one does not
    #[test]
    fn directory_index() {
        assert_eq!(directory_index_name("about"), Some("about/index.html".to_string()));
        assert_eq!(
            directory_index_name("docs/guide"),
            Some("docs/guide/index.html".to_string())
        );
        assert_eq!(directory_index_name("about/"), None);
        assert_eq!(directory_index_name(""), None);
    }

    // the redirect is relative to the last segment, so both site routes land right
    #[test]
    fn slash_redirect() {
        assert_eq!(slash_location("about"), Some(HeaderValue::from_static("about/")));
        assert_eq!(slash_location("docs/guide"), Some(HeaderValue::from_static("guide/")));
        assert_eq!(slash_location("a\u{7f}b"), None);
    }

    // unknown stored types are inferred from the path extension
    #[test]
    fn extension_inference() {
        let metadata = site_metadata(ContentType::Unknown, "assets/app.css", None, 60);
        assert_eq!(metadata.content_type, ContentType::TextCss);
        assert!(metadata.filename.is_none());
    }

    // the download query switches to a named attachment
    #[test]
    fn download_attachment() {
        let metadata = site_metadata(ContentType::Unknown, "docs/guide.html", Some("1"), 60);
        assert_eq!(metadata.filename.as_deref(), Some(b"guide.html".as_slice()));
    }

    // configured domains and subdomain labels map hosts to tapes
    #[test]
    fn host_mapping() {
        let tape = Address::new_unique();
        let mut config = GatewaySiteConfig::default();
        config.domains.insert("mysite.test".to_string(), tape);
        config.subdomain_suffix = Some("sites.test".to_string());

        assert_eq!(host_tape(&config, "mysite.test"), Some(tape));
        assert_eq!(host_tape(&config, "MySite.Test:8080"), Some(tape));
        assert_eq!(host_tape(&config, "other.test"), None);

        let label = tape.to_subdomain_label();
        assert_eq!(host_tape(&config, &format!("{label}.sites.test")), Some(tape));
        assert_eq!(host_tape(&config, &format!("{label}.sites.test:443")), Some(tape));
        assert_eq!(host_tape(&config, &format!("{label}.other.test")), None);
        assert_eq!(host_tape(&config, &format!("a.{label}.sites.test")), None);
        assert_eq!(host_tape(&config, "sites.test"), None);
    }

    // the suffix and every name under it are site hosts, port and case aside
    #[test]
    fn suffix_membership() {
        let mut config = GatewaySiteConfig::default();
        assert!(!is_under_suffix(&config, "sites.test"));

        config.subdomain_suffix = Some("sites.test".to_string());
        assert!(is_under_suffix(&config, "sites.test"));
        assert!(is_under_suffix(&config, "nosuch.sites.test"));
        assert!(is_under_suffix(&config, "NoSuch.Sites.Test:443"));
        assert!(!is_under_suffix(&config, "notsites.test"));
        assert!(!is_under_suffix(&config, "gw.example"));
    }

    // a path-form request redirects to the same path on the site's subdomain,
    // over the scheme the edge reported; other paths and no suffix do not
    #[test]
    fn subdomain_redirect() {
        let tape = Address::new_unique();
        let label = tape.to_subdomain_label();
        let plain = HeaderMap::new();
        let mut forwarded = HeaderMap::new();
        forwarded.insert("x-forwarded-proto", HeaderValue::from_static("https"));
        let asset: Uri = format!("/site/{tape}/a/b.css?download=1")
            .parse()
            .expect("parse asset uri");
        let bare: Uri = format!("/site/{tape}").parse().expect("parse bare uri");
        let index: Uri = format!("/site/{tape}/").parse().expect("parse index uri");
        let other: Uri = "/object/abc".parse().expect("parse other uri");

        let mut config = GatewaySiteConfig::default();
        assert!(subdomain_location(&config, &plain, &asset).is_none());

        config.subdomain_suffix = Some("sites.test".to_string());
        assert_eq!(
            subdomain_location(&config, &plain, &asset),
            Some(format!("http://{label}.sites.test/a/b.css?download=1"))
        );
        assert_eq!(
            subdomain_location(&config, &plain, &bare),
            Some(format!("http://{label}.sites.test/"))
        );
        assert_eq!(
            subdomain_location(&config, &forwarded, &index),
            Some(format!("https://{label}.sites.test/"))
        );
        assert!(subdomain_location(&config, &plain, &other).is_none());
    }

    // no policy anywhere means no header; the tape's policy wins over the operator's
    #[test]
    fn content_policy() {
        assert!(content_policy_header(None, None).is_none());

        let operator = "default-src 'self'";
        assert_eq!(
            content_policy_header(None, Some(operator)),
            Some(HeaderValue::from_static("default-src 'self'"))
        );

        let tenant = "img-src *";
        assert_eq!(
            content_policy_header(Some(tenant), Some(operator)),
            Some(HeaderValue::from_static("img-src *"))
        );

        assert!(content_policy_header(Some("bad\nvalue"), None).is_none());
    }

    // cors answers the wildcard or a listed origin, and nothing else
    #[test]
    fn cors_matching() {
        let mut headers = HeaderMap::new();
        headers.insert(header::ORIGIN, HeaderValue::from_static("https://app.example"));

        assert!(cors_origin(&[], &headers).is_none());

        let listed = vec!["https://app.example".to_string()];
        assert_eq!(
            cors_origin(&listed, &headers),
            Some(HeaderValue::from_static("https://app.example"))
        );
        assert!(cors_origin(&listed, &HeaderMap::new()).is_none());

        let any = vec!["*".to_string()];
        assert_eq!(
            cors_origin(&any, &HeaderMap::new()),
            Some(HeaderValue::from_static("*"))
        );
    }

    // the site path always names its tape, whichever way it was reached
    #[test]
    fn path_tape_extraction() {
        let tape = Address::new_unique();
        assert_eq!(path_tape(&format!("/site/{tape}/a/b.css")), Some(tape));
        assert_eq!(path_tape(&format!("/site/{tape}")), Some(tape));
        assert_eq!(path_tape("/object/xyz"), None);
    }

    // host requests rewrite into the site route with path and query intact
    #[test]
    fn host_rewrite() {
        let tape = Address::new_unique();

        let uri: Uri = "/assets/app.css?download=1".parse().expect("parse uri");
        assert_eq!(
            site_uri(tape, &uri).expect("rewrite uri").to_string(),
            format!("/site/{tape}/assets/app.css?download=1")
        );

        let root: Uri = "/".parse().expect("parse root uri");
        assert_eq!(
            site_uri(tape, &root).expect("rewrite root").to_string(),
            format!("/site/{tape}/")
        );
    }

    // the well-known namespace is reserved, bare or nested; lookalike and
    // non-root paths are not
    #[test]
    fn well_known_reservation() {
        assert!(is_well_known("/.well-known"));
        assert!(is_well_known("/.well-known/acme-challenge/token"));
        assert!(!is_well_known("/"));
        assert!(!is_well_known("/well-known"));
        assert!(!is_well_known("/.well-known-ish/file"));
        assert!(!is_well_known("/docs/.well-known/file"));
    }

    // if-none-match matches strong, weak, quoted, and wildcard forms
    #[test]
    fn etag_matching() {
        let etag = Hash::new_unique().to_string();

        let mut headers = HeaderMap::new();
        headers.insert(
            header::IF_NONE_MATCH,
            HeaderValue::from_str(&format!("\"{etag}\"")).expect("quoted etag header"),
        );
        assert!(matches_etag(&headers, &etag));

        headers.insert(
            header::IF_NONE_MATCH,
            HeaderValue::from_str(&format!("W/\"{etag}\"")).expect("weak etag header"),
        );
        assert!(matches_etag(&headers, &etag));

        headers.insert(header::IF_NONE_MATCH, HeaderValue::from_static("*"));
        assert!(matches_etag(&headers, &etag));

        headers.insert(header::IF_NONE_MATCH, HeaderValue::from_static("\"other\""));
        assert!(!matches_etag(&headers, &etag));
    }

    // a selective allow list varies on origin even when nothing matched; a
    // wildcard or empty list answers everyone alike and does not
    #[test]
    fn vary_on_selective_allowlist() {
        assert!(varies_on_origin(&["https://app.example".to_string()]));
        assert!(!varies_on_origin(&["*".to_string()]));
        assert!(!varies_on_origin(&[]));
    }

    // text types gain a utf-8 charset; binary types, json, and already-tagged
    // values are left untouched
    #[test]
    fn text_types_declare_charset() {
        assert_eq!(text_charset("text/html").as_deref(), Some("text/html; charset=utf-8"));
        assert_eq!(
            text_charset("image/svg+xml").as_deref(),
            Some("image/svg+xml; charset=utf-8")
        );
        assert!(text_charset("image/png").is_none());
        assert!(text_charset("application/json").is_none());
        assert!(text_charset("text/html; charset=utf-8").is_none());
    }

    // a fallback page is typed from the object served, not the requested route:
    // an untyped index.html for an extensionless spa path still renders as html
    #[test]
    fn fallback_typed_from_served_object() {
        let meta = site_metadata(ContentType::Unknown, INDEX_OBJECT, None, 60);
        assert_eq!(meta.content_type, ContentType::TextHtml);
    }
}
