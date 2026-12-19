//! Serves the Studio web app, embedded in the binary with the `studio` feature.

#[cfg(feature = "studio")]
use axum::http::header;
use axum::http::{StatusCode, Uri};
#[cfg(not(feature = "studio"))]
use axum::response::Html;
use axum::response::{IntoResponse, Response};

#[cfg(feature = "studio")]
#[derive(rust_embed::RustEmbed)]
#[folder = "../../studio/dist"]
struct Assets;

pub async fn serve(uri: Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    if path.starts_with("api/") {
        return (StatusCode::NOT_FOUND, axum::Json(serde_json::json!({ "error": "no such API route" })))
            .into_response();
    }
    asset(path)
}

#[cfg(feature = "studio")]
fn asset(path: &str) -> Response {
    // Unknown paths are client-side routes of the single-page app.
    let (file, path) = match Assets::get(path) {
        Some(f) if !path.is_empty() => (f, path),
        _ => match Assets::get("index.html") {
            Some(f) => (f, "index.html"),
            None => return (StatusCode::NOT_FOUND, "studio not built").into_response(),
        },
    };
    let mime = mime_guess::from_path(path).first_or_octet_stream();
    let cache = if path.starts_with("assets/") { "public, max-age=31536000, immutable" } else { "no-cache" };
    ([(header::CONTENT_TYPE, mime.as_ref().to_string()), (header::CACHE_CONTROL, cache.to_string())], file.data)
        .into_response()
}

#[cfg(not(feature = "studio"))]
fn asset(_path: &str) -> Response {
    Html(
        "<!doctype html><title>Datakiln</title><h1>Datakiln server</h1>\
         <p>The API is at <code>/api</code>. This build does not include the Studio: build it with \
         <code>cd studio &amp;&amp; npm ci &amp;&amp; npm run build</code>, then \
         <code>cargo build --release --features studio</code>.</p>",
    )
    .into_response()
}
