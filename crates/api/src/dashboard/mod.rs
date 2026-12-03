use axum::{extract::State, response::Html, routing::get, Router};

use crate::SharedAppState;

/// Serve the embedded dashboard HTML at GET /
pub fn routes() -> Router<SharedAppState> {
    Router::new().route("/", get(dashboard_handler))
}

async fn dashboard_handler(_state: State<SharedAppState>) -> Html<String> {
    Html(render_dashboard_html())
}

fn render_dashboard_html() -> String {
    let version = format!("v{}", env!("CARGO_PKG_VERSION"));
    include_str!("index.html").replace("__SPARROW_VERSION__", &version)
}

#[cfg(test)]
mod tests {
    use super::render_dashboard_html;

    #[test]
    fn dashboard_version_comes_from_the_api_crate_package_version() {
        let html = render_dashboard_html();
        let version = format!("v{}", env!("CARGO_PKG_VERSION"));
        assert_eq!(html.matches(&version).count(), 2);
        assert!(!html.contains("__SPARROW_VERSION__"));
    }
}
