use axum::response::Html;

pub const OPENAPI_JSON: &str = include_str!("../openapi.json");

const SWAGGER_UI_HTML: &str = r##"<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <title>Sparrow API — Swagger UI</title>
    <link rel="stylesheet" href="/swagger-ui/swagger-ui.css" />
    <style>html { box-sizing: border-box; overflow-y: scroll; } *, *::before, *::after { box-sizing: inherit; } body { margin: 0; background: #fafafa; }</style>
  </head>
  <body>
    <div id="swagger-ui"></div>
    <script src="/swagger-ui/swagger-ui-bundle.js"></script>
    <script>
      window.onload = () => SwaggerUIBundle({
        url: "/api-docs/openapi.json",
        dom_id: "#swagger-ui",
        deepLinking: true,
        presets: [SwaggerUIBundle.presets.apis],
        layout: "BaseLayout"
      });
    </script>
  </body>
</html>"##;

pub async fn openapi_json() -> impl axum::response::IntoResponse {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/json"),
        )],
        OPENAPI_JSON,
    )
}

pub async fn swagger_ui() -> Html<&'static str> {
    Html(SWAGGER_UI_HTML)
}

pub async fn swagger_bundle() -> impl axum::response::IntoResponse {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/javascript; charset=utf-8"),
        )],
        include_bytes!("../static/swagger-ui/swagger-ui-bundle.js").as_slice(),
    )
}

pub async fn swagger_css() -> impl axum::response::IntoResponse {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("text/css; charset=utf-8"),
        )],
        include_bytes!("../static/swagger-ui/swagger-ui.css").as_slice(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn static_openapi_document_is_valid_and_covers_requested_api_groups() {
        let document: serde_json::Value = serde_json::from_str(OPENAPI_JSON).unwrap();
        assert_eq!(document["openapi"], "3.0.3");
        assert!(document["paths"].get("/metrics").is_some());
        assert!(document["paths"].get("/api/v1/metrics").is_none());
        assert!(document["paths"]["/api/v1/alerts/channels"]["get"].is_object());
        assert!(document["paths"]["/api/v1/alerts/channels"]["post"].is_object());
        assert!(document["paths"]["/api/v1/alerts/events"]["get"].is_object());
        assert!(document["paths"]["/api/v1/alerts/channels"]
            .get("/api/v1/alerts/events")
            .is_none());
        for (path, path_item) in document["paths"].as_object().unwrap() {
            for method in path_item.as_object().unwrap().keys() {
                assert!(
                    [
                        "get",
                        "put",
                        "post",
                        "delete",
                        "options",
                        "head",
                        "patch",
                        "trace",
                        "parameters",
                        "summary",
                        "description",
                        "servers",
                        "$ref",
                    ]
                    .contains(&method.as_str())
                        || method.starts_with("x-"),
                    "unexpected path-item key {method:?} at {path}"
                );
            }
        }
        assert!(document["paths"]["/metrics"]["get"].is_object());
        for path in [
            "/api/v1/cluster/status",
            "/api/v1/cluster/nodes",
            "/api/v1/cluster/join-token",
            "/api/v1/cluster/join",
            "/api/v1/services",
            "/api/v1/services/{id}",
            "/api/v1/services/{id}/scale",
            "/api/v1/stacks",
            "/api/v1/stacks/{name}",
            "/api/v1/proxy/routes",
            "/api/v1/health",
            "/api-docs/openapi.json",
            "/swagger-ui",
        ] {
            assert!(document["paths"][path].is_object(), "missing {path}");
        }
    }

    #[test]
    fn checked_in_docs_copy_matches_the_runtime_specification() {
        const STATIC_DOCS_OPENAPI_JSON: &str = include_str!("../../../docs/api/openapi.json");
        assert_eq!(OPENAPI_JSON, STATIC_DOCS_OPENAPI_JSON);
    }

    #[test]
    fn swagger_ui_loads_the_local_openapi_document() {
        assert!(SWAGGER_UI_HTML.contains("/swagger-ui/swagger-ui-bundle.js"));
        assert!(SWAGGER_UI_HTML.contains("/api-docs/openapi.json"));
    }

    #[tokio::test]
    async fn api_serves_the_openapi_document_and_swagger_page() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let state = crate::init_cluster("docs", "node", "127.0.0.1:7443", None);
        let app = crate::api_routes().with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
        });

        for (path, expected_content) in [
            ("/api-docs/openapi.json", "\"openapi\": \"3.0.3\""),
            ("/swagger-ui", "SwaggerUIBundle"),
            ("/swagger-ui/swagger-ui-bundle.js", "SwaggerUIBundle"),
            ("/swagger-ui/swagger-ui.css", ".swagger-ui"),
        ] {
            let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
            stream
                .write_all(
                    format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                )
                .await
                .unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            assert!(
                response.starts_with("HTTP/1.1 200"),
                "unexpected response for {path}"
            );
            assert!(
                response.contains(expected_content),
                "missing content for {path}"
            );
        }

        let _ = shutdown_tx.send(());
        server.await.unwrap();
    }
}
