use anyhow::Result;
use axum::{
    Json,
    extract::{Path, Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use minijinja::{Value as TemplateValue, context};
use serde_json::{Value, json};
use wiki_language::{SpellSample, casefold};
use wiki_storage::{Document, DocumentSourceMissing, WikiDb, normalize_newlines, parse_tags};

use crate::{
    client::{Submission, ValidationIssue, tag_warning, title_warning, validate},
    settings::{self, FONTS, Settings},
    web::{
        App, OBJECT_REQUIRED, Params, Shared, doc_url, form, json_object, markdown_html, page,
        redirect, status_page, work,
    },
};

fn query(request: &Request) -> Params {
    Params::from_url(request.uri().query().unwrap_or_default())
}

pub async fn index(State(state): State<Shared>, request: Request) -> Response {
    let query = query(&request);
    work(state, move |app| {
        app.store.read(|db| {
            Ok(page(app.render(
                db,
                "index.html",
                "index",
                &query,
                context! { docs => db.list_docs(Some(100), 0)? },
            )?))
        })
    })
    .await
}

pub async fn settings_get(State(state): State<Shared>, request: Request) -> Response {
    handle_settings(state, query(&request), None).await
}

pub async fn settings_post(State(state): State<Shared>, request: Request) -> Response {
    let (query, data) = match form(&state, request).await {
        Ok(values) => values,
        Err(response) => return response,
    };
    handle_settings(state, query, Some(data)).await
}

async fn handle_settings(state: Shared, query: Params, form: Option<Params>) -> Response {
    work(state, move |app| app.store.read(|db| {
        let current = settings::read(&db.data_dir);
        let mut form_port = current.port.to_string();
        let mut custom_name = current.custom_name().unwrap_or_default().to_owned();
        let mut form_font = if current.custom_name().is_some() { "custom".into() } else { current.browser_font };
        let mut error = None;
        if let Some(form) = form {
            form_port = form.get("port").trim().to_owned();
            form_font = casefold(form.get("browser_font").trim());
            custom_name = form.get("browser_font_custom").trim().to_owned();
            error = Some(match (settings::port(&form_port), settings::form_font(&form_font, &custom_name)) {
                (None, _) => "포트 번호는 1에서 65535 사이의 숫자로 입력해 주세요.",
                (_, None) => "글꼴은 목록에서 선택하거나 안전한 설치 글꼴 이름을 입력해 주세요.",
                (Some(port), Some(browser_font)) => match settings::write(&db.data_dir, &Settings { port, browser_font }) {
                    Ok(()) => return Ok(redirect(if port == current.port {
                        "/settings?saved=1&restart_required=0"
                    } else {
                        "/settings?saved=1&restart_required=1"
                    })),
                    Err(_) => "설정 파일을 저장하지 못했습니다. 파일 권한과 사용 중인 프로그램을 확인해 주세요.",
                },
            });
        }
        let fonts = FONTS.iter().map(|(key, label, css)| json!({ "key":key, "label":label, "css":css })).collect::<Vec<_>>();
        Ok(page(app.render(db, "settings.html", "settings", &query, context! {
            browser_font_options => fonts,
            form_port, form_browser_font => form_font, form_browser_font_custom => custom_name,
            error, saved => query.get("saved") == "1", restart_required => query.get("restart_required") == "1",
        })?))
    })).await
}

pub async fn view(
    State(state): State<Shared>,
    Path(slug): Path<String>,
    request: Request,
) -> Response {
    let query = query(&request);
    work(state, move |app| {
        app.store.read(|db| {
            let Some(doc) = db.fetch_doc(&slug)? else {
                let html = app.render(
                    db,
                    "not_found.html",
                    "view_doc",
                    &query,
                    context! { requested => slug },
                )?;
                return Ok((StatusCode::NOT_FOUND, page(html)).into_response());
            };
            let Some(content) = db.read_document_if_exists(&doc.slug)? else {
                return Ok(source_missing());
            };
            let rendered = TemplateValue::from_safe_string(markdown_html(db, &content));
            let backlinks = db.find_backlinks(&doc.slug)?;
            Ok(page(app.render(
                db,
                "view.html",
                "view_doc",
                &query,
                context! { doc, content, rendered, backlinks },
            )?))
        })
    })
    .await
}

#[derive(Default)]
struct Editor<'a> {
    title: &'a str,
    slug: &'a str,
    content: &'a str,
    tags: &'a [String],
    original: Option<&'a Document>,
    issue: Option<&'a ValidationIssue>,
    ignore_tag_warning: bool,
    suggest: bool,
}

impl Editor<'_> {
    fn render(self, app: &App, db: &WikiDb, query: &Params) -> Result<Response> {
        let is_new = self.original.is_none();
        let (error, tag, spell, samples): (_, _, _, &[SpellSample]) = match self.issue {
            Some(ValidationIssue::Input(_, message)) => (Some(*message), None, None, &[]),
            Some(ValidationIssue::Tags) => (None, Some(tag_warning()), None, &[]),
            Some(ValidationIssue::Spelling { warning, samples }) => {
                (None, None, Some(warning.as_str()), samples)
            }
            None => (None, None, None, &[]),
        };
        let title_for_suggestions = if self.title.is_empty() {
            self.original.map_or("", |doc| &doc.title)
        } else {
            self.title
        };
        let recommended_tags = if self.suggest {
            app.suggestions(
                db,
                title_for_suggestions,
                self.content,
                self.tags,
                self.slug,
            )?
        } else {
            Vec::new()
        };
        let doc = context! { title => self.title, slug => self.slug };
        let endpoint = if is_new { "new_doc" } else { "edit_doc" };
        let html = app.render(db, "edit.html", endpoint, query, context! {
            mode => if is_new { "new" } else { "edit" }, doc, content => self.content,
            tags_text => self.tags.join(", "), error, tag_warning => tag,
            title_warning => title_warning(self.title),
            ignore_tag_warning => is_new && spell.is_some() && self.ignore_tag_warning,
            show_ignore_tag_warning => tag.is_some(),
            spell_warning => spell, spellcheck_samples => samples, show_spellcheck_warning => spell.is_some(), recommended_tags,
        })?;
        Ok(page(html))
    }
}

pub async fn new_get(State(state): State<Shared>, request: Request) -> Response {
    let query = query(&request);
    work(state, move |app| {
        app.store.read(|db| {
            Editor {
                title: query.get("title").trim(),
                ..Editor::default()
            }
            .render(app, db, &query)
        })
    })
    .await
}

pub async fn new_post(State(state): State<Shared>, request: Request) -> Response {
    submit(state, None, request).await
}

pub async fn edit_get(
    State(state): State<Shared>,
    Path(slug): Path<String>,
    request: Request,
) -> Response {
    let query = query(&request);
    work(state, move |app| {
        app.store.read(|db| {
            let Some(doc) = db.fetch_doc(&slug)? else {
                return Ok(missing_route());
            };
            let Some(content) = db.read_document_if_exists(&doc.slug)? else {
                return Ok(source_missing());
            };
            Editor {
                title: &doc.title,
                slug: &doc.slug,
                content: &content,
                tags: &doc.tags,
                original: Some(&doc),
                suggest: true,
                ..Editor::default()
            }
            .render(app, db, &query)
        })
    })
    .await
}

pub async fn edit_post(
    State(state): State<Shared>,
    Path(slug): Path<String>,
    request: Request,
) -> Response {
    submit(state, Some(slug), request).await
}

async fn submit(state: Shared, slug: Option<String>, request: Request) -> Response {
    let (query, values) = match form(&state, request).await {
        Ok(values) => values,
        Err(response) => return response,
    };
    let input = Submission {
        title: values.get("title").to_owned(),
        content: values.get("content").to_owned(),
        tags: parse_tags(values.get("tags")),
        ignore_tag_warning: slug.is_none() && values.get("ignore_tag_warning") == "1",
        spellcheck_action: values.get("spellcheck_action").to_owned(),
    };
    work(state, move |app| {
        app.store.write(|db| {
            let original = if let Some(slug) = &slug {
                let Some(doc) = db.fetch_doc(slug)? else {
                    return Ok(missing_route());
                };
                Some(doc)
            } else {
                None
            };
            let result = validate(db, input, original.as_ref())?;
            let Submission {
                title,
                content,
                tags,
                ignore_tag_warning,
                ..
            } = result.submission;
            if result.issue.is_some() {
                return Editor {
                    title: &title,
                    slug: slug.as_deref().unwrap_or_default(),
                    content: &content,
                    tags: &tags,
                    original: original.as_ref(),
                    issue: result.issue.as_ref(),
                    ignore_tag_warning,
                    suggest: true,
                }
                .render(app, db, &query);
            }
            let saved = match original {
                Some(doc) => match db.update(&doc, &title, &content, &tags) {
                    Err(error) if error.is::<DocumentSourceMissing>() => {
                        return Ok(source_missing());
                    }
                    saved => saved?,
                },
                None => db.create(&title, &content, &tags)?,
            };
            Ok(redirect(&doc_url(&saved.slug)))
        })
    })
    .await
}

fn source_missing() -> Response {
    status_page(StatusCode::CONFLICT, &DocumentSourceMissing.to_string())
}

fn missing_route() -> Response {
    crate::web::status_page(
        StatusCode::NOT_FOUND,
        "The requested URL was not found on the server. If you entered the URL manually please check your spelling and try again.",
    )
}

pub async fn delete(State(state): State<Shared>, Path(slug): Path<String>) -> Response {
    work(state, move |app| {
        app.store.write(|db| {
            let Some(doc) = db.fetch_doc(&slug)? else {
                return Ok(missing_route());
            };
            db.delete(&doc)?;
            Ok(redirect("/"))
        })
    })
    .await
}

pub async fn tag(
    State(state): State<Shared>,
    Path(tag_name): Path<String>,
    request: Request,
) -> Response {
    let query = query(&request);
    work(state, move |app| {
        app.store.read(|db| {
            let docs = db.docs_by_tag(&tag_name)?;
            Ok(page(app.render(
                db,
                "tag.html",
                "docs_by_tag",
                &query,
                context! { tag_name, docs },
            )?))
        })
    })
    .await
}

pub async fn search(State(state): State<Shared>, request: Request) -> Response {
    let params = query(&request);
    work(state, move |app| {
        app.store.read(|db| {
            let query = params.get("q").trim();
            let (mut results, error) = db.search(query, 200)?;
            for result in &mut results {
                result.excerpt = result.html_excerpt().to_owned();
            }
            Ok(page(app.render(
                db,
                "search.html",
                "search",
                &params,
                context! { query, results, error },
            )?))
        })
    })
    .await
}

pub async fn table(State(state): State<Shared>, request: Request) -> Response {
    let query = query(&request);
    work(state, move |app| {
        app.store.read(|db| {
            Ok(page(app.render(
                db,
                "table_editor.html",
                "table_editor",
                &query,
                context! {},
            )?))
        })
    })
    .await
}

pub fn python_text(value: &Value) -> String {
    match value {
        Value::Null => "None".to_owned(),
        Value::Bool(true) => "True".to_owned(),
        Value::Bool(false) => "False".to_owned(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

pub async fn preview(State(state): State<Shared>, request: Request) -> Response {
    let Some(payload) = json_object(&state, request, usize::MAX).await else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error":OBJECT_REQUIRED })),
        )
            .into_response();
    };
    let content = payload.get("content").map(python_text).unwrap_or_default();
    work(state, move |app| {
        app.store.read(|db| {
            Ok(
                Json(json!({ "html":markdown_html(db, &normalize_newlines(&content)) }))
                    .into_response(),
            )
        })
    })
    .await
}
