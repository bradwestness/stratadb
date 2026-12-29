//! Inline Lucide SVG icons for the MASH catalog UI (zero Unicode/emoji UI glyphs).

use maud::{Html, html};

fn svg_icon(inner: &'static str) -> Html {
    html! {
        svg xmlns="http://www.w3.org/2000/svg" width="16" height="16" viewBox="0 0 24 24"
            fill="none" stroke="currentColor" stroke-width="2"
            stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"
            style="vertical-align: -0.15em; margin-right: 0.35rem;" {
            (Html::from_already_escaped_const(inner))
        }
    }
}

#[must_use]
pub fn layers() -> Html {
    svg_icon(
        r#"<path d="m12.83 2.18a2 2 0 0 0-1.66 0L2.6 6.08a1 1 0 0 0 0 1.83l8.58 3.91a2 2 0 0 0 1.66 0l8.58-3.9a1 1 0 0 0 0-1.83Z"/><path d="m22 17.65-9.17 4.16a2 2 0 0 1-1.66 0L2 17.65"/><path d="m22 12.65-9.17 4.16a2 2 0 0 1-1.66 0L2 12.65"/>"#,
    )
}

#[must_use]
pub fn search() -> Html {
    svg_icon(r#"<circle cx="11" cy="11" r="8"/><path d="m21 21-4.3-4.3"/>"#)
}

#[must_use]
pub fn package() -> Html {
    svg_icon(
        r#"<path d="m7.5 4.27 9 5.15"/><path d="M21 8a2 2 0 0 0-1-1.73l-7-4a2 2 0 0 0-2 0l-7 4A2 2 0 0 0 3 8v8a2 2 0 0 0 1 1.73l7 4a2 2 0 0 0 2 0l7-4A2 2 0 0 0 21 16Z"/><path d="m3.3 7 8.7 5 8.7-5"/><path d="M12 22V12"/>"#,
    )
}

#[must_use]
pub fn bookmark() -> Html {
    svg_icon(r#"<path d="m19 21-7-4-7 4V5a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2v16z"/>"#)
}

#[must_use]
pub fn bell() -> Html {
    svg_icon(
        r#"<path d="M6 8a6 6 0 0 1 12 0c0 7 3 9 3 9H3s3-2 3-9"/><path d="M10.3 21a1.94 1.94 0 0 0 3.4 0"/>"#,
    )
}

#[must_use]
pub fn trash() -> Html {
    svg_icon(
        r#"<path d="M3 6h18"/><path d="M19 6v14c0 1-1 2-2 2H7c-1 0-2-1-2-2V6"/><path d="M8 6V4c0-1 1-2 2-2h4c1 0 2 1 2 2v2"/>"#,
    )
}

#[must_use]
pub fn plus() -> Html {
    svg_icon(r#"<path d="M5 12h14"/><path d="M12 5v14"/>"#)
}

#[must_use]
pub fn external_link() -> Html {
    svg_icon(
        r#"<path d="M15 3h6v6"/><path d="M10 14 21 3"/><path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6"/>"#,
    )
}

#[must_use]
pub fn alert_triangle() -> Html {
    svg_icon(
        r#"<path d="m21.73 18-8-14a2 2 0 0 0-3.48 0l-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.73-3Z"/><path d="M12 9v4"/><path d="M12 17h.01"/>"#,
    )
}
