//! XML bucket listing for the GCS wire test server.
//! <https://docs.cloud.google.com/storage/docs/xml-api/get-bucket-list>

use std::fmt::Write;
use std::sync::{Arc, Mutex};

use super::{
    BucketState, LAST_MODIFIED_ISO, StoredObject, build_response, percent_decode, xml_escape,
};

struct ListQuery {
    prefix: String,
    delimiter: Option<String>,
    start_after: Option<String>,
    continuation: Option<String>,
    max_keys: usize,
}

impl ListQuery {
    fn parse(raw_query: &str) -> Self {
        let mut query = Self {
            prefix: String::new(),
            delimiter: None,
            start_after: None,
            continuation: None,
            max_keys: 1000,
        };
        for (key, value) in raw_query.split('&').filter_map(|pair| pair.split_once('=')) {
            let value = percent_decode(value, true);
            match percent_decode(key, true).as_str() {
                "prefix" => query.prefix = value,
                "delimiter" if !value.is_empty() => query.delimiter = Some(value),
                "start-after" => query.start_after = Some(value),
                "continuation-token" => query.continuation = Some(value),
                "max-keys" => {
                    query.max_keys = value.parse::<usize>().unwrap_or(1000).clamp(1, 1000);
                }
                _ => {}
            }
        }
        query
    }

    fn page<'a>(&self, state: &'a BucketState) -> Vec<ListItem<'a>> {
        let after = self.continuation.as_deref().or(self.start_after.as_deref());
        let mut listed: Vec<ListItem<'_>> = Vec::new();
        for (key, object) in &state.objects {
            if let Some(item) = self.item(key, object)
                && after.is_none_or(|after| item.path() > after)
                && listed.last().is_none_or(|last| last.path() != item.path())
            {
                listed.push(item);
                if listed.len() > self.max_keys {
                    break;
                }
            }
        }
        listed
    }

    fn item<'a>(&self, key: &'a str, object: &'a StoredObject) -> Option<ListItem<'a>> {
        let relative = key.strip_prefix(&self.prefix)?;
        if let Some(delimiter) = &self.delimiter
            && let Some(index) = relative.find(delimiter)
        {
            let end = self.prefix.len() + index + delimiter.len();
            return Some(ListItem::Prefix(&key[..end]));
        }
        Some(ListItem::Object(key, object))
    }
}

enum ListItem<'a> {
    Prefix(&'a str),
    Object(&'a str, &'a StoredObject),
}

impl ListItem<'_> {
    fn path(&self) -> &str {
        match self {
            Self::Prefix(path) | Self::Object(path, _) => path,
        }
    }

    fn write_xml(&self, xml: &mut String) {
        let path = xml_escape(self.path());
        match self {
            Self::Prefix(_) => write!(
                xml,
                "<CommonPrefixes><Prefix>{path}</Prefix></CommonPrefixes>"
            )
            .unwrap(),
            Self::Object(_, object) => {
                let etag = xml_escape(&object.etag);
                let size = object.body.len();
                write!(xml, "<Contents><Key>{path}</Key><LastModified>{LAST_MODIFIED_ISO}</LastModified><ETag>{etag}</ETag><Size>{size}</Size></Contents>").unwrap();
            }
        }
    }
}

pub(super) fn handle_list(raw_query: &str, state: &Arc<Mutex<BucketState>>) -> Vec<u8> {
    let query = ListQuery::parse(raw_query);
    let guard = state.lock().expect("lock bucket state");
    let entries = query.page(&guard);
    let truncated = entries.len() > query.max_keys;
    let entries = &entries[..entries.len().min(query.max_keys)];
    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><IsTruncated>{truncated}</IsTruncated>"
    );
    for item in entries {
        item.write_xml(&mut xml);
    }
    if truncated && let Some(last) = entries.last() {
        let continuation = xml_escape(last.path());
        write!(
            xml,
            "<NextContinuationToken>{continuation}</NextContinuationToken>"
        )
        .unwrap();
    }
    xml.push_str("</ListBucketResult>");
    build_response(
        "200 OK",
        &[("Content-Type", "application/xml")],
        xml.as_bytes(),
    )
}
