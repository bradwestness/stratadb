//! Decode names and continuations without buffering skipped XML events.

use quick_xml::events::{BytesRef, BytesStart, Event};
use quick_xml::{DeError, Reader, escape::resolve_xml_entity};
use strata_substrate::{ChildObjectPage, ObjectPath};

use super::ListPageError;

const MAX_DEPTH: usize = 64;

pub(super) fn page(
    bytes: &[u8],
    prefix: &ObjectPath,
    max_entries: usize,
) -> Result<ChildObjectPage, ListPageError> {
    let mut xml = Xml {
        reader: Reader::from_reader(bytes),
        depth: 0,
    };
    let mut entries = Entries {
        prefix,
        remaining: max_entries,
        paths: Vec::new(),
    };
    let root = xml
        .child()?
        .ok_or_else(|| invalid("missing listing root"))?;
    let continuation = match root.name().as_ref() {
        #[cfg(any(feature = "s3", feature = "gcs"))]
        b"ListBucketResult" => s3_page(&mut xml, &root, &mut entries)?,
        #[cfg(feature = "azure")]
        b"EnumerationResults" => azure_page(&mut xml, &root, &mut entries)?,
        _ => return Err(invalid("unexpected listing root")),
    };
    Ok(ChildObjectPage {
        paths: entries.paths,
        continuation,
    })
}

struct Entries<'a> {
    prefix: &'a ObjectPath,
    remaining: usize,
    paths: Vec<ObjectPath>,
}

impl Entries<'_> {
    fn count(&mut self) -> Result<(), ListPageError> {
        self.remaining = self
            .remaining
            .checked_sub(1)
            .ok_or(ListPageError::PageEntries)?;
        Ok(())
    }

    fn push(&mut self, name: String) {
        if let Ok(path) = ObjectPath::parse(name)
            && path.is_direct_child_of(self.prefix)
        {
            self.paths.push(path);
        }
    }
}

#[cfg(any(feature = "s3", feature = "gcs"))]
fn s3_page(
    xml: &mut Xml<'_>,
    root: &Tag<'_>,
    entries: &mut Entries<'_>,
) -> Result<Option<String>, ListPageError> {
    let mut continuation = None;
    let mut truncated = None;
    xml.children(root, |xml, tag| match tag.name().as_ref() {
        b"Contents" => {
            entries.count()?;
            let name = xml
                .field(tag, b"Key", true)?
                .ok_or_else(|| invalid("missing object key"))?;
            entries.push(name);
            Ok(())
        }
        b"CommonPrefixes" => {
            entries.count()?;
            xml.skip(tag)
        }
        b"IsTruncated" => set_once(&mut truncated, xml.text(tag, false)?),
        b"NextContinuationToken" => set_once(&mut continuation, xml.text(tag, false)?),
        _ => xml.skip(tag),
    })?;
    let continuation = continuation.filter(|token| !token.is_empty());
    match truncated.as_deref() {
        Some("true" | "1") if continuation.is_none() => Err(ListPageError::MissingContinuation),
        None | Some("true" | "1" | "false" | "0") => Ok(continuation),
        Some(_) => Err(invalid("invalid truncation flag")),
    }
}

#[cfg(feature = "azure")]
fn azure_page(
    xml: &mut Xml<'_>,
    root: &Tag<'_>,
    entries: &mut Entries<'_>,
) -> Result<Option<String>, ListPageError> {
    let mut continuation = None;
    let mut seen_blobs = false;
    xml.children(root, |xml, tag| match tag.name().as_ref() {
        b"Blobs" if !seen_blobs => {
            seen_blobs = true;
            xml.children(tag, |xml, entry| azure_entry(xml, entry, entries))
        }
        b"Blobs" => Err(invalid("duplicate blob container")),
        b"NextMarker" => set_once(&mut continuation, xml.text(tag, false)?),
        _ => xml.skip(tag),
    })?;
    if !seen_blobs {
        return Err(invalid("missing blob container"));
    }
    Ok(continuation.filter(|token| !token.is_empty()))
}

#[cfg(feature = "azure")]
fn azure_entry(
    xml: &mut Xml<'_>,
    entry: &Tag<'_>,
    entries: &mut Entries<'_>,
) -> Result<(), ListPageError> {
    match entry.name().as_ref() {
        b"BlobPrefix" => {
            entries.count()?;
            xml.skip(entry)
        }
        b"Blob" => {
            entries.count()?;
            let mut name = None;
            let mut resource_type = None;
            xml.children(entry, |xml, tag| match tag.name().as_ref() {
                b"Name" => set_once(&mut name, xml.text(tag, false)?),
                b"Properties" => {
                    resource_type = xml.field(tag, b"ResourceType", false)?;
                    Ok(())
                }
                _ => xml.skip(tag),
            })?;
            let name = name.ok_or_else(|| invalid("missing blob name"))?;
            if resource_type.as_deref() != Some("directory") {
                entries.push(name);
            }
            Ok(())
        }
        _ => xml.skip(entry),
    }
}

fn set_once(slot: &mut Option<String>, value: String) -> Result<(), ListPageError> {
    if slot.is_some() {
        return Err(invalid("duplicate listing field"));
    }
    *slot = Some(value);
    Ok(())
}

fn invalid(message: &str) -> ListPageError {
    DeError::Custom(message.into()).into()
}

struct Tag<'a> {
    start: BytesStart<'a>,
    empty: bool,
}

impl Tag<'_> {
    fn name(&self) -> quick_xml::name::LocalName<'_> {
        self.start.local_name()
    }
}

struct Xml<'a> {
    reader: Reader<&'a [u8]>,
    depth: usize,
}

impl<'a> Xml<'a> {
    fn read(&mut self) -> Result<Event<'a>, ListPageError> {
        let event = self.reader.read_event().map_err(DeError::from)?;
        match event {
            Event::Start(_) => {
                self.depth += 1;
                if self.depth > MAX_DEPTH {
                    return Err(ListPageError::XmlDepth);
                }
            }
            Event::End(_) => self.depth -= 1,
            Event::Eof if self.depth != 0 => return Err(DeError::UnexpectedEof.into()),
            _ => {}
        }
        Ok(event)
    }

    fn child(&mut self) -> Result<Option<Tag<'a>>, ListPageError> {
        loop {
            let (tag, empty) = match self.read()? {
                Event::Start(tag) => (tag, false),
                Event::Empty(tag) => (tag, true),
                Event::End(_) | Event::Eof => return Ok(None),
                _ => continue,
            };
            return Ok(Some(Tag { start: tag, empty }));
        }
    }

    fn children(
        &mut self,
        parent: &Tag<'_>,
        mut visit: impl FnMut(&mut Self, &Tag<'a>) -> Result<(), ListPageError>,
    ) -> Result<(), ListPageError> {
        if !parent.empty {
            while let Some(tag) = self.child()? {
                visit(self, &tag)?;
            }
        }
        Ok(())
    }

    fn skip(&mut self, tag: &Tag<'_>) -> Result<(), ListPageError> {
        if !tag.empty {
            let depth = self.depth;
            while self.depth >= depth {
                self.read()?;
            }
        }
        Ok(())
    }

    fn field(
        &mut self,
        parent: &Tag<'_>,
        name: &[u8],
        skip_invalid_name: bool,
    ) -> Result<Option<String>, ListPageError> {
        let mut value = None;
        self.children(parent, |xml, tag| {
            if tag.name().as_ref() == name {
                set_once(&mut value, xml.text(tag, skip_invalid_name)?)
            } else {
                xml.skip(tag)
            }
        })?;
        Ok(value)
    }

    fn text(&mut self, tag: &Tag<'_>, skip_invalid_name: bool) -> Result<String, ListPageError> {
        let mut value = String::new();
        if tag.empty {
            return Ok(value);
        }
        loop {
            match self.read()? {
                Event::Text(text) => value.push_str(&text.xml10_content().map_err(DeError::from)?),
                Event::CData(text) => value.push_str(&text.xml10_content().map_err(DeError::from)?),
                Event::GeneralRef(reference) => {
                    append_reference(&mut value, &reference, skip_invalid_name)?;
                }
                Event::End(_) => return Ok(value),
                Event::Comment(_) | Event::PI(_) => {}
                _ => return Err(invalid("expected listing field text")),
            }
        }
    }
}

fn append_reference(
    value: &mut String,
    reference: &BytesRef<'_>,
    skip_invalid_name: bool,
) -> Result<(), ListPageError> {
    match reference.resolve_char_ref() {
        Ok(Some(character)) => value.push(character),
        Ok(None) => {
            let entity = reference.decode().map_err(DeError::from)?;
            value.push_str(
                resolve_xml_entity(&entity).ok_or_else(|| invalid("unknown XML entity"))?,
            );
        }
        // Some gateways emit invalid numeric references in object keys.
        // Mark the key with a character ObjectPath rejects.
        Err(_) if skip_invalid_name => value.push('!'),
        Err(error) => return Err(DeError::from(error).into()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(xml: &str, limit: usize) -> Result<ChildObjectPage, ListPageError> {
        page(
            xml.as_bytes(),
            &ObjectPath::parse("catalogs/node").unwrap(),
            limit,
        )
    }

    #[cfg(any(feature = "s3", feature = "gcs"))]
    #[test]
    fn s3_counts_prefixes_and_objects_before_decoding_an_excess_entry() {
        let xml = "<ListBucketResult><CommonPrefixes/><Contents><Key>";
        assert!(matches!(decode(xml, 1), Err(ListPageError::PageEntries)));
    }

    #[cfg(feature = "azure")]
    #[test]
    fn azure_counts_prefixes_and_objects_before_decoding_an_excess_entry() {
        let xml = "<EnumerationResults><Blobs><BlobPrefix/><Blob><Name>";
        assert!(matches!(decode(xml, 1), Err(ListPageError::PageEntries)));
    }

    #[cfg(any(feature = "s3", feature = "gcs"))]
    #[test]
    fn ignores_nested_entry_tags_and_unused_metadata() {
        let metadata = "<Ignored><Contents/><CommonPrefixes/></Ignored>".repeat(10_000);
        let xml = format!(
            "<ListBucketResult><IsTruncated>true</IsTruncated>\
             <Contents><Key>catalogs/node/a</Key></Contents>{metadata}\
             <NextContinuationToken>next+page&amp;more=</NextContinuationToken>\
             <Contents><Key>catalogs/node/b</Key></Contents></ListBucketResult>"
        );
        let page = decode(&xml, 2).unwrap();
        assert_eq!(page.paths[0].as_str(), "catalogs/node/a");
        assert_eq!(page.paths[1].as_str(), "catalogs/node/b");
        assert_eq!(page.continuation.as_deref(), Some("next+page&more="));
    }

    #[cfg(any(feature = "s3", feature = "gcs"))]
    #[test]
    fn bounds_nesting_even_in_ignored_metadata() {
        let xml = format!("<ListBucketResult>{}", "<Ignored>".repeat(MAX_DEPTH));
        assert!(matches!(decode(&xml, 1), Err(ListPageError::XmlDepth)));
    }
}
