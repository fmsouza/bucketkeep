//! A small, bounded XML tree for S3's wire format, read with `quick-xml`.
//!
//! Hostile-input posture: no DTD (`<!DOCTYPE` is rejected, so no external or recursive entities),
//! only the five predefined entities and numeric character references, nesting capped at
//! [`MAX_DEPTH`], documents capped at [`MAX_BYTES`], and no panics. Namespace prefixes are
//! dropped from element names, which is all S3 documents need.

use quick_xml::XmlVersion;
use quick_xml::escape::{escape, partial_escape, resolve_predefined_entity};
use quick_xml::events::{BytesRef, BytesStart, Event};
use quick_xml::reader::Reader;

use crate::{Error, Result};

/// Deepest element nesting accepted.
pub const MAX_DEPTH: usize = 64;
/// Largest document accepted (S3 documents are far smaller; ListObjects pages are ~1 MiB).
pub const MAX_BYTES: usize = 16 * 1024 * 1024;

/// A child of an element.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Node {
    /// A nested element.
    Element(Element),
    /// Character data (entities already decoded).
    Text(String),
}

/// An XML element with its local name (prefix stripped), attributes and children.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Element {
    /// Local name.
    pub name: String,
    /// Attributes in document order.
    pub attrs: Vec<(String, String)>,
    /// Children in document order.
    pub children: Vec<Node>,
}

impl Element {
    /// An empty element.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            attrs: Vec::new(),
            children: Vec::new(),
        }
    }

    /// `<name>text</name>`.
    pub fn text_node(name: impl Into<String>, text: impl Into<String>) -> Self {
        let text = text.into();
        let mut el = Self::new(name);
        if !text.is_empty() {
            el.children.push(Node::Text(text));
        }
        el
    }

    /// Builder: add an attribute.
    #[must_use]
    pub fn with_attr(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.attrs.push((name.into(), value.into()));
        self
    }

    /// Builder: add a child element.
    #[must_use]
    pub fn with_child(mut self, child: Element) -> Self {
        self.children.push(Node::Element(child));
        self
    }

    /// Add a child element.
    pub fn push(&mut self, child: Element) {
        self.children.push(Node::Element(child));
    }

    /// Attribute value by name.
    pub fn attr(&self, name: &str) -> Option<&str> {
        self.attrs
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// Child elements.
    pub fn elements(&self) -> impl Iterator<Item = &Element> {
        self.children.iter().filter_map(|n| match n {
            Node::Element(e) => Some(e),
            Node::Text(_) => None,
        })
    }

    /// First child element named `name`.
    pub fn child(&self, name: &str) -> Option<&Element> {
        self.elements().find(|e| e.name == name)
    }

    /// Every child element named `name`.
    pub fn children_named<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a Element> + 'a {
        self.elements().filter(move |e| e.name == name)
    }

    /// Concatenated text content of this element (direct text children only).
    pub fn text(&self) -> String {
        self.children
            .iter()
            .filter_map(|n| match n {
                Node::Text(t) => Some(t.as_str()),
                Node::Element(_) => None,
            })
            .collect()
    }

    /// Text of the first child named `name`.
    pub fn child_text(&self, name: &str) -> Option<String> {
        self.child(name).map(Element::text)
    }

    /// Serialize with an XML declaration.
    pub fn to_xml(&self) -> String {
        let mut out = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
        write_element(self, &mut out);
        out
    }
}

fn escape_into(text: &str, out: &mut String, attr: bool) {
    let escaped = if attr {
        escape(text)
    } else {
        partial_escape(text)
    };
    for c in escaped.chars() {
        match c {
            '\r' => out.push_str("&#13;"),
            '\n' if attr => out.push_str("&#10;"),
            '\t' if attr => out.push_str("&#9;"),
            c => out.push(c),
        }
    }
}

fn write_element(el: &Element, out: &mut String) {
    out.push('<');
    out.push_str(&el.name);
    for (k, v) in &el.attrs {
        out.push(' ');
        out.push_str(k);
        out.push_str("=\"");
        escape_into(v, out, true);
        out.push('"');
    }
    if el.children.is_empty() {
        out.push_str("/>");
        return;
    }
    out.push('>');
    for child in &el.children {
        match child {
            Node::Element(e) => write_element(e, out),
            Node::Text(t) => escape_into(t, out, false),
        }
    }
    out.push_str("</");
    out.push_str(&el.name);
    out.push('>');
}

fn fail(why: impl std::fmt::Display) -> Error {
    Error::parse("xml", why.to_string())
}

fn open(start: &BytesStart<'_>) -> Result<Element> {
    let mut el = Element::new(start.local_name().as_ref());
    for attr in start.attributes() {
        let attr = attr.map_err(fail)?;
        let key: &str = attr.key.as_ref();
        let value = attr
            .normalized_value(XmlVersion::Implicit1_0)
            .map_err(fail)?;
        el.attrs.push((key.to_string(), value.into_owned()));
    }
    Ok(el)
}

fn push_text(stack: &mut [Element], text: &str) -> Result<()> {
    let Some(el) = stack.last_mut() else {
        if text.trim().is_empty() {
            return Ok(());
        }
        return Err(fail("text outside the root element"));
    };
    if let Some(Node::Text(last)) = el.children.last_mut() {
        last.push_str(text);
    } else if !text.is_empty() {
        el.children.push(Node::Text(text.to_string()));
    }
    Ok(())
}

fn close(stack: &mut [Element], root: &mut Option<Element>, el: Element) {
    match stack.last_mut() {
        Some(parent) => parent.children.push(Node::Element(el)),
        None => *root = Some(el),
    }
}

fn entity(reference: &BytesRef<'_>) -> Result<String> {
    if let Some(c) = reference.resolve_char_ref().map_err(fail)? {
        return Ok(c.to_string());
    }
    resolve_predefined_entity(reference)
        .map(str::to_string)
        .ok_or_else(|| fail(format!("unknown entity &{};", &**reference)))
}

/// Parse a document and return its root element.
pub fn parse(doc: &[u8]) -> Result<Element> {
    if doc.len() > MAX_BYTES {
        return Err(fail("document too large"));
    }
    let text = std::str::from_utf8(doc).map_err(|_| fail("not utf-8"))?;
    let mut reader = Reader::from_str(text);
    let mut stack: Vec<Element> = Vec::new();
    let mut root: Option<Element> = None;
    loop {
        let event = reader.read_event().map_err(fail)?;
        let is_start = matches!(event, Event::Start(_) | Event::Empty(_));
        if is_start && stack.is_empty() && root.is_some() {
            return Err(fail("content after the root element"));
        }
        if is_start && stack.len() >= MAX_DEPTH {
            return Err(fail("elements nested too deeply"));
        }
        match event {
            Event::Start(start) => stack.push(open(&start)?),
            Event::Empty(start) => {
                let el = open(&start)?;
                close(&mut stack, &mut root, el);
            }
            Event::End(_) => {
                let el = stack.pop().ok_or_else(|| fail("unexpected end tag"))?;
                close(&mut stack, &mut root, el);
            }
            Event::Text(t) => push_text(&mut stack, &t.xml10_content())?,
            Event::CData(c) => {
                if stack.is_empty() {
                    return Err(fail("cdata outside the root element"));
                }
                push_text(&mut stack, &c.xml10_content())?;
            }
            Event::GeneralRef(reference) => {
                if stack.is_empty() {
                    return Err(fail("reference outside the root element"));
                }
                push_text(&mut stack, &entity(&reference)?)?;
            }
            Event::DocType(_) => return Err(fail("document type declarations are not accepted")),
            Event::Decl(_) | Event::PI(_) | Event::Comment(_) => {}
            Event::Eof => break,
        }
    }
    if !stack.is_empty() {
        return Err(fail("unclosed element"));
    }
    root.ok_or_else(|| fail("expected the root element"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIST: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>bucket</Name>
  <IsTruncated>true</IsTruncated>
  <Contents><Key>a &amp; b.txt</Key><Size>12</Size></Contents>
  <Contents><Key>c.txt</Key><Size>0</Size></Contents>
  <!-- a comment -->
  <NextContinuationToken>tok</NextContinuationToken>
</ListBucketResult>"#;

    #[test]
    fn reads_listing_when_document_is_s3_list_result() {
        // Arrange / Act
        let root = parse(LIST.as_bytes()).unwrap();
        // Assert
        assert_eq!(root.name, "ListBucketResult");
        assert_eq!(root.child_text("Name").as_deref(), Some("bucket"));
        let keys: Vec<String> = root
            .children_named("Contents")
            .filter_map(|c| c.child_text("Key"))
            .collect();
        assert_eq!(keys, ["a & b.txt", "c.txt"]);
        assert_eq!(
            root.attr("xmlns"),
            Some("http://s3.amazonaws.com/doc/2006-03-01/")
        );
    }

    #[test]
    fn decodes_entities_when_text_uses_predefined_and_numeric_refs() {
        // Arrange
        let doc = b"<a>&amp;&lt;&gt;&quot;&apos;&#x41;&#65;&#x1F600;</a>";
        // Act
        let root = parse(doc).unwrap();
        // Assert
        assert_eq!(root.text(), "&<>\"'AA😀");
    }

    #[test]
    fn keeps_cdata_verbatim_when_section_contains_markup() {
        // Arrange
        let doc = b"<a><![CDATA[<b>&amp;</b>]]></a>";
        // Act
        let root = parse(doc).unwrap();
        // Assert
        assert_eq!(root.text(), "<b>&amp;</b>");
    }

    #[test]
    fn strips_prefix_when_element_is_namespaced() {
        // Arrange
        let doc = br#"<s3:Error xmlns:s3="x"><s3:Code>NoSuchKey</s3:Code><Empty/></s3:Error>"#;
        // Act
        let root = parse(doc).unwrap();
        // Assert
        assert_eq!(root.name, "Error");
        assert_eq!(root.child_text("Code").as_deref(), Some("NoSuchKey"));
        assert_eq!(root.child_text("Empty").as_deref(), Some(""));
    }

    #[test]
    fn rejects_document_when_it_declares_a_doctype() {
        // Arrange
        let doc = br#"<?xml version="1.0"?><!DOCTYPE a [<!ENTITY x "y">]><a>&x;</a>"#;
        // Act
        let result = parse(doc);
        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn rejects_document_when_it_is_malformed() {
        // Arrange
        let bad: [&[u8]; 9] = [
            b"",
            b"<a>",
            b"<a></b>",
            b"<a>&unknown;</a>",
            b"<a>&#xD800;</a>",
            b"<a b=c/>",
            b"<a></a><b></b>",
            b"text",
            b"<a>\xff</a>",
        ];
        // Act / Assert
        for doc in bad {
            assert!(
                parse(doc).is_err(),
                "accepted {:?}",
                String::from_utf8_lossy(doc)
            );
        }
    }

    #[test]
    fn rejects_document_when_nesting_exceeds_max_depth() {
        // Arrange
        let doc = "<a>".repeat(MAX_DEPTH + 1) + &"</a>".repeat(MAX_DEPTH + 1);
        // Act
        let result = parse(doc.as_bytes());
        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn never_panics_when_input_is_truncated_at_every_byte() {
        // Arrange
        let doc = LIST.as_bytes();
        // Act / Assert
        for end in 0..doc.len() {
            let _ = parse(&doc[..end]);
        }
        assert!(parse(doc).is_ok());
    }

    #[test]
    fn escapes_text_and_attributes_when_writing() {
        // Arrange
        let el = Element::new("Delete")
            .with_attr("xmlns", "a\"b")
            .with_child(Element::new("Object").with_child(Element::text_node("Key", "<x&y>")))
            .with_child(Element::text_node("Quiet", "true"));
        // Act
        let xml = el.to_xml();
        // Assert
        assert_eq!(
            xml,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Delete xmlns=\"a&quot;b\"><Object><Key>&lt;x&amp;y&gt;</Key></Object><Quiet>true</Quiet></Delete>"
        );
        assert_eq!(parse(xml.as_bytes()).unwrap(), el);
    }
}
