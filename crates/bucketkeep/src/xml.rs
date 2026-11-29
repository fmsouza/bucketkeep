//! A small, bounded XML reader and writer for S3's wire format.
//!
//! Hostile-input posture: no DTD (`<!DOCTYPE` is rejected, so no external or recursive entities),
//! only the five predefined entities and numeric character references, nesting capped at
//! [`MAX_DEPTH`], documents capped at [`MAX_BYTES`], and no panics. Namespace prefixes are
//! dropped from element names, which is all S3 documents need.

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
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' if attr => out.push_str("&quot;"),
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

/// Parse a document and return its root element.
pub fn parse(doc: &[u8]) -> Result<Element> {
    if doc.len() > MAX_BYTES {
        return Err(Error::parse("xml", "document too large"));
    }
    let text = std::str::from_utf8(doc).map_err(|_| Error::parse("xml", "not utf-8"))?;
    let mut p = Parser { s: text, i: 0 };
    p.misc(true)?;
    if !p.rest().starts_with('<') {
        return Err(p.err("expected the root element"));
    }
    let root = p.element(1)?;
    p.misc(false)?;
    if p.i != p.s.len() {
        return Err(p.err("content after the root element"));
    }
    Ok(root)
}

struct Parser<'a> {
    s: &'a str,
    i: usize,
}

fn local(name: &str) -> &str {
    name.rsplit_once(':').map_or(name, |(_, l)| l)
}

fn is_name_char(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '_' | '-' | '.' | ':')
}

impl<'a> Parser<'a> {
    fn err(&self, why: &str) -> Error {
        Error::parse("xml", format!("{why} at byte {}", self.i))
    }

    fn rest(&self) -> &'a str {
        self.s.get(self.i..).unwrap_or("")
    }

    fn ws(&mut self) {
        let r = self.rest();
        self.i += r.len() - r.trim_start_matches([' ', '\t', '\r', '\n']).len();
    }

    fn skip_past(&mut self, end: &str) -> Result<()> {
        match self.rest().find(end) {
            Some(at) => {
                self.i += at + end.len();
                Ok(())
            }
            None => Err(self.err("unterminated construct")),
        }
    }

    /// Whitespace, comments and processing instructions around the root.
    fn misc(&mut self, prolog: bool) -> Result<()> {
        loop {
            self.ws();
            let r = self.rest();
            if r.starts_with("<?") {
                self.skip_past("?>")?;
            } else if r.starts_with("<!--") {
                self.skip_past("-->")?;
            } else if r.starts_with("<!") {
                let what = if prolog {
                    "DTDs are not accepted"
                } else {
                    "unexpected declaration"
                };
                return Err(self.err(what));
            } else {
                return Ok(());
            }
        }
    }

    fn name(&mut self) -> Result<&'a str> {
        let r = self.rest();
        let len = r.find(|c: char| !is_name_char(c)).unwrap_or(r.len());
        if len == 0 {
            return Err(self.err("expected a name"));
        }
        self.i += len;
        Ok(&r[..len])
    }

    fn element(&mut self, depth: usize) -> Result<Element> {
        if depth > MAX_DEPTH {
            return Err(self.err("nesting too deep"));
        }
        self.i += 1; // '<'
        let raw_name = self.name()?;
        let mut el = Element::new(local(raw_name));
        loop {
            self.ws();
            let r = self.rest();
            if let Some(after) = r.strip_prefix("/>") {
                self.i = self.s.len() - after.len();
                return Ok(el);
            }
            if r.starts_with('>') {
                self.i += 1;
                break;
            }
            let attr = self.name()?;
            self.ws();
            if !self.rest().starts_with('=') {
                return Err(self.err("expected = after attribute name"));
            }
            self.i += 1;
            self.ws();
            let quote = match self.rest().chars().next() {
                Some(q @ ('"' | '\'')) => q,
                _ => return Err(self.err("attribute value must be quoted")),
            };
            self.i += 1;
            let r = self.rest();
            let end = r
                .find(quote)
                .ok_or_else(|| self.err("unterminated attribute"))?;
            let value = decode_entities(&r[..end]).map_err(|why| self.err(why))?;
            self.i += end + 1;
            el.attrs.push((attr.to_string(), value));
        }
        let mut has_elements = false;
        loop {
            let r = self.rest();
            if r.is_empty() {
                return Err(self.err("unclosed element"));
            }
            if r.starts_with("</") {
                self.i += 2;
                let close = self.name()?;
                if close != raw_name {
                    return Err(self.err("mismatched closing tag"));
                }
                self.ws();
                if !self.rest().starts_with('>') {
                    return Err(self.err("expected >"));
                }
                self.i += 1;
                if has_elements {
                    el.children
                        .retain(|n| !matches!(n, Node::Text(t) if t.trim().is_empty()));
                }
                return Ok(el);
            }
            if r.starts_with("<!--") {
                self.skip_past("-->")?;
            } else if let Some(body) = r.strip_prefix("<![CDATA[") {
                let end = body
                    .find("]]>")
                    .ok_or_else(|| self.err("unterminated CDATA"))?;
                push_text(&mut el, body[..end].to_string());
                self.i += "<![CDATA[".len() + end + 3;
            } else if r.starts_with("<!") || r.starts_with("<?") {
                return Err(self.err("unexpected declaration inside an element"));
            } else if r.starts_with('<') {
                let child = self.element(depth + 1)?;
                has_elements = true;
                el.children.push(Node::Element(child));
            } else {
                let end = r.find('<').unwrap_or(r.len());
                let text = decode_entities(&r[..end]).map_err(|why| self.err(why))?;
                self.i += end;
                push_text(&mut el, text);
            }
        }
    }
}

fn push_text(el: &mut Element, text: String) {
    if text.is_empty() {
        return;
    }
    if let Some(Node::Text(prev)) = el.children.last_mut() {
        prev.push_str(&text);
    } else {
        el.children.push(Node::Text(text));
    }
}

fn decode_entities(raw: &str) -> core::result::Result<String, &'static str> {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(at) = rest.find('&') {
        out.push_str(&rest[..at]);
        let after = &rest[at + 1..];
        let semi = after.find(';').ok_or("unterminated entity")?;
        let name = &after[..semi];
        let c = match name {
            "amp" => '&',
            "lt" => '<',
            "gt" => '>',
            "quot" => '"',
            "apos" => '\'',
            _ => {
                let code = if let Some(hex) = name.strip_prefix("#x") {
                    u32::from_str_radix(hex, 16).ok()
                } else if let Some(dec) = name.strip_prefix('#') {
                    dec.parse().ok()
                } else {
                    return Err("unknown entity");
                };
                code.and_then(char::from_u32)
                    .ok_or("bad character reference")?
            }
        };
        out.push(c);
        rest = &after[semi + 1..];
    }
    out.push_str(rest);
    Ok(out)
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
