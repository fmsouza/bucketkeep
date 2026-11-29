//! A small JSON value type, read and written by `serde_json`.
//!
//! `serde_json` rejects lone surrogates, trailing commas and leading zeros and caps nesting at
//! [`MAX_DEPTH`]; this module adds rejection of duplicate keys and keeps object members in
//! insertion order. Integers are kept exactly, so `u64` sizes and millisecond timestamps survive
//! a round trip.

use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::ser::{Serialize, SerializeMap, SerializeSeq, Serializer};

use crate::{Error, Result};

/// Deepest nesting of arrays and objects the reader accepts (the limit `serde_json` enforces).
pub const MAX_DEPTH: usize = 127;

/// A JSON value. Objects keep insertion order and never hold duplicate keys.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// `null`
    Null,
    /// `true` / `false`
    Bool(bool),
    /// A number, kept as its exact (validated) lexeme.
    Number(String),
    /// A string.
    String(String),
    /// An array.
    Array(Vec<Value>),
    /// An object, in insertion order.
    Object(Vec<(String, Value)>),
}

impl Value {
    /// Build an object from key/value pairs.
    pub fn object<K: Into<String>>(pairs: impl IntoIterator<Item = (K, Value)>) -> Self {
        Self::Object(pairs.into_iter().map(|(k, v)| (k.into(), v)).collect())
    }

    /// Member `key` of an object.
    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Self::Object(pairs) => pairs.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    /// The string, if this is one.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s),
            _ => None,
        }
    }

    /// The boolean, if this is one.
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// The number as `u64`, if it is a non-negative integer that fits.
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Number(n) => n.parse().ok(),
            _ => None,
        }
    }

    /// The number as `i64`, if it is an integer that fits.
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Number(n) => n.parse().ok(),
            _ => None,
        }
    }

    /// The number as `f64`.
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Number(n) => n.parse().ok(),
            _ => None,
        }
    }

    /// The elements, if this is an array.
    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Self::Array(a) => Some(a),
            _ => None,
        }
    }

    /// The members, if this is an object.
    pub fn as_object(&self) -> Option<&[(String, Value)]> {
        match self {
            Self::Object(o) => Some(o),
            _ => None,
        }
    }

    /// Whether this is `null`.
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Compact JSON text.
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}

impl From<bool> for Value {
    fn from(b: bool) -> Self {
        Self::Bool(b)
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Self::String(s.to_string())
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Self::String(s)
    }
}

impl From<u64> for Value {
    fn from(n: u64) -> Self {
        Self::Number(n.to_string())
    }
}

impl From<u32> for Value {
    fn from(n: u32) -> Self {
        Self::Number(n.to_string())
    }
}

impl From<i64> for Value {
    fn from(n: i64) -> Self {
        Self::Number(n.to_string())
    }
}

impl From<f64> for Value {
    /// Non-finite numbers have no JSON form and become `null`.
    fn from(n: f64) -> Self {
        if n.is_finite() {
            Self::Number(format!("{n:?}"))
        } else {
            Self::Null
        }
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(o: Option<T>) -> Self {
        o.map_or(Self::Null, Into::into)
    }
}

impl Serialize for Value {
    fn serialize<S: Serializer>(&self, ser: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Null => ser.serialize_unit(),
            Self::Bool(b) => ser.serialize_bool(*b),
            Self::Number(n) => {
                if let Ok(u) = n.parse::<u64>() {
                    ser.serialize_u64(u)
                } else if let Ok(i) = n.parse::<i64>() {
                    ser.serialize_i64(i)
                } else {
                    match n.parse::<f64>() {
                        Ok(f) if f.is_finite() => ser.serialize_f64(f),
                        _ => ser.serialize_unit(),
                    }
                }
            }
            Self::String(s) => ser.serialize_str(s),
            Self::Array(items) => {
                let mut seq = ser.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(item)?;
                }
                seq.end()
            }
            Self::Object(pairs) => {
                let mut map = ser.serialize_map(Some(pairs.len()))?;
                for (k, v) in pairs {
                    map.serialize_entry(k, v)?;
                }
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: Deserializer<'de>>(de: D) -> std::result::Result<Self, D::Error> {
        de.deserialize_any(ValueVisitor)
    }
}

struct ValueVisitor;

impl<'de> Visitor<'de> for ValueVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_unit<E: de::Error>(self) -> std::result::Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_bool<E: de::Error>(self, b: bool) -> std::result::Result<Value, E> {
        Ok(Value::Bool(b))
    }

    fn visit_u64<E: de::Error>(self, n: u64) -> std::result::Result<Value, E> {
        Ok(Value::from(n))
    }

    fn visit_i64<E: de::Error>(self, n: i64) -> std::result::Result<Value, E> {
        Ok(Value::from(n))
    }

    fn visit_f64<E: de::Error>(self, n: f64) -> std::result::Result<Value, E> {
        Ok(Value::from(n))
    }

    fn visit_str<E: de::Error>(self, s: &str) -> std::result::Result<Value, E> {
        Ok(Value::String(s.to_string()))
    }

    fn visit_string<E: de::Error>(self, s: String) -> std::result::Result<Value, E> {
        Ok(Value::String(s))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Value, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element()? {
            items.push(item);
        }
        Ok(Value::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Value, A::Error> {
        let mut pairs: Vec<(String, Value)> = Vec::new();
        while let Some(key) = map.next_key::<String>()? {
            if pairs.iter().any(|(k, _)| *k == key) {
                return Err(de::Error::custom(format!("duplicate key {key:?}")));
            }
            let value = map.next_value()?;
            pairs.push((key, value));
        }
        Ok(Value::Object(pairs))
    }
}

/// Parse one JSON document (surrounding whitespace allowed, nothing else).
pub fn parse(text: &str) -> Result<Value> {
    serde_json::from_str(text).map_err(|e| Error::parse("json", e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_nested_document_when_input_is_valid() {
        // Arrange
        let text = r#"{"a":[1,-2.5e3,true,null],"b":{"c":"d"}}"#;
        // Act
        let v = parse(text).unwrap();
        // Assert
        assert_eq!(
            v.get("a").and_then(|a| a.as_array()).map(<[_]>::len),
            Some(4)
        );
        assert_eq!(
            v.get("b").and_then(|b| b.get("c")).and_then(Value::as_str),
            Some("d")
        );
    }

    #[test]
    fn keeps_u64_exact_when_number_exceeds_f64_precision() {
        // Arrange
        let text = "18446744073709551615";
        // Act
        let v = parse(text).unwrap();
        // Assert
        assert_eq!(v.as_u64(), Some(u64::MAX));
        assert_eq!(v.to_json(), text);
    }

    #[test]
    fn decodes_escapes_when_string_has_surrogate_pair() {
        // Arrange
        let text = r#""q\"\\\/\b\f\n\r\t\u00e9\ud83d\ude00""#;
        // Act
        let v = parse(text).unwrap();
        // Assert
        assert_eq!(v.as_str(), Some("q\"\\/\u{8}\u{c}\n\r\té😀"));
    }

    #[test]
    fn escapes_control_and_quote_when_writing() {
        // Arrange
        let v = Value::from("a\"b\\c\nd\u{1}");
        // Act
        let text = v.to_json();
        // Assert
        assert_eq!(text, r#""a\"b\\c\nd\u0001""#);
    }

    #[test]
    fn writes_object_in_insertion_order_when_serialized() {
        // Arrange
        let v = Value::object([("z", Value::from(1u64)), ("a", Value::from(true))]);
        // Act
        let text = v.to_json();
        // Assert
        assert_eq!(text, r#"{"z":1,"a":true}"#);
    }

    #[test]
    fn round_trips_when_document_is_written_then_parsed() {
        // Arrange
        let v = Value::object([
            ("s", Value::from("héllo")),
            ("n", Value::from(-42i64)),
            ("a", Value::Array(vec![Value::Null, Value::from(0.5f64)])),
        ]);
        // Act
        let back = parse(&v.to_json()).unwrap();
        // Assert
        assert_eq!(back, v);
    }

    #[test]
    fn rejects_document_when_it_breaks_strict_rules() {
        // Arrange
        let bad = [
            "",
            "{",
            "[1,]",
            "{\"a\":1,}",
            "01",
            "1.",
            ".5",
            "-",
            "+1",
            "\"\\ud800\"",
            "\"\\x\"",
            "\"a\nb\"",
            "{\"a\":1,\"a\":2}",
            "[1] 2",
            "nul",
            "1e",
            "\"\\u12\"",
            "NaN",
            "[\"a\" \"b\"]",
        ];
        // Act / Assert
        for text in bad {
            assert!(parse(text).is_err(), "accepted {text:?}");
        }
    }

    #[test]
    fn rejects_document_when_nesting_exceeds_max_depth() {
        // Arrange
        let deep = "[".repeat(MAX_DEPTH + 1) + &"]".repeat(MAX_DEPTH + 1);
        let ok = "[".repeat(MAX_DEPTH) + &"]".repeat(MAX_DEPTH);
        // Act / Assert
        assert!(parse(&deep).is_err());
        assert!(parse(&ok).is_ok());
    }

    #[test]
    fn never_panics_when_input_is_truncated_at_every_byte() {
        // Arrange
        let text = r#"{"k":[1,2.5,"\u00e9x",{"n":null,"t":true}],"z":"\ud83d\ude00"}"#;
        // Act / Assert
        for end in 0..text.len() {
            if let Some(prefix) = text.get(..end) {
                let _ = parse(prefix);
            }
        }
        assert!(parse(text).is_ok());
    }
}
