//! Decode Device JSON with unique member names, preserving the types on the wire.

use std::fmt;

use serde::{Deserialize, Deserializer, de};
use serde_json::{Map, Number, Value, value::RawValue};

#[derive(Clone, Copy)]
pub(crate) enum Numbers {
    Json,
    Device,
}

pub(crate) fn decode(raw: &RawValue, numbers: Numbers) -> serde_json::Result<Value> {
    // RawValue validates the JSON framing. Read the original delimiters to
    // distinguish objects from numbers: deserialize_any can expose an
    // arbitrary-precision number as a synthetic map.
    Reader {
        rest: raw.get(),
        numbers,
    }
    .value(0)
}

struct Reader<'a> {
    rest: &'a str,
    numbers: Numbers,
}

impl Reader<'_> {
    fn value(&mut self, depth: usize) -> serde_json::Result<Value> {
        self.skip_space();
        match self.rest.as_bytes().first() {
            // Match serde_json's default nesting limit, which RawValue skips.
            Some(b'{' | b'[') if depth >= 127 => Err(de::Error::custom("JSON nesting limit exceeded")),
            Some(b'{') => self.object(depth + 1),
            Some(b'[') => self.array(depth + 1),
            Some(b'-' | b'0'..=b'9') if matches!(self.numbers, Numbers::Device) => {
                self.atom::<DeviceNumber>().map(|number| Value::Number(number.0))
            }
            _ => self.atom(),
        }
    }

    fn object(&mut self, depth: usize) -> serde_json::Result<Value> {
        self.expect('{')?;
        let mut object = Map::new();
        if !self.take('}') {
            loop {
                let key = self.atom::<String>()?;
                self.expect(':')?;
                let value = self.value(depth)?;
                if object.insert(key, value).is_some() {
                    return Err(de::Error::custom("duplicate object name"));
                }
                if !self.take(',') {
                    break;
                }
            }
            self.expect('}')?;
        }
        Ok(Value::Object(object))
    }

    fn array(&mut self, depth: usize) -> serde_json::Result<Value> {
        self.expect('[')?;
        let mut array = Vec::new();
        if !self.take(']') {
            loop {
                array.push(self.value(depth)?);
                if !self.take(',') {
                    break;
                }
            }
            self.expect(']')?;
        }
        Ok(Value::Array(array))
    }

    fn atom<T: de::DeserializeOwned>(&mut self) -> serde_json::Result<T> {
        let mut stream = serde_json::Deserializer::from_str(self.rest).into_iter::<T>();
        let value = stream
            .next()
            .ok_or_else(|| de::Error::custom("expected a JSON value"))??;
        self.rest = &self.rest[stream.byte_offset()..];
        Ok(value)
    }

    fn skip_space(&mut self) {
        self.rest = self.rest.trim_start_matches([' ', '\n', '\r', '\t']);
    }

    fn take(&mut self, expected: char) -> bool {
        self.skip_space();
        if let Some(rest) = self.rest.strip_prefix(expected) {
            self.rest = rest;
            return true;
        }
        false
    }

    fn expect(&mut self, expected: char) -> serde_json::Result<()> {
        self.take(expected)
            .then_some(())
            .ok_or_else(|| de::Error::custom("invalid JSON delimiter"))
    }
}

/// The Device keeps its existing safe-integer normalization for native f64
/// values. With arbitrary precision, keep the original Number until JCS.
struct DeviceNumber(Number);

impl<'de> Deserialize<'de> for DeviceNumber {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct NumberVisitor;

        impl<'de> de::Visitor<'de> for NumberVisitor {
            type Value = DeviceNumber;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a finite JSON number")
            }

            fn visit_i64<E: de::Error>(self, number: i64) -> Result<DeviceNumber, E> {
                Ok(DeviceNumber(number.into()))
            }

            fn visit_u64<E: de::Error>(self, number: u64) -> Result<DeviceNumber, E> {
                Ok(DeviceNumber(number.into()))
            }

            fn visit_f64<E: de::Error>(self, number: f64) -> Result<DeviceNumber, E> {
                if number.fract() == 0.0 && number.abs() <= 9_007_199_254_740_991.0 {
                    return Ok(DeviceNumber(Number::from(number as i64)));
                }
                Number::from_f64(number)
                    .map(DeviceNumber)
                    .ok_or_else(|| E::custom("non-finite number"))
            }

            fn visit_map<A: de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<DeviceNumber, A::Error> {
                // Only a numeric token reaches this visitor. Let serde_json
                // read its own arbitrary-precision representation.
                let number = Number::deserialize(de::value::MapAccessDeserializer::new(map))?;
                if number.as_f64().is_none() {
                    return Err(de::Error::custom("non-finite number"));
                }
                Ok(DeviceNumber(number))
            }
        }

        deserializer.deserialize_any(NumberVisitor)
    }
}
