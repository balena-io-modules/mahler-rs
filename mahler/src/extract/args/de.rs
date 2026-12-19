//! Deserialization of path arguments
//!
//! Path arguments are a list of `(name, value)` string pairs. A type with a single value (a
//! number, string, enum, etc.) is parsed from the only argument, sequences and tuples are parsed
//! from the argument values in route order, and maps and structs are parsed using the argument
//! names as keys.

use std::sync::Arc;

use crate::serde::de::value::{Error, MapDeserializer, SeqDeserializer};
use crate::serde::de::{Error as _, IntoDeserializer, Visitor};
use crate::serde::{forward_to_deserialize_any, Deserializer};

/// Deserializer for the full list of path arguments
pub(super) struct PathDeserializer<'de>(&'de [(Arc<str>, String)]);

impl<'de> PathDeserializer<'de> {
    pub fn new(args: &'de [(Arc<str>, String)]) -> Self {
        Self(args)
    }

    /// Return the deserializer for the only argument
    fn single(&self) -> Result<ValueDeserializer<'de>, Error> {
        match self.0 {
            [(_, value)] => Ok(ValueDeserializer::new(value)),
            args => Err(Error::custom(format!(
                "expected 1 path argument, got {}",
                args.len()
            ))),
        }
    }

    /// Return an iterator of argument values. Each value keeps its argument name
    /// so it can be parsed as a `(name, value)` tuple
    fn values(&self) -> impl Iterator<Item = ValueDeserializer<'de>> {
        self.0.iter().map(|(key, value)| ValueDeserializer {
            key: Some(key),
            value,
        })
    }
}

/// Implement deserializer methods by deserializing the only argument
macro_rules! forward_to_single {
    ($($method:ident)*) => {$(
        fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
            self.single()?.$method(visitor)
        }
    )*};
}

impl<'de> Deserializer<'de> for PathDeserializer<'de> {
    type Error = Error;

    forward_to_single! {
        deserialize_any deserialize_bool deserialize_i8 deserialize_i16 deserialize_i32
        deserialize_i64 deserialize_i128 deserialize_u8 deserialize_u16 deserialize_u32
        deserialize_u64 deserialize_u128 deserialize_f32 deserialize_f64 deserialize_char
        deserialize_str deserialize_string deserialize_bytes deserialize_byte_buf
        deserialize_option deserialize_unit deserialize_identifier deserialize_ignored_any
    }

    fn deserialize_unit_struct<V>(self, _: &'static str, visitor: V) -> Result<V::Value, Error>
    where
        V: Visitor<'de>,
    {
        self.deserialize_unit(visitor)
    }

    fn deserialize_newtype_struct<V>(self, _: &'static str, visitor: V) -> Result<V::Value, Error>
    where
        V: Visitor<'de>,
    {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error>
    where
        V: Visitor<'de>,
    {
        self.single()?.deserialize_enum(name, variants, visitor)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_seq(SeqDeserializer::new(self.values()))
    }

    fn deserialize_tuple<V: Visitor<'de>>(self, _: usize, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_tuple_struct<V>(
        self,
        _: &'static str,
        _: usize,
        visitor: V,
    ) -> Result<V::Value, Error>
    where
        V: Visitor<'de>,
    {
        self.deserialize_seq(visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let entries = self
            .0
            .iter()
            .map(|(key, value)| (key.as_ref(), ValueDeserializer::new(value)));
        visitor.visit_map(MapDeserializer::new(entries))
    }

    fn deserialize_struct<V>(
        self,
        _: &'static str,
        _: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error>
    where
        V: Visitor<'de>,
    {
        self.deserialize_map(visitor)
    }
}

/// Deserializer for a single argument value
struct ValueDeserializer<'de> {
    /// The argument name, only set when the value is part of a sequence
    key: Option<&'de str>,
    value: &'de str,
}

impl<'de> ValueDeserializer<'de> {
    fn new(value: &'de str) -> Self {
        Self { key: None, value }
    }

    fn unsupported<T>(&self, what: &str) -> Result<T, Error> {
        Err(Error::custom(format!(
            "cannot deserialize path argument `{}` into {what}",
            self.value
        )))
    }
}

/// Implement deserializer methods by parsing the value with [`std::str::FromStr`]
macro_rules! parse_value {
    ($($method:ident => $visit:ident,)*) => {$(
        fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
            match self.value.parse() {
                Ok(value) => visitor.$visit(value),
                Err(e) => Err(Error::custom(format!(
                    "cannot parse path argument `{}`: {e}",
                    self.value
                ))),
            }
        }
    )*};
}

impl<'de> Deserializer<'de> for ValueDeserializer<'de> {
    type Error = Error;

    parse_value! {
        deserialize_bool => visit_bool,
        deserialize_i8 => visit_i8,
        deserialize_i16 => visit_i16,
        deserialize_i32 => visit_i32,
        deserialize_i64 => visit_i64,
        deserialize_i128 => visit_i128,
        deserialize_u8 => visit_u8,
        deserialize_u16 => visit_u16,
        deserialize_u32 => visit_u32,
        deserialize_u64 => visit_u64,
        deserialize_u128 => visit_u128,
        deserialize_f32 => visit_f32,
        deserialize_f64 => visit_f64,
        deserialize_char => visit_char,
    }

    forward_to_deserialize_any! {
        str string identifier ignored_any
    }

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_borrowed_str(self.value)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_borrowed_bytes(self.value.as_bytes())
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_some(self)
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_unit()
    }

    fn deserialize_unit_struct<V>(self, _: &'static str, visitor: V) -> Result<V::Value, Error>
    where
        V: Visitor<'de>,
    {
        visitor.visit_unit()
    }

    fn deserialize_newtype_struct<V>(self, _: &'static str, visitor: V) -> Result<V::Value, Error>
    where
        V: Visitor<'de>,
    {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V>(
        self,
        _: &'static str,
        _: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error>
    where
        V: Visitor<'de>,
    {
        // only unit variants can be represented by a string
        visitor.visit_enum(self.value.into_deserializer())
    }

    /// A value that is part of a sequence can be deserialized as a `(name, value)` tuple
    fn deserialize_tuple<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, Error> {
        match self.key {
            Some(key) if len == 2 => visitor.visit_seq(SeqDeserializer::new(
                [key, self.value].into_iter().map(ValueDeserializer::new),
            )),
            _ => self.unsupported(&format!("a tuple of {len} elements")),
        }
    }

    fn deserialize_tuple_struct<V>(
        self,
        _: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Error>
    where
        V: Visitor<'de>,
    {
        self.deserialize_tuple(len, visitor)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Error> {
        self.unsupported("a sequence")
    }

    fn deserialize_map<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Error> {
        self.unsupported("a map")
    }

    fn deserialize_struct<V>(
        self,
        name: &'static str,
        _: &'static [&'static str],
        _: V,
    ) -> Result<V::Value, Error>
    where
        V: Visitor<'de>,
    {
        self.unsupported(name)
    }
}

// Required to use the value in serde's `SeqDeserializer` and `MapDeserializer`
impl<'de> IntoDeserializer<'de, Error> for ValueDeserializer<'de> {
    type Deserializer = Self;

    fn into_deserializer(self) -> Self {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use std::collections::HashMap;

    #[derive(Debug, Deserialize, Eq, PartialEq)]
    enum MyEnum {
        A,
        B,
        #[serde(rename = "c")]
        C,
    }

    #[derive(Debug, Deserialize, Eq, PartialEq)]
    struct Struct {
        c: String,
        b: bool,
        a: i32,
    }

    fn args<'a>(values: impl IntoIterator<Item = (&'a str, &'a str)>) -> Vec<(Arc<str>, String)> {
        values
            .into_iter()
            .map(|(k, v)| (Arc::from(k), String::from(v)))
            .collect()
    }

    fn parse<'de, T: Deserialize<'de>>(args: &'de [(Arc<str>, String)]) -> Result<T, Error> {
        T::deserialize(PathDeserializer::new(args))
    }

    macro_rules! check_single_value {
        ($ty:ty, $value_str:literal, $value:expr) => {
            #[allow(clippy::bool_assert_comparison)]
            {
                let args = args([("value", $value_str)]);
                assert_eq!(parse::<$ty>(&args).unwrap(), $value);
            }
        };
    }

    #[test]
    fn test_parse_single_value() {
        check_single_value!(bool, "true", true);
        check_single_value!(bool, "false", false);
        check_single_value!(i8, "-123", -123);
        check_single_value!(i16, "-123", -123);
        check_single_value!(i32, "-123", -123);
        check_single_value!(i64, "-123", -123);
        check_single_value!(i128, "123", 123);
        check_single_value!(u8, "123", 123);
        check_single_value!(u16, "123", 123);
        check_single_value!(u32, "123", 123);
        check_single_value!(u64, "123", 123);
        check_single_value!(u128, "123", 123);
        check_single_value!(f32, "123", 123.0);
        check_single_value!(f64, "123", 123.0);
        check_single_value!(String, "abc", "abc");
        check_single_value!(String, "one two", "one two");
        check_single_value!(&str, "abc", "abc");
        check_single_value!(&str, "one two", "one two");
        check_single_value!(char, "a", 'a');
        check_single_value!(Option<u32>, "1", Some(1));

        let a = args([("a", "B")]);
        assert_eq!(parse::<MyEnum>(&a).unwrap(), MyEnum::B);

        let a = args([("a", "1"), ("b", "2")]);
        assert!(parse::<i32>(&a).is_err());
    }

    #[test]
    fn test_parse_newtype() {
        #[derive(Debug, Deserialize, Eq, PartialEq)]
        struct Id(u32);

        let a = args([("id", "1")]);
        assert_eq!(parse::<Id>(&a).unwrap(), Id(1));
    }

    #[test]
    fn test_parse_seq() {
        let a = args([("a", "1"), ("b", "true"), ("c", "abc")]);
        assert_eq!(
            parse::<(i32, bool, String)>(&a).unwrap(),
            (1, true, "abc".to_owned())
        );

        #[derive(Debug, Deserialize, Eq, PartialEq)]
        struct TupleStruct(i32, bool, String);
        assert_eq!(
            parse::<TupleStruct>(&a).unwrap(),
            TupleStruct(1, true, "abc".to_owned())
        );

        let a = args([("a", "1"), ("b", "2"), ("c", "3")]);
        assert_eq!(parse::<Vec<i32>>(&a).unwrap(), vec![1, 2, 3]);

        let a = args([("a", "c"), ("a", "B")]);
        assert_eq!(
            parse::<Vec<MyEnum>>(&a).unwrap(),
            vec![MyEnum::C, MyEnum::B]
        );
    }

    #[test]
    fn test_parse_seq_of_key_value_tuples() {
        let a = args([("a", "foo"), ("b", "bar")]);
        assert_eq!(
            parse::<Vec<(String, String)>>(&a).unwrap(),
            vec![
                ("a".to_owned(), "foo".to_owned()),
                ("b".to_owned(), "bar".to_owned())
            ]
        );

        let a = args([("a", "1"), ("b", "2")]);
        assert_eq!(
            parse::<Vec<(String, u32)>>(&a).unwrap(),
            vec![("a".to_owned(), 1), ("b".to_owned(), 2)]
        );
    }

    #[test]
    fn test_parse_struct() {
        let a = args([("a", "1"), ("b", "true"), ("c", "abc")]);
        let expected = Struct {
            c: "abc".to_owned(),
            b: true,
            a: 1,
        };
        assert_eq!(parse::<Struct>(&a).unwrap(), expected);

        // additional fields are ignored
        let a = args([("a", "1"), ("b", "true"), ("c", "abc"), ("d", "false")]);
        assert_eq!(parse::<Struct>(&a).unwrap(), expected);
    }

    #[test]
    fn test_parse_tuple_ignoring_additional_fields() {
        let a = args([("a", "abc"), ("b", "true"), ("c", "1"), ("d", "false")]);
        assert_eq!(parse::<(&str, bool, u32)>(&a).unwrap(), ("abc", true, 1));
    }

    #[test]
    fn test_parse_map() {
        let a = args([("a", "1"), ("b", "true"), ("c", "abc")]);
        assert_eq!(
            parse::<HashMap<String, String>>(&a).unwrap(),
            HashMap::from([
                ("a".to_owned(), "1".to_owned()),
                ("b".to_owned(), "true".to_owned()),
                ("c".to_owned(), "abc".to_owned()),
            ])
        );
    }

    #[test]
    fn test_parse_errors() {
        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        struct Params {
            a: u32,
            b: u32,
        }

        // too few arguments
        assert!(parse::<(u32, u32)>(&args([("a", "1")])).is_err());
        // values that cannot be parsed into the target type
        assert!(parse::<Params>(&args([("a", "false")])).is_err());
        assert!(parse::<(bool, u32)>(&args([("a", "false"), ("b", "true")])).is_err());
        assert!(parse::<u32>(&args([("a", "false")])).is_err());
        assert!(parse::<Vec<(u32, String)>>(&args([("a", "false")])).is_err());
        // nested data structures are not supported
        assert!(parse::<Vec<Vec<u32>>>(&args([("a", "false")])).is_err());
        assert!(parse::<Vec<Vec<String>>>(&args([("a", "false")])).is_err());
        assert!(parse::<Vec<(String, String, String)>>(&args([("a", "false")])).is_err());
    }
}
