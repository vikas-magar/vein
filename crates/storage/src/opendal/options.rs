use serde::{
    de::{self, value, DeserializeOwned, DeserializeSeed, IntoDeserializer, MapAccess, Visitor},
    Deserializer,
};

use error::{Result, VeinError};

macro_rules! parse_number {
    ($method:ident, $number:ty, $visit:ident) => {
        fn $method<V: Visitor<'de>>(self, visitor: V) -> std::result::Result<V::Value, Self::Error> {
            let value = self
                .0
                .parse::<$number>()
                .map_err(|_| de::Error::custom("invalid numeric option"))?;
            visitor.$visit(value)
        }
    };
}

/// Validates scalar OpenDAL options against the selected service's own config schema.
pub(super) fn validate<T: DeserializeOwned>(options: Vec<(String, String)>) -> Result<()> {
    let mut unknown = None;
    serde_ignored::deserialize::<_, _, T>(OptionsMap(options.into_iter()), |path| {
        unknown = Some(path.to_string());
    })
    .map_err(|_| VeinError::invalid_input("invalid OpenDAL provider configuration"))?;
    if let Some(option) = unknown {
        return Err(VeinError::invalid_input(format!(
            "unsupported OpenDAL provider option '{option}'"
        )));
    }
    Ok(())
}

struct OptionsMap(std::vec::IntoIter<(String, String)>);

impl<'de> Deserializer<'de> for OptionsMap {
    type Error = value::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> std::result::Result<V::Value, Self::Error> {
        visitor.visit_map(OptionsAccess {
            entries: self.0,
            value: None,
        })
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_any(visitor)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_any(visitor)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple tuple_struct
        enum identifier ignored_any
    }
}

struct OptionsAccess {
    entries: std::vec::IntoIter<(String, String)>,
    value: Option<String>,
}

impl<'de> MapAccess<'de> for OptionsAccess {
    type Error = value::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> std::result::Result<Option<K::Value>, Self::Error> {
        match self.entries.next() {
            Some((key, value)) => {
                self.value = Some(value);
                seed.deserialize(key.into_deserializer()).map(Some)
            }
            None => Ok(None),
        }
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        let value = self.value.take().ok_or_else(|| de::Error::custom("missing option value"))?;
        seed.deserialize(ScalarValue(value))
    }
}

struct ScalarValue(String);

impl<'de> Deserializer<'de> for ScalarValue {
    type Error = value::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> std::result::Result<V::Value, Self::Error> {
        visitor.visit_string(self.0)
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> std::result::Result<V::Value, Self::Error> {
        let value = self.0.parse::<bool>().map_err(|_| de::Error::custom("invalid boolean option"))?;
        visitor.visit_bool(value)
    }

    parse_number!(deserialize_i8, i8, visit_i8);
    parse_number!(deserialize_i16, i16, visit_i16);
    parse_number!(deserialize_i32, i32, visit_i32);
    parse_number!(deserialize_i64, i64, visit_i64);
    parse_number!(deserialize_i128, i128, visit_i128);
    parse_number!(deserialize_u8, u8, visit_u8);
    parse_number!(deserialize_u16, u16, visit_u16);
    parse_number!(deserialize_u32, u32, visit_u32);
    parse_number!(deserialize_u64, u64, visit_u64);
    parse_number!(deserialize_u128, u128, visit_u128);
    parse_number!(deserialize_f32, f32, visit_f32);
    parse_number!(deserialize_f64, f64, visit_f64);

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> std::result::Result<V::Value, Self::Error> {
        visitor.visit_some(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        visitor.visit_enum(self.0.into_deserializer())
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> std::result::Result<V::Value, Self::Error> {
        visitor.visit_unit()
    }

    serde::forward_to_deserialize_any! {
        char str string bytes
        byte_buf unit unit_struct newtype_struct seq tuple tuple_struct map struct
        identifier
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(serde::Deserialize)]
    #[serde(default)]
    struct TestConfig {
        enabled: bool,
        count: u32,
        label: String,
    }

    impl Default for TestConfig {
        fn default() -> Self {
            Self {
                enabled: false,
                count: 0,
                label: String::new(),
            }
        }
    }

    #[test]
    fn schema_validation_parses_scalar_types_and_rejects_unknown_fields() {
        let mut unknown = None;
        let result = serde_ignored::deserialize::<_, _, TestConfig>(
            OptionsMap(
                vec![
                    ("enabled".to_owned(), "true".to_owned()),
                    ("count".to_owned(), "42".to_owned()),
                    ("label".to_owned(), "sample".to_owned()),
                    ("typo".to_owned(), "secret-like".to_owned()),
                ]
                .into_iter(),
            ),
            |path| unknown = Some(path.to_string()),
        )
        .unwrap();
        assert!(result.enabled);
        assert_eq!(result.count, 42);
        assert_eq!(result.label, "sample");
        assert_eq!(unknown.as_deref(), Some("typo"));
    }
}