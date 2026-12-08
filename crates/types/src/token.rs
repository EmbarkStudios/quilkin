#[derive(Default, Clone, PartialOrd, Ord, PartialEq, Eq, Hash, schemars::JsonSchema)]
pub struct Token {
    pub inner: Vec<u8>,
}

impl std::ops::Deref for Token {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.encode())
    }
}

impl Token {
    /// Serializes this token to a base64 string
    #[inline]
    pub fn encode(&self) -> compact_str::CompactString {
        let mut out = compact_str::CompactString::new("");
        let mut buf = [0; 512];
        data_encoding::BASE64
            .encode_write_buffer(&self.inner, &mut out, &mut buf)
            .unwrap();
        out
    }

    #[inline]
    pub fn encode_into<A: std::alloc::Allocator>(&self, v: &mut Vec<u8, A>) {
        let len = data_encoding::BASE64.encode_len(self.inner.len());
        v.resize(len, 0);
        data_encoding::BASE64.encode_mut(&self.inner, v);
    }

    /// Deserializes a token from a base64 string
    #[inline]
    pub fn decode(s: &str) -> Option<Self> {
        data_encoding::BASE64
            .decode(s.as_bytes())
            .ok()
            .map(|inner| Self { inner })
    }
}

impl From<Vec<u8>> for Token {
    fn from(inner: Vec<u8>) -> Self {
        Self { inner }
    }
}

impl<'s> From<&'s [u8]> for Token {
    fn from(inner: &'s [u8]) -> Self {
        Self {
            inner: inner.to_vec(),
        }
    }
}

impl<'s, const N: usize> From<&'s [u8; N]> for Token {
    fn from(value: &'s [u8; N]) -> Self {
        Self {
            inner: value.to_vec(),
        }
    }
}

impl<const N: usize> From<[u8; N]> for Token {
    fn from(value: [u8; N]) -> Self {
        Self {
            inner: value.to_vec(),
        }
    }
}

impl serde::Serialize for Token {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        if serializer.is_human_readable() {
            serializer.serialize_str(&self.encode())
        } else {
            self.inner.serialize(serializer)
        }
    }
}

impl<'de> serde::Deserialize<'de> for Token {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct TokenVisitor;

        #[inline]
        fn decode<E: serde::de::Error>(s: &str) -> Result<Token, E> {
            data_encoding::BASE64
                .decode(s.as_bytes())
                .map(|inner| Token { inner })
                .map_err(serde::de::Error::custom)
        }

        impl<'de> serde::de::Visitor<'de> for TokenVisitor {
            type Value = Token;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a base64 encoded token")
            }

            fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                decode(v)
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                decode(v)
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                decode(&v)
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                // Take the first element and ignore the rest
                let mut first = None;

                while let Some(val) = seq.next_element::<std::borrow::Cow<'_, str>>()? {
                    if first.is_none() {
                        first = Some(decode(&val)?);
                    }
                }

                Ok(first.unwrap_or_default())
            }
        }

        if deserializer.is_human_readable() {
            deserializer.deserialize_any(TokenVisitor)
        } else {
            Ok(Self {
                inner: Vec::<u8>::deserialize(deserializer)?,
            })
        }
    }
}
