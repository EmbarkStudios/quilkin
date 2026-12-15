use crate::codec;
pub use corro_api_types::{ExecResponse, ExecResult};
use quilkin_types::{Capabilities, Endpoint, IcaoCode, Token};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("handshake response from peer was invalid")]
    InvalidResponse,
    #[error("handshake response had an invalid magic number")]
    InvalidMagic,
    #[error("our version {} is not supported by the peer {}", ours, theirs)]
    UnsupportedVersion { ours: u16, theirs: u16 },
    #[error("expected length of {} but only received {}", expected, length)]
    InsufficientLength { length: usize, expected: usize },
    #[error(transparent)]
    InvalidIcao(#[from] quilkin_types::IcaoError),
    #[error(transparent)]
    Serialization(#[from] std::io::Error),
    #[error("{} - error response: {}", code, message)]
    ErrorResponse { code: u16, message: String },
}

pub const MAGIC: [u8; 4] = 0xf0cacc1au32.to_ne_bytes();
pub const VERSION: u16 = 1;

#[inline]
fn write_req_res<T: Serialize>(version: u16, obj: &T) -> std::io::Result<bytes::Bytes> {
    let mut buf = codec::PrefixedBuf::with_capacity(128);

    drop(buf.extend_from_slice(&MAGIC));
    drop(buf.extend_from_slice(&version.to_le_bytes()));

    buf.write_json(obj)
}

pub trait VersionedRequest: Serialize + Sized {
    const VERSION: u16;

    fn write(&self) -> std::io::Result<bytes::Bytes> {
        write_req_res(Self::VERSION, self)
    }
}

pub trait VersionedResponse: Serialize + Sized {
    const VERSION: u16;

    fn write(&self) -> std::io::Result<bytes::Bytes> {
        write_req_res(Self::VERSION, self)
    }
}

pub struct VersionedBuf<'buf> {
    pub version: u16,
    pub buf: &'buf [u8],
}

impl<'buf> VersionedBuf<'buf> {
    #[inline]
    pub fn try_parse(buf: &'buf [u8]) -> Result<Self, Error> {
        if buf.len() <= 6 {
            return Err(Error::InsufficientLength {
                length: buf.len(),
                expected: 6,
            });
        }

        if buf[..4] != MAGIC {
            return Err(Error::InvalidMagic);
        }

        let version = buf[4] as u16 | ((buf[5] as u16) << 8);

        Ok(Self {
            version,
            buf: &buf[6..],
        })
    }

    #[inline]
    pub fn deserialize_request(self) -> Result<Request, Error> {
        match self.version {
            1 => {
                let req = serde_json::from_slice::<v1::Request>(self.buf)
                    .map_err(std::io::Error::from)?;
                Ok(Request::V1(req))
            }
            theirs => Err(Error::UnsupportedVersion {
                ours: VERSION,
                theirs,
            }),
        }
    }

    #[inline]
    pub fn deserialize_response(self) -> Result<Response, Error> {
        match self.version {
            1 => {
                let res = serde_json::from_slice::<v1::Response>(self.buf)
                    .map_err(std::io::Error::from)?;
                Ok(Response::V1(res))
            }
            theirs => Err(Error::UnsupportedVersion {
                ours: VERSION,
                theirs,
            }),
        }
    }
}

pub enum Request {
    V1(v1::Request),
}

pub enum Response {
    V1(v1::Response),
}

/// Requests and responses for version 1 of persistent streams
pub mod v1 {
    use super::*;

    /// A request to open a persistent connection that can mutate the database
    #[derive(Serialize, Deserialize)]
    pub struct MutateRequest {
        /// The QCMP port on the server that can be pinged for latency information
        #[serde(rename = "q")]
        pub qcmp_port: u16,
        /// The ICAO of the server
        #[serde(rename = "i")]
        pub icao: IcaoCode,
        /// What the node offers other nodes. Empty from one predating the field.
        #[serde(default, rename = "c")]
        pub capabilities: Capabilities,
    }

    /// A request to subscribe to a database query, receiving a stream of mutations
    ///
    /// The identity fields let the server register the subscriber as a node, as
    /// it already does for a [`MutateRequest`]. They are flattened in, so the
    /// encoded form is the parameters plus two optional keys.
    #[derive(Serialize, Deserialize)]
    pub struct SubscribeRequest {
        #[serde(flatten)]
        pub params: crate::pubsub::SubParamsv1,
        /// The QCMP port the subscriber can be pinged on, absent if it serves
        /// none or predates this field.
        #[serde(default, rename = "nq", skip_serializing_if = "Option::is_none")]
        pub qcmp_port: Option<u16>,
        /// The subscriber's ICAO code, on the same terms.
        #[serde(default, rename = "ni", skip_serializing_if = "Option::is_none")]
        pub icao: Option<IcaoCode>,
        /// What the subscriber offers other nodes.
        #[serde(default, rename = "nc")]
        pub capabilities: Capabilities,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(tag = "t", content = "r")]
    pub enum Request {
        #[serde(rename = "m")]
        Mutate(MutateRequest),
        #[serde(rename = "s")]
        Subscribe(SubscribeRequest),
    }

    impl VersionedRequest for Request {
        const VERSION: u16 = 1;
    }

    /// Response to a [`MutateRequest`]
    #[derive(Serialize, Deserialize, Debug)]
    pub struct MutateResponse;

    /// Response to a [`SubscribeRequest`]
    #[derive(Serialize, Deserialize, Debug)]
    pub struct SubscribeResponse {
        #[serde(rename = "i")]
        pub id: Uuid,
        #[serde(rename = "q")]
        pub query_hash: String,
        /// The QCMP port this server can be pinged on, mirroring the one a
        /// client sends in [`MutateRequest`].
        ///
        /// `None` from a server predating the field, which a subscriber cannot
        /// tell apart from one that serves no QCMP.
        #[serde(rename = "p", default, skip_serializing_if = "Option::is_none")]
        pub qcmp_port: Option<u16>,
        /// [`crate::pubsub::StreamStart::Snapshot`] from a server predating the field.
        #[serde(rename = "s", default)]
        pub start: crate::pubsub::StreamStart,
    }

    /// A response to a [`Request`]
    #[derive(Serialize, Deserialize, Debug)]
    #[serde(tag = "t", content = "r")]
    pub enum OkResponse {
        #[serde(rename = "m")]
        Mutate(MutateResponse),
        #[serde(rename = "s")]
        Subscribe(SubscribeResponse),
    }

    /// A response, either successful or an error, to a [`Request`]
    #[derive(Serialize, Deserialize)]
    #[serde(tag = "t", content = "r")]
    pub enum Response {
        #[serde(rename = "o")]
        Ok(OkResponse),
        #[serde(rename = "e")]
        Err {
            #[serde(rename = "c")]
            code: u16,
            #[serde(rename = "m")]
            message: String,
        },
    }

    impl VersionedResponse for Response {
        const VERSION: u16 = 1;
    }

    /// A DB mutation request to upsert a server
    #[derive(Deserialize, Serialize, Clone, Debug, PartialEq)]
    pub struct ServerUpsert {
        /// The unique server endpoint to upsert
        #[serde(rename = "a")]
        pub endpoint: Endpoint,
        /// The ICAO of the server
        #[serde(rename = "i")]
        pub icao: IcaoCode,
        /// The server's token
        #[serde(rename = "t")]
        pub token: Token,
    }

    /// A DB mutation request to update a server
    #[derive(Deserialize, Serialize)]
    pub struct ServerUpdate {
        /// The unique server endpoint to update
        #[serde(rename = "a")]
        pub endpoint: Endpoint,
        /// If present, updates the ICAO of the server
        #[serde(rename = "i", default, skip_serializing_if = "Option::is_none")]
        pub icao: Option<IcaoCode>,
        /// If present, updates the server's token
        #[serde(rename = "t", default, skip_serializing_if = "Option::is_none")]
        pub token: Option<Token>,
    }

    /// Updates the details for the mutator connected to the server
    #[derive(Deserialize, Serialize)]
    pub struct MutatorUpdate {
        /// If not null, the new ICAO to use for the mutator
        #[serde(default, rename = "i", skip_serializing_if = "Option::is_none")]
        pub icao: Option<IcaoCode>,
        /// If not null, the new QCMP port for the mutator
        #[serde(default, rename = "q", skip_serializing_if = "Option::is_none")]
        pub qcmp_port: Option<u16>,
    }

    /// A DB mutation request
    #[derive(Deserialize, Serialize)]
    #[serde(tag = "ty", content = "c")]
    pub enum ServerChange {
        /// One or more servers to upsert
        #[serde(rename = "up")]
        Upsert(Vec<ServerUpsert>),
        /// One or more servers to remove
        #[serde(rename = "r")]
        Remove(Vec<Endpoint>),
        /// One or more servers to update
        #[serde(rename = "u")]
        Update(Vec<ServerUpdate>),
        #[serde(rename = "m")]
        UpdateMutator(MutatorUpdate),
    }

    #[derive(Serialize, Copy, Clone)]
    #[serde(tag = "ty", content = "c")]
    pub enum IterChange<'i> {
        /// One or more servers to upsert
        #[serde(rename = "up")]
        Upsert(&'i [ServerUpsert]),
        /// One or more servers to remove
        #[serde(rename = "r")]
        Remove(&'i [Endpoint]),
        /// One or more servers to update
        #[serde(rename = "u")]
        Update(&'i [ServerUpdate]),
    }

    impl<'i> IterChange<'i> {
        #[inline]
        pub fn new(sc: &'i ServerChange, index: usize) -> Option<Self> {
            match sc {
                ServerChange::Upsert(up) => {
                    (index < up.len()).then_some(Self::Upsert(&up[index..]))
                }
                ServerChange::Remove(r) => (index < r.len()).then_some(Self::Remove(&r[index..])),
                ServerChange::Update(u) => (index < u.len()).then_some(Self::Update(&u[index..])),
                ServerChange::UpdateMutator(_) => None,
            }
        }

        #[inline]
        fn halve(&mut self) {
            match self {
                Self::Upsert(up) => {
                    *up = &up[..up.len() / 2];
                }
                Self::Remove(r) => {
                    *r = &r[..r.len() / 2];
                }
                Self::Update(u) => {
                    *u = &u[..u.len() / 2];
                }
            }
        }

        #[inline]
        fn len(&self) -> usize {
            match self {
                Self::Upsert(up) => up.len(),
                Self::Remove(r) => r.len(),
                Self::Update(u) => u.len(),
            }
        }
    }

    /// We currently have a 64k limit on each individual buffer we send, so this
    /// iterator just takes a set of changes and splits them as needed to fit
    pub struct ServerIter {
        changes: ServerChange,
        index: usize,
    }

    impl ServerIter {
        #[inline]
        pub fn new(sc: ServerChange) -> Result<Self, ServerChange> {
            if matches!(sc, ServerChange::UpdateMutator(_)) {
                Err(sc)
            } else {
                Ok(Self {
                    changes: sc,
                    index: 0,
                })
            }
        }
    }

    impl Iterator for ServerIter {
        type Item = bytes::BytesMut;

        fn next(&mut self) -> Option<Self::Item> {
            let mut ic = IterChange::new(&self.changes, self.index)?;

            let buf = loop {
                if let Ok(b) = codec::write_length_prefixed_json(&[ic]) {
                    break b;
                } else {
                    ic.halve();
                }
            };

            self.index += ic.len();
            Some(buf)
        }
    }
}
