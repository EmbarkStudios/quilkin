use quilkin_types::{Endpoint, IcaoCode, Token};

const HASH_SEED: i64 = 0xdeadbeef;

#[derive(PartialEq, Clone, Debug)]
struct ServerData {
    icao: IcaoCode,
    token: Token,
}

#[inline]
fn hash_token(token: &[u8]) -> u64 {
    gxhash::gxhash64(token, HASH_SEED)
}

#[derive(Clone, Debug)]
pub struct Servers {
    /// The complete set of known server endpoints and their current state
    servers: dashmap::DashMap<Endpoint, ServerData, gxhash::GxBuildHasher>,
    /// A mapping of hashed tokens to its endpoint
    token_map: dashmap::DashMap<u64, Endpoint>,
}

impl typemap_rev::TypeMapKey for Servers {
    type Value = Servers;
}

impl Servers {
    /// Upserts a server
    ///
    /// Inserts or updates a server
    #[inline]
    pub fn upsert(&self, server_endpoint: Endpoint, icao: IcaoCode, token: Token) {
        self.token_map
            .insert(hash_token(&token), server_endpoint.clone());
        self.servers
            .insert(server_endpoint, ServerData { icao, token });
    }

    /// Removes a server
    ///
    /// Also removes the server from the token map
    #[inline]
    pub fn remove(&self, server_endpoint: &Endpoint) -> Option<(IcaoCode, Token)> {
        let (_, sd) = self.servers.remove(server_endpoint)?;

        self.token_map.remove(&hash_token(&sd.token));

        Some((sd.icao, sd.token))
    }
}

#[cfg(test)]
impl PartialEq for Servers {
    fn eq(&self, rhs: &Self) -> bool {
        for a in self.servers.iter() {
            if !rhs
                .servers
                .get(a.key())
                .is_some_and(|b| a.value() == b.value())
            {
                return false;
            }
        }

        for b in rhs.servers.iter() {
            if !self
                .servers
                .get(b.key())
                .is_some_and(|a| b.value() == a.value())
            {
                return false;
            }
        }

        true
    }
}
