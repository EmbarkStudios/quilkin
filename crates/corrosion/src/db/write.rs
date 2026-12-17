//! Serialization of queries and transactions sent to a corrosion agent

use crate::{
    Peer,
    api::{SqliteParam, Statement, to_vec},
};
use bumpalo::Bump;
use quilkin_types::{AddressKind, Endpoint, IcaoCode, Token};
use rusqlite::Transaction;
use sqlite_pool::InterruptibleTransaction;

pub trait ToSqlParam<'bump> {
    fn to_sql(&self, alloc: &'bump Bump) -> SqliteParam<'bump>;
}

impl<'bump> ToSqlParam<'bump> for Token {
    #[inline]
    fn to_sql(&self, alloc: &'bump Bump) -> SqliteParam<'bump> {
        let mut v = Vec::new_in(alloc);
        self.encode_into(&mut v);
        SqliteParam::Text(v)
    }
}

impl<'bump> ToSqlParam<'bump> for IcaoCode {
    fn to_sql(&self, alloc: &'bump Bump) -> SqliteParam<'bump> {
        let mut v = Vec::with_capacity_in(4, alloc);
        v.extend_from_slice(self.as_bytes());
        SqliteParam::Text(v)
    }
}

impl<'bump> ToSqlParam<'bump> for Endpoint {
    fn to_sql(&self, alloc: &'bump Bump) -> SqliteParam<'bump> {
        SqliteParam::Text(to_bump_vec(self, alloc))
    }
}

impl<'bump> ToSqlParam<'bump> for std::net::Ipv6Addr {
    fn to_sql(&self, alloc: &'bump Bump) -> SqliteParam<'bump> {
        use std::io::Write as _;
        let mut v = Vec::with_capacity_in(45, alloc);
        write!(&mut v, "{self}").unwrap();
        SqliteParam::Text(v)
    }
}

impl<'bump> ToSqlParam<'bump> for Peer {
    fn to_sql(&self, alloc: &'bump Bump) -> SqliteParam<'bump> {
        self.ip().to_sql(alloc)
    }
}

/// Serializes an [`Endpoint`] to a string for insertion into the DB
///
/// Since the endpoint is a string column, we always prefix IP endpoints with a
/// '|' which allows us to easily disambiguate name from IP when parsing back to
/// an endpoint
#[inline]
fn to_bump_vec<'bump>(ep: &Endpoint, alloc: &'bump Bump) -> Vec<u8, &'bump Bump> {
    use std::io::Write as _;

    let mut cs = Vec::new_in(alloc);

    match &ep.address {
        AddressKind::Name(hn) => {
            cs.extend_from_slice(hn.as_bytes());
        }
        AddressKind::Ip(ip) => {
            // Put a | which is invalid in both hostnames and IPs so that
            // when parsing we can easily distinguish IPs from hostnames
            write!(&mut cs, "|{ip}").unwrap();
        }
    }

    write!(&mut cs, ":{}", ep.port).unwrap();
    cs
}

macro_rules! bvec {
    ($bump:expr, $elements:expr) => {{
        let count = $elements.len();

        let mut v = Vec::with_capacity_in(count, $bump);

        for item in $elements {
            v.push(item);
        }

        v
    }};
}

pub struct BulkMutation<'bump> {
    alloc: &'bump Bump,
    statements: Vec<Statement<'bump>, &'bump Bump>,
}

impl<'bump> BulkMutation<'bump> {
    #[inline]
    pub fn server_for_peer(&mut self, peer: Peer) -> Server<'_, 'bump> {
        Server {
            alloc: self.alloc,
            statements: &mut self.statements,
            peer,
        }
    }

    #[inline]
    pub fn node(&mut self) -> Node<'_, 'bump> {
        Node {
            alloc: self.alloc,
            statements: &mut self.statements,
        }
    }

    #[inline]
    pub fn upsert_filter(&mut self, filter_config: &str) {
        self.statements.push(
            Statement::Parameterized(
                "INSERT INTO filter (id,filter) VALUES (9999,?) ON CONFLICT(id) DO UPDATE SET filter = excluded.filter",
                bvec!(self.alloc, [SqliteParam::Text(to_vec(self.alloc, filter_config.as_bytes()))]),
            )
        );
    }
}

pub struct Server<'tx, 'bump> {
    alloc: &'bump Bump,
    statements: &'tx mut Vec<Statement<'bump>, &'bump Bump>,
    peer: Peer,
}

impl<'tx, 'bump> Server<'tx, 'bump> {
    /// Create a statement to insert a new server
    ///
    /// `None` for `icao` keeps the stored code, taking the column default only
    /// for a row that is new
    #[inline]
    pub fn upsert(
        &mut self,
        endpoint: &Endpoint,
        icao: impl Into<Option<IcaoCode>>,
        token: &Token,
    ) {
        let icao = icao.into();
        let peer_ip = self.peer.ip();

        self.statements.push(Statement::Parameterized(
            "INSERT INTO servers (endpoint,icao,token,contributors,cont_update) VALUES (?,?,?,jsonb(json_object(?,json_object())),unixepoch('now'))
            ON CONFLICT(endpoint) DO UPDATE SET
                contributors = jsonb_patch(contributors,json_object(?,json_object())),
                cont_update = unixepoch('now'),
                icao = coalesce(?,icao),
                token = ?",
            bvec!(self.alloc, [
                endpoint.to_sql(self.alloc),
                icao.unwrap_or_default().to_sql(self.alloc),
                token.to_sql(self.alloc),
                peer_ip.to_sql(self.alloc),
                peer_ip.to_sql(self.alloc),
                icao.map_or(SqliteParam::Null, |icao| icao.to_sql(self.alloc)),
                token.to_sql(self.alloc),
            ]),
        ));
    }

    /// Create a statement to remove the specified server immediately
    ///
    /// Unlike [`Self::remove_deferred`], deletion will occur regardless of how
    /// many contributors there are to the server
    #[inline]
    pub fn remove_immediate(&mut self, endpoint: &Endpoint) {
        self.statements.push(Statement::Parameterized(
            "DELETE FROM servers WHERE rowid = (SELECT MIN(rowid) FROM servers WHERE endpoint = ?)",
            bvec!(self.alloc, [endpoint.to_sql(self.alloc)]),
        ));
    }

    /// Create a statement to remove the peer as a contributor to the server
    ///
    /// This method won't immediately delete the server like [`Self::remove_immediate`]
    /// but will update it to remove the specified peer as a contributor. The server
    /// can be removed later if it no longer has contributors after a specified
    /// time period.
    #[inline]
    pub fn remove_deferred(&mut self, endpoint: &Endpoint) {
        self.statements.push(Statement::Parameterized(
            "UPDATE servers SET
                contributors = jsonb_patch(contributors,json_object(?,NULL)),
                cont_update = unixepoch('now')
            WHERE rowid = (SELECT MIN(rowid) FROM servers WHERE endpoint = ?)",
            bvec!(
                self.alloc,
                [self.peer.to_sql(self.alloc), endpoint.to_sql(self.alloc)]
            ),
        ));
    }

    /// Create a statement to update one or more server columns
    pub fn update(&mut self, endpoint: &Endpoint, icao: Option<IcaoCode>, token: Option<&Token>) {
        let stmt = match (icao, token) {
            (Some(icao), Some(token)) => Statement::Parameterized(
                "UPDATE servers SET icao = ?, token = ? WHERE rowid IN (SELECT MIN(rowid) FROM servers WHERE endpoint = ? LIMIT 1)",
                bvec!(
                    self.alloc,
                    [
                        icao.to_sql(self.alloc),
                        token.to_sql(self.alloc),
                        endpoint.to_sql(self.alloc),
                    ]
                ),
            ),
            (None, Some(token)) => Statement::Parameterized(
                "UPDATE servers SET token = ? WHERE rowid IN (SELECT MIN(rowid) FROM servers WHERE endpoint = ? LIMIT 1)",
                bvec!(
                    self.alloc,
                    [token.to_sql(self.alloc), endpoint.to_sql(self.alloc),]
                ),
            ),
            (Some(icao), None) => Statement::Parameterized(
                "UPDATE servers SET icao = ? WHERE rowid IN (SELECT MIN(rowid) FROM servers WHERE endpoint = ? LIMIT 1)",
                bvec!(
                    self.alloc,
                    [icao.to_sql(self.alloc), endpoint.to_sql(self.alloc),]
                ),
            ),
            (None, None) => {
                tracing::warn!("must update either icao or token");
                return;
            }
        };

        self.statements.push(stmt);
    }

    /// Create a statement to remove servers with no contributors whose last update is older than the specified duration
    /// from the current point in time
    #[inline]
    pub fn reap_old(max_age: std::time::Duration, alloc: &Bump) -> Statement<'_> {
        Statement::Parameterized(
            "DELETE FROM servers WHERE length(contributors) <= 1 AND unixepoch('now') - cont_update > ?",
            bvec!(alloc, [SqliteParam::Integer(max_age.as_secs() as i64)]),
        )
    }
}

/// Encodes a coordinate vector as base64 of little endian f64s
fn encode_vector<'bump>(alloc: &'bump Bump, values: &[f64]) -> Vec<u8, &'bump Bump> {
    // This is essentially our own custom version of data_encoding::encode_append/Encoder, the issue is that they both
    // rely on using a std::String so we don't have the capability of using custom allocators
    let item_len = data_encoding::BASE64_NOPAD.encode_len(8);

    let mut blob = Vec::with_capacity_in(item_len * values.len(), alloc);
    let mut ptr = blob.as_mut_ptr();

    unsafe {
        for value in values {
            data_encoding::BASE64_NOPAD.encode_mut(
                &value.to_le_bytes(),
                std::slice::from_raw_parts_mut(ptr, item_len),
            );
            ptr = ptr.byte_add(item_len);
        }

        blob.set_len(blob.capacity());
    }

    blob
}

/// Registration for any node that joins gossip, whatever services it runs.
///
/// Distinct from [`Datacenter`], which records the sites that host gameservers
/// and is what latency is reported against.
pub struct Node<'tx, 'bump> {
    alloc: &'bump Bump,
    statements: &'tx mut Vec<Statement<'bump>, &'bump Bump>,
}

impl<'tx, 'bump> Node<'tx, 'bump> {
    #[inline]
    pub fn upsert(
        &mut self,
        peer: Peer,
        qcmp: u16,
        icao: IcaoCode,
        capabilities: quilkin_types::Capabilities,
    ) {
        use std::io::Write as _;
        let mut caps =
            Vec::with_capacity_in(quilkin_types::Capabilities::MAX_STRING_LEN, self.alloc);
        write!(&mut caps, "{capabilities}").unwrap();

        self.statements.push(Statement::Parameterized(
            "INSERT INTO node (ip,port,icao,capabilities,joined)
                VALUES (?,?,?,?,unixepoch('now'))
            ON CONFLICT(ip) DO UPDATE SET
                port = excluded.port,
                icao = excluded.icao,
                capabilities = excluded.capabilities,
                joined = unixepoch('now')",
            bvec!(
                self.alloc,
                [
                    peer.to_sql(self.alloc),
                    SqliteParam::Integer(qcmp as _),
                    icao.to_sql(self.alloc),
                    SqliteParam::Text(caps),
                ]
            ),
        ));
    }

    /// Create a statement to record a node's solved coordinate.
    ///
    /// Upserts, because a node may publish a coordinate before anything has
    /// observed it connecting; the identity columns keep their defaults until
    /// it does.
    #[inline]
    pub fn coordinate(&mut self, peer: Peer, outgoing: &[f64], incoming: &[f64], round: u64) {
        debug_assert_eq!(
            outgoing.len(),
            incoming.len(),
            "coordinate vectors differ in length",
        );

        self.statements.push(Statement::Parameterized(
            "INSERT INTO node (ip,dim,outgoing,incoming,round,solved)
                VALUES (?,?,?,?,?,unixepoch('now'))
            ON CONFLICT(ip) DO UPDATE SET
                dim = excluded.dim,
                outgoing = excluded.outgoing,
                incoming = excluded.incoming,
                round = excluded.round,
                solved = excluded.solved",
            bvec!(
                self.alloc,
                [
                    peer.to_sql(self.alloc),
                    SqliteParam::Integer(outgoing.len() as _),
                    SqliteParam::Text(encode_vector(self.alloc, outgoing)),
                    SqliteParam::Text(encode_vector(self.alloc, incoming)),
                    SqliteParam::Integer(round as _),
                ]
            ),
        ));
    }

    /// Create a statement to remove the specified node
    #[inline]
    pub fn remove(&mut self, peer: Peer) {
        self.statements.push(Statement::Parameterized(
            "DELETE FROM node WHERE ip = ?",
            bvec!(self.alloc, [peer.to_sql(self.alloc)]),
        ));
    }

    /// Create a statement to remove nodes that have not refreshed within the
    /// specified duration.
    ///
    /// Backstop for a row whose departure was never observed, which happens
    /// when the server holding the connection restarts rather than the node.
    #[inline]
    pub fn reap_old(max_age: std::time::Duration, alloc: &Bump) -> Statement<'_> {
        Statement::Parameterized(
            "DELETE FROM node WHERE unixepoch('now') - joined > ?".into(),
            bvec!(alloc, [SqliteParam::Integer(max_age.as_secs() as i64)]),
        )
    }
}

pub struct Datacenter<'tx, 'bump>{alloc: &'bump Bump,
statements: &'tx mut Vec<Statement<'bump>, &'bump Bump>,};

impl<'tx, 'bump> Datacenter<'tx, 'bump> {
    #[inline]
    pub fn insert(&mut self, peer: Peer, qcmp: u16, icao: IcaoCode) {
        let params = bvec!(
        self.alloc,
            [peer.to_sql(self.alloc),
            SqliteParam::Integer(qcmp as _),
            icao.to_sql(self.alloc)]
        );

        self.statements.push(Statement::Parameterized(
            "INSERT INTO dc (ip,port,icao) VALUES (?,?,?)
            ON CONFLICT(ip) DO UPDATE SET
                port = excluded.port,
                icao = excluded.icao",
            params,
        ));
    }

    /// Create a statement to remove the specified peer
    ///
    /// The peer is also removed as a contributor for all servers it still knows
    /// of, to be cleaned up later if the server has no contributors
    ///
    /// The time for the update can be specified, defaulting to `UtcDateTime::now`
    /// if not specified
    #[inline]
    pub fn remove(&mut self, peer: Peer, update_time: Option<time::UtcDateTime>) {
        let time = update_time.unwrap_or(time::UtcDateTime::now());

        self.statements.push(Statement::Parameterized(
            "UPDATE servers SET
                contributors = jsonb_patch(contributors,json_object(?,NULL)),
                cont_update = ?
            WHERE EXISTS (SELECT 1 FROM json_each(servers.contributors) WHERE key = ?)",
            bvec!(self.alloc, [
                peer.to_sql(self.alloc),
                SqliteParam::Integer(time.unix_timestamp()),
                peer.to_sql(self.alloc),
            ]
        )));

        self.statements.push(Statement::Parameterized(
            "DELETE FROM dc WHERE rowid = (SELECT MIN(rowid) FROM dc WHERE ip = ?)",
            bvec!(self.alloc, [peer.to_sql(self.alloc)]),
        ));
    }

    /// Create a statement to update one or more datacenter columns
    pub fn update(&mut self, peer: Peer, port: Option<u16>, icao: Option<IcaoCode>) {
        let stmt = match (icao, port) {
            (Some(icao), Some(port)) => Statement::Parameterized(
                "UPDATE dc SET icao = ?, port = ? WHERE rowid IN (SELECT MIN(rowid) FROM dc WHERE ip = ? LIMIT 1)",
                bvec!(
                    self.alloc,
                    [
                        icao.to_sql(self.alloc),
                        SqliteParam::Integer(port as _),
                        peer.to_sql(self.alloc),
                    ]
                ),
            ),
            (None, Some(port)) => Statement::Parameterized(
                "UPDATE dc SET port = ? WHERE rowid IN (SELECT MIN(rowid) FROM dc WHERE ip = ? LIMIT 1)",
                bvec!(
                    self.alloc,
                    [SqliteParam::Integer(port as _), peer.to_sql(self.alloc),]
                ),
            ),
            (Some(icao), None) => Statement::Parameterized(
                "UPDATE dc SET icao = ? WHERE rowid IN (SELECT MIN(rowid) FROM dc WHERE ip = ? LIMIT 1)",
                bvec!(
                    self.alloc,
                    [icao.to_sql(self.alloc), peer.to_sql(self.alloc),]
                ),
            ),
            (None, None) => {
                tracing::warn!("must update either icao or port");
                return;
            }
        };

        self.statements.push(stmt);
    }
}

pub fn exec_interruptible(
    tx: &InterruptibleTransaction<Transaction<'_>>,
    statements: &[Statement<'_>],
) -> Result<usize, rusqlite::Error> {
    let mut rows = 0;
    for stmt in statements {
        rows += exec_single_interruptible(tx, stmt)?;
    }

    Ok(rows)
}

#[inline]
pub fn exec_single_interruptible(
    tx: &InterruptibleTransaction<Transaction<'_>>,
    statement: &Statement<'_>,
) -> Result<usize, rusqlite::Error> {
    let mut prepped = tx.prepare_cached(statement.query())?;
    match statement {
        Statement::Simple(_) => prepped.execute([]),
        Statement::Parameterized(_, params) => prepped.execute(rusqlite::params_from_iter(params)),
    }
}

#[cfg(test)]
mod test {
    #[test]
    fn encodes_vector() {
        #[track_caller]
        fn assert_matches(alloc: &bumpalo::Bump, input: &[f64]) {
            let ours = super::encode_vector(alloc, input);

            let theirs = {
                let mut o = String::new();
                static SIGH: data_encoding::Encoding = data_encoding::BASE64_NOPAD;
                let mut encoder = SIGH.new_encoder(&mut o);

                for v in input {
                    encoder.append(&v.to_le_bytes());
                }

                encoder.finalize();
                o
            };

            let ours = std::str::from_utf8(&ours).expect("this should not happen");

            assert_eq!(ours, theirs);
        }

        let mut alloc = bumpalo::Bump::new();

        const TESTS: &[&[f64]] = &[&[1.], &[0.1, 1.1, 0.0], &[99.; 2001], &[]];

        for tests in TESTS {
            alloc.reset();

            assert_matches(&alloc, tests);
        }
    }
}
