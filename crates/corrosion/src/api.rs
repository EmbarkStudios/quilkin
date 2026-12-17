use bumpalo::Bump;
use rusqlite::types;

pub enum SqliteParam<'bump> {
    // Null,
    // Bool(bool),
    // Real(f64),
    Null,
    Integer(i64),
    Text(Vec<u8, &'bump Bump>),
    //Blob(SmallVec<[u8; 512]>),
    //Json(Box<RawValue>),
}

impl rusqlite::ToSql for SqliteParam<'_> {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        use types::{ToSqlOutput, Value, ValueRef};

        let r = match self {
            SqliteParam::Null => ToSqlOutput::Owned(Value::Null),
            // SqliteParam::Bool(v) => ToSqlOutput::Owned(Value::Integer(*v as i64)),
            SqliteParam::Integer(i) => ToSqlOutput::Owned(Value::Integer(*i)),
            // SqliteParam::Real(f) => ToSqlOutput::Owned(Value::Real(*f)),
            SqliteParam::Text(t) => ToSqlOutput::Borrowed(ValueRef::Text(t)),
            // SqliteParam::Blob(b) => ToSqlOutput::Borrowed(ValueRef::Blob(b)),
            // SqliteParam::Json(map) => ToSqlOutput::Borrowed(ValueRef::Text(map.get().as_bytes())),
        };

        Ok(r)
    }
}

pub enum Statement<'bump> {
    Simple(&'static str),
    Parameterized(&'static str, Vec<SqliteParam<'bump>, &'bump Bump>),
}

impl Statement<'_> {
    #[inline]
    pub fn query(&self) -> &str {
        match self {
            Self::Simple(s) | Self::Parameterized(s, _) => s,
        }
    }
}

// #[inline]
// pub fn to_vec<'bump>(alloc: &'bump Bump, s: &[u8]) -> Vec<u8, &'bump Bump> {
//     let len = s.len();
//     let mut v = Vec::with_capacity_in(len, alloc);
//
//     if len > 0 {
//         // SAFETY: we've preallocated the required number of elements and the length
//         // is correctly set after the copy
//         unsafe {
//             s.as_ptr().copy_to_nonoverlapping(v.as_mut_ptr(), len);
//             v.set_len(len);
//         }
//     }
//
//     v
// }
