//! Tests of bulk loading into SQL Server: which columns and values take
//! the bulk path, and loads against the shared reusable server. Tables
//! are named `e2e_bulk_*`, unused by any other test, and dropped before
//! they are made.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use tiberius::{
    BaseMetaDataColumn, ColumnData, ColumnFlag, FixedLenType, TypeInfo, VarLenContext, VarLenType,
};

use super::bind::Cols;
use super::bulk::{self, BulkCache, Column, Kind, column, loadable, rescale, stamp, value};
use crate::connections::{Database, Pool};
use crate::dialect::Dialect;
use crate::nodes::testservers::{setup, sqlserver, texts};
use crate::types;

/// A writeable column of type `ty`, nullable or not.
fn base(ty: TypeInfo, nullable: bool) -> BaseMetaDataColumn {
    BaseMetaDataColumn {
        flags: if nullable {
            ColumnFlag::Updateable | ColumnFlag::Nullable
        } else {
            ColumnFlag::Updateable.into()
        },
        ty,
        table_name: None,
    }
}

/// A variable-length type `ty` of `len` bytes.
fn var(ty: VarLenType, len: usize) -> TypeInfo {
    TypeInfo::VarLenSized(VarLenContext::new(ty, len, None))
}

/// A nullable column of `kind`.
const fn nullable(kind: Kind) -> Column {
    Column {
        kind,
        nullable: true,
    }
}

/// Every type bulk loading handles is described with its size, fixed
/// types never as nullable.
#[test]
fn describes_handled_types() {
    let cases = [
        (TypeInfo::FixedLen(FixedLenType::Int1), Kind::Int(1)),
        (TypeInfo::FixedLen(FixedLenType::Int2), Kind::Int(2)),
        (TypeInfo::FixedLen(FixedLenType::Int4), Kind::Int(4)),
        (TypeInfo::FixedLen(FixedLenType::Int8), Kind::Int(8)),
        (TypeInfo::FixedLen(FixedLenType::Float8), Kind::Float),
        (TypeInfo::FixedLen(FixedLenType::Bit), Kind::Bit),
    ];
    for (ty, kind) in cases {
        assert_eq!(
            column(&base(ty, true)),
            Some(Column {
                kind,
                nullable: false
            })
        );
    }
    let cases = [
        (var(VarLenType::Intn, 1), Kind::Int(1)),
        (var(VarLenType::Intn, 8), Kind::Int(8)),
        (var(VarLenType::Floatn, 8), Kind::Float),
        (var(VarLenType::Bitn, 1), Kind::Bit),
        (var(VarLenType::NVarchar, 20), Kind::Text(20)),
        (var(VarLenType::BigVarBin, 4), Kind::Bytes(4)),
        (var(VarLenType::Daten, 3), Kind::Date),
        (
            var(VarLenType::Datetime2, 7),
            Kind::Stamp {
                scale: 7,
                offset: false,
            },
        ),
        (
            var(VarLenType::DatetimeOffsetn, 6),
            Kind::Stamp {
                scale: 6,
                offset: true,
            },
        ),
        (
            TypeInfo::VarLenSizedPrecision {
                ty: VarLenType::Decimaln,
                size: 9,
                precision: 10,
                scale: 2,
            },
            Kind::Decimal {
                precision: 10,
                scale: 2,
            },
        ),
    ];
    for (ty, kind) in cases {
        assert_eq!(column(&base(ty.clone(), true)), Some(nullable(kind)));
        assert_eq!(
            column(&base(ty, false)).map(|c| c.nullable),
            Some(false),
            "{kind:?}"
        );
    }
}

/// Types the server would convert, stamps that would lose digits, and
/// read-only columns aren't bulk loaded.
#[test]
fn leaves_other_types() {
    let others = [
        TypeInfo::FixedLen(FixedLenType::Float4),
        TypeInfo::FixedLen(FixedLenType::Money),
        TypeInfo::FixedLen(FixedLenType::Datetime),
        var(VarLenType::Floatn, 4),
        var(VarLenType::BigVarChar, 10),
        var(VarLenType::NChar, 10),
        var(VarLenType::BigBinary, 4),
        var(VarLenType::Guid, 16),
        var(VarLenType::Datetime2, 3),
        var(VarLenType::Timen, 7),
        var(VarLenType::Money, 8),
        TypeInfo::VarLenSizedPrecision {
            ty: VarLenType::Money,
            size: 8,
            precision: 19,
            scale: 4,
        },
    ];
    for ty in others {
        assert_eq!(column(&base(ty.clone(), true)), None, "{ty:?}");
    }
    let read_only = BaseMetaDataColumn {
        flags: ColumnFlag::Nullable.into(),
        ty: TypeInfo::FixedLen(FixedLenType::Int4),
        table_name: None,
    };
    assert_eq!(column(&read_only), None);
}

/// Rescaling multiplies up, rounds half away from zero down, and reports
/// overflow.
#[test]
fn rescales() {
    assert_eq!(rescale(1234, 2, 4), Some(123_400));
    assert_eq!(rescale(1235, 3, 2), Some(124));
    assert_eq!(rescale(-1235, 3, 2), Some(-124));
    assert_eq!(rescale(1234, 3, 2), Some(123));
    assert_eq!(rescale(7, 2, 2), Some(7));
    assert_eq!(rescale(i128::MAX, 0, 1), None);
    assert_eq!(rescale(i128::MAX, 1, 0), None);
    assert_eq!(rescale(i128::MIN, 1, 0), None);
    assert_eq!(rescale(1, 0, 60), None);
    assert_eq!(rescale(1, 60, 0), None);
}

/// Stamps count days from year 1 and time in the column's increments;
/// times before 1970 and outside years 1 to 9999 are handled.
#[test]
fn stamps() {
    let t = stamp(0, 7).expect("epoch");
    assert_eq!(t.date().days(), 719_162);
    assert_eq!(t.time().increments(), 0);
    let t = stamp(-1, 6).expect("before");
    assert_eq!(t.date().days(), 719_161);
    assert_eq!(t.time().increments(), 86_399_999_999);
    assert_eq!(t.time().scale(), 6);
    let t = stamp(1_500_000, 7).expect("later");
    assert_eq!(t.time().increments(), 15_000_000);
    assert!(stamp(i64::MIN, 7).is_none());
    assert!(stamp(i64::MAX, 7).is_none());
    // 10000-01-01 is past the last day SQL Server holds.
    assert!(stamp(253_402_300_800_000_000, 7).is_none());
    assert!(stamp(253_402_300_799_999_999, 7).is_some());
}

/// One row of each type and one of nulls.
fn batch() -> RecordBatch {
    let dec = Decimal128Array::from(vec![Some(123_450_000_000), None])
        .with_precision_and_scale(types::DECIMAL_PRECISION, types::DEFAULT_SCALE)
        .expect("decimal");
    let ts = TimestampMicrosecondArray::from(vec![Some(1_700_000_000_123_456), None])
        .with_timezone(types::TIMESTAMP_TZ);
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("i", Arc::new(Int64Array::from(vec![Some(200), None]))),
        ("f", Arc::new(Float64Array::from(vec![Some(1.5), None]))),
        ("d", Arc::new(dec)),
        ("b", Arc::new(BooleanArray::from(vec![Some(true), None]))),
        ("s", Arc::new(StringArray::from(vec![Some("hé"), None]))),
        (
            "dt",
            Arc::new(Date32Array::from(vec![Some(-719_162), None])),
        ),
        ("ts", Arc::new(ts)),
        (
            "bin",
            Arc::new(BinaryArray::from(vec![Some(&b"\x00\x01"[..]), None])),
        ),
    ];
    RecordBatch::try_from_iter(cols).expect("batch")
}

/// The columns `batch` loads into.
fn targets() -> Vec<Column> {
    vec![
        nullable(Kind::Int(1)),
        nullable(Kind::Float),
        nullable(Kind::Decimal {
            precision: 10,
            scale: 2,
        }),
        nullable(Kind::Bit),
        nullable(Kind::Text(4)),
        nullable(Kind::Date),
        nullable(Kind::Stamp {
            scale: 7,
            offset: true,
        }),
        nullable(Kind::Bytes(2)),
    ]
}

/// Values go out typed as their columns take them; nulls as the column's
/// own null.
#[test]
fn values_match_columns() {
    let b = batch();
    let cols = Cols::new(&b).expect("cols");
    let to = targets();
    assert!(loadable(&cols, &to, 2));
    let row: Vec<_> = cols
        .0
        .iter()
        .zip(&to)
        .map(|(c, t)| value(c, *t, 0).expect("value"))
        .collect();
    assert_eq!(row[0], ColumnData::U8(Some(200)));
    assert_eq!(row[1], ColumnData::F64(Some(1.5)));
    let ColumnData::Numeric(Some(n)) = row[2] else {
        panic!("{:?}", row[2])
    };
    assert_eq!((n.value(), n.scale()), (1235, 2));
    assert_eq!(row[3], ColumnData::Bit(Some(true)));
    assert_eq!(row[4], ColumnData::String(Some("hé".into())));
    let ColumnData::Date(Some(d)) = row[5] else {
        panic!("{:?}", row[5])
    };
    assert_eq!(d.days(), 0);
    let ColumnData::DateTimeOffset(Some(t)) = row[6] else {
        panic!("{:?}", row[6])
    };
    assert_eq!(t.datetime2().time().scale(), 7);
    assert_eq!(row[7], ColumnData::Binary(Some((&b"\x00\x01"[..]).into())));
    let nulls: Vec<_> = cols
        .0
        .iter()
        .zip(&to)
        .map(|(c, t)| value(c, *t, 1).expect("null"))
        .collect();
    assert_eq!(nulls[0], ColumnData::U8(None));
    assert_eq!(nulls[6], ColumnData::DateTimeOffset(None));
    let mut stamp2 = to.clone();
    stamp2[6] = nullable(Kind::Stamp {
        scale: 6,
        offset: false,
    });
    assert!(matches!(
        value(&cols.0[6], stamp2[6], 0),
        Some(ColumnData::DateTime2(Some(_)))
    ));
    assert_eq!(
        value(&cols.0[6], stamp2[6], 1),
        Some(ColumnData::DateTime2(None))
    );
}

/// Every integer width takes what fits it and refuses the rest.
#[test]
fn integers_narrow_or_refuse() {
    let a = Int64Array::from(vec![-1, 300, 70_000, 3_000_000_000]);
    let b = RecordBatch::try_from_iter([("i", Arc::new(a) as ArrayRef)]).expect("batch");
    let cols = Cols::new(&b).expect("cols");
    let c = &cols.0[0];
    let fit = |w: u8| -> Vec<bool> {
        (0..4)
            .map(|r| value(c, nullable(Kind::Int(w)), r).is_some())
            .collect()
    };
    assert_eq!(fit(1), [false, false, false, false]);
    assert_eq!(fit(2), [true, true, false, false]);
    assert_eq!(fit(4), [true, true, true, false]);
    assert_eq!(fit(8), [true, true, true, true]);
    assert_eq!(
        value(c, nullable(Kind::Int(2)), 0),
        Some(ColumnData::I16(Some(-1)))
    );
    assert_eq!(
        value(c, nullable(Kind::Int(4)), 2),
        Some(ColumnData::I32(Some(70_000)))
    );
}

/// A value the column can't take as is sends the batch to plain inserts:
/// too long, too many digits, out of range, a null where none is
/// allowed, or a type the server would convert.
#[test]
fn refuses_what_does_not_fit() {
    let b = batch();
    let cols = Cols::new(&b).expect("cols");
    let mut to = targets();
    to[4] = nullable(Kind::Text(2));
    assert!(!loadable(&cols, &to, 1), "text too long");
    let mut to = targets();
    to[7] = nullable(Kind::Bytes(1));
    assert!(!loadable(&cols, &to, 1), "bytes too long");
    let mut to = targets();
    to[2] = nullable(Kind::Decimal {
        precision: 3,
        scale: 2,
    });
    assert!(!loadable(&cols, &to, 1), "too many digits");
    let mut to = targets();
    to[0] = Column {
        kind: Kind::Int(1),
        nullable: false,
    };
    assert!(loadable(&cols, &to, 1), "the first row has a value");
    assert!(!loadable(&cols, &to, 2), "null in a not-null column");
    let mut to = targets();
    to.swap(0, 1);
    assert!(!loadable(&cols, &to, 1), "integer into a float column");
    assert!(!loadable(&cols, &to[1..], 1), "fewer columns");
    assert!(bulk::compatible(&cols.0[0], Kind::Int(4)));
    assert!(!bulk::compatible(&cols.0[0], Kind::Float));
    let far = Date32Array::from(vec![3_000_000]);
    let b = RecordBatch::try_from_iter([("d", Arc::new(far) as ArrayRef)]).expect("batch");
    let cols = Cols::new(&b).expect("cols");
    assert_eq!(value(&cols.0[0], nullable(Kind::Date), 0), None);
    let neg = Decimal128Array::from(vec![12])
        .with_precision_and_scale(38, -36)
        .expect("decimal");
    let b = RecordBatch::try_from_iter([("d", Arc::new(neg) as ArrayRef)]).expect("batch");
    let cols = Cols::new(&b).expect("cols");
    let wide = nullable(Kind::Decimal {
        precision: 38,
        scale: 2,
    });
    assert_eq!(value(&cols.0[0], wide, 0), None, "overflows at scale 2");
}

/// A client of the shared SQL Server.
async fn client() -> (
    Database,
    bb8::PooledConnection<'static, crate::connections::SqlServerManager>,
) {
    let conn = serde_json::from_value(sqlserver().connection.clone()).expect("connection");
    let db = Database::open(&conn).expect("open");
    let Pool::Sqlserver(p) = &db.pool else {
        panic!("not sql server")
    };
    let c = p.get_owned().await.expect("connect");
    (db, c)
}

/// The column names of `batch`.
fn names(b: &RecordBatch) -> Vec<String> {
    b.schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

/// A batch whose values fit is bulk loaded, read back exactly, and the
/// table is described once; one that doesn't fit is left to plain
/// inserts with nothing sent, and the connection stays usable.
#[tokio::test]
async fn loads_into_sql_server() {
    setup(
        sqlserver(),
        "DROP TABLE IF EXISTS e2e_bulk_types;
         CREATE TABLE e2e_bulk_types (i TINYINT, f FLOAT, d DECIMAL(10,2), b BIT,
             s NVARCHAR(4), dt DATE, ts DATETIMEOFFSET(7), bin VARBINARY(2))",
    )
    .await;
    let (db, mut c) = client().await;
    let target = Dialect::Sqlserver.table(None, "e2e_bulk_types");
    let b = batch();
    let cols = Cols::new(&b).expect("cols");
    let mut cache = BulkCache::default();
    let n = bulk::write(&mut c, &target, &names(&b), &cols, &mut cache, 2)
        .await
        .expect("load");
    assert_eq!(n, Some(2));
    assert_eq!(
        bulk::write(&mut c, &target, &names(&b), &cols, &mut cache, 0)
            .await
            .expect("empty"),
        Some(0)
    );
    let long = RecordBatch::try_new(
        b.schema(),
        b.columns()
            .iter()
            .enumerate()
            .map(|(i, a)| {
                if i == 4 {
                    Arc::new(StringArray::from(vec![Some("too long"), None])) as ArrayRef
                } else {
                    Arc::clone(a)
                }
            })
            .collect(),
    )
    .expect("batch");
    let cols = Cols::new(&long).expect("cols");
    let n = bulk::write(&mut c, &target, &names(&b), &cols, &mut cache, 2)
        .await
        .expect("checked");
    assert_eq!(n, None);
    drop(c);
    db.close().await;
    let got = texts(
        sqlserver(),
        "SELECT CONCAT_WS('|', i, f, d, b, s, dt, CONVERT(VARCHAR(40), ts, 121),
             CONVERT(VARCHAR(10), bin, 2), CASE WHEN i IS NULL AND s IS NULL THEN 'null' END)
         FROM e2e_bulk_types ORDER BY i DESC",
    )
    .await;
    assert_eq!(
        got,
        [
            "200|1.5|12.35|1|hé|0001-01-01|2023-11-14 22:13:20.1234560 +00:00|0001",
            "null"
        ]
    );
}

/// A table with a column bulk loading doesn't handle is left to plain
/// inserts, described once.
#[tokio::test]
async fn leaves_unhandled_tables() {
    setup(
        sqlserver(),
        "DROP TABLE IF EXISTS e2e_bulk_other;
         CREATE TABLE e2e_bulk_other (i BIGINT, s VARCHAR(10))",
    )
    .await;
    let (db, mut c) = client().await;
    let target = Dialect::Sqlserver.table(None, "e2e_bulk_other");
    let b = RecordBatch::try_from_iter([
        ("i", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("s", Arc::new(StringArray::from(vec!["x"]))),
    ])
    .expect("batch");
    let cols = Cols::new(&b).expect("cols");
    let mut cache = BulkCache::default();
    for _ in 0..2 {
        let n = bulk::write(&mut c, &target, &names(&b), &cols, &mut cache, 1)
            .await
            .expect("described");
        assert_eq!(n, None);
    }
    drop(c);
    db.close().await;
    assert_eq!(
        texts(
            sqlserver(),
            "SELECT CAST(COUNT(*) AS VARCHAR) FROM e2e_bulk_other"
        )
        .await,
        ["0"]
    );
}
