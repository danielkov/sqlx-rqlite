use crate::decode::Decode;
use crate::encode::{Encode, IsNull};
use crate::error::BoxDynError;
use crate::rqlite;
use crate::type_info::DataType;
use crate::types::Type;
use crate::{Rqlite, /*SqliteArgumentValue,*/ RqliteTypeInfo, RqliteValueRef};

impl Type<Rqlite> for f32 {
    fn type_info() -> RqliteTypeInfo {
        RqliteTypeInfo(DataType::Float)
    }

    fn compatible(ty: &RqliteTypeInfo) -> bool {
        matches!(
            ty.0,
            DataType::Float | DataType::Int | DataType::Int64 | DataType::Numeric
        )
    }
}

impl<'q> Encode<'q, Rqlite> for f32 {
    fn encode_by_ref(&self, args: &mut Vec<rqlite::Value>) -> Result<IsNull, BoxDynError> {
        args.push(rqlite::Value::from(*self));

        Ok(IsNull::No)
    }
}

impl<'r> Decode<'r, Rqlite> for f32 {
    fn decode(value: RqliteValueRef<'r>) -> Result<f32, BoxDynError> {
        Ok(value.double()? as f32)
    }
}

impl Type<Rqlite> for f64 {
    fn type_info() -> RqliteTypeInfo {
        RqliteTypeInfo(DataType::Float)
    }

    fn compatible(ty: &RqliteTypeInfo) -> bool {
        matches!(
            ty.0,
            DataType::Float | DataType::Int | DataType::Int64 | DataType::Numeric
        )
    }
}

impl<'q> Encode<'q, Rqlite> for f64 {
    fn encode_by_ref(&self, args: &mut Vec<rqlite::Value>) -> Result<IsNull, BoxDynError> {
        args.push(rqlite::Value::from(*self));

        Ok(IsNull::No)
    }
}

impl<'r> Decode<'r, Rqlite> for f64 {
    fn decode(value: RqliteValueRef<'r>) -> Result<f64, BoxDynError> {
        Ok(value.double()?)
    }
}
