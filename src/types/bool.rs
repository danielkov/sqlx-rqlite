use crate::decode::Decode;
use crate::encode::{Encode, IsNull};
use crate::error::BoxDynError;
use crate::rqlite;
use crate::type_info::DataType;
use crate::types::Type;
use crate::{Rqlite, RqliteTypeInfo, RqliteValueRef};

impl Type<Rqlite> for bool {
    fn type_info() -> RqliteTypeInfo {
        RqliteTypeInfo(DataType::Bool)
    }

    fn compatible(ty: &RqliteTypeInfo) -> bool {
        matches!(
            ty.0,
            DataType::Bool | DataType::Int | DataType::Int64 | DataType::Numeric
        )
    }
}

impl<'q> Encode<'q, Rqlite> for bool {
    fn encode_by_ref(&self, args: &mut Vec<rqlite::Value>) -> Result<IsNull, BoxDynError> {
        args.push(rqlite::Value::Number((*self as i32).into()));

        Ok(IsNull::No)
    }
}

impl<'r> Decode<'r, Rqlite> for bool {
    fn decode(value: RqliteValueRef<'r>) -> Result<bool, BoxDynError> {
        Ok(value.boolean()?)
    }
}
