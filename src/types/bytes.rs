use crate::decode::Decode;
use crate::encode::{Encode, IsNull};
use crate::error::BoxDynError;
use crate::rqlite;
use crate::type_info::DataType;
use crate::types::Type;
use crate::{Rqlite, RqliteTypeInfo, RqliteValueRef};

impl Type<Rqlite> for [u8] {
    fn type_info() -> RqliteTypeInfo {
        RqliteTypeInfo(DataType::Blob)
    }

    fn compatible(ty: &RqliteTypeInfo) -> bool {
        matches!(ty.0, DataType::Blob)
    }
}

impl<'q> Encode<'q, Rqlite> for &'q [u8] {
    fn encode_by_ref(&self, args: &mut Vec<rqlite::Value>) -> Result<IsNull, BoxDynError> {
        args.push(rqlite::Value::Array(
            self.iter()
                .copied()
                .map(|byte| rqlite::Value::Number(byte.into()))
                .collect(),
        ));

        Ok(IsNull::No)
    }
}

impl<'r> Decode<'r, Rqlite> for &'r [u8] {
    fn decode(value: RqliteValueRef<'r>) -> Result<Self, BoxDynError> {
        value.blob()
    }
}

impl Type<Rqlite> for Box<[u8]> {
    fn type_info() -> RqliteTypeInfo {
        <[u8] as Type<Rqlite>>::type_info()
    }

    fn compatible(ty: &RqliteTypeInfo) -> bool {
        <[u8] as Type<Rqlite>>::compatible(ty)
    }
}

impl Encode<'_, Rqlite> for Box<[u8]> {
    fn encode(self, args: &mut Vec<rqlite::Value>) -> Result<IsNull, BoxDynError> {
        <&[u8] as Encode<Rqlite>>::encode(&self.as_ref(), args)
    }

    fn encode_by_ref(&self, args: &mut Vec<rqlite::Value>) -> Result<IsNull, BoxDynError> {
        <&[u8] as Encode<Rqlite>>::encode(&self.as_ref(), args)
    }
}

impl Decode<'_, Rqlite> for Box<[u8]> {
    fn decode(value: RqliteValueRef<'_>) -> Result<Self, BoxDynError> {
        Ok(Box::from(value.blob()?))
    }
}

impl Type<Rqlite> for Vec<u8> {
    fn type_info() -> RqliteTypeInfo {
        <[u8] as Type<Rqlite>>::type_info()
    }

    fn compatible(ty: &RqliteTypeInfo) -> bool {
        <[u8] as Type<Rqlite>>::compatible(ty)
    }
}

impl<'q> Encode<'q, Rqlite> for Vec<u8> {
    fn encode(self, args: &mut Vec<rqlite::Value>) -> Result<IsNull, BoxDynError> {
        <&[u8] as Encode<Rqlite>>::encode(&self.as_slice(), args)
    }

    fn encode_by_ref(&self, args: &mut Vec<rqlite::Value>) -> Result<IsNull, BoxDynError> {
        <&[u8] as Encode<Rqlite>>::encode(&self.as_slice(), args)
    }
}

impl Decode<'_, Rqlite> for Vec<u8> {
    fn decode(value: RqliteValueRef<'_>) -> Result<Self, BoxDynError> {
        Ok(value.blob()?.to_vec())
    }
}
