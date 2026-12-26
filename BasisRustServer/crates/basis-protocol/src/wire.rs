// Keep numeric wire IDs next to their variants. Storage rejects unknown IDs,
// while some older message types specify a fallback for unrecognized bytes.
macro_rules! u8_enum {
    ($name:ident { $($variant:ident = $id:literal),+ $(,)? } $(=> $fallback:ident)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        #[repr(u8)]
        pub enum $name { $($variant = $id),+ }

        u8_enum!(@decode $name { $($id => $variant),+ } $($fallback)?);
    };
    (@decode $name:ident { $($id:literal => $variant:ident),+ }) => {
        impl TryFrom<u8> for $name {
            type Error = ();
            fn try_from(value: u8) -> Result<Self, Self::Error> {
                match value {
                    $($id => Ok(Self::$variant),)+
                    _ => Err(()),
                }
            }
        }
    };
    (@decode $name:ident { $($id:literal => $variant:ident),+ } $fallback:ident) => {
        impl From<u8> for $name {
            fn from(value: u8) -> Self {
                match value {
                    $($id => Self::$variant,)+
                    _ => Self::$fallback,
                }
            }
        }
    };
}

pub(crate) use u8_enum;
