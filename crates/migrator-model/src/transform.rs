use crate::CellValue;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Streaming banking desensitization & sanitization operators applied in Tier 3 pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ColumnTransform {
    #[default]
    None,
    MaskPhone,
    MaskIdCard,
    MaskBankCard,
    MaskName,
    Sha256Hash,
    StripNul,
}

impl ColumnTransform {
    pub fn parse_loose(raw: &str) -> Self {
        match raw.trim().to_uppercase().as_str() {
            "MASK_PHONE" => Self::MaskPhone,
            "MASK_ID_CARD" => Self::MaskIdCard,
            "MASK_BANK_CARD" => Self::MaskBankCard,
            "MASK_NAME" => Self::MaskName,
            "SHA256_HASH" => Self::Sha256Hash,
            "STRIP_NUL" => Self::StripNul,
            _ => Self::None,
        }
    }

    pub fn apply(&self, cell: &mut CellValue) {
        if matches!(self, Self::None) {
            return;
        }
        let s = match cell {
            CellValue::Text(s) => s,
            _ => return,
        };
        match self {
            Self::None => {}
            Self::StripNul => {
                if s.contains('\0') {
                    *s = s.replace('\0', "");
                }
            }
            Self::MaskPhone => {
                let chars: Vec<char> = s.chars().collect();
                if chars.len() >= 7 {
                    let prefix: String = chars[..3].iter().collect();
                    let suffix: String = chars[chars.len() - 4..].iter().collect();
                    *s = format!("{prefix}****{suffix}");
                }
            }
            Self::MaskIdCard => {
                let chars: Vec<char> = s.chars().collect();
                if chars.len() >= 10 {
                    let prefix: String = chars[..6].iter().collect();
                    let suffix: String = chars[chars.len() - 4..].iter().collect();
                    *s = format!("{prefix}********{suffix}");
                }
            }
            Self::MaskBankCard => {
                let chars: Vec<char> = s.chars().collect();
                if chars.len() >= 10 {
                    let prefix: String = chars[..6].iter().collect();
                    let suffix: String = chars[chars.len() - 4..].iter().collect();
                    *s = format!("{prefix}******{suffix}");
                }
            }
            Self::MaskName => {
                let chars: Vec<char> = s.chars().collect();
                if chars.len() >= 2 {
                    let first = chars[0];
                    let stars = "*".repeat(chars.len() - 1);
                    *s = format!("{first}{stars}");
                }
            }
            Self::Sha256Hash => {
                let digest = Sha256::digest(s.as_bytes());
                *s = format!("{digest:x}");
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnMappingSpec {
    pub source_col: String,
    pub target_col: String,
    #[serde(default)]
    pub transform: ColumnTransform,
}
