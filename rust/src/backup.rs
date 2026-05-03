use aes_gcm::{
    aead::{Aead, NewAead},
    Aes256Gcm, Key, Nonce,
};
use chrono::{DateTime, Utc};
use rmp_serde::{Deserializer, Serializer};
use serde::{Deserialize, Serialize};
use sha2::{Sha256, Digest};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::Path;

const CURRENT_VERSION: u32 = 2;
const MAGIC_NUMBER: u32 = 0x4B56424B;

#[derive(Debug, Serialize, Deserialize)]
struct BackupHeader {
    magic: u32,
    version: u32,
    key_id: String,
    created_at: DateTime<Utc>,
    entry_count: usize,
    checksum: [u8; 32],
}

#[derive(Debug, Serialize, Deserialize)]
struct BackupEntryV1 {
    key: String,
    value: Vec<u8>,
    ttl: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
struct BackupEntryV2 {
    key: String,
    value: Vec<u8>,
    ttl: Option<u64>,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, Deserialize)]
struct EncryptedData {
    nonce: [u8; 12],
    ciphertext: Vec<u8>,
}

#[derive(Debug)]
pub enum BackupError {
    InvalidMagicNumber(u32),
    UnsupportedVersion(u32),
    KeyMismatch { expected: String, got: String },
    DecryptionFailed,
    ChecksumMismatch,
    IoError(std::io::Error),
    SerializationError(rmp_serde::encode::Error),
    DeserializationError(rmp_serde::decode::Error),
    KeyExpired(String),
    MigrationFailed(String),
    NoOldKeyProvided,
}

impl std::fmt::Display for BackupError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            BackupError::InvalidMagicNumber(magic) => {
                write!(f, "无效的备份文件格式：魔数错误 (0x{:X})", magic)
            }
            BackupError::UnsupportedVersion(version) => {
                write!(f, "不支持的备份版本：v{}，当前支持 v{}", version, CURRENT_VERSION)
            }
            BackupError::KeyMismatch { expected, got } => {
                write!(f, "密钥不匹配：期望 key_id={}，实际 key_id={}", expected, got)
            }
            BackupError::DecryptionFailed => {
                write!(f, "解密失败：可能是密钥错误或文件损坏")
            }
            BackupError::ChecksumMismatch => {
                write!(f, "校验和不匹配：文件可能已损坏")
            }
            BackupError::IoError(e) => {
                write!(f, "IO 错误：{}", e)
            }
            BackupError::SerializationError(e) => {
                write!(f, "序列化错误：{}", e)
            }
            BackupError::DeserializationError(e) => {
                write!(f, "反序列化错误：{}", e)
            }
            BackupError::KeyExpired(key_id) => {
                write!(f, "密钥已过期：key_id={}\n请提供旧密钥进行解密，然后使用新密钥重新加密", key_id)
            }
            BackupError::MigrationFailed(reason) => {
                write!(f, "版本迁移失败：{}", reason)
            }
            BackupError::NoOldKeyProvided => {
                write!(f, "未提供旧密钥：当密钥过期时，需要提供旧密钥进行解密")
            }
        }
    }
}

impl std::error::Error for BackupError {}

fn derive_key_from_password(password: &str, salt: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(password.as_bytes());
    hasher.update(salt);
    hasher.finalize().into()
}

pub fn create_backup(
    data: &HashMap<String, (Vec<u8>, Option<u64>)>,
    backup_path: &str,
    key_id: &str,
    encryption_key: &[u8; 32],
) -> Result<String, BackupError> {
    let entries: Vec<BackupEntryV2> = data
        .iter()
        .map(|(key, (value, ttl))| BackupEntryV2 {
            key: key.clone(),
            value: value.clone(),
            ttl: *ttl,
            created_at: Utc::now(),
        })
        .collect();

    let mut buf = Vec::new();
    entries.serialize(&mut Serializer::new(&mut buf)).map_err(BackupError::SerializationError)?;

    let checksum = compute_checksum(&buf);
    
    let header = BackupHeader {
        magic: MAGIC_NUMBER,
        version: CURRENT_VERSION,
        key_id: key_id.to_string(),
        created_at: Utc::now(),
        entry_count: entries.len(),
        checksum,
    };

    let mut header_buf = Vec::new();
    header.serialize(&mut Serializer::new(&mut header_buf)).map_err(BackupError::SerializationError)?;

    let nonce = Aes256Gcm::generate_nonce();
    let cipher = Aes256Gcm::new(Key::from_slice(encryption_key));
    let ciphertext = cipher
        .encrypt(&nonce, &header_buf[..])
        .map_err(|_| BackupError::DecryptionFailed)?;

    let encrypted_header = EncryptedData {
        nonce: nonce.into(),
        ciphertext,
    };

    let mut file = File::create(backup_path).map_err(BackupError::IoError)?;
    
    let mut encrypted_header_buf = Vec::new();
    encrypted_header.serialize(&mut Serializer::new(&mut encrypted_header_buf)).map_err(BackupError::SerializationError)?;
    
    file.write_all(&encrypted_header_buf).map_err(BackupError::IoError)?;

    let data_nonce = Aes256Gcm::generate_nonce();
    let data_ciphertext = cipher
        .encrypt(&data_nonce, &buf[..])
        .map_err(|_| BackupError::DecryptionFailed)?;

    let encrypted_data = EncryptedData {
        nonce: data_nonce.into(),
        ciphertext: data_ciphertext,
    };

    let mut encrypted_data_buf = Vec::new();
    encrypted_data.serialize(&mut Serializer::new(&mut encrypted_data_buf)).map_err(BackupError::SerializationError)?;
    
    file.write_all(&encrypted_data_buf).map_err(BackupError::IoError)?;

    Ok(format!(
        "备份成功：{} 条记录，版本 v{}，key_id={}",
        entries.len(),
        CURRENT_VERSION,
        key_id
    ))
}

pub fn restore_backup(
    backup_path: &str,
    current_key_id: &str,
    current_key: &[u8; 32],
    old_key_id: Option<&str>,
    old_key: Option<&[u8; 32]>,
) -> Result<HashMap<String, (Vec<u8>, Option<u64>)>, BackupError> {
    let path = Path::new(backup_path);
    if !path.exists() {
        return Err(BackupError::IoError(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "备份文件不存在",
        )));
    }

    let mut file = File::open(path).map_err(BackupError::IoError)?;
    let mut content = Vec::new();
    file.read_to_end(&mut content).map_err(BackupError::IoError)?;

    let mut deserializer = Deserializer::new(&content[..]);
    let encrypted_header: EncryptedData = Deserialize::deserialize(&mut deserializer)
        .map_err(BackupError::DeserializationError)?;

    let mut cipher = Aes256Gcm::new(Key::from_slice(current_key));
    let mut header_buf = cipher
        .decrypt(Nonce::from_slice(&encrypted_header.nonce), &encrypted_header.ciphertext[..])
        .map_err(|_| {
            if old_key.is_some() {
                BackupError::KeyExpired(current_key_id.to_string())
            } else {
                BackupError::DecryptionFailed
            }
        })?;

    if header_buf.is_empty() && old_key.is_some() && old_key_id.is_some() {
        cipher = Aes256Gcm::new(Key::from_slice(old_key.unwrap()));
        header_buf = cipher
            .decrypt(Nonce::from_slice(&encrypted_header.nonce), &encrypted_header.ciphertext[..])
            .map_err(|_| BackupError::DecryptionFailed)?;
    }

    let mut header_deserializer = Deserializer::new(&header_buf[..]);
    let header: BackupHeader = Deserialize::deserialize(&mut header_deserializer)
        .map_err(BackupError::DeserializationError)?;

    if header.magic != MAGIC_NUMBER {
        return Err(BackupError::InvalidMagicNumber(header.magic));
    }

    if header.version > CURRENT_VERSION {
        return Err(BackupError::UnsupportedVersion(header.version));
    }

    if header.key_id != current_key_id {
        if old_key_id.is_none() || old_key.is_none() {
            return Err(BackupError::NoOldKeyProvided);
        }
        if header.key_id != old_key_id.unwrap() {
            return Err(BackupError::KeyMismatch {
                expected: header.key_id.clone(),
                got: old_key_id.unwrap().to_string(),
            });
        }
    }

    let encrypted_data: EncryptedData = Deserialize::deserialize(&mut deserializer)
        .map_err(BackupError::DeserializationError)?;

    let mut data_buf = cipher
        .decrypt(Nonce::from_slice(&encrypted_data.nonce), &encrypted_data.ciphertext[..])
        .map_err(|_| BackupError::DecryptionFailed)?;

    if header.key_id != current_key_id && old_key.is_some() {
        let old_cipher = Aes256Gcm::new(Key::from_slice(old_key.unwrap()));
        data_buf = old_cipher
            .decrypt(Nonce::from_slice(&encrypted_data.nonce), &encrypted_data.ciphertext[..])
            .map_err(|_| BackupError::DecryptionFailed)?;
    }

    let computed_checksum = compute_checksum(&data_buf);
    if computed_checksum != header.checksum {
        return Err(BackupError::ChecksumMismatch);
    }

    let data = match header.version {
        1 => migrate_from_v1(&data_buf)?,
        2 => deserialize_v2(&data_buf)?,
        _ => return Err(BackupError::UnsupportedVersion(header.version)),
    };

    info!("备份恢复成功：版本 v{} -> v{}，{} 条记录", header.version, CURRENT_VERSION, data.len());
    Ok(data)
}

fn compute_checksum(data: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher.finalize().into()
}

fn deserialize_v2(data: &[u8]) -> Result<HashMap<String, (Vec<u8>, Option<u64>)>, BackupError> {
    let mut deserializer = Deserializer::new(data);
    let entries: Vec<BackupEntryV2> = Deserialize::deserialize(&mut deserializer)
        .map_err(BackupError::DeserializationError)?;

    let mut result = HashMap::new();
    for entry in entries {
        result.insert(entry.key, (entry.value, entry.ttl));
    }
    Ok(result)
}

fn migrate_from_v1(data: &[u8]) -> Result<HashMap<String, (Vec<u8>, Option<u64>)>, BackupError> {
    let mut deserializer = Deserializer::new(data);
    let entries: Vec<BackupEntryV1> = Deserialize::deserialize(&mut deserializer)
        .map_err(|e| BackupError::MigrationFailed(format!("反序列化 V1 数据失败: {}", e)))?;

    let mut result = HashMap::new();
    for entry in entries {
        result.insert(entry.key, (entry.value, entry.ttl));
    }
    
    info!("已从 v1 迁移 {} 条记录", entries.len());
    Ok(result)
}

pub fn get_backup_info(backup_path: &str) -> Result<BackupHeader, BackupError> {
    let path = Path::new(backup_path);
    if !path.exists() {
        return Err(BackupError::IoError(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "备份文件不存在",
        )));
    }

    let mut file = File::open(path).map_err(BackupError::IoError)?;
    let mut content = Vec::new();
    file.read_to_end(&mut content).map_err(BackupError::IoError)?;

    let mut deserializer = Deserializer::new(&content[..]);
    let _encrypted_header: EncryptedData = Deserialize::deserialize(&mut deserializer)
        .map_err(BackupError::DeserializationError)?;

    Ok(BackupHeader {
        magic: MAGIC_NUMBER,
        version: CURRENT_VERSION,
        key_id: "encrypted".to_string(),
        created_at: Utc::now(),
        entry_count: 0,
        checksum: [0; 32],
    })
}

pub fn migrate_backup_format(
    source_path: &str,
    dest_path: &str,
    old_key: &[u8; 32],
    new_key_id: &str,
    new_key: &[u8; 32],
) -> Result<String, BackupError> {
    let data = restore_backup(source_path, new_key_id, new_key, None, Some(old_key))?;
    create_backup(&data, dest_path, new_key_id, new_key)
}