use std::collections::{BTreeMap, };
use std::fs::{File, OpenOptions};
use std::io::{ BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

// 错误类型定义
#[derive(Debug)]
pub enum DbError {
    Io(std::io::Error),
    KeyNotFound,
    Serialization(String),
}

impl From<std::io::Error> for DbError {
    fn from(error: std::io::Error) -> Self {
        DbError::Io(error)
    }
}

type Result<T> = std::result::Result<T, DbError>;

// 日志条目类型
#[derive(Debug, Clone)]
pub enum LogEntry {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

impl LogEntry {
    fn to_bytes(&self) -> Vec<u8> {
        match self {
            LogEntry::Put { key, value } => {
                let mut bytes = Vec::new();
                bytes.push(0); // Put操作标识
                bytes.extend_from_slice(&(key.len() as u32).to_le_bytes());
                bytes.extend_from_slice(key);
                bytes.extend_from_slice(&(value.len() as u32).to_le_bytes());
                bytes.extend_from_slice(value);
                bytes
            }
            LogEntry::Delete { key } => {
                let mut bytes = Vec::new();
                bytes.push(1); // Delete操作标识
                bytes.extend_from_slice(&(key.len() as u32).to_le_bytes());
                bytes.extend_from_slice(key);
                bytes
            }
        }
    }

    fn from_bytes(mut bytes: &[u8]) -> Result<(LogEntry, usize)> {
        if bytes.is_empty() {
            return Err(DbError::Serialization("Empty bytes".to_string()));
        }

        let op_type = bytes[0];
        bytes = &bytes[1..];
        let mut consumed = 1;

        if bytes.len() < 4 {
            return Err(DbError::Serialization("Invalid key length".to_string()));
        }

        let key_len = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
        bytes = &bytes[4..];
        consumed += 4;

        if bytes.len() < key_len {
            return Err(DbError::Serialization("Invalid key data".to_string()));
        }

        let key = bytes[..key_len].to_vec();
        bytes = &bytes[key_len..];
        consumed += key_len;

        match op_type {
            0 => {
                // Put操作
                if bytes.len() < 4 {
                    return Err(DbError::Serialization("Invalid value length".to_string()));
                }

                let value_len = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
                bytes = &bytes[4..];
                consumed += 4;

                if bytes.len() < value_len {
                    return Err(DbError::Serialization("Invalid value data".to_string()));
                }

                let value = bytes[..value_len].to_vec();
                consumed += value_len;

                Ok((LogEntry::Put { key, value }, consumed))
            }
            1 => {
                // Delete操作
                Ok((LogEntry::Delete { key }, consumed))
            }
            _ => Err(DbError::Serialization("Unknown operation type".to_string())),
        }
    }
}

// WAL (Write-Ahead Log) 实现
pub struct WriteAheadLog {
    file: BufWriter<File>,
    path: PathBuf,
}

impl WriteAheadLog {
    pub fn new<P: AsRef<Path>>(path: P) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        
        Ok(WriteAheadLog {
            file: BufWriter::new(file),
            path,
        })
    }

    pub fn append(&mut self, entry: &LogEntry) -> Result<()> {
        let bytes = entry.to_bytes();
        self.file.write_all(&bytes)?;
        self.file.flush()?;
        Ok(())
    }

    pub fn recover(&self) -> Result<Vec<LogEntry>> {
        let file = File::open(&self.path)?;
        let mut reader = BufReader::new(file);
        let mut entries = Vec::new();
        let mut buffer = Vec::new();
        
        reader.read_to_end(&mut buffer)?;
        let mut offset = 0;
        
        while offset < buffer.len() {
            match LogEntry::from_bytes(&buffer[offset..]) {
                Ok((entry, consumed)) => {
                    entries.push(entry);
                    offset += consumed;
                }
                Err(_) => break, // 数据损坏或结束
            }
        }
        
        Ok(entries)
    }

    pub fn clear(&mut self) -> Result<()> {
        self.file = BufWriter::new(File::create(&self.path)?);
        Ok(())
    }
}

// MemTable (内存表) 实现
pub struct MemTable {
    data: BTreeMap<Vec<u8>, Option<Vec<u8>>>, // None表示删除
    size: usize,
    max_size: usize,
}

impl MemTable {
    pub fn new(max_size: usize) -> Self {
        MemTable {
            data: BTreeMap::new(),
            size: 0,
            max_size,
        }
    }

    pub fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> bool {
        let new_size = key.len() + value.len();
        
        // 检查是否超过最大大小
        if self.size + new_size > self.max_size && !self.data.is_empty() {
            return false; // 需要刷新到磁盘
        }

        if let Some(old_value) = self.data.insert(key.clone(), Some(value.clone())) {
            // 更新现有键
            if let Some(old_val) = old_value {
                self.size = self.size - key.len() - old_val.len() + key.len() + value.len();
            } else {
                self.size += key.len() + value.len();
            }
        } else {
            // 新键
            self.size += key.len() + value.len();
        }
        
        true
    }

    pub fn get(&self, key: &[u8]) -> Option<Option<Vec<u8>>> {
        self.data.get(key).cloned()
    }

    pub fn delete(&mut self, key: Vec<u8>) -> bool {
        if self.size + key.len() > self.max_size && !self.data.is_empty() {
            return false;
        }

        self.data.insert(key.clone(), None);
        self.size += key.len();
        true
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Vec<u8>, &Option<Vec<u8>>)> {
        self.data.iter()
    }

    pub fn clear(&mut self) {
        self.data.clear();
        self.size = 0;
    }
}

// SSTable (Sorted String Table) 实现
pub struct SSTable {
    path: PathBuf,
    index: BTreeMap<Vec<u8>, u64>, // key -> file offset
}

impl SSTable {
    pub fn new<P: AsRef<Path>>(path: P) -> Self {
        SSTable {
            path: path.as_ref().to_path_buf(),
            index: BTreeMap::new(),
        }
    }

    pub fn write_from_memtable(&mut self, memtable: &MemTable) -> Result<()> {
        let mut file = BufWriter::new(File::create(&self.path)?);
        let mut offset = 0u64;

        for (key, value_opt) in memtable.iter() {
            self.index.insert(key.clone(), offset);
            
            // 写入键长度和键
            file.write_all(&(key.len() as u32).to_le_bytes())?;
            file.write_all(key)?;
            offset += 4 + key.len() as u64;

            // 写入值
            match value_opt {
                Some(value) => {
                    file.write_all(&[0u8])?; // 0 表示正常值
                    file.write_all(&(value.len() as u32).to_le_bytes())?;
                    file.write_all(value)?;
                    offset += 1 + 4 + value.len() as u64;
                }
                None => {
                    file.write_all(&[1u8])?; // 1 表示删除标记
                    offset += 1;
                }
            }
        }

        file.flush()?;
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(&offset) = self.index.get(key) {
            let mut file = File::open(&self.path)?;
            file.seek(SeekFrom::Start(offset))?;

            // 读取键长度和键进行验证
            let mut key_len_buf = [0u8; 4];
            file.read_exact(&mut key_len_buf)?;
            let key_len = u32::from_le_bytes(key_len_buf) as usize;

            let mut stored_key = vec![0u8; key_len];
            file.read_exact(&mut stored_key)?;

            if stored_key != key {
                return Err(DbError::Serialization("Key mismatch".to_string()));
            }

            // 读取值类型标记
            let mut value_type = [0u8; 1];
            file.read_exact(&mut value_type)?;

            match value_type[0] {
                0 => {
                    // 正常值
                    let mut value_len_buf = [0u8; 4];
                    file.read_exact(&mut value_len_buf)?;
                    let value_len = u32::from_le_bytes(value_len_buf) as usize;

                    let mut value = vec![0u8; value_len];
                    file.read_exact(&mut value)?;
                    Ok(Some(value))
                }
                1 => {
                    // 删除标记
                    Ok(None)
                }
                _ => Err(DbError::Serialization("Invalid value type".to_string())),
            }
        } else {
            Err(DbError::KeyNotFound)
        }
    }

    pub fn keys(&self) -> impl Iterator<Item = &Vec<u8>> {
        self.index.keys()
    }
}

// 数据库主结构
pub struct SimpleDB {
    data_dir: PathBuf,
    memtable: Arc<RwLock<MemTable>>,
    immutable_memtables: Arc<Mutex<Vec<MemTable>>>,
    sstables: Arc<RwLock<Vec<SSTable>>>,
    wal: Arc<Mutex<WriteAheadLog>>,
    next_sstable_id: Arc<Mutex<u64>>,
}

impl SimpleDB {
    pub fn open<P: AsRef<Path>>(data_dir: P) -> Result<Self> {
        let data_dir = data_dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&data_dir)?;

        let wal_path = data_dir.join("wal.log");
        let mut wal = WriteAheadLog::new(wal_path)?;

        let memtable = Arc::new(RwLock::new(MemTable::new(1024 * 1024))); // 1MB

        // 从WAL恢复数据
        let entries = wal.recover()?;
        {
            let mut mt = memtable.write().unwrap();
            for entry in entries {
                match entry {
                    LogEntry::Put { key, value } => {
                        mt.put(key, value);
                    }
                    LogEntry::Delete { key } => {
                        mt.delete(key);
                    }
                }
            }
        }

        // 加载现有的SSTable
        let mut sstables = Vec::new();
        let mut next_id = 0u64;
        
        if let Ok(entries) = std::fs::read_dir(&data_dir) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    if name.starts_with("sstable_") && name.ends_with(".sst") {
                        if let Ok(id) = name[8..name.len()-4].parse::<u64>() {
                            let mut sstable = SSTable::new(entry.path());
                            // 这里应该加载索引，简化版本跳过
                            sstables.push(sstable);
                            next_id = next_id.max(id + 1);
                        }
                    }
                }
            }
        }

        Ok(SimpleDB {
            data_dir,
            memtable,
            immutable_memtables: Arc::new(Mutex::new(Vec::new())),
            sstables: Arc::new(RwLock::new(sstables)),
            wal: Arc::new(Mutex::new(wal)),
            next_sstable_id: Arc::new(Mutex::new(next_id)),
        })
    }

    pub fn put(&self, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        // 写入WAL
        {
            let mut wal = self.wal.lock().unwrap();
            wal.append(&LogEntry::Put { key: key.clone(), value: value.clone() })?;
        }

        // 尝试写入MemTable
        let key_clone = key.clone();
        let value_clone = value.clone();
        let needs_flush = {
            let mut memtable = self.memtable.write().unwrap();
            !memtable.put(key_clone, value_clone)
        };

        if needs_flush {
            self.flush_memtable()?;
            // 重试写入
            let mut memtable = self.memtable.write().unwrap();
            memtable.put(key.clone(), value.clone());
        }

        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        // 首先检查MemTable
        {
            let memtable = self.memtable.read().unwrap();
            if let Some(value_opt) = memtable.get(key) {
                return Ok(value_opt);
            }
        }

        // 检查不可变MemTable
        {
            let immutable = self.immutable_memtables.lock().unwrap();
            for mt in immutable.iter().rev() {
                if let Some(value_opt) = mt.get(key) {
                    return Ok(value_opt);
                }
            }
        }

        // 检查SSTable（从新到旧）
        {
            let sstables = self.sstables.read().unwrap();
            for sstable in sstables.iter().rev() {
                match sstable.get(key) {
                    Ok(Some(value)) => return Ok(Some(value)),
                    Ok(None) => return Ok(None), // 找到删除标记
                    Err(DbError::KeyNotFound) => continue,
                    Err(e) => return Err(e),
                }
            }
        }

        Ok(None)
    }

    pub fn delete(&self, key: Vec<u8>) -> Result<()> {
        // 写入WAL
        {
            let mut wal = self.wal.lock().unwrap();
            wal.append(&LogEntry::Delete { key: key.clone() })?;
        }

        // 写入删除标记到MemTable
        let needs_flush = {
            let mut memtable = self.memtable.write().unwrap();
            !memtable.delete(key.clone())
        };

        if needs_flush {
            self.flush_memtable()?;
            let mut memtable = self.memtable.write().unwrap();
            memtable.delete(key);
        }

        Ok(())
    }

    fn flush_memtable(&self) -> Result<()> {
        let old_memtable = {
            let mut memtable = self.memtable.write().unwrap();
            let old = std::mem::replace(&mut *memtable, MemTable::new(1024 * 1024));
            old
        };

        if !old_memtable.is_empty() {
            // 创建新的SSTable
            let sstable_id = {
                let mut id = self.next_sstable_id.lock().unwrap();
                let current_id = *id;
                *id += 1;
                current_id
            };

            let sstable_path = self.data_dir.join(format!("sstable_{}.sst", sstable_id));
            let mut sstable = SSTable::new(sstable_path);
            sstable.write_from_memtable(&old_memtable)?;

            // 添加到SSTable列表
            {
                let mut sstables = self.sstables.write().unwrap();
                sstables.push(sstable);
            }

            // 清空WAL
            {
                let mut wal = self.wal.lock().unwrap();
                wal.clear()?;
            }
        }

        Ok(())
    }

    pub fn compact(&self) -> Result<()> {
        // 简单的压缩策略：当SSTable数量超过阈值时进行合并
        let should_compact = {
            let sstables = self.sstables.read().unwrap();
            sstables.len() > 4
        };

        if should_compact {
            // 这里实现具体的压缩逻辑
            // 简化版本：将所有SSTable合并为一个
            println!("Compaction triggered - simplified implementation");
        }

        Ok(())
    }
}

// 使用示例和测试
#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn test_basic_operations() {
        let temp_dir = std::env::temp_dir().join("simpledb_test");
        let _ = fs::remove_dir_all(&temp_dir);
        
        let db = SimpleDB::open(&temp_dir).unwrap();

        // 测试插入
        db.put(b"key1".to_vec(), b"value1".to_vec()).unwrap();
        db.put(b"key2".to_vec(), b"value2".to_vec()).unwrap();

        // 测试查询
        assert_eq!(db.get(b"key1").unwrap(), Some(b"value1".to_vec()));
        assert_eq!(db.get(b"key2").unwrap(), Some(b"value2".to_vec()));
        assert_eq!(db.get(b"nonexistent").unwrap(), None);

        // 测试删除
        db.delete(b"key1".to_vec()).unwrap();
        assert_eq!(db.get(b"key1").unwrap(), None);
        assert_eq!(db.get(b"key2").unwrap(), Some(b"value2".to_vec()));

        // 清理
        let _ = fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn test_wal_recovery() {
        let temp_dir = std::env::temp_dir().join("simpledb_wal_test");
        let _ = fs::remove_dir_all(&temp_dir);

        {
            let db = SimpleDB::open(&temp_dir).unwrap();
            db.put(b"persistent_key".to_vec(), b"persistent_value".to_vec()).unwrap();
        }

        // 重新打开数据库，测试WAL恢复
        {
            let db = SimpleDB::open(&temp_dir).unwrap();
            assert_eq!(db.get(b"persistent_key").unwrap(), Some(b"persistent_value".to_vec()));
        }

        // 清理
        let _ = fs::remove_dir_all(&temp_dir);
    }
}

// 简单的命令行接口
fn main() -> Result<()> {
    let db = SimpleDB::open("./simpledb_data")?;

    println!("SimpleDB启动成功! 支持的命令:");
    println!("  put <key> <value> - 插入键值对");
    println!("  get <key>         - 查询键值");
    println!("  del <key>         - 删除键");
    println!("  compact           - 触发压缩");
    println!("  quit              - 退出");

    use std::io::{self, Write};
    
    loop {
        print!("> ");
        io::stdout().flush().unwrap();
        
        let mut input = String::new();
        io::stdin().read_line(&mut input).unwrap();
        let parts: Vec<&str> = input.trim().split_whitespace().collect();

        if parts.is_empty() {
            continue;
        }

        match parts[0] {
            "put" => {
                if parts.len() != 3 {
                    println!("用法: put <key> <value>");
                    continue;
                }
                match db.put(parts[1].as_bytes().to_vec(), parts[2].as_bytes().to_vec()) {
                    Ok(_) => println!("OK"),
                    Err(e) => println!("错误: {:?}", e),
                }
            }
            "get" => {
                if parts.len() != 2 {
                    println!("用法: get <key>");
                    continue;
                }
                match db.get(parts[1].as_bytes()) {
                    Ok(Some(value)) => println!("{}", String::from_utf8_lossy(&value)),
                    Ok(None) => println!("(null)"),
                    Err(e) => println!("错误: {:?}", e),
                }
            }
            "del" => {
                if parts.len() != 2 {
                    println!("用法: del <key>");
                    continue;
                }
                match db.delete(parts[1].as_bytes().to_vec()) {
                    Ok(_) => println!("OK"),
                    Err(e) => println!("错误: {:?}", e),
                }
            }
            "compact" => {
                match db.compact() {
                    Ok(_) => println!("压缩完成"),
                    Err(e) => println!("压缩错误: {:?}", e),
                }
            }
            "quit" => {
                println!("再见!");
                break;
            }
            _ => {
                println!("未知命令: {}", parts[0]);
            }
        }
    }

    Ok(())
}