// Copyright 2026 James Gober. Licensed under Apache-2.0.

//! A rename over the database file that removed the file and stopped
//! before the new journal took its name, as a power cut can leave it on a
//! file system that replaces a file in two steps (NTFS). The state is laid
//! out by hand: the database file moved to the temporary name it was
//! renamed from.

use std::path::{Path, PathBuf};

use emdb::{Emdb, Result};

fn tmp_dir(name: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0_u128, |d| d.as_nanos());
    let dir = std::env::temp_dir().join(format!("emdb-lost-name-{name}-{nanos}"));
    std::fs::create_dir_all(&dir).expect("create test directory");
    dir
}

fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.file_name().expect("file name").to_os_string();
    name.push(suffix);
    path.with_file_name(name)
}

/// 40 live records out of 50 written, then a compaction.
fn fill(db: &Emdb) -> Result<()> {
    for i in 0_u32..50 {
        db.insert(format!("k{i}"), format!("value-{i}"))?;
    }
    for i in 0_u32..10 {
        let _removed = db.remove(format!("k{i}"))?;
    }
    db.flush()?;
    db.compact()
}

fn assert_filled(db: &Emdb) -> Result<()> {
    for i in 0_u32..10 {
        assert_eq!(db.get(format!("k{i}"))?, None);
    }
    for i in 10_u32..50 {
        assert_eq!(
            db.get(format!("k{i}"))?,
            Some(format!("value-{i}").into_bytes())
        );
    }
    Ok(())
}

#[test]
fn a_compacted_journal_left_without_the_database_file_is_put_in_place() -> Result<()> {
    let dir = tmp_dir("compacted");
    let path = dir.join("db.emdb");
    fill(&Emdb::open(&path)?)?;
    let tmp = sibling(&path, ".compact.tmp");
    std::fs::rename(&path, &tmp)?;

    let db = Emdb::open(&path)?;
    assert_filled(&db)?;
    assert!(!tmp.exists());
    drop(db);
    assert_filled(&Emdb::open(&path)?)?;
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

#[test]
fn a_cut_off_compacted_journal_is_refused_and_kept() -> Result<()> {
    let dir = tmp_dir("cut-off");
    let path = dir.join("db.emdb");
    fill(&Emdb::open(&path)?)?;
    let tmp = sibling(&path, ".compact.tmp");
    std::fs::rename(&path, &tmp)?;
    let whole = std::fs::read(&tmp)?;
    let cut = &whole[..whole.len() - 3];
    std::fs::write(&tmp, cut)?;

    assert!(Emdb::open(&path).is_err());
    assert_eq!(std::fs::read(&tmp)?, cut);
    assert!(!path.exists());
    // Not a journal at all.
    std::fs::write(&tmp, b"not a journal")?;
    assert!(Emdb::open(&path).is_err());
    assert_eq!(std::fs::read(&tmp)?, b"not a journal");
    assert!(!path.exists());
    // Whole again: it opens.
    std::fs::write(&tmp, &whole)?;
    assert_filled(&Emdb::open(&path)?)?;
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

#[test]
fn an_empty_database_file_beside_a_compacted_journal_is_refused() -> Result<()> {
    let dir = tmp_dir("empty");
    let path = dir.join("db.emdb");
    fill(&Emdb::open(&path)?)?;
    let tmp = sibling(&path, ".compact.tmp");
    std::fs::rename(&path, &tmp)?;
    std::fs::write(&path, b"")?;
    let whole = std::fs::read(&tmp)?;

    assert!(Emdb::open(&path).is_err());
    assert_eq!(std::fs::read(&tmp)?, whole);
    assert_eq!(std::fs::metadata(&path)?.len(), 0);
    // Moved back by hand, as the error says: it opens.
    std::fs::rename(&tmp, &path)?;
    assert_filled(&Emdb::open(&path)?)?;
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

#[test]
fn a_backup_left_without_its_name_is_put_in_place() -> Result<()> {
    let dir = tmp_dir("backup");
    let path = dir.join("db.emdb");
    let target = dir.join("backup.emdb");
    {
        let db = Emdb::open(&path)?;
        fill(&db)?;
        db.backup_to(&target)?;
    }
    // The sidecar was renamed first; the journal lost its name.
    let tmp = sibling(&target, ".backup.tmp");
    std::fs::rename(&target, &tmp)?;

    let backup = Emdb::open(&target)?;
    assert_filled(&backup)?;
    assert!(!tmp.exists());
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

#[test]
fn a_backup_journal_without_its_sidecar_is_left_alone() -> Result<()> {
    let dir = tmp_dir("backup-unfinished");
    let path = dir.join("db.emdb");
    let target = dir.join("backup.emdb");
    {
        let db = Emdb::open(&path)?;
        fill(&db)?;
        db.backup_to(&target)?;
    }
    // A first backup stopped after its records, before its sidecar was
    // written or renamed: no target, no sidecar, the journal whole up to a
    // frame boundary. It is not taken for a whole backup.
    let tmp = sibling(&target, ".backup.tmp");
    std::fs::rename(&target, &tmp)?;
    std::fs::remove_file(sibling(&target, ".meta"))?;
    let journal = std::fs::read(&tmp)?;

    let opened = Emdb::open(&target)?;
    assert_eq!(opened.get("k10")?, None);
    assert_eq!(std::fs::read(&tmp)?, journal);
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

#[cfg(feature = "encrypt")]
#[test]
fn an_encrypted_compacted_journal_left_without_the_database_file_is_put_in_place() -> Result<()> {
    let dir = tmp_dir("encrypted");
    let path = dir.join("db.emdb");
    let open = |path: &Path| {
        Emdb::builder()
            .path(path)
            .encryption_key([7_u8; 32])
            .build()
    };
    fill(&open(&path)?)?;
    let tmp = sibling(&path, ".compact.tmp");
    std::fs::rename(&path, &tmp)?;

    assert_filled(&open(&path)?)?;
    assert!(!tmp.exists());
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
